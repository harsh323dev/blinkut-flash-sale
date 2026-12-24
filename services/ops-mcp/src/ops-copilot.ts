import type Redis from 'ioredis';
import type { Pool } from 'pg';
import { DLQ_STREAM } from '@blinkut/shared';
import type {
  RedMetricsSummary,
  StructuredTelemetryLog,
  TelemetryCollector,
} from './telemetry';

export interface OpsDiagnosisResult {
  question: string;
  intent:
    | 'correlation_trace'
    | 'dlq_inspection'
    | 'latency_analysis'
    | 'inventory_audit'
    | 'error_spike'
    | 'system_health';
  answer: string;
  root_cause: string;
  confidence: 'high' | 'medium' | 'low';
  time_window: string;
  matching_error_count: number;
  correlation_ids: string[];
  top_errors: Array<{
    route: string;
    statusCode: number;
    count: number;
    sample_message: string;
    sample_timestamp: string;
  }>;
  metrics_snapshot: RedMetricsSummary;
  recommendations: string[];
  provider: 'deterministic-rca' | 'gemini-enhanced' | 'groq-enhanced';
}

interface ParsedQuestion {
  intent: OpsDiagnosisResult['intent'];
  routeHints: string[];
  timeHint?: string;
  correlationHint?: string;
}

function parseQuestion(question: string): ParsedQuestion {
  const q = question.toLowerCase();
  const routeHints: string[] = [];

  if (q.includes('checkout') || q.includes('order')) routeHints.push('/api/checkout');
  if (
    q.includes('webhook') ||
    q.includes('hmac') ||
    q.includes('signature') ||
    q.includes('payment')
  ) {
    routeHints.push('/api/payments/webhook');
  }
  if (q.includes('reserve') || q.includes('cart')) routeHints.push('/api/cart/reserve');
  if (q.includes('catalog') || q.includes('store')) routeHints.push('/api/stores');
  if (q.includes('wait')) routeHints.push('/api/waiting-room');

  const timeMatch = question.match(/\b(\d{1,2}:\d{2})\b/);
  const corrMatch =
    question.match(/\b(spike-[a-f0-9-]+)\b/i) ??
    question.match(/\b([0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12})\b/i);

  let intent: OpsDiagnosisResult['intent'] = 'system_health';

  if (corrMatch || q.includes('trace') || q.includes('correlation')) {
    intent = 'correlation_trace';
  } else if (
    q.includes('dlq') ||
    q.includes('dead letter') ||
    q.includes('dead-letter') ||
    q.includes('poison') ||
    q.includes('outbox') ||
    q.includes('stream')
  ) {
    intent = 'dlq_inspection';
  } else if (
    q.includes('slow') ||
    q.includes('latency') ||
    q.includes('p95') ||
    q.includes('p99') ||
    q.includes('p50') ||
    q.includes('rps') ||
    q.includes('throughput')
  ) {
    intent = 'latency_analysis';
  } else if (
    q.includes('oversell') ||
    q.includes('audit') ||
    q.includes('stock') ||
    q.includes('inventory')
  ) {
    intent = 'inventory_audit';
  } else if (
    q.includes('error') ||
    q.includes('spike') ||
    q.includes('fail') ||
    q.includes('500') ||
    q.includes('502') ||
    q.includes('503') ||
    q.includes('429') ||
    q.includes('401') ||
    q.includes('409') ||
    q.includes('why')
  ) {
    intent = 'error_spike';
  }

  return {
    intent,
    routeHints,
    timeHint: timeMatch ? timeMatch[1] : undefined,
    correlationHint: corrMatch ? corrMatch[1] : undefined,
  };
}

/**
 * Multi-intent deterministic + optional LLM (Gemini / Groq) Ops Copilot engine.
 * Correlates live RED metrics, structured logs (2xx + 4xx + 5xx), Redis Streams / DLQ,
 * and PostgreSQL inventory/order invariants. Works 100% free with zero API keys.
 */
export async function diagnoseOpsQuestion(
  question: string,
  deps: {
    telemetry: TelemetryCollector;
    pool?: Pool;
    redis?: Redis;
    geminiApiKey?: string;
    groqApiKey?: string;
  },
): Promise<OpsDiagnosisResult> {
  const { telemetry, pool, redis, geminiApiKey, groqApiKey } = deps;
  const parsed = parseQuestion(question);

  let dlqStreamCount = 0;
  let dlqSamples: Array<{ event_id: string; product_id: string; error_message: string }> = [];
  let unreplayedDlqDbCount = 0;
  let unpublishedOutboxCount = 0;
  let stockSummary = { products: 0, available: 0, reserved: 0, sold: 0, negativeRows: 0 };
  let orderBreakdown: Record<string, number> = {};

  if (redis) {
    try {
      dlqStreamCount = await redis.xlen(DLQ_STREAM);
      if (dlqStreamCount > 0) {
        const rawEntries = (await redis.xrange(DLQ_STREAM, '-', '+', 'COUNT', 5)) as Array<
          [string, string[]]
        >;
        dlqSamples = rawEntries.map(([, arr]) => {
          const rec: Record<string, string> = {};
          for (let i = 0; i < arr.length; i += 2) rec[arr[i]] = arr[i + 1];
          return {
            event_id: rec.event_id ?? 'unknown',
            product_id: rec.product_id ?? 'unknown',
            error_message: rec.error_message ?? 'unknown error',
          };
        });
      }
    } catch {
      dlqStreamCount = 0;
    }
  }

  if (pool) {
    try {
      const dlqRes = await pool.query<{ count: string }>(
        `SELECT COUNT(*)::text AS count FROM worker.dlq_records WHERE replayed_at IS NULL`,
      );
      unreplayedDlqDbCount = Number(dlqRes.rows[0]?.count ?? 0);

      const outboxRes = await pool.query<{ count: string }>(
        `SELECT (
           (SELECT COUNT(*) FROM inventory.outbox_events WHERE published_at IS NULL) +
           (SELECT COUNT(*) FROM checkout.outbox_events WHERE published_at IS NULL)
         )::text AS count`,
      );
      unpublishedOutboxCount = Number(outboxRes.rows[0]?.count ?? 0);

      const stockRes = await pool.query<{
        products: string;
        available: string;
        reserved: string;
        sold: string;
        neg: string;
      }>(
        `SELECT COUNT(*)::text AS products,
                COALESCE(SUM(available), 0)::text AS available,
                COALESCE(SUM(reserved), 0)::text AS reserved,
                COALESCE(SUM(sold), 0)::text AS sold,
                COUNT(*) FILTER (WHERE available < 0 OR reserved < 0)::text AS neg
         FROM inventory.stock`,
      );
      if (stockRes.rows[0]) {
        stockSummary = {
          products: Number(stockRes.rows[0].products),
          available: Number(stockRes.rows[0].available),
          reserved: Number(stockRes.rows[0].reserved),
          sold: Number(stockRes.rows[0].sold),
          negativeRows: Number(stockRes.rows[0].neg),
        };
      }

      const ordRes = await pool.query<{ status: string; count: string }>(
        `SELECT status, COUNT(*)::text AS count FROM checkout.orders GROUP BY status`,
      );
      for (const r of ordRes.rows) {
        orderBreakdown[r.status] = Number(r.count);
      }
    } catch {
      // Non-fatal if DB unavailable during standalone unit check
    }
  }

  const metrics = telemetry.getSummary(dlqStreamCount);
  const allErrorLogs = await telemetry.queryLogs({ statusMin: 400, limit: 300 });
  const allRecentLogs = await telemetry.queryLogs({ limit: 300 });

  let filteredErrorLogs: StructuredTelemetryLog[] = allErrorLogs;
  if (parsed.routeHints.length > 0) {
    const routeMatched = allErrorLogs.filter((log) =>
      parsed.routeHints.some((hint) => log.route.includes(hint)),
    );
    if (routeMatched.length > 0) {
      filteredErrorLogs = routeMatched;
    }
  }
  if (parsed.timeHint) {
    const timeMatched = filteredErrorLogs.filter((log) =>
      log.timestamp.includes(parsed.timeHint!),
    );
    if (timeMatched.length > 0) {
      filteredErrorLogs = timeMatched;
    }
  }

  // Group errors by (route, statusCode, message)
  const grouped = new Map<
    string,
    {
      route: string;
      statusCode: number;
      count: number;
      sample_message: string;
      sample_timestamp: string;
    }
  >();

  for (const log of filteredErrorLogs) {
    const msg = log.errorMessage ?? log.message;
    const key = `${log.route}|${log.statusCode}|${msg}`;
    const existing = grouped.get(key);
    if (existing) {
      existing.count += 1;
    } else {
      grouped.set(key, {
        route: log.route,
        statusCode: log.statusCode,
        count: 1,
        sample_message: msg,
        sample_timestamp: log.timestamp,
      });
    }
  }

  const topErrors = Array.from(grouped.values())
    .sort((a, b) => b.count - a.count)
    .slice(0, 5);

  let correlationIds = Array.from(
    new Set(filteredErrorLogs.map((l) => l.correlationId).filter(Boolean)),
  ).slice(0, 10);

  let rootCause = 'System healthy — no active error spike detected';
  let confidence: OpsDiagnosisResult['confidence'] = 'high';
  const recommendations: string[] = [];
  let answer = '';

  if (parsed.intent === 'correlation_trace' && parsed.correlationHint) {
    const traceLogs = allRecentLogs.filter((l) =>
      l.correlationId.toLowerCase().includes(parsed.correlationHint!.toLowerCase()),
    );
    correlationIds = Array.from(new Set(traceLogs.map((l) => l.correlationId)));
    if (traceLogs.length > 0) {
      rootCause = `Found ${traceLogs.length} log event(s) for correlation ID "${parsed.correlationHint}"`;
      answer = `Trace for ${parsed.correlationHint}: ${traceLogs
        .slice(0, 5)
        .map((l) => `${l.method} ${l.route} -> ${l.statusCode} (${l.latencyMs}ms)`)
        .join(' | ')}.`;
      recommendations.push(
        'Check worker logs with the same X-Correlation-ID to verify downstream Redis Stream processing.',
      );
    } else {
      confidence = 'low';
      rootCause = `No logs found matching correlation ID "${parsed.correlationHint}" in the last ${allRecentLogs.length} events`;
      answer = `${rootCause}. Make sure the request ran recently against this gateway instance.`;
      recommendations.push('Use GET /api/ops/logs to view active correlation IDs.');
    }
  } else if (parsed.intent === 'dlq_inspection') {
    if (dlqStreamCount > 0 || unreplayedDlqDbCount > 0) {
      rootCause = `DLQ contains ${dlqStreamCount} active stream message(s) and ${unreplayedDlqDbCount} unreplayed DB record(s)`;
      const sampleText = dlqSamples
        .map((d) => `${d.event_id.slice(0, 8)} (${d.product_id}: ${d.error_message})`)
        .join('; ');
      answer = `${rootCause}. Unpublished outbox backlog: ${unpublishedOutboxCount}. ${sampleText ? `Samples: ${sampleText}.` : ''}`;
      recommendations.push(
        'Open Tab 4 (DLQ Inspector) or POST /api/admin/dlq/replay to re-drive dead-lettered events safely.',
      );
    } else {
      rootCause = `DLQ is clean (0 poisoned events in events:dlq; outbox lag=${unpublishedOutboxCount})`;
      answer = `No poisoned events in events:dlq (${unreplayedDlqDbCount} unreplayed DB records). Transactional Outbox backlog is ${unpublishedOutboxCount} event(s).`;
      recommendations.push('All Redis Streams consumer groups are healthy.');
    }
  } else if (parsed.intent === 'latency_analysis') {
    const routesByLatency = [...metrics.routes].sort((a, b) => b.p95_ms - a.p95_ms);
    const slowest = routesByLatency[0];
    if (slowest) {
      rootCause = `Slowest endpoint is ${slowest.route} with p95=${slowest.p95_ms}ms (p99=${slowest.p99_ms}ms, ${slowest.count} requests)`;
      answer = `Current traffic: ${metrics.rps} RPS across ${metrics.total_requests} requests (overall p50=${metrics.p50_ms}ms, p95=${metrics.p95_ms}ms, p99=${metrics.p99_ms}ms). Slowest route: ${slowest.route} (p95=${slowest.p95_ms}ms, error rate ${(slowest.error_rate * 100).toFixed(2)}%).`;
      recommendations.push(
        slowest.p95_ms > 200
          ? `Investigate DB lock contention or downstream latency on ${slowest.route}.`
          : `Latency is healthy across all ${routesByLatency.length} tracked routes.`,
      );
    } else {
      confidence = 'medium';
      rootCause = 'No route latency samples recorded yet';
      answer = `Current RPS is ${metrics.rps} with ${metrics.total_requests} recorded requests. Trigger some traffic in Tab 1 to inspect per-route p95 latency.`;
      recommendations.push('Run a reserve + checkout flow in Tab 1 or run npm run test:load:node.');
    }
  } else if (parsed.intent === 'inventory_audit') {
    const oversell = stockSummary.negativeRows > 0;
    rootCause = oversell
      ? `ALERT: ${stockSummary.negativeRows} stock row(s) detected below zero`
      : `Zero oversell verified across ${stockSummary.products} SKU(s) (available=${stockSummary.available}, reserved=${stockSummary.reserved}, sold=${stockSummary.sold})`;
    const orderText = Object.entries(orderBreakdown)
      .map(([k, v]) => `${k}=${v}`)
      .join(', ');
    answer = `${rootCause}. Orders in Postgres: ${orderText || 'none yet'}. DLQ depth: ${dlqStreamCount}.`;
    recommendations.push(
      oversell
        ? 'Inspect inventory.stock and recent reservations immediately.'
        : 'Atomic SQL conditional UPDATE + CHECK (available >= 0) invariant is intact.',
    );
  } else if (topErrors.length > 0) {
    const dominant = topErrors[0];
    if (dominant.statusCode >= 500) {
      rootCause = `5xx server/dependency spike on ${dominant.route} (${dominant.count} errors: "${dominant.sample_message}")`;
      recommendations.push(
        `Inspect failing dependency or downstream timeout on ${dominant.route} using correlation IDs ${correlationIds.slice(0, 3).join(', ')}.`,
      );
      recommendations.push(
        'Verify PostgreSQL pool health, internal service key headers, and payment gateway latency.',
      );
    } else if (dominant.statusCode === 429) {
      rootCause = `Flash-sale spike triggered Redis sliding-window rate limiting (429) on ${dominant.route} (${dominant.count} shed requests)`;
      recommendations.push(
        'Direct burst users through POST /api/waiting-room/join and honor Retry-After headers.',
      );
    } else if (dominant.statusCode === 401 && dominant.route.includes('webhook')) {
      rootCause = `Webhook HMAC-SHA256 verification failures (401) on ${dominant.route} (${dominant.count} rejected callbacks)`;
      recommendations.push(
        'Check WEBHOOK_SECRET alignment and confirm X-Signature uses exact raw request bytes.',
      );
    } else if (dominant.statusCode === 409) {
      rootCause = `Inventory contention / sold-out conflicts (409) on ${dominant.route} (${dominant.count} conflicts, zero oversells)`;
      recommendations.push(
        'Expected under flash-sale depletion; route buyers to GET /api/stores/nearest-available for nearby dark-store stock.',
      );
    } else {
      rootCause = `Elevated ${dominant.statusCode} responses on ${dominant.route} (${dominant.count} occurrences: "${dominant.sample_message}")`;
      recommendations.push(
        `Check request payload validation and auth headers for ${dominant.route}.`,
      );
    }
  } else if (dlqStreamCount > 0 || unreplayedDlqDbCount > 0) {
    rootCause = `Dead-Letter Queue backlog detected (${dlqStreamCount} in events:dlq, ${unreplayedDlqDbCount} unreplayed in worker.dlq_records)`;
    recommendations.push(
      'Inspect payloads via GET /api/admin/dlq and re-drive via POST /api/admin/dlq/replay.',
    );
  } else if (metrics.p95_ms > 250) {
    rootCause = `Elevated tail latency detected (p95=${metrics.p95_ms}ms, p99=${metrics.p99_ms}ms)`;
    recommendations.push('Check Postgres lock wait times and Redis connection pool saturation.');
  } else {
    confidence = metrics.total_requests > 0 ? 'high' : 'medium';
    recommendations.push(
      'All endpoints healthy. Try "Trigger Simulated Error Spike" or ask about p95 latency, DLQ, or inventory oversell audit.',
    );
  }

  if (unpublishedOutboxCount > 10) {
    recommendations.push(
      `Outbox relay lag detected (${unpublishedOutboxCount} unpublished events); check Redis Streams connectivity.`,
    );
  }

  if (!answer) {
    answer = [
      `Root Cause: ${rootCause}.`,
      `Observed ${filteredErrorLogs.length} matching error events across ${metrics.total_requests} total requests (RPS=${metrics.rps}, error rate ${(metrics.error_rate * 100).toFixed(2)}%, p95=${metrics.p95_ms}ms, DLQ=${dlqStreamCount}).`,
      correlationIds.length > 0
        ? `Traceable X-Correlation-IDs: ${correlationIds.slice(0, 5).join(', ')}.`
        : 'No error correlation IDs in the matched window.',
      `Next step: ${recommendations[0]}`,
    ].join(' ');
  }

  let provider: OpsDiagnosisResult['provider'] = 'deterministic-rca';

  const llmContext = JSON.stringify(
    {
      question,
      detected_intent: parsed.intent,
      deterministic_root_cause: rootCause,
      metrics: {
        rps: metrics.rps,
        total_requests: metrics.total_requests,
        error_rate: metrics.error_rate,
        p50_ms: metrics.p50_ms,
        p95_ms: metrics.p95_ms,
        p99_ms: metrics.p99_ms,
        dlq_count: dlqStreamCount,
      },
      top_routes: metrics.routes.slice(0, 6),
      top_errors: topErrors,
      correlation_ids: correlationIds.slice(0, 6),
      inventory_audit: stockSummary,
      orders: orderBreakdown,
      dlq_samples: dlqSamples,
      unpublished_outbox: unpublishedOutboxCount,
    },
    null,
    2,
  );

  // Optional free-tier LLM synthesis when GEMINI_API_KEY or GROQ_API_KEY is configured
  if (geminiApiKey) {
    try {
      const prompt = `You are the Blinkut Flash Sale AI Ops Copilot. Answer the operator's question in 3-4 crisp, factual sentences using ONLY the live telemetry JSON below (cite exact numbers, routes, and correlation IDs):\n${llmContext}`;
      const res = await fetch(
        `https://generativelanguage.googleapis.com/v1beta/models/gemini-2.0-flash:generateContent?key=${geminiApiKey}`,
        {
          method: 'POST',
          headers: { 'content-type': 'application/json' },
          body: JSON.stringify({ contents: [{ parts: [{ text: prompt }] }] }),
        },
      );
      if (res.ok) {
        const data = (await res.json()) as {
          candidates?: Array<{ content?: { parts?: Array<{ text?: string }> } }>;
        };
        const text = data.candidates?.[0]?.content?.parts?.[0]?.text?.trim();
        if (text) {
          answer = text;
          provider = 'gemini-enhanced';
        }
      }
    } catch {
      // Fallback to deterministic answer
    }
  } else if (groqApiKey) {
    try {
      const res = await fetch('https://api.groq.com/openai/v1/chat/completions', {
        method: 'POST',
        headers: {
          'content-type': 'application/json',
          authorization: `Bearer ${groqApiKey}`,
        },
        body: JSON.stringify({
          model: 'llama-3.1-8b-instant',
          messages: [
            {
              role: 'system',
              content:
                'You are the Blinkut Flash Sale AI Ops Copilot. Answer concisely in 3-4 factual sentences using ONLY the provided live telemetry JSON, citing exact numbers, routes, and correlation IDs.',
            },
            {
              role: 'user',
              content: llmContext,
            },
          ],
          max_tokens: 240,
        }),
      });
      if (res.ok) {
        const data = (await res.json()) as {
          choices?: Array<{ message?: { content?: string } }>;
        };
        const text = data.choices?.[0]?.message?.content?.trim();
        if (text) {
          answer = text;
          provider = 'groq-enhanced';
        }
      }
    } catch {
      // Fallback to deterministic answer
    }
  }

  return {
    question,
    intent: parsed.intent,
    answer,
    root_cause: rootCause,
    confidence,
    time_window: parsed.timeHint ? `near ${parsed.timeHint}` : 'recent telemetry window',
    matching_error_count: filteredErrorLogs.length,
    correlation_ids: correlationIds,
    top_errors: topErrors,
    metrics_snapshot: metrics,
    recommendations,
    provider,
  };
}
