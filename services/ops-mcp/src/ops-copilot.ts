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

function parseKeywords(question: string): {
  routeHints: string[];
  timeHint?: string;
  focusStatusMin: number;
} {
  const q = question.toLowerCase();
  const routeHints: string[] = [];

  if (q.includes('checkout') || q.includes('order')) routeHints.push('/api/checkout');
  if (q.includes('webhook') || q.includes('hmac') || q.includes('signature') || q.includes('payment')) {
    routeHints.push('/api/payments/webhook');
  }
  if (q.includes('reserve') || q.includes('inventory') || q.includes('stock') || q.includes('oversell')) {
    routeHints.push('/api/cart/reserve');
  }
  if (q.includes('catalog') || q.includes('store')) routeHints.push('/api/stores');
  if (q.includes('wait')) routeHints.push('/api/waiting-room');

  const timeMatch = question.match(/\b(\d{1,2}:\d{2})\b/);
  const focusStatusMin = q.includes('latency') || q.includes('slow') ? 200 : 400;

  return {
    routeHints,
    timeHint: timeMatch ? timeMatch[1] : undefined,
    focusStatusMin,
  };
}

/**
 * Deterministic root-cause analysis engine correlating structured logs,
 * Prometheus RED metrics, and Redis/Postgres DLQ + outbox state.
 * Works 100% free with zero API keys; optionally summarizes via Gemini/Groq if configured.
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
  const parsed = parseKeywords(question);

  let dlqStreamCount = 0;
  let unreplayedDlqDbCount = 0;
  let unpublishedOutboxCount = 0;

  if (redis) {
    try {
      dlqStreamCount = await redis.xlen(DLQ_STREAM);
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
    } catch {
      // Non-fatal if DB unavailable during standalone unit check
    }
  }

  const metrics = telemetry.getSummary(dlqStreamCount);
  const allErrorLogs = await telemetry.queryLogs({ statusMin: 400, limit: 300 });

  let filteredLogs: StructuredTelemetryLog[] = allErrorLogs;
  if (parsed.routeHints.length > 0) {
    const routeMatched = allErrorLogs.filter((log) =>
      parsed.routeHints.some((hint) => log.route.includes(hint)),
    );
    if (routeMatched.length > 0) {
      filteredLogs = routeMatched;
    }
  }

  if (parsed.timeHint) {
    const timeMatched = filteredLogs.filter((log) => log.timestamp.includes(parsed.timeHint!));
    if (timeMatched.length > 0) {
      filteredLogs = timeMatched;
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

  for (const log of filteredLogs) {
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

  const correlationIds = Array.from(
    new Set(filteredLogs.map((l) => l.correlationId).filter(Boolean)),
  ).slice(0, 10);

  let rootCause = 'No active error spike detected in recent telemetry';
  let confidence: OpsDiagnosisResult['confidence'] = 'medium';
  const recommendations: string[] = [];

  if (topErrors.length > 0) {
    const dominant = topErrors[0];
    confidence = 'high';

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
    confidence = 'high';
    recommendations.push(
      'Inspect payloads via GET /api/admin/dlq and re-drive via POST /api/admin/dlq/replay.',
    );
  } else if (metrics.p95_ms > 250) {
    rootCause = `Elevated tail latency detected (p95=${metrics.p95_ms}ms, p99=${metrics.p99_ms}ms)`;
    recommendations.push('Check Postgres lock wait times and Redis connection pool saturation.');
  } else {
    recommendations.push('System healthy. Continue monitoring /metrics and /api/admin/dlq.');
  }

  if (unpublishedOutboxCount > 10) {
    recommendations.push(
      `Outbox relay lag detected (${unpublishedOutboxCount} unpublished events); check Redis Streams connectivity.`,
    );
  }

  let answer = [
    `Root Cause: ${rootCause}.`,
    `Observed ${filteredLogs.length} matching error events across ${metrics.total_requests} total requests (overall error rate ${(metrics.error_rate * 100).toFixed(2)}%, p95=${metrics.p95_ms}ms, DLQ=${dlqStreamCount}).`,
    correlationIds.length > 0
      ? `Traceable X-Correlation-IDs: ${correlationIds.slice(0, 5).join(', ')}.`
      : 'No error correlation IDs in the matched window.',
    `Next step: ${recommendations[0]}`,
  ].join(' ');

  let provider: OpsDiagnosisResult['provider'] = 'deterministic-rca';

  // Optional free-tier LLM phrasing enhancement if user supplies GEMINI_API_KEY or GROQ_API_KEY
  if (geminiApiKey) {
    try {
      const prompt = `Summarize this production incident diagnosis concisely in 3 sentences using ONLY these facts:\nQuestion: ${question}\nRootCause: ${rootCause}\nMatchingErrors: ${filteredLogs.length}\nMetrics: rps=${metrics.rps}, p95=${metrics.p95_ms}ms, errorRate=${metrics.error_rate}, dlq=${dlqStreamCount}\nCorrelationIDs: ${correlationIds.join(', ')}\nRecommendations: ${recommendations.join(' ')}`;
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
      // Keep deterministic answer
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
                'Summarize the incident concisely in 3 sentences using only the provided telemetry facts.',
            },
            {
              role: 'user',
              content: `Question: ${question}\nRootCause: ${rootCause}\nErrors: ${filteredLogs.length}\np95: ${metrics.p95_ms}ms\nCorrelationIDs: ${correlationIds.join(', ')}`,
            },
          ],
          max_tokens: 200,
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
      // Keep deterministic answer
    }
  }

  return {
    question,
    answer,
    root_cause: rootCause,
    confidence,
    time_window: parsed.timeHint ? `near ${parsed.timeHint}` : 'recent telemetry window',
    matching_error_count: filteredLogs.length,
    correlation_ids: correlationIds,
    top_errors: topErrors,
    metrics_snapshot: metrics,
    recommendations,
    provider,
  };
}
