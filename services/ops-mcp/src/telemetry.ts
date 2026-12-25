import type { FastifyInstance, FastifyReply, FastifyRequest } from 'fastify';
import type Redis from 'ioredis';

export const OPS_LOGS_REDIS_KEY = 'ops:logs';
export const OPS_METRICS_REDIS_KEY = 'ops:metrics:summary';

export interface StructuredTelemetryLog {
  timestamp: string;
  level: 'info' | 'warn' | 'error';
  service: string;
  method: string;
  route: string;
  statusCode: number;
  latencyMs: number;
  correlationId: string;
  message: string;
  errorMessage?: string;
}

export interface RouteMetricsSummary {
  route: string;
  count: number;
  errors_4xx: number;
  errors_5xx: number;
  error_rate: number;
  p50_ms: number;
  p95_ms: number;
  p99_ms: number;
}

export interface RedMetricsSummary {
  uptime_seconds: number;
  total_requests: number;
  rps: number;
  error_count: number;
  errors_4xx: number;
  errors_5xx: number;
  error_rate: number;
  p50_ms: number;
  p95_ms: number;
  p99_ms: number;
  dlq_count: number;
  routes: RouteMetricsSummary[];
}

const LATENCY_BUCKETS_MS = [5, 10, 25, 50, 100, 250, 500, 1000, 2500, 5000];

function percentile(sorted: number[], p: number): number {
  if (sorted.length === 0) return 0;
  const idx = Math.min(sorted.length - 1, Math.max(0, Math.ceil((p / 100) * sorted.length) - 1));
  return Number(sorted[idx].toFixed(2));
}

function normalizeRoute(request: FastifyRequest): string {
  const routePattern = request.routeOptions?.url;
  if (routePattern) return routePattern;
  return request.url.split('?')[0];
}

/**
 * In-memory + Redis-backed RED metrics and structured log ring buffer.
 */
export class TelemetryCollector {
  private readonly startedAtMs = Date.now();
  private readonly maxLogs: number;
  private readonly maxSamples: number;
  private readonly logs: StructuredTelemetryLog[] = [];
  private readonly requestTimestampsMs: number[] = [];
  private readonly allLatenciesMs: number[] = [];
  private readonly routeStats = new Map<
    string,
    { count: number; errors4xx: number; errors5xx: number; latencies: number[] }
  >();
  private totalRequests = 0;
  private errors4xx = 0;
  private errors5xx = 0;
  private latencySumMs = 0;
  private readonly bucketCounts = new Array<number>(LATENCY_BUCKETS_MS.length).fill(0);

  constructor(
    private readonly redis?: Redis,
    options?: { maxLogs?: number; maxSamples?: number },
  ) {
    this.maxLogs = options?.maxLogs ?? 1000;
    this.maxSamples = options?.maxSamples ?? 5000;
  }

  /** Clear all in-memory and Redis-backed RED counters and structured logs. */
  async reset(): Promise<void> {
    this.logs.length = 0;
    this.requestTimestampsMs.length = 0;
    this.allLatenciesMs.length = 0;
    this.routeStats.clear();
    this.totalRequests = 0;
    this.errors4xx = 0;
    this.errors5xx = 0;
    this.latencySumMs = 0;
    this.bucketCounts.fill(0);

    if (this.redis) {
      await this.redis.del(OPS_LOGS_REDIS_KEY, OPS_METRICS_REDIS_KEY).catch(() => {});
    }
  }

  /** Record a completed request or synthetic event into RED metrics and log ring buffer. */
  record(entry: StructuredTelemetryLog): void {
    const nowMs = Date.now();
    this.totalRequests += 1;
    this.latencySumMs += entry.latencyMs;

    if (entry.statusCode >= 500) {
      this.errors5xx += 1;
    } else if (entry.statusCode >= 400) {
      this.errors4xx += 1;
    }

    for (let i = 0; i < LATENCY_BUCKETS_MS.length; i += 1) {
      if (entry.latencyMs <= LATENCY_BUCKETS_MS[i]) {
        this.bucketCounts[i] += 1;
      }
    }

    this.requestTimestampsMs.push(nowMs);
    const cutoff = nowMs - 60_000;
    while (this.requestTimestampsMs.length > 0 && this.requestTimestampsMs[0] < cutoff) {
      this.requestTimestampsMs.shift();
    }

    this.allLatenciesMs.push(entry.latencyMs);
    if (this.allLatenciesMs.length > this.maxSamples) {
      this.allLatenciesMs.shift();
    }

    const routeStat = this.routeStats.get(entry.route) ?? {
      count: 0,
      errors4xx: 0,
      errors5xx: 0,
      latencies: [],
    };
    routeStat.count += 1;
    if (entry.statusCode >= 500) routeStat.errors5xx += 1;
    else if (entry.statusCode >= 400) routeStat.errors4xx += 1;
    routeStat.latencies.push(entry.latencyMs);
    if (routeStat.latencies.length > 1000) {
      routeStat.latencies.shift();
    }
    this.routeStats.set(entry.route, routeStat);

    this.logs.unshift(entry);
    if (this.logs.length > this.maxLogs) {
      this.logs.pop();
    }

    if (this.redis) {
      this.redis
        .multi()
        .lpush(OPS_LOGS_REDIS_KEY, JSON.stringify(entry))
        .ltrim(OPS_LOGS_REDIS_KEY, 0, 499)
        .exec()
        .catch(() => {
          // Best-effort telemetry persistence
        });
    }
  }

  /** Query recent logs from in-memory ring buffer (with optional Redis fallback). */
  async queryLogs(filter?: {
    service?: string;
    statusMin?: number;
    route?: string;
    search?: string;
    sinceMinutes?: number;
    limit?: number;
  }): Promise<StructuredTelemetryLog[]> {
    let source = this.logs;
    if (source.length === 0 && this.redis) {
      try {
        const raw = await this.redis.lrange(OPS_LOGS_REDIS_KEY, 0, 499);
        source = raw.map((item) => JSON.parse(item) as StructuredTelemetryLog);
      } catch {
        source = [];
      }
    }

    const limit = filter?.limit ?? 100;
    const cutoffMs = filter?.sinceMinutes
      ? Date.now() - filter.sinceMinutes * 60_000
      : undefined;
    const searchLower = filter?.search?.toLowerCase();

    const matched: StructuredTelemetryLog[] = [];
    for (const log of source) {
      if (filter?.service && log.service !== filter.service) continue;
      if (filter?.statusMin !== undefined && log.statusCode < filter.statusMin) continue;
      if (filter?.route && !log.route.includes(filter.route)) continue;
      if (cutoffMs !== undefined && new Date(log.timestamp).getTime() < cutoffMs) continue;
      if (searchLower) {
        const haystack =
          `${log.route} ${log.message} ${log.errorMessage ?? ''} ${log.correlationId} ${log.statusCode}`.toLowerCase();
        if (!haystack.includes(searchLower)) continue;
      }
      matched.push(log);
      if (matched.length >= limit) break;
    }

    return matched;
  }

  /** Compute RED metrics summary across all routes and recent sliding window. */
  getSummary(dlqCount = 0): RedMetricsSummary {
    const nowMs = Date.now();
    const uptimeSeconds = Math.max(1, Math.round((nowMs - this.startedAtMs) / 1000));
    const cutoff = nowMs - 60_000;
    while (this.requestTimestampsMs.length > 0 && this.requestTimestampsMs[0] < cutoff) {
      this.requestTimestampsMs.shift();
    }

    const windowSec = Math.min(60, uptimeSeconds);
    const rps = Number((this.requestTimestampsMs.length / Math.max(1, windowSec)).toFixed(2));
    const sorted = [...this.allLatenciesMs].sort((a, b) => a - b);
    const errorCount = this.errors4xx + this.errors5xx;
    const errorRate =
      this.totalRequests > 0
        ? Number((errorCount / this.totalRequests).toFixed(4))
        : 0;

    const routes: RouteMetricsSummary[] = Array.from(this.routeStats.entries())
      .map(([route, stat]) => {
        const routeSorted = [...stat.latencies].sort((a, b) => a - b);
        const routeErrors = stat.errors4xx + stat.errors5xx;
        return {
          route,
          count: stat.count,
          errors_4xx: stat.errors4xx,
          errors_5xx: stat.errors5xx,
          error_rate: stat.count > 0 ? Number((routeErrors / stat.count).toFixed(4)) : 0,
          p50_ms: percentile(routeSorted, 50),
          p95_ms: percentile(routeSorted, 95),
          p99_ms: percentile(routeSorted, 99),
        };
      })
      .sort((a, b) => b.count - a.count);

    const summary: RedMetricsSummary = {
      uptime_seconds: uptimeSeconds,
      total_requests: this.totalRequests,
      rps,
      error_count: errorCount,
      errors_4xx: this.errors4xx,
      errors_5xx: this.errors5xx,
      error_rate: errorRate,
      p50_ms: percentile(sorted, 50),
      p95_ms: percentile(sorted, 95),
      p99_ms: percentile(sorted, 99),
      dlq_count: dlqCount,
      routes,
    };

    if (this.redis) {
      this.redis.set(OPS_METRICS_REDIS_KEY, JSON.stringify(summary), 'EX', 300).catch(() => {});
    }

    return summary;
  }

  /** Render Prometheus text exposition format (RED metrics + latency histogram). */
  toPrometheusText(dlqCount = 0): string {
    const summary = this.getSummary(dlqCount);
    const lines: string[] = [
      '# HELP http_requests_total Total HTTP requests processed',
      '# TYPE http_requests_total counter',
      `http_requests_total ${summary.total_requests}`,
      '# HELP http_request_errors_total Total HTTP error responses (4xx and 5xx)',
      '# TYPE http_request_errors_total counter',
      `http_request_errors_total{class="4xx"} ${summary.errors_4xx}`,
      `http_request_errors_total{class="5xx"} ${summary.errors_5xx}`,
      '# HELP http_request_rate_per_second Current request rate over trailing 60s',
      '# TYPE http_request_rate_per_second gauge',
      `http_request_rate_per_second ${summary.rps}`,
      '# HELP http_request_duration_ms HTTP request duration histogram in milliseconds',
      '# TYPE http_request_duration_ms histogram',
    ];

    for (let i = 0; i < LATENCY_BUCKETS_MS.length; i += 1) {
      lines.push(
        `http_request_duration_ms_bucket{le="${LATENCY_BUCKETS_MS[i]}"} ${this.bucketCounts[i]}`,
      );
    }
    lines.push(`http_request_duration_ms_bucket{le="+Inf"} ${summary.total_requests}`);
    lines.push(`http_request_duration_ms_sum ${this.latencySumMs.toFixed(2)}`);
    lines.push(`http_request_duration_ms_count ${summary.total_requests}`);

    lines.push('# HELP http_request_duration_quantile_ms Observed request latency quantiles');
    lines.push('# TYPE http_request_duration_quantile_ms gauge');
    lines.push(`http_request_duration_quantile_ms{quantile="0.5"} ${summary.p50_ms}`);
    lines.push(`http_request_duration_quantile_ms{quantile="0.95"} ${summary.p95_ms}`);
    lines.push(`http_request_duration_quantile_ms{quantile="0.99"} ${summary.p99_ms}`);

    lines.push('# HELP blinkut_dlq_messages_total Current messages in events:dlq stream');
    lines.push('# TYPE blinkut_dlq_messages_total gauge');
    lines.push(`blinkut_dlq_messages_total ${dlqCount}`);

    for (const routeStat of summary.routes) {
      const escapedRoute = routeStat.route.replace(/"/g, '\\"');
      lines.push(
        `http_route_requests_total{route="${escapedRoute}"} ${routeStat.count}`,
      );
      lines.push(
        `http_route_p95_ms{route="${escapedRoute}"} ${routeStat.p95_ms}`,
      );
    }

    return `${lines.join('\n')}\n`;
  }
}

declare module 'fastify' {
  interface FastifyRequest {
    _telemetryStartNs?: bigint;
    _telemetryErrorMsg?: string;
  }
}

/** Attach Fastify hooks to capture RED metrics and structured logs on every request. */
export function registerTelemetryHooks(
  app: FastifyInstance,
  collector: TelemetryCollector,
  serviceName = 'gateway',
): void {
  app.addHook('onRequest', (request: FastifyRequest, _reply: FastifyReply, done) => {
    request._telemetryStartNs = process.hrtime.bigint();
    done();
  });

  app.addHook('onError', (request: FastifyRequest, _reply: FastifyReply, error, done) => {
    request._telemetryErrorMsg = error.message;
    done();
  });

  app.addHook('onResponse', (request: FastifyRequest, reply: FastifyReply, done) => {
    const route = normalizeRoute(request);
    // Skip healthchecks, static UI, and telemetry self-polling so RED metrics reflect real API traffic
    if (
      route === '/' ||
      route === '/health' ||
      route === '/metrics' ||
      route === '/api/metrics/summary' ||
      route === '/api/ops/logs' ||
      route === '/api/ops/reset' ||
      route.startsWith('/assets/')
    ) {
      done();
      return;
    }

    const elapsedNs = request._telemetryStartNs
      ? process.hrtime.bigint() - request._telemetryStartNs
      : 0n;
    const latencyMs = Number((Number(elapsedNs) / 1_000_000).toFixed(2));
    const statusCode = reply.statusCode;
    const level: StructuredTelemetryLog['level'] =
      statusCode >= 500 ? 'error' : statusCode >= 400 ? 'warn' : 'info';

    collector.record({
      timestamp: new Date().toISOString(),
      level,
      service: serviceName,
      method: request.method,
      route,
      statusCode,
      latencyMs,
      correlationId: request.correlationId ?? 'unknown',
      message: `${request.method} ${route} -> ${statusCode} (${latencyMs}ms)`,
      errorMessage:
        request._telemetryErrorMsg ??
        (statusCode >= 400 ? `HTTP ${statusCode} on ${route}` : undefined),
    });

    done();
  });
}
