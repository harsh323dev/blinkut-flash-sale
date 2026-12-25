import { randomUUID } from 'node:crypto';
import type { FastifyInstance } from 'fastify';
import type Redis from 'ioredis';
import type { Pool } from 'pg';
import { z } from 'zod';
import { DLQ_STREAM, loadConfig } from '@blinkut/shared';
import { diagnoseOpsQuestion } from './ops-copilot';
import type { TelemetryCollector } from './telemetry';

const opsAskSchema = z.object({
  question: z.string().min(1),
});

const spikeSimulateSchema = z
  .object({
    route: z.string().optional(),
    count: z.number().int().min(1).max(50).optional(),
    status_code: z.number().int().min(400).max(599).optional(),
    error_message: z.string().optional(),
  })
  .optional();

export interface OpsRoutesOptions {
  telemetry: TelemetryCollector;
  pool: Pool;
  redis: Redis;
  enableEvalHooks?: boolean;
  geminiApiKey?: string;
  groqApiKey?: string;
}

/** Register Prometheus /metrics, RED /api/metrics/summary, /api/ops/logs, and AI Ops /api/ops/ask. */
export function registerOpsRoutes(
  app: FastifyInstance,
  options: OpsRoutesOptions,
): void {
  const config = loadConfig();
  const { telemetry, pool, redis } = options;
  const enableEvalHooks = options.enableEvalHooks ?? config.enableEvalHooks;

  async function getDlqCount(): Promise<number> {
    try {
      return await redis.xlen(DLQ_STREAM);
    } catch {
      return 0;
    }
  }

  /** GET /metrics — Prometheus text exposition format */
  app.get('/metrics', async (_request, reply) => {
    const dlqCount = await getDlqCount();
    const text = telemetry.toPrometheusText(dlqCount);
    return reply
      .code(200)
      .header('Content-Type', 'text/plain; version=0.0.4; charset=utf-8')
      .send(text);
  });

  /** GET /api/metrics/summary — JSON RED metrics summary + recent logs */
  app.get('/api/metrics/summary', async (_request, reply) => {
    const dlqCount = await getDlqCount();
    const summary = telemetry.getSummary(dlqCount);
    const recentLogs = await telemetry.queryLogs({ limit: 30 });
    return reply.code(200).send({
      ...summary,
      recent_logs: recentLogs,
    });
  });

  /** GET /api/ops/logs — Query recent structured logs */
  app.get<{
    Querystring: { route?: string; status_min?: string; search?: string; limit?: string };
  }>('/api/ops/logs', async (request, reply) => {
    const logs = await telemetry.queryLogs({
      route: request.query.route,
      statusMin: request.query.status_min ? Number(request.query.status_min) : undefined,
      search: request.query.search,
      limit: request.query.limit ? Number(request.query.limit) : 50,
    });
    return reply.code(200).send({ count: logs.length, logs });
  });

  /** POST /api/ops/ask — AI Ops Copilot root-cause diagnosis */
  app.post('/api/ops/ask', async (request, reply) => {
    const parsed = opsAskSchema.safeParse(request.body);
    if (!parsed.success) {
      return reply.code(400).send({
        error: 'BadRequest',
        message: 'Field "question" is required',
      });
    }

    const diagnosis = await diagnoseOpsQuestion(parsed.data.question, {
      telemetry,
      pool,
      redis,
      geminiApiKey: options.geminiApiKey ?? config.geminiApiKey,
      groqApiKey: options.groqApiKey ?? config.groqApiKey,
    });

    return reply.code(200).send(diagnosis);
  });

  /** POST /api/ops/reset — Reset RED metrics counters & log ring buffer for clean demos */
  app.post('/api/ops/reset', async (_request, reply) => {
    if (!enableEvalHooks) {
      return reply
        .code(403)
        .send({ error: 'Forbidden', message: 'Evaluation hooks are disabled' });
    }
    await telemetry.reset();
    return reply.code(200).send({ reset: true });
  });

  /** POST /api/eval/simulate-error-spike — Synthetic spike generator for live AI Ops testing */
  app.post('/api/eval/simulate-error-spike', async (request, reply) => {
    if (!enableEvalHooks) {
      return reply
        .code(403)
        .send({ error: 'Forbidden', message: 'Evaluation hooks are disabled' });
    }

    const parsed = spikeSimulateSchema.safeParse(request.body);
    const body = parsed.success ? parsed.data ?? {} : {};
    const count = body.count ?? 8;
    const route = body.route ?? '/api/checkout';
    const statusCode = body.status_code ?? 502;
    const errorMessage =
      body.error_message ?? 'Upstream payment provider timeout during flash-sale spike';

    const correlationIds: string[] = [];
    for (let i = 0; i < count; i += 1) {
      const correlationId = `spike-${randomUUID().slice(0, 8)}`;
      correlationIds.push(correlationId);
      telemetry.record({
        timestamp: new Date().toISOString(),
        level: statusCode >= 500 ? 'error' : 'warn',
        service: 'checkout',
        method: 'POST',
        route,
        statusCode,
        latencyMs: 320 + i * 15,
        correlationId,
        message: `POST ${route} -> ${statusCode}`,
        errorMessage,
      });
    }

    return reply.code(200).send({
      simulated: true,
      count,
      route,
      status_code: statusCode,
      correlation_ids: correlationIds,
    });
  });
}
