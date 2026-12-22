import Fastify, { type FastifyInstance } from 'fastify';
import type Redis from 'ioredis';
import type { Pool } from 'pg';
import type { Logger } from 'pino';
import { z } from 'zod';
import {
  DEFAULT_STREAM_SHARDS,
  DLQ_STREAM,
  createLogger,
  getProductStreamName,
  loadConfig,
  registerCorrelationIdHook,
} from '@blinkut/shared';
import { WORKER_RETRIES_HASH, parseStreamFields } from './consumer';

const dlqReplaySchema = z
  .object({
    event_id: z.string().optional(),
    dlq_stream_id: z.string().optional(),
    strip_poison: z.boolean().optional(),
  })
  .optional();

const eventsReplaySchema = z
  .object({
    event_id: z.string().optional(),
    product_id: z.string().optional(),
    force: z.boolean().optional(),
  })
  .optional();

export interface WorkerAppOptions {
  pool: Pool;
  redis: Redis;
  logger?: Logger;
  streamShards?: number;
}

/** Register Worker DLQ inspection and event replay routes on Fastify. */
export function registerWorkerAdminRoutes(
  app: FastifyInstance,
  options: WorkerAppOptions,
): void {
  const config = loadConfig();
  const { pool, redis } = options;
  const logger = options.logger ?? createLogger('worker');
  const streamShards = options.streamShards ?? config.streamShards ?? DEFAULT_STREAM_SHARDS;

  /**
   * GET /api/admin/dlq
   * Returns current entries in Redis stream `events:dlq` plus Postgres DLQ audit records.
   */
  app.get('/api/admin/dlq', async (_request, reply) => {
    const rawEntries = (await redis.xrange(DLQ_STREAM, '-', '+')) as Array<
      [string, string[]]
    >;

    const streamMessages = rawEntries.map(([streamId, rawFields]) => {
      const fields = parseStreamFields(rawFields);
      let parsedPayload: unknown = fields.payload;
      try {
        parsedPayload = JSON.parse(fields.payload ?? '{}');
      } catch {
        // Keep raw payload if unparseable
      }
      return {
        dlq_stream_id: streamId,
        event_id: fields.event_id,
        event_type: fields.event_type,
        store_id: fields.store_id,
        product_id: fields.product_id,
        correlation_id: fields.correlation_id,
        source_stream: fields.source_stream,
        source_stream_id: fields.source_stream_id,
        attempts: Number(fields.attempts ?? 1),
        error_message: fields.error_message,
        payload: parsedPayload,
      };
    });

    const { rows: auditRecords } = await pool.query(
      `SELECT id, stream_id, event_id, event_type, product_id, payload, error_message, attempts, replayed_at, created_at
       FROM worker.dlq_records
       ORDER BY created_at DESC
       LIMIT 100`,
    );

    return reply.code(200).send({
      stream: DLQ_STREAM,
      count: streamMessages.length,
      messages: streamMessages,
      audit_records: auditRecords,
    });
  });

  /**
   * POST /api/admin/dlq/replay
   * Re-publishes dead-lettered events from `events:dlq` back onto their product-sharded
   * Redis Streams, clears retry counters, removes replayed entries from `events:dlq`,
   * and records `replayed_at` in `worker.dlq_records`.
   */
  app.post('/api/admin/dlq/replay', async (request, reply) => {
    const parsed = dlqReplaySchema.safeParse(request.body);
    if (!parsed.success) {
      return reply.code(400).send({ error: 'BadRequest', message: 'Invalid replay filter' });
    }

    const filter = parsed.data ?? {};
    const stripPoison = filter.strip_poison ?? true;

    const rawEntries = (await redis.xrange(DLQ_STREAM, '-', '+')) as Array<
      [string, string[]]
    >;

    const replayedEventIds: string[] = [];

    for (const [dlqStreamId, rawFields] of rawEntries) {
      const fields = parseStreamFields(rawFields);
      const eventId = fields.event_id ?? '';
      if (filter.event_id && eventId !== filter.event_id) {
        continue;
      }
      if (filter.dlq_stream_id && dlqStreamId !== filter.dlq_stream_id) {
        continue;
      }

      const productId = fields.product_id ?? 'default';
      const targetStream = getProductStreamName(productId, streamShards);

      let payloadObj: Record<string, unknown> = {};
      try {
        payloadObj = JSON.parse(fields.payload ?? '{}') as Record<string, unknown>;
      } catch {
        payloadObj = {};
      }
      if (stripPoison && 'simulate_poison' in payloadObj) {
        delete payloadObj.simulate_poison;
      }

      await redis.hdel(WORKER_RETRIES_HASH, eventId);

      await redis.xadd(
        targetStream,
        '*',
        'event_id',
        eventId,
        'event_type',
        fields.event_type ?? 'UnknownEvent',
        'store_id',
        fields.store_id ?? '',
        'product_id',
        productId,
        'correlation_id',
        fields.correlation_id || request.correlationId,
        'occurred_at',
        new Date().toISOString(),
        'payload',
        JSON.stringify(payloadObj),
      );

      await redis.xdel(DLQ_STREAM, dlqStreamId);
      await pool.query(
        `UPDATE worker.dlq_records
         SET replayed_at = NOW()
         WHERE event_id = $1 AND replayed_at IS NULL`,
        [eventId],
      );

      replayedEventIds.push(eventId);
    }

    logger.info({ replayedCount: replayedEventIds.length, replayedEventIds }, 'Replayed DLQ events');

    return reply.code(200).send({
      replayed_count: replayedEventIds.length,
      replayed_event_ids: replayedEventIds,
    });
  });

  /**
   * POST /api/admin/events/replay
   * Replays historical outbox events (from inventory + checkout schemas) back to Redis Streams.
   */
  app.post('/api/admin/events/replay', async (request, reply) => {
    const parsed = eventsReplaySchema.safeParse(request.body);
    if (!parsed.success) {
      return reply.code(400).send({ error: 'BadRequest', message: 'Invalid replay request' });
    }

    const filter = parsed.data ?? {};
    const conditions: string[] = [];
    const params: unknown[] = [];

    if (filter.event_id) {
      params.push(filter.event_id);
      conditions.push(`id = $${params.length}::uuid`);
    }
    if (filter.product_id) {
      params.push(filter.product_id);
      conditions.push(`product_id = $${params.length}`);
    }

    const whereClause = conditions.length > 0 ? `WHERE ${conditions.join(' AND ')}` : '';

    const query = `
      SELECT id, event_type, store_id, product_id, correlation_id, payload, created_at
      FROM (
        SELECT id, event_type, store_id, product_id, correlation_id, payload, created_at
        FROM inventory.outbox_events
        UNION ALL
        SELECT id, event_type, store_id, product_id, correlation_id, payload, created_at
        FROM checkout.outbox_events
      ) combined
      ${whereClause}
      ORDER BY created_at ASC
      LIMIT 200
    `;

    const { rows } = await pool.query<{
      id: string;
      event_type: string;
      store_id: string;
      product_id: string;
      correlation_id: string | null;
      payload: Record<string, unknown>;
      created_at: Date | string;
    }>(query, params);

    const replayedIds: string[] = [];

    for (const row of rows) {
      if (filter.force) {
        await pool.query(`DELETE FROM worker.processed_events WHERE event_id = $1`, [row.id]);
      }

      const streamName = getProductStreamName(row.product_id, streamShards);
      const occurredAt =
        row.created_at instanceof Date
          ? row.created_at.toISOString()
          : new Date(row.created_at).toISOString();

      await redis.xadd(
        streamName,
        '*',
        'event_id',
        row.id,
        'event_type',
        row.event_type,
        'store_id',
        row.store_id,
        'product_id',
        row.product_id,
        'correlation_id',
        row.correlation_id || request.correlationId,
        'occurred_at',
        occurredAt,
        'payload',
        JSON.stringify(row.payload),
      );
      replayedIds.push(row.id);
    }

    logger.info({ replayedCount: replayedIds.length }, 'Replayed outbox events to Redis Streams');

    return reply.code(200).send({
      replayed_count: replayedIds.length,
      replayed_event_ids: replayedIds,
    });
  });
}

/** Build a standalone Fastify server for the Worker Admin & Consumer service. */
export function buildWorkerApp(options: WorkerAppOptions): FastifyInstance {
  const logger = options.logger ?? createLogger('worker');
  const app = Fastify({ logger: false });

  registerCorrelationIdHook(app);

  app.get('/health', async () => ({ status: 'ok', service: 'worker' }));

  registerWorkerAdminRoutes(app, { ...options, logger });

  return app;
}
