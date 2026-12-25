import { randomUUID } from 'node:crypto';
import type Redis from 'ioredis';
import type { Pool } from 'pg';
import type { Logger } from 'pino';
import {
  CATALOG_CONSUMER_GROUP,
  DEFAULT_STREAM_SHARDS,
  DLQ_STREAM,
  getAllDomainStreamNames,
  getCatalogCacheKey,
  runWithCorrelationId,
  withTransaction,
} from '@blinkut/shared';

export const WORKER_RETRIES_HASH = 'worker:retries';

export interface StreamEventMessage {
  event_id: string;
  event_type: string;
  store_id: string;
  product_id: string;
  correlation_id: string;
  occurred_at: string;
  payload: Record<string, unknown>;
}

/** Convert Redis Stream flat [key, val, ...] field array into a plain object. */
export function parseStreamFields(rawFields: string[]): Record<string, string> {
  const record: Record<string, string> = {};
  for (let i = 0; i < rawFields.length; i += 2) {
    record[rawFields[i]] = rawFields[i + 1];
  }
  return record;
}

/** Ensure consumer group exists on every product-sharded domain stream. */
export async function ensureConsumerGroups(
  redis: Redis,
  streamShards = DEFAULT_STREAM_SHARDS,
  groupName = CATALOG_CONSUMER_GROUP,
): Promise<void> {
  const streams = getAllDomainStreamNames(streamShards);
  for (const stream of streams) {
    try {
      await redis.xgroup('CREATE', stream, groupName, '0', 'MKSTREAM');
    } catch (err) {
      const msg = err instanceof Error ? err.message : String(err);
      if (!msg.includes('BUSYGROUP')) {
        throw err;
      }
    }
  }
}

/**
 * Process a single domain event idempotently:
 * 1. Dedupe by event_id in worker.processed_events
 * 2. Update catalog.products read model + Redis catalog cache
 * 3. Log order notifications
 * 4. Route poisoned events to events:dlq after maxRetries
 */
export async function processStreamEntry(
  pool: Pool,
  redis: Redis,
  logger: Logger,
  streamName: string,
  streamId: string,
  rawFields: string[],
  options: { maxRetries?: number; groupName?: string } = {},
): Promise<'processed' | 'duplicate' | 'retried' | 'dlq'> {
  const maxRetries = options.maxRetries ?? 3;
  const groupName = options.groupName ?? CATALOG_CONSUMER_GROUP;
  const fields = parseStreamFields(rawFields);

  const eventId = fields.event_id ?? streamId;
  const eventType = fields.event_type ?? 'UnknownEvent';
  const storeId = fields.store_id ?? '';
  const productId = fields.product_id ?? '';
  const correlationId = fields.correlation_id || eventId;

  return runWithCorrelationId(correlationId, async () => {
    try {
      const payload = JSON.parse(fields.payload ?? '{}') as Record<string, unknown>;

      if (payload.simulate_poison === true) {
        throw new Error('Simulated poison event failure');
      }

      const txResult = await withTransaction(pool, async (client) => {
        const { rowCount } = await client.query(
          `INSERT INTO worker.processed_events (event_id, event_type, stream_id, product_id)
           VALUES ($1, $2, $3, $4)
           ON CONFLICT (event_id) DO NOTHING`,
          [eventId, eventType, streamId, productId],
        );

        if ((rowCount ?? 0) === 0) {
          return { duplicate: true as const, storeProducts: null };
        }

        if (
          (eventType === 'InventoryReserved' ||
            eventType === 'InventoryReleased' ||
            eventType === 'OrderConfirmed') &&
          typeof payload.available === 'number' &&
          typeof payload.reserved === 'number'
        ) {
          await client.query(
            `UPDATE catalog.products
             SET available = $3,
                 reserved = $4,
                 updated_at = NOW()
             WHERE id = $1 AND store_id = $2`,
            [productId, storeId, payload.available, payload.reserved],
          );
        }

        const { rows: storeProducts } = await client.query(
          `SELECT id, store_id, name, description, price_paise, available, reserved, updated_at
           FROM catalog.products
           WHERE store_id = $1
           ORDER BY id ASC`,
          [storeId],
        );

        return { duplicate: false as const, storeProducts };
      });

      if (txResult.duplicate) {
        await redis.xack(streamName, groupName, streamId);
        await redis.hdel(WORKER_RETRIES_HASH, eventId);
        return 'duplicate';
      }

      if (storeId && txResult.storeProducts) {
        await redis.set(
          getCatalogCacheKey(storeId),
          JSON.stringify(txResult.storeProducts),
          'EX',
          60,
        );
      }

      if (eventType === 'OrderConfirmed') {
        logger.info(
          {
            eventId,
            orderId: payload.order_id,
            userId: payload.user_id,
            storeId,
            productId,
          },
          'Notification dispatched: Order confirmed',
        );
      } else if (eventType === 'OrderFailed') {
        logger.info(
          {
            eventId,
            orderId: payload.order_id,
            userId: payload.user_id,
            reason: payload.reason,
          },
          'Notification dispatched: Order failed and stock compensated',
        );
      }

      await redis.xack(streamName, groupName, streamId);
      await redis.hdel(WORKER_RETRIES_HASH, eventId);
      return 'processed';
    } catch (err) {
      const errorMessage = err instanceof Error ? err.message : String(err);
      const attempts = await redis.hincrby(WORKER_RETRIES_HASH, eventId, 1);

      logger.warn(
        { err: errorMessage, eventId, eventType, streamName, streamId, attempts, maxRetries },
        'Worker event processing failed',
      );

      if (attempts >= maxRetries) {
        let safePayload: Record<string, unknown>;
        try {
          safePayload = JSON.parse(fields.payload ?? '{}') as Record<string, unknown>;
        } catch {
          safePayload = { raw: fields.payload ?? '' };
        }

        await redis.xadd(
          DLQ_STREAM,
          '*',
          'event_id',
          eventId,
          'event_type',
          eventType,
          'store_id',
          storeId,
          'product_id',
          productId,
          'correlation_id',
          correlationId,
          'source_stream',
          streamName,
          'source_stream_id',
          streamId,
          'attempts',
          String(attempts),
          'error_message',
          errorMessage,
          'payload',
          JSON.stringify(safePayload),
        );

        await pool.query(
          `INSERT INTO worker.dlq_records
             (id, stream_id, event_id, event_type, product_id, payload, error_message, attempts)
           VALUES ($1, $2, $3, $4, $5, $6, $7, $8)`,
          [
            randomUUID(),
            streamId,
            eventId,
            eventType,
            productId,
            JSON.stringify(safePayload),
            errorMessage,
            attempts,
          ],
        );

        await redis.xack(streamName, groupName, streamId);
        await redis.hdel(WORKER_RETRIES_HASH, eventId);

        logger.error(
          { eventId, eventType, streamName, streamId, attempts },
          'Routed poisoned event to events:dlq',
        );
        return 'dlq';
      }

      return 'retried';
    }
  });
}

export interface ConsumeCycleStats {
  processed: number;
  duplicates: number;
  retried: number;
  dlq: number;
}

/**
 * Drain pending ('0') and new ('>') entries across all sharded domain streams
 * using XREADGROUP. Processes each shard's messages sequentially to guarantee
 * strict per-product ordering.
 */
export async function consumeStreamsCycle(
  pool: Pool,
  redis: Redis,
  logger: Logger,
  options: {
    consumerName?: string;
    groupName?: string;
    streamShards?: number;
    maxRetries?: number;
    count?: number;
    blockMs?: number;
    checkPending?: boolean;
  } = {},
): Promise<ConsumeCycleStats> {
  const consumerName = options.consumerName ?? 'worker-1';
  const groupName = options.groupName ?? CATALOG_CONSUMER_GROUP;
  const streamShards = options.streamShards ?? DEFAULT_STREAM_SHARDS;
  const maxRetries = options.maxRetries ?? 3;
  const count = options.count ?? 50;
  const checkPending = options.checkPending ?? true;
  const streams = getAllDomainStreamNames(streamShards);

  const stats: ConsumeCycleStats = {
    processed: 0,
    duplicates: 0,
    retried: 0,
    dlq: 0,
  };

  const applyBatch = async (
    response: Array<[string, Array<[string, string[]]>]> | null,
  ) => {
    if (!response) {
      return;
    }
    for (const [streamName, entries] of response) {
      for (const [streamId, rawFields] of entries) {
        const outcome = await processStreamEntry(
          pool,
          redis,
          logger,
          streamName,
          streamId,
          rawFields,
          { maxRetries, groupName },
        );
        if (outcome === 'processed') stats.processed += 1;
        else if (outcome === 'duplicate') stats.duplicates += 1;
        else if (outcome === 'retried') stats.retried += 1;
        else if (outcome === 'dlq') stats.dlq += 1;
      }
    }
  };

  // 1. Drain pending retries when requested ('0')
  if (checkPending) {
    const pending = (await redis.xreadgroup(
      'GROUP',
      groupName,
      consumerName,
      'COUNT',
      count,
      'STREAMS',
      ...streams,
      ...streams.map(() => '0'),
    )) as Array<[string, Array<[string, string[]]>]> | null;

    await applyBatch(pending);
  }

  // 2. Read newly arrived events ('>'), blocking quietly only when idle (no pending retries)
  const effectiveBlockMs = stats.retried > 0 ? 0 : (options.blockMs ?? 0);
  const newEntries =
    effectiveBlockMs > 0
      ? ((await redis.xreadgroup(
          'GROUP',
          groupName,
          consumerName,
          'COUNT',
          count,
          'BLOCK',
          effectiveBlockMs,
          'STREAMS',
          ...streams,
          ...streams.map(() => '>'),
        )) as Array<[string, Array<[string, string[]]>]> | null)
      : ((await redis.xreadgroup(
          'GROUP',
          groupName,
          consumerName,
          'COUNT',
          count,
          'STREAMS',
          ...streams,
          ...streams.map(() => '>'),
        )) as Array<[string, Array<[string, string[]]>]> | null);

  await applyBatch(newEntries);

  return stats;
}

/** Start continuous Redis Streams consumer loop using a dedicated blocking connection. */
export function startWorkerLoop(
  pool: Pool,
  redis: Redis,
  logger: Logger,
  options: {
    consumerName?: string;
    streamShards?: number;
    maxRetries?: number;
    pollIntervalMs?: number;
    blockMs?: number;
  } = {},
): { stop: () => Promise<void> } {
  let stopped = false;
  let runningPromise: Promise<void> | null = null;
  const pollIntervalMs = options.pollIntervalMs ?? 150;
  const blockMs = options.blockMs ?? 5000;
  const loopRedis = redis.duplicate();

  const loop = async () => {
    await ensureConsumerGroups(loopRedis, options.streamShards ?? DEFAULT_STREAM_SHARDS);
    let checkPendingNext = true;

    while (!stopped) {
      try {
        const res = await consumeStreamsCycle(pool, loopRedis, logger, {
          consumerName: options.consumerName,
          streamShards: options.streamShards,
          maxRetries: options.maxRetries,
          blockMs,
          checkPending: checkPendingNext,
        });
        checkPendingNext = res.retried > 0;
        if (res.retried > 0) {
          await new Promise((resolve) => setTimeout(resolve, pollIntervalMs));
        }
      } catch (err) {
        if (!stopped) {
          logger.error({ err }, 'Worker stream consumer cycle error');
          checkPendingNext = true;
          await new Promise((resolve) => setTimeout(resolve, 500));
        }
      }
    }
  };

  runningPromise = loop();

  return {
    stop: async () => {
      stopped = true;
      loopRedis.disconnect();
      if (runningPromise) {
        await runningPromise.catch(() => {});
      }
    },
  };
}
