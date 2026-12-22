import type Redis from 'ioredis';
import type { Pool } from 'pg';
import type { Logger } from 'pino';
import { withTransaction } from './db';
import { DEFAULT_STREAM_SHARDS, getProductStreamName } from './redis';

export type OutboxSchema = 'inventory' | 'checkout';

export interface OutboxRow {
  id: string;
  aggregate_type: string;
  aggregate_id: string;
  event_type: string;
  store_id: string;
  product_id: string;
  correlation_id: string | null;
  payload: Record<string, unknown>;
  created_at: Date | string;
}

/**
 * Poll unpublished rows from <schema>.outbox_events inside a transaction,
 * publish them to product-sharded Redis Streams, and mark published_at = NOW().
 */
export async function relayOutboxBatch(
  pool: Pool,
  redis: Redis,
  schema: OutboxSchema,
  logger: Logger,
  streamShards = DEFAULT_STREAM_SHARDS,
  batchSize = 50,
): Promise<number> {
  return withTransaction(pool, async (client) => {
    const { rows } = await client.query<OutboxRow>(
      `SELECT id, aggregate_type, aggregate_id, event_type, store_id, product_id, correlation_id, payload, created_at
       FROM ${schema}.outbox_events
       WHERE published_at IS NULL
       ORDER BY created_at ASC
       LIMIT $1
       FOR UPDATE SKIP LOCKED`,
      [batchSize],
    );

    if (rows.length === 0) {
      return 0;
    }

    const publishedIds: string[] = [];

    for (const row of rows) {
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
        row.correlation_id ?? '',
        'occurred_at',
        occurredAt,
        'payload',
        JSON.stringify(row.payload),
      );

      publishedIds.push(row.id);
    }

    await client.query(
      `UPDATE ${schema}.outbox_events
       SET published_at = NOW()
       WHERE id = ANY($1::uuid[])`,
      [publishedIds],
    );

    logger.debug(
      { schema, publishedCount: publishedIds.length },
      'Relayed outbox events to Redis Streams',
    );

    return publishedIds.length;
  });
}

/** Start a background outbox relay poller for the given schemas. */
export function startOutboxRelay(
  pool: Pool,
  redis: Redis,
  schemas: OutboxSchema[],
  logger: Logger,
  intervalMs = 200,
  streamShards = DEFAULT_STREAM_SHARDS,
): { stop: () => void } {
  let running = false;

  const timer = setInterval(async () => {
    if (running) {
      return;
    }
    running = true;
    try {
      for (const schema of schemas) {
        let count = 0;
        do {
          count = await relayOutboxBatch(pool, redis, schema, logger, streamShards);
        } while (count > 0);
      }
    } catch (err) {
      logger.error({ err, schemas }, 'Outbox relay cycle failed');
    } finally {
      running = false;
    }
  }, intervalMs);

  timer.unref();

  return {
    stop: () => clearInterval(timer),
  };
}
