import Redis from 'ioredis';

export const DLQ_STREAM = 'events:dlq';
export const CATALOG_CONSUMER_GROUP = 'catalog-workers';
export const DEFAULT_STREAM_SHARDS = 8;

/** Create a configured ioredis client instance (supports local redis:// and Upstash rediss://). */
export function createRedisClient(redisUrl: string): Redis {
  const isTls = redisUrl.startsWith('rediss://');
  return new Redis(redisUrl, {
    maxRetriesPerRequest: null,
    enableReadyCheck: true,
    lazyConnect: false,
    ...(isTls ? { tls: { rejectUnauthorized: false } } : {}),
  });
}

/** Canonical Redis cache key for a store's CQRS product catalog read model. */
export function getCatalogCacheKey(storeId: string): string {
  return `catalog:store:${storeId}:products`;
}

/** Compute deterministic shard index (FNV-1a 32-bit) for per-product stream ordering. */
export function getProductShard(productId: string, shardCount = DEFAULT_STREAM_SHARDS): number {
  let hash = 2166136261;
  for (let i = 0; i < productId.length; i += 1) {
    hash ^= productId.charCodeAt(i);
    hash = Math.imul(hash, 16777619);
  }
  return (hash >>> 0) % shardCount;
}

/** Return the sharded Redis Stream name for a given product_id. */
export function getProductStreamName(
  productId: string,
  shardCount = DEFAULT_STREAM_SHARDS,
): string {
  return `events:domain:${getProductShard(productId, shardCount)}`;
}

/** Return all sharded Redis Stream names for consumer group initialization. */
export function getAllDomainStreamNames(shardCount = DEFAULT_STREAM_SHARDS): string[] {
  return Array.from({ length: shardCount }, (_, idx) => `events:domain:${idx}`);
}
