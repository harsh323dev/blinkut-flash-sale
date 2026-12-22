import Fastify, { type FastifyInstance } from 'fastify';
import type Redis from 'ioredis';
import type { Pool } from 'pg';
import type { Logger } from 'pino';
import {
  createLogger,
  getCatalogCacheKey,
  registerCorrelationIdHook,
} from '@blinkut/shared';

export interface CatalogProductRow {
  id: string;
  store_id: string;
  name: string;
  description: string;
  price_paise: number;
  available: number;
  reserved: number;
  updated_at: string;
}

export interface CatalogAppOptions {
  pool: Pool;
  redis: Redis;
  logger?: Logger;
  cacheTtlSeconds?: number;
}

/** Register CQRS Catalog read routes on an existing Fastify instance. */
export function registerCatalogRoutes(
  app: FastifyInstance,
  options: CatalogAppOptions,
): void {
  const { pool, redis } = options;
  const logger = options.logger ?? createLogger('catalog');
  const cacheTtlSeconds = options.cacheTtlSeconds ?? 60;

  app.get<{ Params: { storeId: string } }>(
    '/api/stores/:storeId/products',
    async (request, reply) => {
      const { storeId } = request.params;
      const cacheKey = getCatalogCacheKey(storeId);

      // 1. Attempt CQRS read from Redis cache first (independent of inventory service)
      try {
        const cached = await redis.get(cacheKey);
        if (cached) {
          const products = JSON.parse(cached) as CatalogProductRow[];
          return reply.code(200).send({
            store_id: storeId,
            source: 'cache',
            products,
          });
        }
      } catch (err) {
        logger.warn({ err, storeId }, 'Redis cache read failed, falling back to catalog schema');
      }

      // 2. Fallback to isolated catalog.products schema in PostgreSQL
      const { rows } = await pool.query<CatalogProductRow>(
        `SELECT id, store_id, name, description, price_paise, available, reserved, updated_at
         FROM catalog.products
         WHERE store_id = $1
         ORDER BY id ASC`,
        [storeId],
      );

      // 3. Populate cache best-effort
      try {
        await redis.set(cacheKey, JSON.stringify(rows), 'EX', cacheTtlSeconds);
      } catch (err) {
        logger.warn({ err, storeId }, 'Redis cache write failed');
      }

      return reply.code(200).send({
        store_id: storeId,
        source: 'db',
        products: rows,
      });
    },
  );
}

/** Build a standalone Fastify server for the Catalog CQRS service. */
export function buildCatalogApp(options: CatalogAppOptions): FastifyInstance {
  const logger = options.logger ?? createLogger('catalog');
  const app = Fastify({ logger: false });

  registerCorrelationIdHook(app);

  app.get('/health', async () => ({ status: 'ok', service: 'catalog' }));

  registerCatalogRoutes(app, { ...options, logger });

  return app;
}
