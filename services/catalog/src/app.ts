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
  isInventoryDegraded?: () => boolean;
}

/** Compute great-circle Haversine distance in kilometers between two coordinates. */
export function haversineDistanceKm(
  lat1: number,
  lng1: number,
  lat2: number,
  lng2: number,
): number {
  const toRad = (deg: number) => (deg * Math.PI) / 180;
  const earthRadiusKm = 6371;
  const dLat = toRad(lat2 - lat1);
  const dLng = toRad(lng2 - lng1);
  const a =
    Math.sin(dLat / 2) ** 2 +
    Math.cos(toRad(lat1)) * Math.cos(toRad(lat2)) * Math.sin(dLng / 2) ** 2;
  const c = 2 * Math.atan2(Math.sqrt(a), Math.sqrt(1 - a));
  return Number((earthRadiusKm * c).toFixed(3));
}

/** Register CQRS Catalog read routes & nearest-store fulfillment on an existing Fastify instance. */
export function registerCatalogRoutes(
  app: FastifyInstance,
  options: CatalogAppOptions,
): void {
  const { pool, redis } = options;
  const logger = options.logger ?? createLogger('catalog');
  const cacheTtlSeconds = options.cacheTtlSeconds ?? 60;

  /**
   * GET /api/stores/:storeId/products
   * CQRS read model served from Redis cache (falls back to catalog schema).
   * Remains operational even when inventory service is degraded or unreachable.
   */
  app.get<{ Params: { storeId: string } }>(
    '/api/stores/:storeId/products',
    async (request, reply) => {
      const { storeId } = request.params;
      const cacheKey = getCatalogCacheKey(storeId);
      const degraded = options.isInventoryDegraded ? options.isInventoryDegraded() : false;

      // 1. Attempt CQRS read from Redis cache first (independent of inventory service)
      try {
        const cached = await redis.get(cacheKey);
        if (cached) {
          const products = JSON.parse(cached) as CatalogProductRow[];
          return reply.code(200).send({
            store_id: storeId,
            source: 'cache',
            degraded_inventory: degraded,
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
        degraded_inventory: degraded,
        products: rows,
      });
    },
  );

  /**
   * BONUS: GET /api/stores/nearest-available?lat=&lng=&product_id=&qty=1
   * Finds the closest dark store with available stock >= qty using Haversine distance.
   */
  app.get<{
    Querystring: { lat?: string; lng?: string; product_id?: string; qty?: string };
  }>('/api/stores/nearest-available', async (request, reply) => {
    const lat = Number(request.query.lat);
    const lng = Number(request.query.lng);
    const productId = (request.query.product_id ?? '').trim();
    const qty = request.query.qty ? Number(request.query.qty) : 1;

    if (
      !Number.isFinite(lat) ||
      lat < -90 ||
      lat > 90 ||
      !Number.isFinite(lng) ||
      lng < -180 ||
      lng > 180 ||
      !productId ||
      !Number.isInteger(qty) ||
      qty < 1
    ) {
      return reply.code(400).send({
        error: 'BadRequest',
        message: 'Valid lat, lng, product_id, and positive integer qty are required',
      });
    }

    const { rows } = await pool.query<{
      store_id: string;
      name: string;
      lat: number;
      lng: number;
      available: number;
      reserved: number;
    }>(
      `SELECT s.id AS store_id, s.name, s.lat, s.lng, st.available, st.reserved
       FROM catalog.stores s
       INNER JOIN inventory.stock st ON st.store_id = s.id
       WHERE st.product_id = $1 AND st.available >= $2`,
      [productId, qty],
    );

    if (rows.length === 0) {
      return reply.code(404).send({
        error: 'NotFound',
        message: 'No nearby store has sufficient available stock',
        product_id: productId,
        qty,
      });
    }

    const ranked = rows
      .map((row) => ({
        store_id: row.store_id,
        name: row.name,
        lat: row.lat,
        lng: row.lng,
        available: row.available,
        reserved: row.reserved,
        distance_km: haversineDistanceKm(lat, lng, row.lat, row.lng),
      }))
      .sort((a, b) => a.distance_km - b.distance_km);

    return reply.code(200).send({
      product_id: productId,
      qty,
      requested_location: { lat, lng },
      nearest_store: ranked[0],
      alternatives: ranked.slice(1),
    });
  });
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
