import { randomUUID } from 'node:crypto';
import Fastify, { type FastifyInstance } from 'fastify';
import type Redis from 'ioredis';
import type { Pool } from 'pg';
import type { Logger } from 'pino';
import { z } from 'zod';
import {
  createLogger,
  getCatalogCacheKey,
  loadConfig,
  registerCorrelationIdHook,
  requireInternalServiceAuth,
  requireJwtAuth,
  signUserJwt,
  withTransaction,
} from '@blinkut/shared';

const evalSetupSchema = z.object({
  store_id: z.string().min(1),
  product_id: z.string().min(1),
  stock: z.number().int().min(0),
  users: z.union([z.number().int().min(1).max(1000), z.array(z.string().min(1)).min(1)]),
  product_name: z.string().min(1).optional(),
  price_paise: z.number().int().min(0).optional(),
  store_name: z.string().min(1).optional(),
  lat: z.number().min(-90).max(90).optional(),
  lng: z.number().min(-180).max(180).optional(),
});

const reserveSchema = z.object({
  store_id: z.string().min(1),
  product_id: z.string().min(1),
  qty: z.number().int().min(1),
  ttl_seconds: z.number().int().min(1).max(3600).optional(),
});

const confirmReleaseSchema = z.object({
  reservation_id: z.string().uuid(),
  reason: z.enum(['PAYMENT_FAILED', 'CANCELLED', 'EXPIRED']).optional(),
});

export interface InventoryAppOptions {
  pool: Pool;
  redis: Redis;
  logger?: Logger;
  enableEvalHooks?: boolean;
  reservationTtlSeconds?: number;
  jwtSecret?: string;
}

/** Register Inventory and Eval routes on a Fastify instance. */
export function registerInventoryRoutes(
  app: FastifyInstance,
  options: InventoryAppOptions,
): void {
  const config = loadConfig();
  const { pool, redis } = options;
  const logger = options.logger ?? createLogger('inventory');
  const enableEvalHooks = options.enableEvalHooks ?? config.enableEvalHooks;
  const defaultTtlSeconds = options.reservationTtlSeconds ?? config.reservationTtlSeconds;
  const jwtSecret = options.jwtSecret ?? config.jwtSecret;

  /**
   * POST /api/eval/setup (gated by ENABLE_EVAL_HOOKS=true)
   * Resets stock in inventory schema, refreshes catalog read model, and creates test users.
   */
  app.post('/api/eval/setup', async (request, reply) => {
    if (!enableEvalHooks) {
      return reply
        .code(403)
        .send({ error: 'Forbidden', message: 'Evaluation hooks are disabled' });
    }

    const parsed = evalSetupSchema.safeParse(request.body);
    if (!parsed.success) {
      return reply.code(400).send({
        error: 'BadRequest',
        message: 'Invalid eval setup payload',
        details: parsed.error.flatten(),
      });
    }

    const {
      store_id,
      product_id,
      stock,
      users,
      product_name,
      price_paise,
      store_name,
      lat,
      lng,
    } = parsed.data;
    const userIds =
      typeof users === 'number'
        ? Array.from({ length: users }, (_, idx) => `eval_user_${idx + 1}`)
        : users;

    const catalogProducts = await withTransaction(pool, async (client) => {
      await client.query(
        `INSERT INTO catalog.stores (id, name, lat, lng)
         VALUES ($1, $2, $3, $4)
         ON CONFLICT (id)
         DO UPDATE SET name = COALESCE($2, catalog.stores.name),
                       lat = COALESCE($5, catalog.stores.lat),
                       lng = COALESCE($6, catalog.stores.lng)`,
        [
          store_id,
          store_name ?? `Blinkut Dark Store ${store_id}`,
          lat ?? 12.9716,
          lng ?? 77.5946,
          lat ?? null,
          lng ?? null,
        ],
      );

      // Clear stale orders/reservations for this store+product so repeated eval runs start clean
      await client.query(
        `DELETE FROM checkout.orders WHERE store_id = $1 AND product_id = $2`,
        [store_id, product_id],
      );
      await client.query(
        `DELETE FROM inventory.reservations WHERE store_id = $1 AND product_id = $2`,
        [store_id, product_id],
      );

      await client.query(
        `INSERT INTO inventory.stock (store_id, product_id, available, reserved, sold, updated_at)
         VALUES ($1, $2, $3, 0, 0, NOW())
         ON CONFLICT (store_id, product_id)
         DO UPDATE SET available = EXCLUDED.available,
                       reserved = 0,
                       sold = 0,
                       updated_at = NOW()`,
        [store_id, product_id, stock],
      );

      await client.query(
        `INSERT INTO catalog.products (id, store_id, name, description, price_paise, available, reserved, updated_at)
         VALUES ($1, $2, $3, $4, $5, $6, 0, NOW())
         ON CONFLICT (id)
         DO UPDATE SET store_id = EXCLUDED.store_id,
                       name = EXCLUDED.name,
                       price_paise = EXCLUDED.price_paise,
                       available = EXCLUDED.available,
                       reserved = 0,
                       updated_at = NOW()`,
        [
          product_id,
          store_id,
          product_name ?? `Flash Sale Item ${product_id}`,
          'Limited festival flash sale drop',
          price_paise ?? 99900,
          stock,
        ],
      );

      for (const userId of userIds) {
        await client.query(
          `INSERT INTO inventory.users (id, email)
           VALUES ($1, $2)
           ON CONFLICT (id) DO NOTHING`,
          [userId, `${userId}@blinkut.test`],
        );
      }

      const { rows } = await client.query(
        `SELECT id, store_id, name, description, price_paise, available, reserved, updated_at
         FROM catalog.products
         WHERE store_id = $1
         ORDER BY id ASC`,
        [store_id],
      );

      return rows;
    });

    await redis.set(getCatalogCacheKey(store_id), JSON.stringify(catalogProducts), 'EX', 60);

    const userTokens = userIds.map((id) => ({
      id,
      token: signUserJwt(id, jwtSecret),
    }));

    logger.info(
      { store_id, product_id, stock, userCount: userTokens.length },
      'Eval setup completed',
    );

    return reply.code(200).send({
      store_id,
      product_id,
      stock,
      users: userTokens,
    });
  });

  /**
   * POST /api/cart/reserve (Bearer JWT auth)
   * Guarantees zero oversell via atomic conditional UPDATE inside a Postgres transaction.
   */
  app.post(
    '/api/cart/reserve',
    { preHandler: [requireJwtAuth] },
    async (request, reply) => {
      const parsed = reserveSchema.safeParse(request.body);
      if (!parsed.success) {
        return reply.code(400).send({
          error: 'BadRequest',
          message: 'Invalid reserve payload',
          details: parsed.error.flatten(),
        });
      }

      const { store_id, product_id, qty, ttl_seconds } = parsed.data;
      const userId = request.user!.userId;
      const effectiveTtl =
        enableEvalHooks && ttl_seconds !== undefined ? ttl_seconds : defaultTtlSeconds;

      const outcome = await withTransaction(pool, async (client) => {
        const { rows: updatedStockRows } = await client.query<{
          store_id: string;
          product_id: string;
          available: number;
          reserved: number;
          sold: number;
        }>(
          `UPDATE inventory.stock
           SET available = available - $3,
               reserved = reserved + $3,
               updated_at = NOW()
           WHERE store_id = $1
             AND product_id = $2
             AND available >= $3
           RETURNING store_id, product_id, available, reserved, sold`,
          [store_id, product_id, qty],
        );

        if (updatedStockRows.length === 0) {
          const { rows: existing } = await client.query<{ available: number }>(
            `SELECT available FROM inventory.stock WHERE store_id = $1 AND product_id = $2`,
            [store_id, product_id],
          );
          if (existing.length === 0) {
            return { kind: 'not_found' as const };
          }
          return { kind: 'sold_out' as const, available: existing[0].available };
        }

        const stockRow = updatedStockRows[0];
        const reservationId = randomUUID();

        const { rows: resRows } = await client.query<{
          id: string;
          expires_at: string;
        }>(
          `INSERT INTO inventory.reservations
             (id, store_id, product_id, user_id, qty, status, expires_at)
           VALUES ($1, $2, $3, $4, $5, 'ACTIVE', NOW() + make_interval(secs => $6))
           RETURNING id, expires_at`,
          [reservationId, store_id, product_id, userId, qty, effectiveTtl],
        );

        const reservation = resRows[0];

        await client.query(
          `INSERT INTO inventory.outbox_events
             (id, aggregate_type, aggregate_id, event_type, store_id, product_id, correlation_id, payload)
           VALUES ($1, 'reservation', $2, 'InventoryReserved', $3, $4, $5, $6)`,
          [
            randomUUID(),
            reservation.id,
            store_id,
            product_id,
            request.correlationId,
            JSON.stringify({
              reservation_id: reservation.id,
              user_id: userId,
              store_id,
              product_id,
              qty,
              available: stockRow.available,
              reserved: stockRow.reserved,
              expires_at: reservation.expires_at,
            }),
          ],
        );

        return {
          kind: 'reserved' as const,
          reservation_id: reservation.id,
          expires_at: reservation.expires_at,
          store_id,
          product_id,
          qty,
        };
      });

      if (outcome.kind === 'not_found') {
        return reply
          .code(404)
          .send({ error: 'NotFound', message: 'Product stock record not found' });
      }

      if (outcome.kind === 'sold_out') {
        return reply.code(409).send({
          error: 'Conflict',
          message: 'Insufficient stock available',
          available: outcome.available,
        });
      }

      return reply.code(200).send({
        reservation_id: outcome.reservation_id,
        expires_at: outcome.expires_at,
        store_id: outcome.store_id,
        product_id: outcome.product_id,
        qty: outcome.qty,
      });
    },
  );

  /**
   * Internal: POST /internal/inventory/confirm
   * Moves reserved stock to sold when payment is confirmed.
   */
  app.post(
    '/internal/inventory/confirm',
    { preHandler: [requireInternalServiceAuth] },
    async (request, reply) => {
      const parsed = confirmReleaseSchema.safeParse(request.body);
      if (!parsed.success) {
        return reply.code(400).send({ error: 'BadRequest', message: 'Invalid reservation_id' });
      }

      const { reservation_id } = parsed.data;

      const result = await withTransaction(pool, async (client) => {
        const { rows } = await client.query<{
          id: string;
          store_id: string;
          product_id: string;
          user_id: string;
          qty: number;
          status: string;
        }>(
          `SELECT id, store_id, product_id, user_id, qty, status
           FROM inventory.reservations
           WHERE id = $1
           FOR UPDATE`,
          [reservation_id],
        );

        if (rows.length === 0) {
          return { kind: 'not_found' as const };
        }

        const res = rows[0];
        if (res.status === 'CONFIRMED') {
          return { kind: 'already_confirmed' as const, res };
        }
        if (res.status !== 'ACTIVE') {
          return { kind: 'invalid_state' as const, status: res.status };
        }

        await client.query(
          `UPDATE inventory.reservations
           SET status = 'CONFIRMED', updated_at = NOW()
           WHERE id = $1`,
          [reservation_id],
        );

        const { rows: stockRows } = await client.query<{
          available: number;
          reserved: number;
          sold: number;
        }>(
          `UPDATE inventory.stock
           SET reserved = reserved - $3,
               sold = sold + $3,
               updated_at = NOW()
           WHERE store_id = $1
             AND product_id = $2
             AND reserved >= $3
           RETURNING available, reserved, sold`,
          [res.store_id, res.product_id, res.qty],
        );

        return {
          kind: 'confirmed' as const,
          res,
          stock: stockRows[0] ?? { available: 0, reserved: 0, sold: 0 },
        };
      });

      if (result.kind === 'not_found') {
        return reply.code(404).send({ error: 'NotFound', message: 'Reservation not found' });
      }
      if (result.kind === 'invalid_state') {
        return reply.code(409).send({
          error: 'Conflict',
          message: `Cannot confirm reservation in state ${result.status}`,
        });
      }
      if (result.kind === 'already_confirmed') {
        return reply.code(200).send({
          reservation_id,
          status: 'CONFIRMED',
          already_confirmed: true,
        });
      }

      return reply.code(200).send({
        reservation_id,
        status: 'CONFIRMED',
        store_id: result.res.store_id,
        product_id: result.res.product_id,
        qty: result.res.qty,
        stock: result.stock,
      });
    },
  );

  /**
   * Internal: POST /internal/inventory/release
   * Saga compensation endpoint returning reserved stock back to available.
   */
  app.post(
    '/internal/inventory/release',
    { preHandler: [requireInternalServiceAuth] },
    async (request, reply) => {
      const parsed = confirmReleaseSchema.safeParse(request.body);
      if (!parsed.success) {
        return reply.code(400).send({ error: 'BadRequest', message: 'Invalid reservation_id' });
      }

      const { reservation_id, reason } = parsed.data;
      const releaseReason = reason ?? 'PAYMENT_FAILED';
      const targetStatus = releaseReason === 'EXPIRED' ? 'EXPIRED' : 'RELEASED';

      const result = await withTransaction(pool, async (client) => {
        const { rows } = await client.query<{
          id: string;
          store_id: string;
          product_id: string;
          user_id: string;
          qty: number;
          status: string;
        }>(
          `SELECT id, store_id, product_id, user_id, qty, status
           FROM inventory.reservations
           WHERE id = $1
           FOR UPDATE`,
          [reservation_id],
        );

        if (rows.length === 0) {
          return { kind: 'not_found' as const };
        }

        const res = rows[0];
        if (res.status === 'RELEASED' || res.status === 'EXPIRED') {
          return { kind: 'already_released' as const, status: res.status };
        }
        if (res.status === 'CONFIRMED') {
          return { kind: 'invalid_state' as const, status: res.status };
        }

        await client.query(
          `UPDATE inventory.reservations
           SET status = $2, updated_at = NOW()
           WHERE id = $1`,
          [reservation_id, targetStatus],
        );

        const { rows: stockRows } = await client.query<{
          available: number;
          reserved: number;
          sold: number;
        }>(
          `UPDATE inventory.stock
           SET available = available + $3,
               reserved = reserved - $3,
               updated_at = NOW()
           WHERE store_id = $1
             AND product_id = $2
             AND reserved >= $3
           RETURNING available, reserved, sold`,
          [res.store_id, res.product_id, res.qty],
        );

        const stock = stockRows[0] ?? { available: 0, reserved: 0, sold: 0 };

        await client.query(
          `INSERT INTO inventory.outbox_events
             (id, aggregate_type, aggregate_id, event_type, store_id, product_id, correlation_id, payload)
           VALUES ($1, 'reservation', $2, 'InventoryReleased', $3, $4, $5, $6)`,
          [
            randomUUID(),
            res.id,
            res.store_id,
            res.product_id,
            request.correlationId,
            JSON.stringify({
              reservation_id: res.id,
              user_id: res.user_id,
              store_id: res.store_id,
              product_id: res.product_id,
              qty: res.qty,
              reason: releaseReason,
              available: stock.available,
              reserved: stock.reserved,
            }),
          ],
        );

        return { kind: 'released' as const, res, stock, status: targetStatus };
      });

      if (result.kind === 'not_found') {
        return reply.code(404).send({ error: 'NotFound', message: 'Reservation not found' });
      }
      if (result.kind === 'invalid_state') {
        return reply.code(409).send({
          error: 'Conflict',
          message: `Cannot release reservation in state ${result.status}`,
        });
      }
      if (result.kind === 'already_released') {
        return reply.code(200).send({
          reservation_id,
          status: result.status,
          already_released: true,
        });
      }

      return reply.code(200).send({
        reservation_id,
        status: result.status,
        store_id: result.res.store_id,
        product_id: result.res.product_id,
        qty: result.res.qty,
        stock: result.stock,
      });
    },
  );

  /**
   * Internal: GET /internal/inventory/reservations/:id
   */
  app.get<{ Params: { id: string } }>(
    '/internal/inventory/reservations/:id',
    { preHandler: [requireInternalServiceAuth] },
    async (request, reply) => {
      const { id } = request.params;
      const { rows } = await pool.query(
        `SELECT id, store_id, product_id, user_id, qty, status, expires_at, created_at, updated_at
         FROM inventory.reservations
         WHERE id = $1`,
        [id],
      );

      if (rows.length === 0) {
        return reply.code(404).send({ error: 'NotFound', message: 'Reservation not found' });
      }

      return reply.code(200).send(rows[0]);
    },
  );
}

/** Build a standalone Fastify server for the Inventory service. */
export function buildInventoryApp(options: InventoryAppOptions): FastifyInstance {
  const logger = options.logger ?? createLogger('inventory');
  const app = Fastify({ logger: false });

  registerCorrelationIdHook(app);

  app.get('/health', async () => ({ status: 'ok', service: 'inventory' }));

  registerInventoryRoutes(app, { ...options, logger });

  return app;
}
