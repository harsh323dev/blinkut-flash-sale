import { randomUUID } from 'node:crypto';
import Fastify, { type FastifyInstance } from 'fastify';
import type { Pool } from 'pg';
import type { Logger } from 'pino';
import { z } from 'zod';
import {
  createLogger,
  loadConfig,
  registerCorrelationIdHook,
  requireJwtAuth,
  withTransaction,
} from '@blinkut/shared';
import {
  type RawBodyRequest,
  registerRawBodyJsonParser,
  verifyWebhookSignature,
} from './hmac';
import {
  type PaymentSimulationMode,
  scheduleMockPaymentCallback,
} from './payment-provider';

const checkoutSchema = z.object({
  reservation_id: z.string().uuid(),
  simulate_payment: z.enum(['succeed', 'fail', 'timeout', 'manual']).optional(),
});

const webhookSchema = z.object({
  event_id: z.string().optional(),
  order_id: z.string().uuid(),
  status: z.enum(['SUCCEEDED', 'FAILED', 'TIMEOUT']),
  provider_ref: z.string().optional(),
  reason: z.string().optional(),
});

export interface OrderRecord {
  id: string;
  user_id: string;
  reservation_id: string;
  store_id: string;
  product_id: string;
  qty: number;
  amount_paise: number;
  idempotency_key: string;
  status: 'PENDING' | 'CONFIRMED' | 'FAILED';
  payment_provider_ref: string | null;
  failure_reason: string | null;
  created_at: string;
  updated_at: string;
}

interface ReservationDto {
  id: string;
  store_id: string;
  product_id: string;
  user_id: string;
  qty: number;
  status: string;
  expires_at: string;
}

export interface CheckoutAppOptions {
  pool: Pool;
  logger?: Logger;
  webhookSecret?: string;
  internalServiceKey?: string;
  inventoryServiceUrl?: string;
  paymentWebhookUrl?: string;
  mockPaymentDelayMs?: number;
}

/** Register Checkout Saga, Idempotency, and HMAC Webhook routes on Fastify. */
export function registerCheckoutRoutes(
  app: FastifyInstance,
  options: CheckoutAppOptions,
): void {
  const config = loadConfig();
  const { pool } = options;
  const logger = options.logger ?? createLogger('checkout');
  const webhookSecret = options.webhookSecret ?? config.webhookSecret;
  const internalServiceKey = options.internalServiceKey ?? config.internalServiceKey;
  const getInventoryBaseUrl = () => options.inventoryServiceUrl ?? config.inventoryServiceUrl;
  const getWebhookUrl = () => options.paymentWebhookUrl ?? config.paymentWebhookUrl;

  registerRawBodyJsonParser(app);

  async function callInventoryConfirm(
    reservationId: string,
    correlationId: string,
  ): Promise<{ available: number; reserved: number }> {
    const res = await fetch(`${getInventoryBaseUrl()}/internal/inventory/confirm`, {
      method: 'POST',
      headers: {
        'content-type': 'application/json',
        'x-internal-service-key': internalServiceKey,
        'x-correlation-id': correlationId,
      },
      body: JSON.stringify({ reservation_id: reservationId }),
    });

    if (!res.ok) {
      const text = await res.text();
      throw new Error(`Inventory confirm failed (${res.status}): ${text}`);
    }

    const body = (await res.json()) as {
      stock?: { available: number; reserved: number };
    };
    if (body.stock) {
      return { available: body.stock.available, reserved: body.stock.reserved };
    }
    return { available: 0, reserved: 0 };
  }

  /**
   * Saga compensation: release reserved stock back to available via inventory service.
   */
  async function compensateInventoryRelease(
    reservationId: string,
    reason: 'PAYMENT_FAILED' | 'CANCELLED' | 'EXPIRED',
    correlationId: string,
  ): Promise<void> {
    const res = await fetch(`${getInventoryBaseUrl()}/internal/inventory/release`, {
      method: 'POST',
      headers: {
        'content-type': 'application/json',
        'x-internal-service-key': internalServiceKey,
        'x-correlation-id': correlationId,
      },
      body: JSON.stringify({ reservation_id: reservationId, reason }),
    });

    if (!res.ok) {
      const text = await res.text();
      throw new Error(`Saga compensation release failed (${res.status}): ${text}`);
    }
  }

  /**
   * POST /api/checkout (Bearer JWT auth, requires Idempotency-Key header)
   * Enforces strict idempotency in Postgres so retries return the exact same order.
   */
  app.post('/api/checkout', { preHandler: [requireJwtAuth] }, async (request, reply) => {
    const rawIdempotencyKey = request.headers['idempotency-key'];
    const idempotencyKey =
      typeof rawIdempotencyKey === 'string' ? rawIdempotencyKey.trim() : '';

    if (!idempotencyKey) {
      return reply.code(400).send({
        error: 'BadRequest',
        message: 'Idempotency-Key header is required',
      });
    }

    const parsed = checkoutSchema.safeParse(request.body);
    if (!parsed.success) {
      return reply.code(400).send({
        error: 'BadRequest',
        message: 'Invalid checkout payload',
        details: parsed.error.flatten(),
      });
    }

    const { reservation_id, simulate_payment } = parsed.data;
    const userId = request.user!.userId;

    // 1. Check idempotency record in Postgres before touching reservation/payment
    const { rows: existingRows } = await pool.query<OrderRecord>(
      `SELECT * FROM checkout.orders WHERE user_id = $1 AND idempotency_key = $2`,
      [userId, idempotencyKey],
    );
    if (existingRows.length > 0) {
      const existing = existingRows[0];
      if (existing.reservation_id !== reservation_id) {
        return reply.code(409).send({
          error: 'Conflict',
          message: 'Idempotency-Key already used with a different reservation_id',
        });
      }
      logger.info(
        { orderId: existing.id, idempotencyKey },
        'Idempotent checkout replay returned existing order',
      );
      return reply.code(200).send(existing);
    }

    // 2. Fetch and validate reservation from Inventory service
    const resLookup = await fetch(
      `${getInventoryBaseUrl()}/internal/inventory/reservations/${reservation_id}`,
      {
        headers: {
          'x-internal-service-key': internalServiceKey,
          'x-correlation-id': request.correlationId,
        },
      },
    );

    if (resLookup.status === 404) {
      return reply.code(404).send({ error: 'NotFound', message: 'Reservation not found' });
    }
    if (!resLookup.ok) {
      return reply
        .code(502)
        .send({ error: 'BadGateway', message: 'Failed to verify reservation' });
    }

    const reservation = (await resLookup.json()) as ReservationDto;
    if (reservation.user_id !== userId) {
      return reply
        .code(403)
        .send({ error: 'Forbidden', message: 'Reservation does not belong to user' });
    }
    if (reservation.status !== 'ACTIVE') {
      return reply.code(409).send({
        error: 'Conflict',
        message: `Reservation is not active (status=${reservation.status})`,
      });
    }
    if (new Date(reservation.expires_at).getTime() <= Date.now()) {
      return reply.code(409).send({
        error: 'Conflict',
        message: 'Reservation has expired',
      });
    }

    // 3. Create PENDING order atomically, handling concurrent duplicate Idempotency-Key races
    const orderResult = await withTransaction(pool, async (client) => {
      const { rows: priceRows } = await client.query<{ price_paise: number }>(
        `SELECT price_paise FROM catalog.products WHERE id = $1`,
        [reservation.product_id],
      );
      const unitPrice = priceRows[0]?.price_paise ?? 99900;
      const amountPaise = unitPrice * reservation.qty;
      const orderId = randomUUID();

      const { rows: inserted } = await client.query<OrderRecord>(
        `INSERT INTO checkout.orders
           (id, user_id, reservation_id, store_id, product_id, qty, amount_paise, idempotency_key, status)
         VALUES ($1, $2, $3, $4, $5, $6, $7, $8, 'PENDING')
         ON CONFLICT (user_id, idempotency_key) DO NOTHING
         RETURNING *`,
        [
          orderId,
          userId,
          reservation_id,
          reservation.store_id,
          reservation.product_id,
          reservation.qty,
          amountPaise,
          idempotencyKey,
        ],
      );

      if (inserted.length > 0) {
        return { created: true, order: inserted[0] };
      }

      const { rows: raceWinner } = await client.query<OrderRecord>(
        `SELECT * FROM checkout.orders WHERE user_id = $1 AND idempotency_key = $2`,
        [userId, idempotencyKey],
      );
      return { created: false, order: raceWinner[0] };
    });

    if (!orderResult.created) {
      if (orderResult.order.reservation_id !== reservation_id) {
        return reply.code(409).send({
          error: 'Conflict',
          message: 'Idempotency-Key already used with a different reservation_id',
        });
      }
      return reply.code(200).send(orderResult.order);
    }

    // 4. Trigger mock payment provider asynchronously (never on duplicate replays)
    const headerMode = request.headers['x-simulate-payment'];
    const resolvedMode: PaymentSimulationMode =
      simulate_payment ??
      (headerMode === 'fail' ||
      headerMode === 'timeout' ||
      headerMode === 'manual' ||
      headerMode === 'succeed'
        ? headerMode
        : 'succeed');

    scheduleMockPaymentCallback({
      orderId: orderResult.order.id,
      webhookUrl: getWebhookUrl(),
      webhookSecret,
      correlationId: request.correlationId,
      mode: resolvedMode,
      delayMs: options.mockPaymentDelayMs,
      logger,
    });

    return reply.code(200).send(orderResult.order);
  });

  /**
   * POST /api/payments/webhook
   * Verifies `X-Signature: t=<unix seconds>,v1=<hex HMAC-SHA256(secret, "<t>.<raw body>")>`.
   * Confirms order + inventory on SUCCEEDED; runs Saga compensation on FAILED/TIMEOUT.
   */
  app.post('/api/payments/webhook', async (request, reply) => {
    const rawReq = request as RawBodyRequest;
    const rawBody =
      typeof rawReq.rawBody === 'string'
        ? rawReq.rawBody
        : JSON.stringify(request.body ?? {});

    const sigHeader = request.headers['x-signature'];
    const sigCheck = verifyWebhookSignature(
      typeof sigHeader === 'string' ? sigHeader : undefined,
      rawBody,
      webhookSecret,
    );

    if (!sigCheck.valid) {
      logger.warn({ reason: sigCheck.reason }, 'Rejected payment webhook with invalid HMAC');
      return reply.code(401).send({
        error: 'Unauthorized',
        message: sigCheck.reason ?? 'Invalid webhook signature',
      });
    }

    const parsed = webhookSchema.safeParse(request.body);
    if (!parsed.success) {
      return reply.code(400).send({
        error: 'BadRequest',
        message: 'Invalid webhook payload',
        details: parsed.error.flatten(),
      });
    }

    const { order_id, status, provider_ref, reason } = parsed.data;

    const { rows: preRows } = await pool.query<OrderRecord>(
      `SELECT * FROM checkout.orders WHERE id = $1`,
      [order_id],
    );
    if (preRows.length === 0) {
      return reply.code(404).send({ error: 'NotFound', message: 'Order not found' });
    }
    const preOrder = preRows[0];
    if (preOrder.status !== 'PENDING') {
      return reply.code(200).send({
        received: true,
        order_id: preOrder.id,
        status: preOrder.status,
      });
    }

    // Execute inventory state transition BEFORE opening the checkout transaction
    // so no DB connection is held across an outbound HTTP call under high concurrency.
    let confirmedStock: { available: number; reserved: number } | null = null;
    if (status === 'SUCCEEDED') {
      confirmedStock = await callInventoryConfirm(preOrder.reservation_id, request.correlationId);
    } else {
      await compensateInventoryRelease(
        preOrder.reservation_id,
        'PAYMENT_FAILED',
        request.correlationId,
      );
    }

    const outcome = await withTransaction(pool, async (client) => {
      const { rows } = await client.query<OrderRecord>(
        `SELECT * FROM checkout.orders WHERE id = $1 FOR UPDATE`,
        [order_id],
      );

      if (rows.length === 0) {
        return { kind: 'not_found' as const };
      }

      const order = rows[0];
      if (order.status !== 'PENDING') {
        return { kind: 'already_finalized' as const, order };
      }

      if (status === 'SUCCEEDED') {
        const stock = confirmedStock ?? { available: 0, reserved: 0 };

        const { rows: updated } = await client.query<OrderRecord>(
          `UPDATE checkout.orders
           SET status = 'CONFIRMED',
               payment_provider_ref = COALESCE($2, payment_provider_ref),
               updated_at = NOW()
           WHERE id = $1
           RETURNING *`,
          [order.id, provider_ref ?? null],
        );

        await client.query(
          `INSERT INTO checkout.outbox_events
             (id, aggregate_type, aggregate_id, event_type, store_id, product_id, correlation_id, payload)
           VALUES ($1, 'order', $2, 'OrderConfirmed', $3, $4, $5, $6)`,
          [
            randomUUID(),
            order.id,
            order.store_id,
            order.product_id,
            request.correlationId,
            JSON.stringify({
              order_id: order.id,
              reservation_id: order.reservation_id,
              user_id: order.user_id,
              store_id: order.store_id,
              product_id: order.product_id,
              qty: order.qty,
              available: stock.available,
              reserved: stock.reserved,
              payment_provider_ref: provider_ref ?? null,
            }),
          ],
        );

        return { kind: 'confirmed' as const, order: updated[0] };
      }

      const failureReason =
        reason ?? (status === 'TIMEOUT' ? 'PAYMENT_GATEWAY_TIMEOUT' : 'PAYMENT_DECLINED');

      const { rows: updated } = await client.query<OrderRecord>(
        `UPDATE checkout.orders
         SET status = 'FAILED',
             payment_provider_ref = COALESCE($2, payment_provider_ref),
             failure_reason = $3,
             updated_at = NOW()
         WHERE id = $1
         RETURNING *`,
        [order.id, provider_ref ?? null, failureReason],
      );

      await client.query(
        `INSERT INTO checkout.outbox_events
           (id, aggregate_type, aggregate_id, event_type, store_id, product_id, correlation_id, payload)
         VALUES ($1, 'order', $2, 'OrderFailed', $3, $4, $5, $6)`,
        [
          randomUUID(),
          order.id,
          order.store_id,
          order.product_id,
          request.correlationId,
          JSON.stringify({
            order_id: order.id,
            reservation_id: order.reservation_id,
            user_id: order.user_id,
            store_id: order.store_id,
            product_id: order.product_id,
            qty: order.qty,
            reason: failureReason,
          }),
        ],
      );

      return { kind: 'failed' as const, order: updated[0] };
    });

    if (outcome.kind === 'not_found') {
      return reply.code(404).send({ error: 'NotFound', message: 'Order not found' });
    }

    return reply.code(200).send({
      received: true,
      order_id: outcome.order.id,
      status: outcome.order.status,
    });
  });

  /**
   * GET /api/orders/:id
   */
  app.get<{ Params: { id: string } }>('/api/orders/:id', async (request, reply) => {
    const { id } = request.params;
    const { rows } = await pool.query<OrderRecord>(
      `SELECT * FROM checkout.orders WHERE id = $1`,
      [id],
    );

    if (rows.length === 0) {
      return reply.code(404).send({ error: 'NotFound', message: 'Order not found' });
    }

    return reply.code(200).send(rows[0]);
  });
}

/** Build a standalone Fastify server for the Checkout service. */
export function buildCheckoutApp(options: CheckoutAppOptions): FastifyInstance {
  const logger = options.logger ?? createLogger('checkout');
  const app = Fastify({ logger: false });

  registerCorrelationIdHook(app);

  app.get('/health', async () => ({ status: 'ok', service: 'checkout' }));

  registerCheckoutRoutes(app, { ...options, logger });

  return app;
}
