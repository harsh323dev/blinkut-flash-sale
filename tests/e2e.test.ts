import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import test from 'node:test';
import {
  DLQ_STREAM,
  getCatalogCacheKey,
  getProductStreamName,
  loadConfig,
} from '@blinkut/shared';
import { signWebhookPayload } from '../services/checkout/src/hmac';
import { createUnifiedServer } from '../src/dev-server';

const config = loadConfig();

async function waitFor<T>(
  fn: () => Promise<T | null | undefined | false>,
  timeoutMs = 5000,
  intervalMs = 100,
): Promise<T> {
  const deadline = Date.now() + timeoutMs;
  let lastErr: unknown;
  while (Date.now() < deadline) {
    try {
      const result = await fn();
      if (result) {
        return result;
      }
    } catch (err) {
      lastErr = err;
    }
    await new Promise((resolve) => setTimeout(resolve, intervalMs));
  }
  throw new Error(
    `Timed out after ${timeoutMs}ms waiting for condition${lastErr ? `: ${String(lastErr)}` : ''}`,
  );
}

test('M3 + M4 + G2 End-to-End Integration Suite on Unified Gateway (localhost:3000)', async (t) => {
  const ctx = await createUnifiedServer({
    port: 3000,
    mockPaymentDelayMs: 60,
    ttlSweeperIntervalMs: 500,
    outboxPollIntervalMs: 50,
    workerPollIntervalMs: 50,
  });

  const baseUrl = `http://localhost:${ctx.port}`;

  t.after(async () => {
    await ctx.stopBackgroundJobs();
    await ctx.app.close();
    await ctx.redis.quit();
    await ctx.pool.end();
  });

  await t.test('1. Catalog CQRS read model serves from Redis cache and falls back to catalog DB', async () => {
    const setupRes = await fetch(`${baseUrl}/api/eval/setup`, {
      method: 'POST',
      headers: { 'content-type': 'application/json' },
      body: JSON.stringify({
        store_id: 'store_e2e_1',
        product_id: 'prod_e2e_1',
        stock: 10,
        users: 2,
      }),
    });
    assert.equal(setupRes.status, 200);

    const cacheRes = await fetch(`${baseUrl}/api/stores/store_e2e_1/products`);
    assert.equal(cacheRes.status, 200);
    const cacheBody = (await cacheRes.json()) as {
      source: string;
      products: Array<{ id: string; available: number }>;
    };
    assert.equal(cacheBody.source, 'cache');
    assert.equal(cacheBody.products[0].available, 10);

    await ctx.redis.del(getCatalogCacheKey('store_e2e_1'));

    const dbRes = await fetch(`${baseUrl}/api/stores/store_e2e_1/products`);
    assert.equal(dbRes.status, 200);
    const dbBody = (await dbRes.json()) as {
      source: string;
      products: Array<{ id: string; available: number }>;
    };
    assert.equal(dbBody.source, 'db');
    assert.equal(dbBody.products[0].available, 10);
  });

  await t.test('2. Idempotency-Key replay returns exact same order without double-charging', async () => {
    const setupRes = await fetch(`${baseUrl}/api/eval/setup`, {
      method: 'POST',
      headers: { 'content-type': 'application/json' },
      body: JSON.stringify({
        store_id: 'store_idem_1',
        product_id: 'prod_idem_1',
        stock: 10,
        users: 1,
      }),
    });
    const setupBody = (await setupRes.json()) as {
      users: Array<{ id: string; token: string }>;
    };
    const token = setupBody.users[0].token;

    const reserveRes = await fetch(`${baseUrl}/api/cart/reserve`, {
      method: 'POST',
      headers: {
        'content-type': 'application/json',
        authorization: `Bearer ${token}`,
      },
      body: JSON.stringify({
        store_id: 'store_idem_1',
        product_id: 'prod_idem_1',
        qty: 1,
      }),
    });
    assert.equal(reserveRes.status, 200);
    const { reservation_id } = (await reserveRes.json()) as { reservation_id: string };

    const missingHeaderRes = await fetch(`${baseUrl}/api/checkout`, {
      method: 'POST',
      headers: {
        'content-type': 'application/json',
        authorization: `Bearer ${token}`,
      },
      body: JSON.stringify({ reservation_id }),
    });
    assert.equal(missingHeaderRes.status, 400);

    const idemKey = `idem-${randomUUID()}`;

    const firstCheckout = await fetch(`${baseUrl}/api/checkout`, {
      method: 'POST',
      headers: {
        'content-type': 'application/json',
        authorization: `Bearer ${token}`,
        'idempotency-key': idemKey,
      },
      body: JSON.stringify({ reservation_id, simulate_payment: 'manual' }),
    });
    assert.equal(firstCheckout.status, 200);
    const firstOrder = (await firstCheckout.json()) as { id: string; status: string };
    assert.equal(firstOrder.status, 'PENDING');

    const secondCheckout = await fetch(`${baseUrl}/api/checkout`, {
      method: 'POST',
      headers: {
        'content-type': 'application/json',
        authorization: `Bearer ${token}`,
        'idempotency-key': idemKey,
      },
      body: JSON.stringify({ reservation_id, simulate_payment: 'manual' }),
    });
    assert.equal(secondCheckout.status, 200);
    const secondOrder = (await secondCheckout.json()) as { id: string; status: string };
    assert.equal(secondOrder.id, firstOrder.id);

    const { rows: orderCount } = await ctx.pool.query<{ count: string }>(
      `SELECT COUNT(*)::text AS count FROM checkout.orders WHERE reservation_id = $1`,
      [reservation_id],
    );
    assert.equal(Number(orderCount[0].count), 1);
  });

  await t.test('3. Webhook rejects missing/bad HMAC (401), accepts valid HMAC (200), confirms order, and syncs catalog cache via Outbox -> Redis Streams -> Worker', async () => {
    const setupRes = await fetch(`${baseUrl}/api/eval/setup`, {
      method: 'POST',
      headers: { 'content-type': 'application/json' },
      body: JSON.stringify({
        store_id: 'store_hmac_1',
        product_id: 'prod_hmac_1',
        stock: 10,
        users: 1,
      }),
    });
    const setupBody = (await setupRes.json()) as {
      users: Array<{ id: string; token: string }>;
    };
    const token = setupBody.users[0].token;

    const reserveRes = await fetch(`${baseUrl}/api/cart/reserve`, {
      method: 'POST',
      headers: {
        'content-type': 'application/json',
        authorization: `Bearer ${token}`,
      },
      body: JSON.stringify({
        store_id: 'store_hmac_1',
        product_id: 'prod_hmac_1',
        qty: 3,
      }),
    });
    assert.equal(reserveRes.status, 200);
    const { reservation_id } = (await reserveRes.json()) as { reservation_id: string };

    // Outbox -> Redis Streams -> Worker updates catalog cache within seconds
    const reservedCatalog = await waitFor(async () => {
      const res = await fetch(`${baseUrl}/api/stores/store_hmac_1/products`);
      const body = (await res.json()) as {
        source: string;
        products: Array<{ id: string; available: number; reserved: number }>;
      };
      const prod = body.products.find((p) => p.id === 'prod_hmac_1');
      return prod && prod.available === 7 && prod.reserved === 3 ? body : null;
    });
    assert.equal(reservedCatalog.source, 'cache');

    const checkoutRes = await fetch(`${baseUrl}/api/checkout`, {
      method: 'POST',
      headers: {
        'content-type': 'application/json',
        authorization: `Bearer ${token}`,
        'idempotency-key': `idem-${randomUUID()}`,
      },
      body: JSON.stringify({ reservation_id, simulate_payment: 'manual' }),
    });
    const order = (await checkoutRes.json()) as { id: string; status: string };
    assert.equal(order.status, 'PENDING');

    const webhookPayload = JSON.stringify({
      event_id: `evt_${randomUUID()}`,
      order_id: order.id,
      status: 'SUCCEEDED',
      provider_ref: 'pay_valid_hmac_001',
    });

    // Missing signature -> 401
    const missingSigRes = await fetch(`${baseUrl}/api/payments/webhook`, {
      method: 'POST',
      headers: { 'content-type': 'application/json' },
      body: webhookPayload,
    });
    assert.equal(missingSigRes.status, 401);

    // Tampered / invalid signature -> 401
    const badSig = signWebhookPayload(webhookPayload, 'wrong_secret');
    const badSigRes = await fetch(`${baseUrl}/api/payments/webhook`, {
      method: 'POST',
      headers: {
        'content-type': 'application/json',
        'x-signature': badSig,
      },
      body: webhookPayload,
    });
    assert.equal(badSigRes.status, 401);

    // Valid signature -> 200
    const validSig = signWebhookPayload(webhookPayload, config.webhookSecret);
    const validSigRes = await fetch(`${baseUrl}/api/payments/webhook`, {
      method: 'POST',
      headers: {
        'content-type': 'application/json',
        'x-signature': validSig,
      },
      body: webhookPayload,
    });
    assert.equal(validSigRes.status, 200);

    const getOrderRes = await fetch(`${baseUrl}/api/orders/${order.id}`);
    assert.equal(getOrderRes.status, 200);
    const confirmedOrder = (await getOrderRes.json()) as { status: string };
    assert.equal(confirmedOrder.status, 'CONFIRMED');

    // Worker propagates OrderConfirmed to catalog cache (available=7, reserved=0)
    await waitFor(async () => {
      const res = await fetch(`${baseUrl}/api/stores/store_hmac_1/products`);
      const body = (await res.json()) as {
        products: Array<{ id: string; available: number; reserved: number }>;
      };
      const prod = body.products.find((p) => p.id === 'prod_hmac_1');
      return prod && prod.available === 7 && prod.reserved === 0 ? body : null;
    });

    const { rows: stockRows } = await ctx.pool.query<{
      available: number;
      reserved: number;
      sold: number;
    }>(
      `SELECT available, reserved, sold
       FROM inventory.stock
       WHERE store_id = 'store_hmac_1' AND product_id = 'prod_hmac_1'`,
    );
    assert.deepEqual(stockRows[0], { available: 7, reserved: 0, sold: 3 });
  });

  await t.test('4. Mock payment provider failure & timeout trigger Saga compensation and restore stock', async () => {
    const setupRes = await fetch(`${baseUrl}/api/eval/setup`, {
      method: 'POST',
      headers: { 'content-type': 'application/json' },
      body: JSON.stringify({
        store_id: 'store_saga_1',
        product_id: 'prod_saga_1',
        stock: 10,
        users: 2,
      }),
    });
    const setupBody = (await setupRes.json()) as {
      users: Array<{ id: string; token: string }>;
    };

    // Case A: payment failure
    const r1 = await fetch(`${baseUrl}/api/cart/reserve`, {
      method: 'POST',
      headers: {
        'content-type': 'application/json',
        authorization: `Bearer ${setupBody.users[0].token}`,
      },
      body: JSON.stringify({
        store_id: 'store_saga_1',
        product_id: 'prod_saga_1',
        qty: 4,
      }),
    });
    const { reservation_id: resId1 } = (await r1.json()) as { reservation_id: string };

    const c1 = await fetch(`${baseUrl}/api/checkout`, {
      method: 'POST',
      headers: {
        'content-type': 'application/json',
        authorization: `Bearer ${setupBody.users[0].token}`,
        'idempotency-key': `idem-${randomUUID()}`,
      },
      body: JSON.stringify({ reservation_id: resId1, simulate_payment: 'fail' }),
    });
    const order1 = (await c1.json()) as { id: string };

    await waitFor(async () => {
      const res = await fetch(`${baseUrl}/api/orders/${order1.id}`);
      const body = (await res.json()) as { status: string };
      return body.status === 'FAILED' ? body : null;
    });

    // Case B: payment timeout
    const r2 = await fetch(`${baseUrl}/api/cart/reserve`, {
      method: 'POST',
      headers: {
        'content-type': 'application/json',
        authorization: `Bearer ${setupBody.users[1].token}`,
      },
      body: JSON.stringify({
        store_id: 'store_saga_1',
        product_id: 'prod_saga_1',
        qty: 2,
      }),
    });
    const { reservation_id: resId2 } = (await r2.json()) as { reservation_id: string };

    const c2 = await fetch(`${baseUrl}/api/checkout`, {
      method: 'POST',
      headers: {
        'content-type': 'application/json',
        authorization: `Bearer ${setupBody.users[1].token}`,
        'idempotency-key': `idem-${randomUUID()}`,
      },
      body: JSON.stringify({ reservation_id: resId2, simulate_payment: 'timeout' }),
    });
    const order2 = (await c2.json()) as { id: string };

    await waitFor(async () => {
      const res = await fetch(`${baseUrl}/api/orders/${order2.id}`);
      const body = (await res.json()) as { status: string };
      return body.status === 'FAILED' ? body : null;
    });

    // Stock and catalog cache both restored to available=10, reserved=0
    await waitFor(async () => {
      const res = await fetch(`${baseUrl}/api/stores/store_saga_1/products`);
      const body = (await res.json()) as {
        products: Array<{ id: string; available: number; reserved: number }>;
      };
      const prod = body.products.find((p) => p.id === 'prod_saga_1');
      return prod && prod.available === 10 && prod.reserved === 0 ? body : null;
    });
  });

  await t.test('5. DLQ routes poisoned events after max retries and replays cleanly via admin endpoints', async () => {
    await ctx.redis.del(DLQ_STREAM);
    await ctx.pool.query(`DELETE FROM worker.dlq_records`);

    await fetch(`${baseUrl}/api/eval/setup`, {
      method: 'POST',
      headers: { 'content-type': 'application/json' },
      body: JSON.stringify({
        store_id: 'store_dlq_1',
        product_id: 'prod_dlq_1',
        stock: 10,
        users: 1,
      }),
    });

    const poisonEventId = randomUUID();
    const targetStream = getProductStreamName('prod_dlq_1', config.streamShards);

    await ctx.redis.xadd(
      targetStream,
      '*',
      'event_id',
      poisonEventId,
      'event_type',
      'InventoryReserved',
      'store_id',
      'store_dlq_1',
      'product_id',
      'prod_dlq_1',
      'correlation_id',
      `corr-${poisonEventId}`,
      'occurred_at',
      new Date().toISOString(),
      'payload',
      JSON.stringify({
        simulate_poison: true,
        available: 4,
        reserved: 6,
      }),
    );

    const dlqResponse = await waitFor(async () => {
      const res = await fetch(`${baseUrl}/api/admin/dlq`);
      const body = (await res.json()) as {
        count: number;
        messages: Array<{ event_id: string; attempts: number }>;
      };
      const match = body.messages.find((m) => m.event_id === poisonEventId);
      return match ? body : null;
    });

    assert.equal(dlqResponse.count >= 1, true);
    const dlqEntry = dlqResponse.messages.find((m) => m.event_id === poisonEventId)!;
    assert.equal(dlqEntry.attempts, config.workerMaxRetries);

    const replayRes = await fetch(`${baseUrl}/api/admin/dlq/replay`, {
      method: 'POST',
      headers: { 'content-type': 'application/json' },
      body: JSON.stringify({ event_id: poisonEventId }),
    });
    assert.equal(replayRes.status, 200);
    const replayBody = (await replayRes.json()) as {
      replayed_count: number;
      replayed_event_ids: string[];
    };
    assert.equal(replayBody.replayed_count, 1);
    assert.deepEqual(replayBody.replayed_event_ids, [poisonEventId]);

    // Verify worker processes replayed event and updates catalog cache to available=4, reserved=6
    await waitFor(async () => {
      const res = await fetch(`${baseUrl}/api/stores/store_dlq_1/products`);
      const body = (await res.json()) as {
        products: Array<{ id: string; available: number; reserved: number }>;
      };
      const prod = body.products.find((p) => p.id === 'prod_dlq_1');
      return prod && prod.available === 4 && prod.reserved === 6 ? body : null;
    });

    const afterDlqRes = await fetch(`${baseUrl}/api/admin/dlq`);
    const afterDlqBody = (await afterDlqRes.json()) as {
      messages: Array<{ event_id: string }>;
    };
    assert.equal(
      afterDlqBody.messages.some((m) => m.event_id === poisonEventId),
      false,
    );

    const eventsReplayRes = await fetch(`${baseUrl}/api/admin/events/replay`, {
      method: 'POST',
      headers: { 'content-type': 'application/json' },
      body: JSON.stringify({ product_id: 'prod_hmac_1', force: true }),
    });
    assert.equal(eventsReplayRes.status, 200);
    const eventsReplayBody = (await eventsReplayRes.json()) as { replayed_count: number };
    assert.equal(eventsReplayBody.replayed_count >= 1, true);
  });
});
