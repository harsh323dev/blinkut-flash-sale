import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import { createUnifiedServer } from '../../src/dev-server';

async function waitFor<T>(
  fn: () => Promise<T | null | undefined | false>,
  timeoutMs = 8000,
  intervalMs = 100,
): Promise<T> {
  const deadline = Date.now() + timeoutMs;
  while (Date.now() < deadline) {
    const result = await fn();
    if (result) return result;
    await new Promise((resolve) => setTimeout(resolve, intervalMs));
  }
  throw new Error(`Timed out after ${timeoutMs}ms waiting for chaos recovery`);
}

async function runChaosTest(): Promise<void> {
  const storeId = 'store_chaos_1';
  const productId = 'prod_chaos_1';
  const initialStock = 20;

  const ctx = await createUnifiedServer({
    port: 3000,
    mockPaymentDelayMs: 40,
    outboxPollIntervalMs: 50,
    workerPollIntervalMs: 50,
  });

  const baseUrl = `http://localhost:${ctx.port}`;

  try {
    // 1. Seed 20 units and 6 buyers
    const setupRes = await fetch(`${baseUrl}/api/eval/setup`, {
      method: 'POST',
      headers: { 'content-type': 'application/json' },
      body: JSON.stringify({
        store_id: storeId,
        product_id: productId,
        stock: initialStock,
        users: 6,
      }),
    });
    assert.equal(setupRes.status, 200);
    const { users } = (await setupRes.json()) as {
      users: Array<{ id: string; token: string }>;
    };

    // 2. Process 2 orders while worker is healthy
    for (let i = 0; i < 2; i += 1) {
      const r = await fetch(`${baseUrl}/api/cart/reserve`, {
        method: 'POST',
        headers: {
          'content-type': 'application/json',
          authorization: `Bearer ${users[i].token}`,
        },
        body: JSON.stringify({ store_id: storeId, product_id: productId, qty: 1 }),
      });
      const { reservation_id } = (await r.json()) as { reservation_id: string };
      await fetch(`${baseUrl}/api/checkout`, {
        method: 'POST',
        headers: {
          'content-type': 'application/json',
          authorization: `Bearer ${users[i].token}`,
          'idempotency-key': `chaos-pre-${randomUUID()}`,
        },
        body: JSON.stringify({ reservation_id, simulate_payment: 'succeed' }),
      });
    }

    await waitFor(async () => {
      const res = await fetch(`${baseUrl}/api/stores/${storeId}/products`);
      const body = (await res.json()) as {
        products: Array<{ id: string; available: number; reserved: number }>;
      };
      const prod = body.products.find((p) => p.id === productId);
      return prod && prod.available === 18 && prod.reserved === 0 ? prod : null;
    });

    // 3. CHAOS: Kill / stop the Redis Streams worker mid-flow
    await ctx.pauseWorker();

    // 4. Generate 3 confirmed orders + 1 failed order while worker is completely DOWN
    const midOrderIds: string[] = [];
    for (let i = 2; i < 6; i += 1) {
      const mode = i === 5 ? 'fail' : 'succeed';
      const r = await fetch(`${baseUrl}/api/cart/reserve`, {
        method: 'POST',
        headers: {
          'content-type': 'application/json',
          authorization: `Bearer ${users[i].token}`,
        },
        body: JSON.stringify({ store_id: storeId, product_id: productId, qty: 2 }),
      });
      assert.equal(r.status, 200);
      const { reservation_id } = (await r.json()) as { reservation_id: string };
      const c = await fetch(`${baseUrl}/api/checkout`, {
        method: 'POST',
        headers: {
          'content-type': 'application/json',
          authorization: `Bearer ${users[i].token}`,
          'idempotency-key': `chaos-mid-${randomUUID()}`,
        },
        body: JSON.stringify({ reservation_id, simulate_payment: mode }),
      });
      assert.equal(c.status, 200);
      const order = (await c.json()) as { id: string };
      midOrderIds.push(order.id);
    }

    // Wait for payment webhooks + outbox relay to push events into Redis Streams while worker is dead
    await waitFor(async () => {
      const { rows } = await ctx.pool.query<{ count: string }>(
        `SELECT COUNT(*)::text AS count
         FROM checkout.orders
         WHERE id = ANY($1::uuid[]) AND status IN ('CONFIRMED', 'FAILED')`,
        [midOrderIds],
      );
      return Number(rows[0].count) === 4;
    });

    // Confirm catalog cache is temporarily stale at 18 because worker is down
    const staleRes = await fetch(`${baseUrl}/api/stores/${storeId}/products`);
    const staleBody = (await staleRes.json()) as {
      products: Array<{ id: string; available: number }>;
    };
    const staleProd = staleBody.products.find((p) => p.id === productId)!;
    assert.equal(staleProd.available, 18);

    // 5. Restart the worker and verify full backlog recovery (18 - 3*2 = 12 available, 0 reserved)
    ctx.resumeWorker();

    const recoveredProd = await waitFor(async () => {
      const res = await fetch(`${baseUrl}/api/stores/${storeId}/products`);
      const body = (await res.json()) as {
        source: string;
        products: Array<{ id: string; available: number; reserved: number }>;
      };
      const prod = body.products.find((p) => p.id === productId);
      return prod && prod.available === 12 && prod.reserved === 0 ? { body, prod } : null;
    });

    // Verify zero lost outbox events (every published outbox event for this product is in worker.processed_events)
    const { rows: missingEvents } = await ctx.pool.query<{ missing: string }>(
      `SELECT COUNT(*)::text AS missing
       FROM (
         SELECT id::text AS id FROM inventory.outbox_events WHERE product_id = $1
         UNION ALL
         SELECT id::text AS id FROM checkout.outbox_events WHERE product_id = $1
       ) outbox
       LEFT JOIN worker.processed_events pe ON pe.event_id = outbox.id
       WHERE pe.event_id IS NULL`,
      [productId],
    );
    assert.equal(Number(missingEvents[0].missing), 0, 'Expected zero lost domain events');

    const { rows: truthStock } = await ctx.pool.query<{
      available: number;
      reserved: number;
      sold: number;
    }>(
      `SELECT available, reserved, sold
       FROM inventory.stock
       WHERE store_id = $1 AND product_id = $2`,
      [storeId, productId],
    );

    assert.deepEqual(truthStock[0], { available: 12, reserved: 0, sold: 8 });
    assert.equal(recoveredProd.prod.available, truthStock[0].available);
    assert.equal(recoveredProd.prod.reserved, truthStock[0].reserved);

    console.log(
      JSON.stringify(
        {
          scenario: 'G1 Chaos Test: Kill Consumer Mid-Flow & Recover',
          initial_stock: initialStock,
          orders_while_worker_down: midOrderIds.length,
          stale_catalog_available_during_outage: staleProd.available,
          recovered_catalog_available: recoveredProd.prod.available,
          recovered_catalog_source: recoveredProd.body.source,
          inventory_truth: truthStock[0],
          lost_events: Number(missingEvents[0].missing),
          status: 'PASSED',
        },
        null,
        2,
      ),
    );
  } finally {
    await ctx.stopBackgroundJobs();
    await ctx.app.close();
    await ctx.redis.quit();
    await ctx.pool.end();
  }
}

runChaosTest().catch((err) => {
  console.error(err);
  process.exit(1);
});
