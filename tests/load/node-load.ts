import assert from 'node:assert/strict';
import { createUnifiedServer } from '../../src/dev-server';

function percentile(sorted: number[], p: number): number {
  if (sorted.length === 0) return 0;
  const idx = Math.min(sorted.length - 1, Math.max(0, Math.ceil((p / 100) * sorted.length) - 1));
  return Number(sorted[idx].toFixed(2));
}

async function runLoadTest(): Promise<void> {
  const initialStock = Number(process.env.FLASH_STOCK ?? 50);
  const totalBuyers = Number(process.env.FLASH_USERS ?? 300);
  const concurrency = Number(process.env.FLASH_CONCURRENCY ?? 60);
  const storeId = 'store_load_1';
  const productId = 'prod_load_1';

  const ctx = await createUnifiedServer({
    port: 3000,
    mockPaymentDelayMs: 40,
    outboxPollIntervalMs: 50,
    workerPollIntervalMs: 50,
    spikeProtection: {
      rateLimitEnabled: true,
      rateLimitWindowSeconds: 60,
      rateLimitReserveMax: 200,
      rateLimitCheckoutMax: 200,
    },
  });

  const baseUrl = `http://127.0.0.1:${ctx.port}`;

  try {
    const setupRes = await fetch(`${baseUrl}/api/eval/setup`, {
      method: 'POST',
      headers: { 'content-type': 'application/json' },
      body: JSON.stringify({
        store_id: storeId,
        product_id: productId,
        stock: initialStock,
        users: totalBuyers,
      }),
    });
    assert.equal(setupRes.status, 200);
    const { users } = (await setupRes.json()) as {
      users: Array<{ id: string; token: string }>;
    };

    const latenciesMs: number[] = [];
    let reserve200 = 0;
    let reserve409 = 0;
    let reserve429 = 0;
    let checkout200 = 0;
    let error5xx = 0;
    let totalRequests = 0;
    let cursor = 0;

    const startedAt = performance.now();

    async function worker(): Promise<void> {
      while (true) {
        const idx = cursor;
        cursor += 1;
        if (idx >= users.length) return;
        const user = users[idx];

        const t0 = performance.now();
        const rRes = await fetch(`${baseUrl}/api/cart/reserve`, {
          method: 'POST',
          headers: {
            'content-type': 'application/json',
            authorization: `Bearer ${user.token}`,
          },
          body: JSON.stringify({
            store_id: storeId,
            product_id: productId,
            qty: 1,
          }),
        });
        latenciesMs.push(performance.now() - t0);
        totalRequests += 1;

        if (rRes.status === 200) {
          reserve200 += 1;
          const rBody = (await rRes.json()) as { reservation_id: string };
          const t1 = performance.now();
          const cRes = await fetch(`${baseUrl}/api/checkout`, {
            method: 'POST',
            headers: {
              'content-type': 'application/json',
              authorization: `Bearer ${user.token}`,
              'idempotency-key': `load-${user.id}-${rBody.reservation_id}`,
            },
            body: JSON.stringify({
              reservation_id: rBody.reservation_id,
              simulate_payment: 'succeed',
            }),
          });
          latenciesMs.push(performance.now() - t1);
          totalRequests += 1;
          if (cRes.status === 200) checkout200 += 1;
          else if (cRes.status >= 500) error5xx += 1;
        } else if (rRes.status === 409) {
          reserve409 += 1;
        } else if (rRes.status === 429) {
          reserve429 += 1;
        } else if (rRes.status >= 500) {
          error5xx += 1;
        }
      }
    }

    await Promise.all(Array.from({ length: concurrency }, () => worker()));

    const elapsedSec = (performance.now() - startedAt) / 1000;

    // Wait for async mock payment webhooks & worker cache sync to settle
    await new Promise((resolve) => setTimeout(resolve, 600));

    const { rows: stockRows } = await ctx.pool.query<{
      available: number;
      reserved: number;
      sold: number;
    }>(
      `SELECT available, reserved, sold
       FROM inventory.stock
       WHERE store_id = $1 AND product_id = $2`,
      [storeId, productId],
    );

    const { rows: orderRows } = await ctx.pool.query<{ count: string }>(
      `SELECT COUNT(*)::text AS count
       FROM checkout.orders
       WHERE store_id = $1 AND product_id = $2 AND status = 'CONFIRMED'`,
      [storeId, productId],
    );

    const stock = stockRows[0];
    const confirmedOrders = Number(orderRows[0].count);
    const oversellCount = Math.max(0, stock.sold + stock.reserved - initialStock);

    assert.equal(reserve200, initialStock, `Expected ${initialStock} reserves, got ${reserve200}`);
    assert.equal(reserve409, totalBuyers - initialStock);
    assert.equal(checkout200, initialStock);
    assert.equal(confirmedOrders, initialStock);
    assert.equal(stock.available, 0);
    assert.equal(stock.reserved, 0);
    assert.equal(stock.sold, initialStock);
    assert.equal(oversellCount, 0);
    assert.equal(error5xx, 0);

    const sorted = [...latenciesMs].sort((a, b) => a - b);
    const rps = Number((totalRequests / elapsedSec).toFixed(2));
    const errorRatePct = Number(((error5xx / totalRequests) * 100).toFixed(2));

    const report = {
      scenario: 'M6 Flash Sale Concurrent Load Test (Node)',
      target: `http://localhost:${ctx.port}`,
      concurrency,
      initial_stock: initialStock,
      concurrent_buyers: totalBuyers,
      total_requests: totalRequests,
      elapsed_seconds: Number(elapsedSec.toFixed(3)),
      rps,
      p50_ms: percentile(sorted, 50),
      p95_ms: percentile(sorted, 95),
      p99_ms: percentile(sorted, 99),
      reserve_200: reserve200,
      reserve_409: reserve409,
      reserve_429: reserve429,
      checkout_200: checkout200,
      confirmed_orders: confirmedOrders,
      http_5xx_errors: error5xx,
      error_rate_pct: errorRatePct,
      oversell_count: oversellCount,
    };

    console.log(JSON.stringify(report, null, 2));
  } finally {
    await ctx.stopBackgroundJobs();
    await ctx.app.close();
    await ctx.redis.quit();
    await ctx.pool.end();
  }
}

runLoadTest().catch((err) => {
  console.error(err);
  process.exit(1);
});
