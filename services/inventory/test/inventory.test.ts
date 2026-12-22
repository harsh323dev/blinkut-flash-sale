import assert from 'node:assert/strict';
import test from 'node:test';
import {
  createLogger,
  createPgPool,
  createRedisClient,
  ensureDatabaseSchemas,
  loadConfig,
} from '@blinkut/shared';
import { buildInventoryApp } from '../src/app';
import { sweepExpiredReservations } from '../src/sweeper';

const config = loadConfig();

test('M2 Zero-Oversell Concurrency & TTL Expiry Sweeper', async (t) => {
  const pool = createPgPool(config.databaseUrl, 30);
  const redis = createRedisClient(config.redisUrl);
  const logger = createLogger('inventory-test');

  await ensureDatabaseSchemas(pool);

  const app = buildInventoryApp({
    pool,
    redis,
    logger,
    enableEvalHooks: true,
    reservationTtlSeconds: 300,
    jwtSecret: config.jwtSecret,
  });

  await app.listen({ port: 0, host: '127.0.0.1' });
  const address = app.server.address();
  assert(address && typeof address === 'object');
  const baseUrl = `http://127.0.0.1:${address.port}`;

  t.after(async () => {
    await app.close();
    await redis.quit();
    await pool.end();
  });

  await t.test('100 concurrent reserve requests against 20 stock -> exactly 20 succeed, 80 return 409, available=0, oversell=0', async () => {
    const setupRes = await fetch(`${baseUrl}/api/eval/setup`, {
      method: 'POST',
      headers: { 'content-type': 'application/json' },
      body: JSON.stringify({
        store_id: 'store_conc_1',
        product_id: 'prod_conc_1',
        stock: 20,
        users: 100,
      }),
    });
    assert.equal(setupRes.status, 200);
    const setupBody = (await setupRes.json()) as {
      users: Array<{ id: string; token: string }>;
    };
    assert.equal(setupBody.users.length, 100);

    const responses = await Promise.all(
      setupBody.users.map((user) =>
        fetch(`${baseUrl}/api/cart/reserve`, {
          method: 'POST',
          headers: {
            'content-type': 'application/json',
            authorization: `Bearer ${user.token}`,
          },
          body: JSON.stringify({
            store_id: 'store_conc_1',
            product_id: 'prod_conc_1',
            qty: 1,
          }),
        }),
      ),
    );

    const okResponses = responses.filter((r) => r.status === 200);
    const conflictResponses = responses.filter((r) => r.status === 409);

    assert.equal(okResponses.length, 20, `Expected 20 successes, got ${okResponses.length}`);
    assert.equal(conflictResponses.length, 80, `Expected 80 conflicts, got ${conflictResponses.length}`);

    const { rows } = await pool.query<{ available: number; reserved: number; sold: number }>(
      `SELECT available, reserved, sold
       FROM inventory.stock
       WHERE store_id = 'store_conc_1' AND product_id = 'prod_conc_1'`,
    );
    assert.equal(rows.length, 1);
    assert.equal(rows[0].available, 0);
    assert.equal(rows[0].reserved, 20);
    assert.equal(rows[0].sold, 0);

    const { rows: resCount } = await pool.query<{ count: string }>(
      `SELECT COUNT(*)::text AS count
       FROM inventory.reservations
       WHERE store_id = 'store_conc_1' AND product_id = 'prod_conc_1' AND status = 'ACTIVE'`,
    );
    assert.equal(Number(resCount[0].count), 20);
  });

  await t.test('TTL expiry sweeper releases expired reservations back to available', async () => {
    const setupRes = await fetch(`${baseUrl}/api/eval/setup`, {
      method: 'POST',
      headers: { 'content-type': 'application/json' },
      body: JSON.stringify({
        store_id: 'store_ttl_1',
        product_id: 'prod_ttl_1',
        stock: 5,
        users: 1,
      }),
    });
    assert.equal(setupRes.status, 200);
    const setupBody = (await setupRes.json()) as {
      users: Array<{ id: string; token: string }>;
    };

    const reserveRes = await fetch(`${baseUrl}/api/cart/reserve`, {
      method: 'POST',
      headers: {
        'content-type': 'application/json',
        authorization: `Bearer ${setupBody.users[0].token}`,
      },
      body: JSON.stringify({
        store_id: 'store_ttl_1',
        product_id: 'prod_ttl_1',
        qty: 2,
        ttl_seconds: 1,
      }),
    });
    assert.equal(reserveRes.status, 200);
    const reserveBody = (await reserveRes.json()) as { reservation_id: string };

    // Wait slightly over 1s for reservation TTL to expire
    await new Promise((resolve) => setTimeout(resolve, 1300));

    const sweep = await sweepExpiredReservations(pool, logger);
    assert(sweep.releasedReservationIds.includes(reserveBody.reservation_id));

    const { rows: stockRows } = await pool.query<{ available: number; reserved: number }>(
      `SELECT available, reserved
       FROM inventory.stock
       WHERE store_id = 'store_ttl_1' AND product_id = 'prod_ttl_1'`,
    );
    assert.equal(stockRows[0].available, 5);
    assert.equal(stockRows[0].reserved, 0);

    const { rows: resRows } = await pool.query<{ status: string }>(
      `SELECT status FROM inventory.reservations WHERE id = $1`,
      [reserveBody.reservation_id],
    );
    assert.equal(resRows[0].status, 'EXPIRED');
  });
});
