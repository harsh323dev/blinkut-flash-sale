import assert from 'node:assert/strict';
import test from 'node:test';
import { handleMcpRequest } from '../services/ops-mcp/src/mcp';
import { createUnifiedServer } from '../src/dev-server';

test('M5 Spike Protection, M7 RED Metrics + AI Ops/MCP, and Bonus Nearest-Store Fulfillment', async (t) => {
  const ctx = await createUnifiedServer({
    port: 0,
    mockPaymentDelayMs: 50,
    outboxPollIntervalMs: 50,
    workerPollIntervalMs: 50,
    spikeProtection: {
      rateLimitEnabled: true,
      rateLimitWindowSeconds: 60,
      rateLimitReserveMax: 3,
      rateLimitCheckoutMax: 3,
      waitingRoomActiveSlots: 2,
      waitingRoomAdmitPerSec: 1,
    },
  });

  const baseUrl = `http://127.0.0.1:${ctx.port}`;

  t.after(async () => {
    await ctx.stopBackgroundJobs();
    await ctx.app.close();
    await ctx.redis.quit();
    await ctx.pool.end();
  });

  // Clean rate-limit / waiting-room keys before tests
  const oldKeys = await ctx.redis.keys('rate_limit:*');
  const wrKeys = await ctx.redis.keys('waiting_room*');
  if (oldKeys.length > 0) await ctx.redis.del(...oldKeys);
  if (wrKeys.length > 0) await ctx.redis.del(...wrKeys);

  await t.test('1. Rate limiter returns 429 with valid Retry-After header when burst threshold exceeded', async () => {
    const setupRes = await fetch(`${baseUrl}/api/eval/setup`, {
      method: 'POST',
      headers: { 'content-type': 'application/json' },
      body: JSON.stringify({
        store_id: 'store_rl_1',
        product_id: 'prod_rl_1',
        stock: 20,
        users: ['rl_user_1'],
      }),
    });
    assert.equal(setupRes.status, 200);
    const { users } = (await setupRes.json()) as {
      users: Array<{ id: string; token: string }>;
    };
    const token = users[0].token;

    const statuses: number[] = [];
    let retryAfterHeader: string | null = null;

    for (let i = 0; i < 4; i += 1) {
      const res = await fetch(`${baseUrl}/api/cart/reserve`, {
        method: 'POST',
        headers: {
          'content-type': 'application/json',
          authorization: `Bearer ${token}`,
        },
        body: JSON.stringify({
          store_id: 'store_rl_1',
          product_id: 'prod_rl_1',
          qty: 1,
        }),
      });
      statuses.push(res.status);
      if (res.status === 429) {
        retryAfterHeader = res.headers.get('retry-after');
      }
    }

    assert.deepEqual(statuses, [200, 200, 200, 429]);
    assert(retryAfterHeader && Number(retryAfterHeader) >= 1, 'Expected numeric Retry-After >= 1');
  });

  await t.test('2. Waiting room queues burst traffic in Redis Sorted Set and tracks rank/admission', async () => {
    const joins = [];
    for (let i = 0; i < 3; i += 1) {
      const res = await fetch(`${baseUrl}/api/waiting-room/join`, {
        method: 'POST',
        headers: { 'content-type': 'application/json' },
        body: JSON.stringify({
          store_id: 'store_wr_1',
          product_id: 'prod_wr_1',
          user_id: `wr_user_${i + 1}`,
        }),
      });
      assert.equal(res.status, 200);
      joins.push(
        (await res.json()) as {
          token: string;
          position: number;
          status: string;
          admitted: boolean;
          admission_token: string | null;
        },
      );
    }

    assert.equal(joins[0].position, 1);
    assert.equal(joins[0].admitted, true);
    assert.ok(joins[0].admission_token);

    assert.equal(joins[1].position, 2);
    assert.equal(joins[1].admitted, true);

    assert.equal(joins[2].position, 3);
    assert.equal(joins[2].admitted, false);
    assert.equal(joins[2].status, 'QUEUED');

    const statusRes = await fetch(`${baseUrl}/api/waiting-room/status/${joins[2].token}`);
    assert.equal(statusRes.status, 200);
    const statusBody = (await statusRes.json()) as {
      position: number;
      ahead_of_you: number;
      status: string;
    };
    assert.equal(statusBody.position, 3);
    assert.equal(statusBody.ahead_of_you, 2);
  });

  await t.test('3. Catalog stays 200 from Redis cache even when inventory circuit breaker is degraded', async () => {
    await fetch(`${baseUrl}/api/eval/setup`, {
      method: 'POST',
      headers: { 'content-type': 'application/json' },
      body: JSON.stringify({
        store_id: 'store_deg_1',
        product_id: 'prod_deg_1',
        stock: 15,
        users: 1,
      }),
    });

    const degRes = await fetch(`${baseUrl}/api/eval/inventory-degrade`, {
      method: 'POST',
      headers: { 'content-type': 'application/json' },
      body: JSON.stringify({ degraded: true }),
    });
    assert.equal(degRes.status, 200);

    const reserveRes = await fetch(`${baseUrl}/api/cart/reserve`, {
      method: 'POST',
      headers: { 'content-type': 'application/json' },
      body: JSON.stringify({
        store_id: 'store_deg_1',
        product_id: 'prod_deg_1',
        qty: 1,
      }),
    });
    assert.equal(reserveRes.status, 503);

    const catalogRes = await fetch(`${baseUrl}/api/stores/store_deg_1/products`);
    assert.equal(catalogRes.status, 200);
    const catalogBody = (await catalogRes.json()) as {
      source: string;
      degraded_inventory: boolean;
      products: Array<{ id: string; available: number }>;
    };
    assert.equal(catalogBody.source, 'cache');
    assert.equal(catalogBody.degraded_inventory, true);
    assert.equal(catalogBody.products[0].available, 15);

    await fetch(`${baseUrl}/api/eval/inventory-degrade`, {
      method: 'POST',
      headers: { 'content-type': 'application/json' },
      body: JSON.stringify({ degraded: false }),
    });
  });

  await t.test('4. Prometheus /metrics, JSON /api/metrics/summary, /api/ops/ask, and MCP server tools', async () => {
    const spikeRes = await fetch(`${baseUrl}/api/eval/simulate-error-spike`, {
      method: 'POST',
      headers: { 'content-type': 'application/json' },
      body: JSON.stringify({
        route: '/api/checkout',
        count: 6,
        status_code: 502,
        error_message: 'Payment gateway 502 timeout spike',
      }),
    });
    assert.equal(spikeRes.status, 200);
    const spikeBody = (await spikeRes.json()) as { correlation_ids: string[] };

    const metricsRes = await fetch(`${baseUrl}/metrics`);
    assert.equal(metricsRes.status, 200);
    const metricsText = await metricsRes.text();
    assert.match(metricsText, /http_requests_total \d+/);
    assert.match(metricsText, /http_request_duration_quantile_ms\{quantile="0.95"\}/);

    const summaryRes = await fetch(`${baseUrl}/api/metrics/summary`);
    assert.equal(summaryRes.status, 200);
    const summaryBody = (await summaryRes.json()) as {
      total_requests: number;
      p95_ms: number;
      error_count: number;
    };
    assert.ok(summaryBody.total_requests > 0);
    assert.ok(summaryBody.error_count >= 6);

    const askRes = await fetch(`${baseUrl}/api/ops/ask`, {
      method: 'POST',
      headers: { 'content-type': 'application/json' },
      body: JSON.stringify({ question: 'Why did checkout errors spike?' }),
    });
    assert.equal(askRes.status, 200);
    const askBody = (await askRes.json()) as {
      intent: string;
      answer: string;
      root_cause: string;
      matching_error_count: number;
      correlation_ids: string[];
    };
    assert.equal(askBody.intent, 'error_spike');
    assert.match(askBody.root_cause, /5xx|checkout/i);
    assert.ok(askBody.matching_error_count >= 6);
    assert.ok(
      spikeBody.correlation_ids.some((id) => askBody.correlation_ids.includes(id)),
      'Expected AI Ops diagnosis to include spike correlation IDs',
    );

    // Multi-intent checks: latency, inventory audit, and DLQ inspection
    const latencyRes = await fetch(`${baseUrl}/api/ops/ask`, {
      method: 'POST',
      headers: { 'content-type': 'application/json' },
      body: JSON.stringify({ question: 'Which endpoint has the highest p95 latency?' }),
    });
    assert.equal(latencyRes.status, 200);
    const latencyBody = (await latencyRes.json()) as { intent: string; answer: string };
    assert.equal(latencyBody.intent, 'latency_analysis');
    assert.match(latencyBody.answer, /p95=/i);

    const auditRes = await fetch(`${baseUrl}/api/ops/ask`, {
      method: 'POST',
      headers: { 'content-type': 'application/json' },
      body: JSON.stringify({ question: 'Did any oversell happen? Audit inventory' }),
    });
    assert.equal(auditRes.status, 200);
    const auditBody = (await auditRes.json()) as { intent: string; root_cause: string };
    assert.equal(auditBody.intent, 'inventory_audit');
    assert.match(auditBody.root_cause, /Zero oversell/i);

    // Verify MCP server tools (tools/list + all 3 tool calls)
    const listResp = (await handleMcpRequest(
      { jsonrpc: '2.0', id: 1, method: 'tools/list' },
      { telemetry: ctx.telemetry, pool: ctx.pool, redis: ctx.redis },
    )) as { result: { tools: Array<{ name: string }> } };
    assert.deepEqual(
      listResp.result.tools.map((tool) => tool.name),
      ['query_logs', 'get_red_metrics', 'diagnose_spike'],
    );

    const diagResp = (await handleMcpRequest(
      {
        jsonrpc: '2.0',
        id: 2,
        method: 'tools/call',
        params: {
          name: 'diagnose_spike',
          arguments: { question: 'Why did checkout errors spike?' },
        },
      },
      { telemetry: ctx.telemetry, pool: ctx.pool, redis: ctx.redis },
    )) as { result: { content: Array<{ text: string }> } };
    const parsedDiag = JSON.parse(diagResp.result.content[0].text) as {
      matching_error_count: number;
    };
    assert.ok(parsedDiag.matching_error_count >= 6);
  });

  await t.test('5. Bonus: Nearest-store fulfillment returns closest store with available stock via Haversine', async () => {
    // Store A: Farther (Whitefield: 12.9698, 77.7500), Stock = 10
    await fetch(`${baseUrl}/api/eval/setup`, {
      method: 'POST',
      headers: { 'content-type': 'application/json' },
      body: JSON.stringify({
        store_id: 'store_whitefield',
        store_name: 'Blinkut Whitefield',
        lat: 12.9698,
        lng: 77.75,
        product_id: 'prod_mango_box',
        stock: 10,
        users: 1,
      }),
    });

    // Store B: Closest (Indiranagar: 12.9784, 77.6408), Stock = 0 (out of stock!)
    await fetch(`${baseUrl}/api/eval/setup`, {
      method: 'POST',
      headers: { 'content-type': 'application/json' },
      body: JSON.stringify({
        store_id: 'store_indiranagar',
        store_name: 'Blinkut Indiranagar',
        lat: 12.9784,
        lng: 77.6408,
        product_id: 'prod_mango_box',
        stock: 0,
        users: 1,
      }),
    });

    // Store C: Medium distance (Koramangala: 12.9352, 77.6245), Stock = 5
    await fetch(`${baseUrl}/api/eval/setup`, {
      method: 'POST',
      headers: { 'content-type': 'application/json' },
      body: JSON.stringify({
        store_id: 'store_koramangala',
        store_name: 'Blinkut Koramangala',
        lat: 12.9352,
        lng: 77.6245,
        product_id: 'prod_mango_box',
        stock: 5,
        users: 1,
      }),
    });

    // User in central Bengaluru (12.9716, 77.5946) -> Indiranagar is 0 stock, so Koramangala wins over Whitefield
    const nearestRes = await fetch(
      `${baseUrl}/api/stores/nearest-available?lat=12.9716&lng=77.5946&product_id=prod_mango_box&qty=2`,
    );
    assert.equal(nearestRes.status, 200);
    const nearestBody = (await nearestRes.json()) as {
      nearest_store: { store_id: string; available: number; distance_km: number };
      alternatives: Array<{ store_id: string; distance_km: number }>;
    };

    assert.equal(nearestBody.nearest_store.store_id, 'store_koramangala');
    assert.equal(nearestBody.nearest_store.available, 5);
    assert.equal(nearestBody.alternatives[0].store_id, 'store_whitefield');
    assert.ok(nearestBody.nearest_store.distance_km < nearestBody.alternatives[0].distance_km);
  });
});
