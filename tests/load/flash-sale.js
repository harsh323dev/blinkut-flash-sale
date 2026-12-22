import http from 'k6/http';
import { check, sleep } from 'k6';
import { Counter, Rate, Trend } from 'k6/metrics';

const BASE_URL = __ENV.BASE_URL || 'http://localhost:3000';
const STORE_ID = __ENV.STORE_ID || 'store_k6_1';
const PRODUCT_ID = __ENV.PRODUCT_ID || 'prod_k6_1';
const INITIAL_STOCK = Number(__ENV.FLASH_STOCK || 50);
const USER_COUNT = Number(__ENV.FLASH_USERS || 250);

const reserveOk = new Counter('reserve_success_total');
const reserveConflict = new Counter('reserve_conflict_409_total');
const checkoutOk = new Counter('checkout_success_total');
const serverErrors = new Rate('http_5xx_error_rate');
const reserveLatency = new Trend('reserve_latency_ms');
const checkoutLatency = new Trend('checkout_latency_ms');

export const options = {
  scenarios: {
    flash_spike: {
      executor: 'shared-iterations',
      vus: 50,
      iterations: USER_COUNT,
      maxDuration: '60s',
    },
  },
  thresholds: {
    http_5xx_error_rate: ['rate<0.01'],
    http_req_duration: ['p(95)<500'],
  },
};

export function setup() {
  const res = http.post(
    `${BASE_URL}/api/eval/setup`,
    JSON.stringify({
      store_id: STORE_ID,
      product_id: PRODUCT_ID,
      stock: INITIAL_STOCK,
      users: USER_COUNT,
    }),
    { headers: { 'Content-Type': 'application/json' } },
  );

  check(res, { 'eval/setup 200': (r) => r.status === 200 });
  const body = res.json();
  return { users: body.users };
}

export default function (data) {
  const idx = (__VU * 1000 + __ITER) % data.users.length;
  const user = data.users[idx];

  const rRes = http.post(
    `${BASE_URL}/api/cart/reserve`,
    JSON.stringify({
      store_id: STORE_ID,
      product_id: PRODUCT_ID,
      qty: 1,
    }),
    {
      headers: {
        'Content-Type': 'application/json',
        Authorization: `Bearer ${user.token}`,
      },
    },
  );

  reserveLatency.add(rRes.timings.duration);
  serverErrors.add(rRes.status >= 500);

  if (rRes.status === 200) {
    reserveOk.add(1);
    const reservationId = rRes.json('reservation_id');

    const cRes = http.post(
      `${BASE_URL}/api/checkout`,
      JSON.stringify({ reservation_id: reservationId, simulate_payment: 'succeed' }),
      {
        headers: {
          'Content-Type': 'application/json',
          Authorization: `Bearer ${user.token}`,
          'Idempotency-Key': `k6-${user.id}-${reservationId}`,
        },
      },
    );

    checkoutLatency.add(cRes.timings.duration);
    serverErrors.add(cRes.status >= 500);
    if (cRes.status === 200) {
      checkoutOk.add(1);
    }
  } else if (rRes.status === 409) {
    reserveConflict.add(1);
  }
}

export function teardown() {
  sleep(1.5);
  const catRes = http.get(`${BASE_URL}/api/stores/${STORE_ID}/products`);
  const catBody = catRes.json();
  const prod = (catBody.products || []).find((p) => p.id === PRODUCT_ID);
  const remaining = prod ? prod.available + prod.reserved : 0;
  const soldOrReserved = INITIAL_STOCK - (prod ? prod.available : 0);
  const oversellCount = Math.max(0, soldOrReserved - INITIAL_STOCK);

  console.log(
    JSON.stringify({
      store_id: STORE_ID,
      product_id: PRODUCT_ID,
      initial_stock: INITIAL_STOCK,
      final_catalog_available: prod ? prod.available : null,
      final_catalog_reserved: prod ? prod.reserved : null,
      remaining_check: remaining,
      oversell_count: oversellCount,
    }),
  );

  if (oversellCount !== 0) {
    throw new Error(`Oversell detected! oversell_count=${oversellCount}`);
  }
}
