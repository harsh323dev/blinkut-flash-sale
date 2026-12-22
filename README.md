# Blinkut Flash Sale — Zero-Oversell Festival Spike Backend

High-concurrency flash-sale inventory and checkout backend built with **Node.js 20, TypeScript, Fastify, PostgreSQL 16, and Redis 7**. Engineered for **zero oversell** under festival traffic spikes using atomic database row locks, Checkout Saga + HMAC-SHA256 webhooks, Transactional Outbox, sharded Redis Streams, DLQ replay, sliding-window spike protection, Prometheus RED metrics, and an AI Ops Copilot + MCP server.

---

## Live Demo & Dashboard

When running the unified server (`http://localhost:3000` or your Render deployment URL), open `/` in any browser (including incognito) for the **4-tab Control Plane UI**:

1. **Flash Sale Demo** — Seed stock (`POST /api/eval/setup`), join waiting room, reserve stock, run idempotent checkout (`succeed` / `fail` / `timeout`), and observe live catalog cache updates.
2. **Observability & RED Metrics** — Live RPS, error rate, p95 latency, DLQ depth, and structured logs with `X-Correlation-ID`.
3. **AI Ops Copilot** — Natural-language incident diagnosis (`POST /api/ops/ask`) with one-click spike simulation and preset RCA query.
4. **DLQ Inspector & Replay** — Inspect poisoned events in `events:dlq` and replay them cleanly.

---

## Local Setup

### Prerequisites
- Node.js 20+
- Docker & Docker Compose (for PostgreSQL 16 + Redis 7)

### Quickstart

```bash
cp .env.example .env
docker compose up -d
npm install
npm --prefix frontend install
npm run build:frontend
npm run build
npm run dev
```

On Windows PowerShell, use `npm.cmd` if script execution policy blocks bare `npm`:
```powershell
npm.cmd install
npm.cmd --prefix frontend install
npm.cmd run build:frontend
npm.cmd run dev
```

All services and the frontend dashboard are now served on **`http://localhost:3000`** (individual services can also run standalone via `npm run dev:catalog`, `dev:inventory`, `dev:checkout`, `dev:worker`).

See [.env.example](.env.example) for all configuration variables (`ENABLE_EVAL_HOOKS`, `WEBHOOK_SECRET`, `JWT_SECRET`, `INTERNAL_SERVICE_KEY`, `DATABASE_URL`, `REDIS_URL`, `RESERVATION_TTL_SECONDS`, rate limits, and optional `GEMINI_API_KEY` / `GROQ_API_KEY`).

---

## Ready-to-Run API Walkthrough (`curl`)

### 1. Seed Stock & Provision Test JWTs (`POST /api/eval/setup`)
```bash
curl -s -X POST http://localhost:3000/api/eval/setup \
  -H "Content-Type: application/json" \
  -d '{"store_id":"store_1","product_id":"prod_1","stock":10,"users":3}'
```
Save a returned `token` as `TOKEN`.

### 2. Read CQRS Catalog (`GET /api/stores/:storeId/products`)
```bash
curl -s http://localhost:3000/api/stores/store_1/products
```

### 3. Reserve Inventory Atomically (`POST /api/cart/reserve`)
```bash
curl -s -X POST http://localhost:3000/api/cart/reserve \
  -H "Content-Type: application/json" \
  -H "Authorization: Bearer $TOKEN" \
  -d '{"store_id":"store_1","product_id":"prod_1","qty":1}'
```
Save `reservation_id` as `RES_ID`.

### 4. Initiate Idempotent Checkout (`POST /api/checkout`)
```bash
curl -s -X POST http://localhost:3000/api/checkout \
  -H "Content-Type: application/json" \
  -H "Authorization: Bearer $TOKEN" \
  -H "Idempotency-Key: order-key-001" \
  -d "{\"reservation_id\":\"$RES_ID\",\"simulate_payment\":\"manual\"}"
```
Save `id` as `ORDER_ID`.

### 5. Deliver HMAC-Signed Payment Webhook (`POST /api/payments/webhook`)
```bash
BODY="{\"event_id\":\"evt_1\",\"order_id\":\"$ORDER_ID\",\"status\":\"SUCCEEDED\",\"provider_ref\":\"pay_123\"}"
TS=$(date +%s)
SIG=$(node -e "const c=require('crypto'); process.stdout.write(c.createHmac('sha256','whsec_aiopen_r2_test').update('${TS}.'+process.argv[1]).digest('hex'))" "$BODY")
curl -s -X POST http://localhost:3000/api/payments/webhook \
  -H "Content-Type: application/json" \
  -H "X-Signature: t=$TS,v1=$SIG" \
  -d "$BODY"
```

### 6. Check Confirmed Order (`GET /api/orders/:id`)
```bash
curl -s "http://localhost:3000/api/orders/$ORDER_ID"
```

### Additional Endpoints
- **Waiting Room:** `POST /api/waiting-room/join` & `GET /api/waiting-room/status/:token`
- **Nearest Store Fallback:** `GET /api/stores/nearest-available?lat=12.9716&lng=77.5946&product_id=prod_1&qty=1`
- **Prometheus & RED Metrics:** `GET /metrics` & `GET /api/metrics/summary`
- **AI Ops Copilot:** `POST /api/ops/ask` with `{"question":"Why did checkout errors spike?"}`
- **DLQ Admin:** `GET /api/admin/dlq`, `POST /api/admin/dlq/replay`, `POST /api/admin/events/replay`

---

## Feature Status Checklist

| ID | Requirement | Status | Implementation |
| :--- | :--- | :--- | :--- |
| **M1** | Monorepo, Postgres schemas, OpenAPI/event contracts & Catalog CQRS | Done | [openapi.yaml](docs/openapi.yaml), [events.md](docs/events.md), [services/catalog](services/catalog/src/app.ts) |
| **M2** | Zero-oversell atomic locking, TTL sweeper & `/api/eval/setup` | Done | [services/inventory/src/app.ts](services/inventory/src/app.ts), [sweeper.ts](services/inventory/src/sweeper.ts) |
| **M3** | Checkout Saga, strict `Idempotency-Key`, HMAC-SHA256 webhooks | Done | [services/checkout/src/app.ts](services/checkout/src/app.ts), [hmac.ts](services/checkout/src/hmac.ts) |
| **M4** | Transactional Outbox + product-sharded Redis Streams worker | Done | [packages/shared/src/outbox.ts](packages/shared/src/outbox.ts), [services/worker/src/consumer.ts](services/worker/src/consumer.ts) |
| **M5** | Sliding-window `429` + `Retry-After`, Waiting Room, CQRS degradation | Done | [src/spike-protection.ts](src/spike-protection.ts) |
| **M6** | Load test suite (k6 + Node runner) verifying `oversell_count === 0` | Done | [tests/load/flash-sale.js](tests/load/flash-sale.js), [tests/load/node-load.ts](tests/load/node-load.ts) |
| **M7** | Prometheus RED `/metrics`, AI Ops `/api/ops/ask`, MCP server | Done | [services/ops-mcp/src/telemetry.ts](services/ops-mcp/src/telemetry.ts), [ops-copilot.ts](services/ops-mcp/src/ops-copilot.ts), [mcp.ts](services/ops-mcp/src/mcp.ts) |
| **G1** | Chaos test killing/restarting Redis Streams worker mid-flow | Done | [tests/chaos/kill-consumer.ts](tests/chaos/kill-consumer.ts) |
| **G2** | Dead-Letter Queue (`events:dlq`) & admin replay endpoints | Done | [services/worker/src/app.ts](services/worker/src/app.ts) |
| **Bonus** | Geospatial nearest-store fulfillment + Kubernetes manifests + Live UI | Done | [services/catalog/src/app.ts](services/catalog/src/app.ts), [k8s/](k8s/deployment.yaml), [frontend/](frontend/src/App.tsx) |

---

## Verification & Load Test Results

> **Note:** Local benchmark numbers below were captured on Windows Docker (Postgres 16 + Redis 7) via `npm.cmd run test:load:node`. Update these numbers after deploying to Render + Neon + Upstash if running a remote k6 benchmark.

| Test Suite | Scenario | Key Metrics | Result |
| :--- | :--- | :--- | :--- |
| `npm run test:inventory` | 100 concurrent reserves on 20 stock + TTL expiry | 20 `200`, 80 `409`, `available=0`, **`oversell=0`** | **3/3 Passed** |
| `npm run test:e2e` | CQRS, Idempotency, HMAC, Saga fail/timeout, Outbox, DLQ | All assertions verified on `localhost:3000` | **6/6 Passed** |
| `npm run test:m5m7` | `429 + Retry-After`, Waiting Room, degraded catalog, RED/MCP, Haversine | All assertions verified | **6/6 Passed** |
| `npm run test:load:node` | 60 concurrent VUs, 300 buyers vs 50 stock (`350` reqs) | **223.87 RPS**, `p50=190.5ms`, `p95=713.64ms`, `p99=938.37ms`, **0% 5xx**, **`oversell=0`** | **Passed** |
| `npm run test:chaos` | Worker killed mid-flow across 4 orders, then restarted | `lost_events=0`, catalog recovered `18 -> 12` matching DB truth | **Passed** |

---

## Free-Tier Deployment (Render + Neon + Upstash)

1. Provision a free PostgreSQL 16 database on **Neon** and a free Redis instance on **Upstash**.
2. Push this repository to GitHub and create a new **Blueprint** on **Render** using [render.yaml](render.yaml) (which builds [Dockerfile](Dockerfile)).
3. Supply `DATABASE_URL` (Neon) and `REDIS_URL` (Upstash) in Render environment variables; `ENABLE_EVAL_HOOKS=true` and `WEBHOOK_SECRET=whsec_aiopen_r2_test` are pre-configured.

---

## AI Usage Log

- **Architecture & Scaffolding:** Used AI assistance to scaffold the TypeScript monorepo, Fastify route handlers, React dashboard, and documentation templates.
- **Verification & Bug Fixes:** Every module was compiled (`tsc`), typechecked, and exercised against real Docker PostgreSQL 16 and Redis 7 containers. During load testing (`test:load:node`), concurrent webhook callbacks initially triggered a connection-pool deadlock inside `POST /api/payments/webhook` because a DB transaction was held open across internal inventory HTTP calls; this was diagnosed from logs and fixed by executing the idempotent inventory HTTP transition before opening the checkout DB transaction.
