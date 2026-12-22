# Blinkut Flash Sale — System Architecture

## 1. High-Level Architecture

```mermaid
flowchart TB
  Client["Client / Load Test / Dashboard UI"] --> Gateway["Unified Fastify Gateway (:3000)"]

  subgraph SpikeProtection["Spike Protection (M5)"]
    RL["Redis Sliding-Window Rate Limiter (429 + Retry-After)"]
    WR["Waiting Room Sorted Set (ZADD / ZRANK)"]
    CB["Inventory Circuit Breaker"]
  end

  Gateway --> RL
  Gateway --> WR
  Gateway --> CB

  subgraph Services["Domain Services (Isolated Postgres Schemas)"]
    Catalog["Catalog CQRS Read Service"]
    Inventory["Inventory Service (Atomic Stock + TTL Sweeper)"]
    Checkout["Checkout Saga + HMAC Webhook + Mock Payment"]
    Ops["RED Metrics + AI Ops Copilot + MCP"]
  end

  CB --> Inventory
  Gateway --> Catalog
  Gateway --> Checkout
  Gateway --> Ops

  subgraph Storage["Data & Streaming Layer"]
    PG[("PostgreSQL 16\nschemas: catalog, inventory, checkout, worker")]
    RedisCache[("Redis 7 Cache\ncatalog:store:*:products")]
    Streams["Redis Streams\nevents:domain:0..7 + events:dlq"]
  end

  Catalog --> RedisCache
  Catalog --> PG
  Inventory --> PG
  Checkout --> PG
  Inventory -. "Outbox Relay" .-> Streams
  Checkout -. "Outbox Relay" .-> Streams

  Worker["Idempotent Worker (XREADGROUP / XACK)"] --> Streams
  Worker --> PG
  Worker --> RedisCache
```

---

## 2. Database Schema & Data Model

All four domain boundaries share a single PostgreSQL 16 instance for zero-overhead local/free-tier deployment while enforcing strict logical schema isolation ([init.sql](infra/postgres/init.sql)):

1. **`catalog` schema (CQRS Read Model)**
   - `catalog.stores (id, name, lat, lng)` — store coordinates for Haversine nearest-store fallback.
   - `catalog.products (id, store_id, name, price_paise, available, reserved, updated_at)` — eventually consistent read projection.
2. **`inventory` schema (Strong Consistency Write Source of Truth)**
   - `inventory.users (id, email)`
   - `inventory.stock (store_id, product_id, available CHECK >= 0, reserved CHECK >= 0, sold CHECK >= 0)`
   - `inventory.reservations (id, store_id, product_id, user_id, qty, status, expires_at)` — indexed on `(status, expires_at)` for `FOR UPDATE SKIP LOCKED` TTL sweeps.
   - `inventory.outbox_events` — `InventoryReserved`, `InventoryReleased`.
3. **`checkout` schema (Saga State & Idempotency)**
   - `checkout.orders (..., UNIQUE (user_id, idempotency_key))` — guarantees duplicate checkout retries return the same order without double-charging.
   - `checkout.outbox_events` — `OrderConfirmed`, `OrderFailed`.
4. **`worker` schema (Consumer Deduplication & DLQ Audit)**
   - `worker.processed_events (event_id PRIMARY KEY, ...)` — prevents duplicate projection side effects on at-least-once stream redelivery.
   - `worker.dlq_records (id, stream_id, event_id, event_type, product_id, payload, error_message, attempts, replayed_at)` — audit log for poisoned messages routed to `events:dlq`.

---

## 3. Consistency Model

- **Inventory Writes — Strong Consistency (Linearizable per SKU):**
  `POST /api/cart/reserve` executes a single atomic conditional update (`UPDATE inventory.stock SET available = available - $qty, reserved = reserved + $qty WHERE store_id = $1 AND product_id = $2 AND available >= $qty RETURNING *`) inside a PostgreSQL transaction, backed by `CHECK (available >= 0)`. Overselling is mathematically impossible regardless of concurrency.
- **Catalog Reads — Eventual Consistency (CQRS):**
  `GET /api/stores/:storeId/products` reads from Redis (`catalog:store:{storeId}:products`) with fallback to `catalog.products`. It never calls the `inventory` service at read time, so storefront browsing remains `200 OK` even if inventory is under load or circuit-broken.
- **State Propagation — Transactional Outbox (Zero Dual Writes):**
  Every `inventory` and `checkout` state mutation inserts its domain event into `*.outbox_events` inside the **same** PostgreSQL transaction. Background relays (`FOR UPDATE SKIP LOCKED`) publish events to Redis Streams and set `published_at = NOW()`.

---

## 4. Why Redis Streams Over Kafka / RabbitMQ

1. **Operational Simplicity & Zero Extra Infra:** Redis 7 is already required for the CQRS catalog cache, sliding-window rate limiter, and waiting room sorted sets. Using Redis Streams avoids running ZooKeeper/KRaft + JVM Kafka brokers or Erlang RabbitMQ nodes on constrained free-tier deployments.
2. **Per-Product Ordering via Sharding:** Hashing `product_id` (FNV-1a mod `8`) onto `events:domain:{0..7}` gives Kafka-like partition ordering per SKU so `InventoryReserved` -> `OrderConfirmed` -> `InventoryReleased` for a product never overtake each other.
3. **Consumer Groups + Explicit Ack + DLQ:** `XREADGROUP`, `XACK`, and `events:dlq` provide at-least-once delivery, pending-entry recovery after consumer crashes (proven in `tests/chaos/kill-consumer.ts`), and dead-letter isolation for poisoned payloads.

---

## 5. Key Trade-Offs & What Breaks First at 10x Scale

### Trade-Offs Made
- **Single Postgres Database with 4 Schemas vs 4 Physical DBs:** Cuts operational overhead and works on a single free-tier Neon database while preserving clear schema ownership; easily split into separate databases later because cross-service calls already use internal HTTP APIs and domain events.
- **In-Process Unified Gateway vs Distributed Pods:** `src/dev-server.ts` runs all HTTP routes + background loops in one process for instant local/Render startup, while `/services/*` remain independently runnable microservices and `/k8s` supports horizontal pod scaling.
- **Polling Outbox Relay (50–200ms) vs Debezium CDC:** Simple SQL `FOR UPDATE SKIP LOCKED` polling introduces sub-second eventual consistency lag without requiring logical replication slots.

### What Breaks First at 10x Scale (and Mitigation)
1. **Single Hot-SKU Row Lock Contention in PostgreSQL (`inventory.stock`):**
   At 10x flash-sale burst on **one** SKU (`(store_id, product_id)`), every successful `UPDATE inventory.stock` acquires an exclusive row lock, capping single-row TPS in Postgres (~1,000–3,000 updates/sec) and queueing connections.
   *Mitigation:* Pre-shard hot SKU stock across `N` virtual buckets (e.g., `inventory.stock_buckets` with `bucket_id 0..15`), or gate intake with the Redis Waiting Room + Redis Lua pre-decrement tokens backed by Postgres reconciliation.
2. **PostgreSQL Connection Pool Exhaustion:**
   Each Node worker opening `max=25–30` connections will exhaust Postgres `max_connections` once Kubernetes HPA scales out to 10+ pods.
   *Mitigation:* Place **PgBouncer** (transaction pooling) in front of PostgreSQL and keep outbound HTTP calls strictly outside DB transactions.
3. **Outbox Table Growth & Polling Overhead:**
   At 10x event volume, polling `outbox_events` across many replicas increases index/vacuum pressure.
   *Mitigation:* Partition `outbox_events` by time/archive published rows, or upgrade the relay to PostgreSQL `LISTEN/NOTIFY` / Debezium CDC into Kafka.
