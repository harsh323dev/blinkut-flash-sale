# Domain Event Contracts

All domain events are written atomically to PostgreSQL `outbox_events` in the same transaction as the state mutation (**Transactional Outbox**, no dual writes) and relayed asynchronously to Redis Streams.

## Transport & Ordering Guarantees

- **Stream Sharding**: Events are published to `events:domain:{shard}` where `shard = fnv1a_32(product_id) % STREAM_SHARDS` (default `8`). This guarantees strict FIFO ordering per `product_id` while allowing horizontal scaling across shards.
- **Consumer Group**: `catalog-workers` consumes shards using `XREADGROUP` and acknowledges only after idempotent persistence + cache update (`XACK`).
- **Deduplication**: Consumers record `event_id` in `worker.processed_events` (`PRIMARY KEY (event_id)`) inside PostgreSQL so duplicate deliveries are safely ignored.
- **Dead-Letter Queue**: Events failing more than `WORKER_MAX_RETRIES` (default `3`) are routed to `events:dlq`, persisted in `worker.dlq_records`, and acknowledged on the source shard to prevent head-of-line blocking.

## Common Envelope

Every Redis Stream entry includes the following string fields:

| Field | Type | Description |
| --- | --- | --- |
| `event_id` | UUID string | Globally unique event identifier (idempotency key) |
| `event_type` | string | One of `InventoryReserved`, `InventoryReleased`, `OrderConfirmed`, `OrderFailed` |
| `store_id` | string | Store identifier |
| `product_id` | string | Partition/ordering key |
| `correlation_id` | string | Propagated `X-Correlation-ID` for distributed tracing |
| `occurred_at` | ISO-8601 string | UTC timestamp when the domain transition occurred |
| `payload` | JSON string | Event-specific payload documented below |

---

## 1. `InventoryReserved`

Emitted by `inventory` when stock is atomically decremented from `available` and added to `reserved`.

```json
{
  "event_id": "550e8400-e29b-41d4-a716-446655440001",
  "event_type": "InventoryReserved",
  "store_id": "store_1",
  "product_id": "prod_1",
  "correlation_id": "req-1234",
  "occurred_at": "2026-12-22T10:00:00.000Z",
  "payload": {
    "reservation_id": "7d444840-9dc0-11d1-b245-5ffdce74fad2",
    "user_id": "user_1",
    "store_id": "store_1",
    "product_id": "prod_1",
    "qty": 1,
    "available": 19,
    "reserved": 1,
    "expires_at": "2026-12-22T10:05:00.000Z"
  }
}
```

## 2. `InventoryReleased`

Emitted by `inventory` when reserved stock is returned to `available` (either by Saga compensation or TTL expiry sweeper).

```json
{
  "event_id": "550e8400-e29b-41d4-a716-446655440002",
  "event_type": "InventoryReleased",
  "store_id": "store_1",
  "product_id": "prod_1",
  "correlation_id": "req-1235",
  "occurred_at": "2026-12-22T10:05:01.000Z",
  "payload": {
    "reservation_id": "7d444840-9dc0-11d1-b245-5ffdce74fad2",
    "store_id": "store_1",
    "product_id": "prod_1",
    "qty": 1,
    "reason": "EXPIRED",
    "available": 20,
    "reserved": 0
  }
}
```

`reason` values: `"EXPIRED" | "PAYMENT_FAILED" | "CANCELLED"`

## 3. `OrderConfirmed`

Emitted by `checkout` in the same DB transaction that marks an order `CONFIRMED` upon valid payment webhook receipt.

```json
{
  "event_id": "550e8400-e29b-41d4-a716-446655440003",
  "event_type": "OrderConfirmed",
  "store_id": "store_1",
  "product_id": "prod_1",
  "correlation_id": "req-1236",
  "occurred_at": "2026-12-22T10:01:00.000Z",
  "payload": {
    "order_id": "9b1deb4d-3b7d-4bad-9bdd-2b0d7b3dcb6d",
    "reservation_id": "7d444840-9dc0-11d1-b245-5ffdce74fad2",
    "user_id": "user_1",
    "store_id": "store_1",
    "product_id": "prod_1",
    "qty": 1,
    "available": 19,
    "reserved": 0,
    "payment_provider_ref": "pay_abc123"
  }
}
```

## 4. `OrderFailed`

Emitted by `checkout` in the same DB transaction that marks an order `FAILED` after payment failure or timeout.

```json
{
  "event_id": "550e8400-e29b-41d4-a716-446655440004",
  "event_type": "OrderFailed",
  "store_id": "store_1",
  "product_id": "prod_1",
  "correlation_id": "req-1237",
  "occurred_at": "2026-12-22T10:01:05.000Z",
  "payload": {
    "order_id": "9b1deb4d-3b7d-4bad-9bdd-2b0d7b3dcb6d",
    "reservation_id": "7d444840-9dc0-11d1-b245-5ffdce74fad2",
    "user_id": "user_1",
    "store_id": "store_1",
    "product_id": "prod_1",
    "qty": 1,
    "reason": "PAYMENT_DECLINED"
  }
}
```
