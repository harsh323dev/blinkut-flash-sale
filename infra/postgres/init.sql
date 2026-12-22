-- Blinkut Flash Sale: Isolated service schemas inside a single PostgreSQL 16 database

CREATE SCHEMA IF NOT EXISTS catalog;
CREATE SCHEMA IF NOT EXISTS inventory;
CREATE SCHEMA IF NOT EXISTS checkout;
CREATE SCHEMA IF NOT EXISTS worker;

-- ============================================================================
-- CATALOG SCHEMA (CQRS Read Model)
-- ============================================================================
CREATE TABLE IF NOT EXISTS catalog.stores (
  id TEXT PRIMARY KEY,
  name TEXT NOT NULL,
  lat DOUBLE PRECISION NOT NULL,
  lng DOUBLE PRECISION NOT NULL,
  created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS catalog.products (
  id TEXT PRIMARY KEY,
  store_id TEXT NOT NULL,
  name TEXT NOT NULL,
  description TEXT NOT NULL DEFAULT '',
  price_paise INTEGER NOT NULL DEFAULT 0,
  available INTEGER NOT NULL DEFAULT 0,
  reserved INTEGER NOT NULL DEFAULT 0,
  updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_catalog_products_store
  ON catalog.products (store_id);

-- ============================================================================
-- INVENTORY SCHEMA (Source of Truth for Stock & Reservations)
-- ============================================================================
CREATE TABLE IF NOT EXISTS inventory.users (
  id TEXT PRIMARY KEY,
  email TEXT,
  created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS inventory.stock (
  store_id TEXT NOT NULL,
  product_id TEXT NOT NULL,
  available INTEGER NOT NULL CHECK (available >= 0),
  reserved INTEGER NOT NULL DEFAULT 0 CHECK (reserved >= 0),
  sold INTEGER NOT NULL DEFAULT 0 CHECK (sold >= 0),
  updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
  PRIMARY KEY (store_id, product_id)
);

CREATE TABLE IF NOT EXISTS inventory.reservations (
  id UUID PRIMARY KEY,
  store_id TEXT NOT NULL,
  product_id TEXT NOT NULL,
  user_id TEXT NOT NULL,
  qty INTEGER NOT NULL CHECK (qty > 0),
  status TEXT NOT NULL CHECK (status IN ('ACTIVE', 'CONFIRMED', 'RELEASED', 'EXPIRED')),
  expires_at TIMESTAMPTZ NOT NULL,
  created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
  updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_inventory_reservations_expiry
  ON inventory.reservations (status, expires_at);

CREATE TABLE IF NOT EXISTS inventory.outbox_events (
  id UUID PRIMARY KEY,
  aggregate_type TEXT NOT NULL,
  aggregate_id TEXT NOT NULL,
  event_type TEXT NOT NULL,
  store_id TEXT NOT NULL,
  product_id TEXT NOT NULL,
  correlation_id TEXT,
  payload JSONB NOT NULL,
  published_at TIMESTAMPTZ,
  created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_inventory_outbox_unpublished
  ON inventory.outbox_events (created_at)
  WHERE published_at IS NULL;

-- ============================================================================
-- CHECKOUT SCHEMA (Orders, Idempotency & Transactional Outbox)
-- ============================================================================
CREATE TABLE IF NOT EXISTS checkout.orders (
  id UUID PRIMARY KEY,
  user_id TEXT NOT NULL,
  reservation_id UUID NOT NULL,
  store_id TEXT NOT NULL,
  product_id TEXT NOT NULL,
  qty INTEGER NOT NULL CHECK (qty > 0),
  amount_paise INTEGER NOT NULL DEFAULT 0,
  idempotency_key TEXT NOT NULL,
  status TEXT NOT NULL CHECK (status IN ('PENDING', 'CONFIRMED', 'FAILED')),
  payment_provider_ref TEXT,
  failure_reason TEXT,
  created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
  updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
  UNIQUE (user_id, idempotency_key)
);

CREATE INDEX IF NOT EXISTS idx_checkout_orders_reservation
  ON checkout.orders (reservation_id);

CREATE TABLE IF NOT EXISTS checkout.outbox_events (
  id UUID PRIMARY KEY,
  aggregate_type TEXT NOT NULL,
  aggregate_id TEXT NOT NULL,
  event_type TEXT NOT NULL,
  store_id TEXT NOT NULL,
  product_id TEXT NOT NULL,
  correlation_id TEXT,
  payload JSONB NOT NULL,
  published_at TIMESTAMPTZ,
  created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_checkout_outbox_unpublished
  ON checkout.outbox_events (created_at)
  WHERE published_at IS NULL;

-- ============================================================================
-- WORKER SCHEMA (Idempotent Consumer Deduplication & DLQ Audit)
-- ============================================================================
CREATE TABLE IF NOT EXISTS worker.processed_events (
  event_id TEXT PRIMARY KEY,
  event_type TEXT NOT NULL,
  stream_id TEXT NOT NULL,
  product_id TEXT NOT NULL,
  processed_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS worker.dlq_records (
  id UUID PRIMARY KEY,
  stream_id TEXT NOT NULL,
  event_id TEXT NOT NULL,
  event_type TEXT NOT NULL,
  product_id TEXT NOT NULL,
  payload JSONB NOT NULL,
  error_message TEXT NOT NULL,
  attempts INTEGER NOT NULL DEFAULT 1,
  replayed_at TIMESTAMPTZ,
  created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_worker_dlq_unreplayed
  ON worker.dlq_records (created_at)
  WHERE replayed_at IS NULL;
