import path from 'node:path';
import dotenv from 'dotenv';

dotenv.config({ path: path.resolve(process.cwd(), '.env') });

export interface AppConfig {
  nodeEnv: string;
  port: number;
  catalogPort: number;
  inventoryPort: number;
  checkoutPort: number;
  workerPort: number;
  enableEvalHooks: boolean;
  webhookSecret: string;
  jwtSecret: string;
  internalServiceKey: string;
  databaseUrl: string;
  redisUrl: string;
  reservationTtlSeconds: number;
  ttlSweeperIntervalMs: number;
  outboxPollIntervalMs: number;
  workerMaxRetries: number;
  streamShards: number;
  catalogServiceUrl: string;
  inventoryServiceUrl: string;
  checkoutServiceUrl: string;
  workerServiceUrl: string;
  paymentWebhookUrl: string;
}

export function loadConfig(): AppConfig {
  return {
    nodeEnv: process.env.NODE_ENV ?? 'development',
    port: Number(process.env.PORT ?? 3000),
    catalogPort: Number(process.env.CATALOG_PORT ?? 3001),
    inventoryPort: Number(process.env.INVENTORY_PORT ?? 3002),
    checkoutPort: Number(process.env.CHECKOUT_PORT ?? 3003),
    workerPort: Number(process.env.WORKER_PORT ?? 3004),
    enableEvalHooks: (process.env.ENABLE_EVAL_HOOKS ?? 'false').toLowerCase() === 'true',
    webhookSecret: process.env.WEBHOOK_SECRET ?? 'whsec_aiopen_r2_test',
    jwtSecret: process.env.JWT_SECRET ?? 'blinkut_flash_sale_dev_jwt_secret_2026',
    internalServiceKey: process.env.INTERNAL_SERVICE_KEY ?? 'blinkut_internal_service_key_2026',
    databaseUrl:
      process.env.DATABASE_URL ??
      'postgresql://postgres:postgres@localhost:5432/blinkut_flash_sale',
    redisUrl: process.env.REDIS_URL ?? 'redis://localhost:6379',
    reservationTtlSeconds: Number(process.env.RESERVATION_TTL_SECONDS ?? 300),
    ttlSweeperIntervalMs: Number(process.env.TTL_SWEEPER_INTERVAL_MS ?? 1000),
    outboxPollIntervalMs: Number(process.env.OUTBOX_POLL_INTERVAL_MS ?? 200),
    workerMaxRetries: Number(process.env.WORKER_MAX_RETRIES ?? 3),
    streamShards: Number(process.env.STREAM_SHARDS ?? 8),
    catalogServiceUrl: process.env.CATALOG_SERVICE_URL ?? 'http://localhost:3001',
    inventoryServiceUrl: process.env.INVENTORY_SERVICE_URL ?? 'http://localhost:3002',
    checkoutServiceUrl: process.env.CHECKOUT_SERVICE_URL ?? 'http://localhost:3003',
    workerServiceUrl: process.env.WORKER_SERVICE_URL ?? 'http://localhost:3004',
    paymentWebhookUrl:
      process.env.PAYMENT_WEBHOOK_URL ?? 'http://localhost:3000/api/payments/webhook',
  };
}
