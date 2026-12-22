import Fastify, { type FastifyInstance } from 'fastify';
import type Redis from 'ioredis';
import type { Pool } from 'pg';
import type { Logger } from 'pino';
import {
  createLogger,
  createPgPool,
  createRedisClient,
  ensureDatabaseSchemas,
  loadConfig,
  registerCorrelationIdHook,
  startOutboxRelay,
} from '@blinkut/shared';
import { registerCatalogRoutes } from '../services/catalog/src/app';
import { registerCheckoutRoutes } from '../services/checkout/src/app';
import { registerInventoryRoutes } from '../services/inventory/src/app';
import { startTtlSweeper } from '../services/inventory/src/sweeper';
import { registerWorkerAdminRoutes } from '../services/worker/src/app';
import { ensureConsumerGroups, startWorkerLoop } from '../services/worker/src/consumer';

export interface UnifiedServerContext {
  app: FastifyInstance;
  pool: Pool;
  redis: Redis;
  port: number;
  stopBackgroundJobs: () => Promise<void>;
}

/**
 * Build the unified API gateway + background workers on a single Fastify server
 * (default http://localhost:3000) serving all M1, M2, M3, M4, and G2 routes.
 */
export async function createUnifiedServer(overrides?: {
  port?: number;
  mockPaymentDelayMs?: number;
  ttlSweeperIntervalMs?: number;
  outboxPollIntervalMs?: number;
  workerPollIntervalMs?: number;
}): Promise<UnifiedServerContext> {
  const config = loadConfig();
  const logger: Logger = createLogger('gateway');
  const pool = createPgPool(config.databaseUrl, 30);
  const redis = createRedisClient(config.redisUrl);

  await ensureDatabaseSchemas(pool);
  await ensureConsumerGroups(redis, config.streamShards);

  const app = Fastify({ logger: false });
  registerCorrelationIdHook(app);

  app.get('/health', async () => ({
    status: 'ok',
    service: 'blinkut-unified-gateway',
    routes: [
      'GET /api/stores/:storeId/products',
      'POST /api/eval/setup',
      'POST /api/cart/reserve',
      'POST /api/checkout',
      'POST /api/payments/webhook',
      'GET /api/orders/:id',
      'GET /api/admin/dlq',
      'POST /api/admin/dlq/replay',
      'POST /api/admin/events/replay',
    ],
  }));

  // Dynamic self-URL holder so port:0 tests and port:3000 dev both resolve accurately
  let selfBaseUrl = `http://127.0.0.1:${overrides?.port ?? config.port}`;

  registerCatalogRoutes(app, { pool, redis, logger });
  registerInventoryRoutes(app, {
    pool,
    redis,
    logger,
    enableEvalHooks: config.enableEvalHooks,
    reservationTtlSeconds: config.reservationTtlSeconds,
    jwtSecret: config.jwtSecret,
  });
  registerCheckoutRoutes(app, {
    pool,
    logger,
    webhookSecret: config.webhookSecret,
    internalServiceKey: config.internalServiceKey,
    get inventoryServiceUrl() {
      return selfBaseUrl;
    },
    get paymentWebhookUrl() {
      return `${selfBaseUrl}/api/payments/webhook`;
    },
    mockPaymentDelayMs: overrides?.mockPaymentDelayMs,
  });
  registerWorkerAdminRoutes(app, {
    pool,
    redis,
    logger,
    streamShards: config.streamShards,
  });

  const listenPort = overrides?.port ?? config.port;
  await app.listen({ port: listenPort, host: '0.0.0.0' });
  const address = app.server.address();
  const actualPort = address && typeof address === 'object' ? address.port : listenPort;
  selfBaseUrl = `http://127.0.0.1:${actualPort}`;

  const sweeper = startTtlSweeper(
    pool,
    logger,
    overrides?.ttlSweeperIntervalMs ?? config.ttlSweeperIntervalMs,
  );
  const relay = startOutboxRelay(
    pool,
    redis,
    ['inventory', 'checkout'],
    logger,
    overrides?.outboxPollIntervalMs ?? config.outboxPollIntervalMs,
    config.streamShards,
  );
  const workerLoop = startWorkerLoop(pool, redis, logger, {
    consumerName: `unified-worker-${process.pid}`,
    streamShards: config.streamShards,
    maxRetries: config.workerMaxRetries,
    pollIntervalMs: overrides?.workerPollIntervalMs ?? 100,
  });

  const stopBackgroundJobs = async () => {
    sweeper.stop();
    relay.stop();
    await workerLoop.stop();
  };

  return {
    app,
    pool,
    redis,
    port: actualPort,
    stopBackgroundJobs,
  };
}

if (require.main === module) {
  createUnifiedServer()
    .then((ctx) => {
      console.log(`Blinkut Flash Sale unified gateway listening on http://localhost:${ctx.port}`);

      const shutdown = async () => {
        await ctx.stopBackgroundJobs();
        await ctx.app.close();
        await ctx.redis.quit();
        await ctx.pool.end();
        process.exit(0);
      };

      process.on('SIGINT', shutdown);
      process.on('SIGTERM', shutdown);
    })
    .catch((err) => {
      console.error(err);
      process.exit(1);
    });
}
