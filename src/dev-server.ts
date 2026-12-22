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
import { registerOpsRoutes } from '../services/ops-mcp/src/app';
import { TelemetryCollector, registerTelemetryHooks } from '../services/ops-mcp/src/telemetry';
import { registerWorkerAdminRoutes } from '../services/worker/src/app';
import { ensureConsumerGroups, startWorkerLoop } from '../services/worker/src/consumer';
import { type SpikeProtectionOptions, registerSpikeProtection } from './spike-protection';

export interface UnifiedServerContext {
  app: FastifyInstance;
  pool: Pool;
  redis: Redis;
  telemetry: TelemetryCollector;
  port: number;
  pauseWorker: () => Promise<void>;
  resumeWorker: () => void;
  stopBackgroundJobs: () => Promise<void>;
}

/**
 * Build the unified API gateway + background workers on a single Fastify server
 * (default http://localhost:3000) serving all M1-M7, G1-G2, and Bonus routes.
 */
export async function createUnifiedServer(overrides?: {
  port?: number;
  mockPaymentDelayMs?: number;
  ttlSweeperIntervalMs?: number;
  outboxPollIntervalMs?: number;
  workerPollIntervalMs?: number;
  spikeProtection?: SpikeProtectionOptions;
}): Promise<UnifiedServerContext> {
  const config = loadConfig();
  const logger: Logger = createLogger('gateway');
  const pool = createPgPool(config.databaseUrl, 30);
  const redis = createRedisClient(config.redisUrl);

  await ensureDatabaseSchemas(pool);
  await ensureConsumerGroups(redis, config.streamShards);

  const app = Fastify({ logger: false });
  const telemetry = new TelemetryCollector(redis);

  registerCorrelationIdHook(app);
  registerTelemetryHooks(app, telemetry, 'gateway');

  const circuitState = registerSpikeProtection(app, redis, {
    rateLimitEnabled: config.rateLimitEnabled,
    rateLimitWindowSeconds: config.rateLimitWindowSeconds,
    rateLimitReserveMax: config.rateLimitReserveMax,
    rateLimitCheckoutMax: config.rateLimitCheckoutMax,
    waitingRoomActiveSlots: config.waitingRoomActiveSlots,
    waitingRoomAdmitPerSec: config.waitingRoomAdmitPerSec,
    enableEvalHooks: config.enableEvalHooks,
    jwtSecret: config.jwtSecret,
    ...overrides?.spikeProtection,
  });

  app.get('/health', async () => ({
    status: 'ok',
    service: 'blinkut-unified-gateway',
    inventory_degraded: circuitState.isDegraded(),
    routes: [
      'GET /api/stores/:storeId/products',
      'GET /api/stores/nearest-available',
      'POST /api/eval/setup',
      'POST /api/cart/reserve',
      'POST /api/checkout',
      'POST /api/payments/webhook',
      'GET /api/orders/:id',
      'POST /api/waiting-room/join',
      'GET /api/waiting-room/status/:token',
      'GET /metrics',
      'GET /api/metrics/summary',
      'POST /api/ops/ask',
      'GET /api/admin/dlq',
      'POST /api/admin/dlq/replay',
      'POST /api/admin/events/replay',
    ],
  }));

  // Dynamic self-URL holder so port:0 tests and port:3000 dev both resolve accurately
  let selfBaseUrl = `http://127.0.0.1:${overrides?.port ?? config.port}`;

  registerCatalogRoutes(app, {
    pool,
    redis,
    logger,
    isInventoryDegraded: circuitState.isDegraded,
  });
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
  registerOpsRoutes(app, {
    telemetry,
    pool,
    redis,
    enableEvalHooks: config.enableEvalHooks,
    geminiApiKey: config.geminiApiKey,
    groqApiKey: config.groqApiKey,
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

  let workerLoop: { stop: () => Promise<void> } | null = startWorkerLoop(pool, redis, logger, {
    consumerName: `unified-worker-${process.pid}`,
    streamShards: config.streamShards,
    maxRetries: config.workerMaxRetries,
    pollIntervalMs: overrides?.workerPollIntervalMs ?? 100,
  });

  const pauseWorker = async () => {
    if (workerLoop) {
      await workerLoop.stop();
      workerLoop = null;
    }
  };

  const resumeWorker = () => {
    if (!workerLoop) {
      workerLoop = startWorkerLoop(pool, redis, logger, {
        consumerName: `unified-worker-${process.pid}`,
        streamShards: config.streamShards,
        maxRetries: config.workerMaxRetries,
        pollIntervalMs: overrides?.workerPollIntervalMs ?? 100,
      });
    }
  };

  const stopBackgroundJobs = async () => {
    sweeper.stop();
    relay.stop();
    await pauseWorker();
  };

  return {
    app,
    pool,
    redis,
    telemetry,
    port: actualPort,
    pauseWorker,
    resumeWorker,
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
