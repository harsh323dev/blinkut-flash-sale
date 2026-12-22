import fs from 'node:fs';
import path from 'node:path';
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

const MIME_TYPES: Record<string, string> = {
  '.html': 'text/html; charset=utf-8',
  '.js': 'application/javascript; charset=utf-8',
  '.css': 'text/css; charset=utf-8',
  '.json': 'application/json; charset=utf-8',
  '.svg': 'image/svg+xml',
  '.png': 'image/png',
  '.ico': 'image/x-icon',
};

function registerFrontendStaticRoutes(app: FastifyInstance): void {
  const candidates = [
    path.resolve(process.cwd(), 'frontend/dist'),
    path.resolve(__dirname, '../frontend/dist'),
  ];
  const distDir = candidates.find((dir) => fs.existsSync(path.join(dir, 'index.html')));

  if (!distDir) {
    app.get('/', async (_req, reply) =>
      reply.code(200).send({
        service: 'blinkut-unified-gateway',
        message: 'Frontend bundle not built yet. Run npm run build:frontend.',
      }),
    );
    return;
  }

  const indexHtml = fs.readFileSync(path.join(distDir, 'index.html'), 'utf8');

  app.get('/', async (_req, reply) => {
    return reply.code(200).header('Content-Type', 'text/html; charset=utf-8').send(indexHtml);
  });

  app.get('/assets/*', async (request, reply) => {
    const relPath = (request.params as { '*': string })['*'] ?? '';
    const safePath = path.normalize(relPath).replace(/^(\.\.(\/|\\|$))+/, '');
    const fullPath = path.join(distDir, 'assets', safePath);

    if (!fullPath.startsWith(path.join(distDir, 'assets')) || !fs.existsSync(fullPath)) {
      return reply.code(404).send({ error: 'NotFound', message: 'Asset not found' });
    }

    const ext = path.extname(fullPath).toLowerCase();
    const mime = MIME_TYPES[ext] ?? 'application/octet-stream';
    const content = fs.readFileSync(fullPath);
    return reply.code(200).header('Content-Type', mime).send(content);
  });
}

/**
 * Build the unified API gateway + background workers on a single Fastify server
 * (default http://localhost:3000) serving all M1-M7, G1-G2, Bonus routes, and Frontend UI.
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
      'GET /',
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

  registerFrontendStaticRoutes(app);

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
  await app.listen({ port: listenPort, host: '0.0.0.0', backlog: 1024 });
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
