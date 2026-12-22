import {
  createLogger,
  createPgPool,
  createRedisClient,
  ensureDatabaseSchemas,
  loadConfig,
} from '@blinkut/shared';
import { buildWorkerApp } from './app';
import { startWorkerLoop } from './consumer';

async function main(): Promise<void> {
  const config = loadConfig();
  const logger = createLogger('worker');
  const pool = createPgPool(config.databaseUrl);
  const redis = createRedisClient(config.redisUrl);

  await ensureDatabaseSchemas(pool);

  const workerLoop = startWorkerLoop(pool, redis, logger, {
    consumerName: `worker-${process.pid}`,
    streamShards: config.streamShards,
    maxRetries: config.workerMaxRetries,
  });

  const app = buildWorkerApp({
    pool,
    redis,
    logger,
    streamShards: config.streamShards,
  });

  await app.listen({ port: config.workerPort, host: '0.0.0.0' });
  logger.info({ port: config.workerPort }, 'Worker & DLQ Admin service listening');

  const shutdown = async () => {
    logger.info('Shutting down worker service');
    await workerLoop.stop();
    await app.close();
    await redis.quit();
    await pool.end();
    process.exit(0);
  };

  process.on('SIGINT', shutdown);
  process.on('SIGTERM', shutdown);
}

main().catch((err) => {
  console.error(err);
  process.exit(1);
});
