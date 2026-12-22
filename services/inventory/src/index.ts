import {
  createLogger,
  createPgPool,
  createRedisClient,
  ensureDatabaseSchemas,
  loadConfig,
  startOutboxRelay,
} from '@blinkut/shared';
import { buildInventoryApp } from './app';
import { startTtlSweeper } from './sweeper';

async function main(): Promise<void> {
  const config = loadConfig();
  const logger = createLogger('inventory');
  const pool = createPgPool(config.databaseUrl);
  const redis = createRedisClient(config.redisUrl);

  await ensureDatabaseSchemas(pool);

  const sweeper = startTtlSweeper(pool, logger, config.ttlSweeperIntervalMs);
  const relay = startOutboxRelay(
    pool,
    redis,
    ['inventory'],
    logger,
    config.outboxPollIntervalMs,
    config.streamShards,
  );
  const app = buildInventoryApp({
    pool,
    redis,
    logger,
    enableEvalHooks: config.enableEvalHooks,
    reservationTtlSeconds: config.reservationTtlSeconds,
    jwtSecret: config.jwtSecret,
  });

  await app.listen({ port: config.inventoryPort, host: '0.0.0.0' });
  logger.info({ port: config.inventoryPort }, 'Inventory service listening');

  const shutdown = async () => {
    logger.info('Shutting down inventory service');
    sweeper.stop();
    relay.stop();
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
