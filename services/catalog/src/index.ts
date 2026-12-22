import {
  createLogger,
  createPgPool,
  createRedisClient,
  ensureDatabaseSchemas,
  loadConfig,
} from '@blinkut/shared';
import { buildCatalogApp } from './app';

async function main(): Promise<void> {
  const config = loadConfig();
  const logger = createLogger('catalog');
  const pool = createPgPool(config.databaseUrl);
  const redis = createRedisClient(config.redisUrl);

  await ensureDatabaseSchemas(pool);

  const app = buildCatalogApp({ pool, redis, logger });
  await app.listen({ port: config.catalogPort, host: '0.0.0.0' });
  logger.info({ port: config.catalogPort }, 'Catalog CQRS service listening');

  const shutdown = async () => {
    logger.info('Shutting down catalog service');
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
