import {
  createLogger,
  createPgPool,
  createRedisClient,
  ensureDatabaseSchemas,
  loadConfig,
  startOutboxRelay,
} from '@blinkut/shared';
import { buildCheckoutApp } from './app';

async function main(): Promise<void> {
  const config = loadConfig();
  const logger = createLogger('checkout');
  const pool = createPgPool(config.databaseUrl);
  const redis = createRedisClient(config.redisUrl);

  await ensureDatabaseSchemas(pool);

  const relay = startOutboxRelay(
    pool,
    redis,
    ['checkout'],
    logger,
    config.outboxPollIntervalMs,
    config.streamShards,
  );

  const app = buildCheckoutApp({
    pool,
    logger,
    webhookSecret: config.webhookSecret,
    internalServiceKey: config.internalServiceKey,
    inventoryServiceUrl: config.inventoryServiceUrl,
    paymentWebhookUrl: config.paymentWebhookUrl,
  });

  await app.listen({ port: config.checkoutPort, host: '0.0.0.0' });
  logger.info({ port: config.checkoutPort }, 'Checkout Saga service listening');

  const shutdown = async () => {
    logger.info('Shutting down checkout service');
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
