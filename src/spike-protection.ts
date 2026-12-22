import { randomUUID } from 'node:crypto';
import type { FastifyInstance, FastifyReply, FastifyRequest } from 'fastify';
import type Redis from 'ioredis';
import { z } from 'zod';
import { loadConfig, signUserJwt, verifyUserJwt } from '@blinkut/shared';

const SLIDING_WINDOW_LUA = `
local key = KEYS[1]
local now = tonumber(ARGV[1])
local window_ms = tonumber(ARGV[2])
local limit = tonumber(ARGV[3])
local member = ARGV[4]

redis.call('ZREMRANGEBYSCORE', key, '-inf', now - window_ms)
local current = redis.call('ZCARD', key)
if current >= limit then
  local oldest = redis.call('ZRANGE', key, 0, 0, 'WITHSCORES')
  local retry_ms = window_ms
  if oldest[2] then
    retry_ms = math.max(1000, (tonumber(oldest[2]) + window_ms) - now)
  end
  return {0, current, math.ceil(retry_ms / 1000)}
end

redis.call('ZADD', key, now, member)
redis.call('PEXPIRE', key, window_ms)
return {1, current + 1, 0}
`;

export interface RateLimitDecision {
  allowed: boolean;
  count: number;
  limit: number;
  remaining: number;
  retryAfterSeconds: number;
}

/**
 * Execute an atomic Redis sorted-set sliding-window rate limit check.
 */
export async function checkSlidingWindowRateLimit(
  redis: Redis,
  key: string,
  limit: number,
  windowSeconds: number,
): Promise<RateLimitDecision> {
  const nowMs = Date.now();
  const windowMs = Math.max(1, windowSeconds) * 1000;
  const member = `${nowMs}-${randomUUID()}`;

  const raw = (await redis.eval(
    SLIDING_WINDOW_LUA,
    1,
    key,
    String(nowMs),
    String(windowMs),
    String(limit),
    member,
  )) as [number, number, number];

  const allowed = Number(raw[0]) === 1;
  const count = Number(raw[1]);
  const retryAfterSeconds = Math.max(1, Number(raw[2] || 1));

  return {
    allowed,
    count,
    limit,
    remaining: Math.max(0, limit - count),
    retryAfterSeconds: allowed ? 0 : retryAfterSeconds,
  };
}

export interface SpikeProtectionOptions {
  rateLimitEnabled?: boolean;
  rateLimitWindowSeconds?: number;
  rateLimitReserveMax?: number;
  rateLimitCheckoutMax?: number;
  waitingRoomActiveSlots?: number;
  waitingRoomAdmitPerSec?: number;
  enableEvalHooks?: boolean;
  jwtSecret?: string;
}

export interface InventoryCircuitState {
  isDegraded: () => boolean;
  setDegraded: (degraded: boolean) => void;
}

const joinWaitingRoomSchema = z
  .object({
    store_id: z.string().min(1).optional(),
    product_id: z.string().min(1).optional(),
    user_id: z.string().min(1).optional(),
  })
  .optional();

/**
 * Register M5 Spike Protection:
 * 1. Redis sliding-window rate limiter on /api/cart/reserve and /api/checkout (429 + Retry-After)
 * 2. Flash Sale Waiting Room (/api/waiting-room/join & /api/waiting-room/status/:token)
 * 3. Inventory degradation circuit-breaker toggle for graceful catalog degradation tests
 */
export function registerSpikeProtection(
  app: FastifyInstance,
  redis: Redis,
  options: SpikeProtectionOptions = {},
): InventoryCircuitState {
  const config = loadConfig();
  const rateLimitEnabled = options.rateLimitEnabled ?? config.rateLimitEnabled;
  const windowSeconds = options.rateLimitWindowSeconds ?? config.rateLimitWindowSeconds;
  const reserveMax = options.rateLimitReserveMax ?? config.rateLimitReserveMax;
  const checkoutMax = options.rateLimitCheckoutMax ?? config.rateLimitCheckoutMax;
  const activeSlots = options.waitingRoomActiveSlots ?? config.waitingRoomActiveSlots;
  const admitPerSec = options.waitingRoomAdmitPerSec ?? config.waitingRoomAdmitPerSec;
  const enableEvalHooks = options.enableEvalHooks ?? config.enableEvalHooks;
  const jwtSecret = options.jwtSecret ?? config.jwtSecret;

  let inventoryDegraded = false;

  function resolveClientIdentity(request: FastifyRequest): string {
    const authHeader = request.headers.authorization;
    if (authHeader && authHeader.startsWith('Bearer ')) {
      try {
        const claims = verifyUserJwt(authHeader.slice('Bearer '.length).trim(), jwtSecret);
        return `user:${claims.userId}`;
      } catch {
        // Fallback to IP if token is invalid
      }
    }
    return `ip:${request.ip}`;
  }

  app.addHook('preHandler', async (request: FastifyRequest, reply: FastifyReply) => {
    const route = request.routeOptions?.url ?? request.url.split('?')[0];

    if (route === '/api/cart/reserve' && inventoryDegraded) {
      reply.header('Retry-After', '5');
      return reply.code(503).send({
        error: 'ServiceUnavailable',
        message: 'Inventory service circuit breaker is open; catalog reads remain available',
      });
    }

    if (!rateLimitEnabled) {
      return;
    }

    if (route !== '/api/cart/reserve' && route !== '/api/checkout') {
      return;
    }

    const limit = route === '/api/cart/reserve' ? reserveMax : checkoutMax;
    const identity = resolveClientIdentity(request);
    const key = `rate_limit:${route}:${identity}`;
    const decision = await checkSlidingWindowRateLimit(redis, key, limit, windowSeconds);

    reply.header('X-RateLimit-Limit', String(decision.limit));
    reply.header('X-RateLimit-Remaining', String(decision.remaining));

    if (!decision.allowed) {
      reply.header('Retry-After', String(decision.retryAfterSeconds));
      return reply.code(429).send({
        error: 'TooManyRequests',
        message: 'Spike protection rate limit exceeded; retry after cooldown',
        retry_after_seconds: decision.retryAfterSeconds,
      });
    }
  });

  /** POST /api/waiting-room/join — Queue burst users in Redis Sorted Set */
  app.post('/api/waiting-room/join', async (request, reply) => {
    const parsed = joinWaitingRoomSchema.safeParse(request.body);
    if (!parsed.success) {
      return reply.code(400).send({
        error: 'BadRequest',
        message: 'Invalid waiting room payload',
      });
    }

    const body = parsed.data ?? {};
    const storeId = body.store_id ?? 'store_1';
    const productId = body.product_id ?? 'prod_1';
    const userId = body.user_id ?? `guest_${randomUUID().slice(0, 8)}`;
    const token = randomUUID();
    const joinedAtMs = Date.now();

    const queueKey = `waiting_room:${storeId}:${productId}`;
    const metaKey = `waiting_room:meta:${token}`;

    await redis
      .multi()
      .zadd(queueKey, 'NX', joinedAtMs, token)
      .expire(queueKey, 3600)
      .hset(metaKey, {
        store_id: storeId,
        product_id: productId,
        user_id: userId,
        joined_at_ms: String(joinedAtMs),
      })
      .expire(metaKey, 3600)
      .exec();

    const rank = (await redis.zrank(queueKey, token)) ?? 0;
    const position = rank + 1;
    const admitted = rank < activeSlots;
    const admissionToken = admitted ? signUserJwt(userId, jwtSecret, 600) : null;
    const retryAfterSeconds = admitted
      ? 0
      : Math.max(1, Math.ceil((rank - activeSlots + 1) / Math.max(1, admitPerSec)));

    return reply.code(200).send({
      token,
      store_id: storeId,
      product_id: productId,
      position,
      ahead_of_you: rank,
      status: admitted ? 'ADMITTED' : 'QUEUED',
      admitted,
      admission_token: admissionToken,
      retry_after_seconds: retryAfterSeconds,
    });
  });

  /** GET /api/waiting-room/status/:token — Poll queue rank and admission status */
  app.get<{ Params: { token: string } }>(
    '/api/waiting-room/status/:token',
    async (request, reply) => {
      const { token } = request.params;
      const meta = await redis.hgetall(`waiting_room:meta:${token}`);

      if (!meta || !meta.store_id || !meta.product_id) {
        return reply.code(404).send({
          error: 'NotFound',
          message: 'Waiting room token not found or expired',
        });
      }

      const queueKey = `waiting_room:${meta.store_id}:${meta.product_id}`;
      const rank = await redis.zrank(queueKey, token);
      if (rank === null) {
        return reply.code(404).send({
          error: 'NotFound',
          message: 'Waiting room position expired',
        });
      }

      const joinedAtMs = Number(meta.joined_at_ms ?? Date.now());
      const elapsedSec = Math.max(0, (Date.now() - joinedAtMs) / 1000);
      const effectiveSlots = activeSlots + Math.floor(elapsedSec * admitPerSec);
      const admitted = rank < effectiveSlots;
      const admissionToken = admitted
        ? signUserJwt(meta.user_id || `guest_${token.slice(0, 8)}`, jwtSecret, 600)
        : null;
      const retryAfterSeconds = admitted
        ? 0
        : Math.max(1, Math.ceil((rank - effectiveSlots + 1) / Math.max(1, admitPerSec)));

      return reply.code(200).send({
        token,
        store_id: meta.store_id,
        product_id: meta.product_id,
        position: rank + 1,
        ahead_of_you: rank,
        status: admitted ? 'ADMITTED' : 'QUEUED',
        admitted,
        admission_token: admissionToken,
        retry_after_seconds: retryAfterSeconds,
      });
    },
  );

  /** Eval hook: toggle simulated inventory circuit breaker to prove CQRS catalog isolation */
  app.post('/api/eval/inventory-degrade', async (request, reply) => {
    if (!enableEvalHooks) {
      return reply
        .code(403)
        .send({ error: 'Forbidden', message: 'Evaluation hooks are disabled' });
    }
    const body = (request.body ?? {}) as { degraded?: boolean };
    inventoryDegraded = Boolean(body.degraded);
    return reply.code(200).send({
      inventory_degraded: inventoryDegraded,
    });
  });

  return {
    isDegraded: () => inventoryDegraded,
    setDegraded: (degraded: boolean) => {
      inventoryDegraded = degraded;
    },
  };
}
