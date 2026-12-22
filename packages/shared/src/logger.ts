import { AsyncLocalStorage } from 'node:async_hooks';
import { randomUUID } from 'node:crypto';
import type { FastifyInstance, FastifyReply, FastifyRequest } from 'fastify';
import pino, { type Logger } from 'pino';

export const CORRELATION_ID_HEADER = 'x-correlation-id';

export const correlationStorage = new AsyncLocalStorage<{ correlationId: string }>();

/** Return the active correlation ID from AsyncLocalStorage, if inside a request/job context. */
export function getCorrelationId(): string | undefined {
  return correlationStorage.getStore()?.correlationId;
}

/** Run an async callback within a correlation ID context for structured log propagation. */
export function runWithCorrelationId<T>(correlationId: string, fn: () => T): T {
  return correlationStorage.run({ correlationId }, fn);
}

/** Create a structured JSON Pino logger that automatically injects service name and correlationId. */
export function createLogger(service: string): Logger {
  return pino({
    level: process.env.LOG_LEVEL ?? 'info',
    base: { service },
    timestamp: pino.stdTimeFunctions.isoTime,
    mixin() {
      const correlationId = getCorrelationId();
      return correlationId ? { correlationId } : {};
    },
  });
}

declare module 'fastify' {
  interface FastifyRequest {
    correlationId: string;
  }
}

/** Register Fastify hooks to propagate or generate X-Correlation-ID across requests and logs. */
export function registerCorrelationIdHook(app: FastifyInstance): void {
  app.addHook('onRequest', (request: FastifyRequest, reply: FastifyReply, done) => {
    const incoming = request.headers[CORRELATION_ID_HEADER];
    const correlationId =
      typeof incoming === 'string' && incoming.trim().length > 0
        ? incoming.trim()
        : randomUUID();

    request.correlationId = correlationId;
    reply.header('X-Correlation-ID', correlationId);

    correlationStorage.run({ correlationId }, () => {
      done();
    });
  });
}
