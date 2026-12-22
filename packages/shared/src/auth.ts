import crypto from 'node:crypto';
import type { FastifyReply, FastifyRequest } from 'fastify';
import jwt from 'jsonwebtoken';
import { loadConfig } from './config';

export interface AuthUser {
  sub: string;
  userId: string;
  role?: string;
}

declare module 'fastify' {
  interface FastifyRequest {
    user?: AuthUser;
  }
}

/** Sign a Bearer JWT for a user ID. */
export function signUserJwt(
  userId: string,
  secret = loadConfig().jwtSecret,
  expiresInSeconds = 86400,
): string {
  return jwt.sign({ sub: userId, userId, role: 'customer' }, secret, {
    algorithm: 'HS256',
    expiresIn: expiresInSeconds,
  });
}

/** Verify a Bearer JWT and return normalized AuthUser claims. */
export function verifyUserJwt(
  token: string,
  secret = loadConfig().jwtSecret,
): AuthUser {
  const decoded = jwt.verify(token, secret, { algorithms: ['HS256'] });
  if (typeof decoded === 'string' || !decoded) {
    throw new Error('Invalid JWT payload');
  }
  const userId =
    typeof decoded.userId === 'string'
      ? decoded.userId
      : typeof decoded.sub === 'string'
        ? decoded.sub
        : '';
  if (!userId) {
    throw new Error('JWT missing subject');
  }
  return {
    sub: userId,
    userId,
    role: typeof decoded.role === 'string' ? decoded.role : undefined,
  };
}

function extractBearerToken(request: FastifyRequest): string | null {
  const authHeader = request.headers.authorization;
  if (!authHeader || !authHeader.startsWith('Bearer ')) {
    return null;
  }
  const token = authHeader.slice('Bearer '.length).trim();
  return token.length > 0 ? token : null;
}

/** Fastify preHandler enforcing a valid Bearer JWT in Authorization header. */
export async function requireJwtAuth(
  request: FastifyRequest,
  reply: FastifyReply,
): Promise<void> {
  const token = extractBearerToken(request);
  if (!token) {
    await reply.code(401).send({ error: 'Unauthorized', message: 'Missing Bearer token' });
    return;
  }
  try {
    request.user = verifyUserJwt(token);
  } catch {
    await reply.code(401).send({ error: 'Unauthorized', message: 'Invalid or expired token' });
  }
}

/** Fastify preHandler verifying Bearer JWT when present, without rejecting anonymous calls. */
export async function optionalJwtAuth(
  request: FastifyRequest,
  reply: FastifyReply,
): Promise<void> {
  const token = extractBearerToken(request);
  if (!token) {
    return;
  }
  try {
    request.user = verifyUserJwt(token);
  } catch {
    await reply.code(401).send({ error: 'Unauthorized', message: 'Invalid or expired token' });
  }
}

/** Constant-time string comparison to avoid timing side channels on service keys. */
export function constantTimeEqual(a: string, b: string): boolean {
  const bufA = Buffer.from(a, 'utf8');
  const bufB = Buffer.from(b, 'utf8');
  if (bufA.length !== bufB.length) {
    return false;
  }
  return crypto.timingSafeEqual(bufA, bufB);
}

/** Fastify preHandler enforcing internal service-to-service X-Internal-Service-Key header. */
export async function requireInternalServiceAuth(
  request: FastifyRequest,
  reply: FastifyReply,
): Promise<void> {
  const headerVal = request.headers['x-internal-service-key'];
  const expected = loadConfig().internalServiceKey;
  if (typeof headerVal !== 'string' || !constantTimeEqual(headerVal, expected)) {
    await reply
      .code(403)
      .send({ error: 'Forbidden', message: 'Invalid X-Internal-Service-Key' });
  }
}
