import crypto from 'node:crypto';
import type { FastifyInstance, FastifyRequest } from 'fastify';

export interface RawBodyRequest extends FastifyRequest {
  rawBody?: string;
}

/**
 * Register a Fastify JSON parser that preserves the exact raw request body string
 * for HMAC-SHA256 webhook signature verification.
 */
export function registerRawBodyJsonParser(app: FastifyInstance): void {
  app.removeContentTypeParser('application/json');
  app.addContentTypeParser(
    'application/json',
    { parseAs: 'string' },
    (req, body, done) => {
      const raw = typeof body === 'string' ? body : body.toString('utf8');
      (req as RawBodyRequest).rawBody = raw;
      if (raw.trim().length === 0) {
        done(null, {});
        return;
      }
      try {
        done(null, JSON.parse(raw));
      } catch (err) {
        done(err as Error, undefined);
      }
    },
  );
}

/** Compute `X-Signature` header value: `t=<unix_seconds>,v1=<hex_hmac_sha256>`. */
export function signWebhookPayload(
  rawBody: string,
  secret: string,
  timestampSeconds = Math.floor(Date.now() / 1000),
): string {
  const signedPayload = `${timestampSeconds}.${rawBody}`;
  const hmacHex = crypto.createHmac('sha256', secret).update(signedPayload, 'utf8').digest('hex');
  return `t=${timestampSeconds},v1=${hmacHex}`;
}

export interface SignatureCheckResult {
  valid: boolean;
  reason?: string;
  timestamp?: number;
}

/**
 * Verify `X-Signature: t=<unix_seconds>,v1=<hex HMAC-SHA256(secret, "<t>.<raw body>")>`
 * using constant-time comparison and replay window protection.
 */
export function verifyWebhookSignature(
  signatureHeader: string | undefined,
  rawBody: string,
  secret: string,
  toleranceSeconds = 300,
): SignatureCheckResult {
  if (!signatureHeader || typeof signatureHeader !== 'string') {
    return { valid: false, reason: 'Missing X-Signature header' };
  }

  const parts = signatureHeader.split(',').map((part) => part.trim());
  let timestampStr: string | undefined;
  let v1Hex: string | undefined;

  for (const part of parts) {
    if (part.startsWith('t=')) {
      timestampStr = part.slice(2);
    } else if (part.startsWith('v1=')) {
      v1Hex = part.slice(3);
    }
  }

  if (!timestampStr || !v1Hex) {
    return { valid: false, reason: 'Malformed X-Signature header' };
  }

  const timestamp = Number(timestampStr);
  if (!Number.isInteger(timestamp) || timestamp <= 0) {
    return { valid: false, reason: 'Invalid signature timestamp' };
  }

  const nowSeconds = Math.floor(Date.now() / 1000);
  if (Math.abs(nowSeconds - timestamp) > toleranceSeconds) {
    return { valid: false, reason: 'Signature timestamp outside tolerance window' };
  }

  if (!/^[0-9a-f]{64}$/i.test(v1Hex)) {
    return { valid: false, reason: 'Invalid v1 signature format' };
  }

  const expectedHex = crypto
    .createHmac('sha256', secret)
    .update(`${timestamp}.${rawBody}`, 'utf8')
    .digest('hex');

  const actualBuf = Buffer.from(v1Hex.toLowerCase(), 'hex');
  const expectedBuf = Buffer.from(expectedHex, 'hex');

  if (actualBuf.length !== expectedBuf.length) {
    return { valid: false, reason: 'Signature length mismatch' };
  }

  const matches = crypto.timingSafeEqual(actualBuf, expectedBuf);
  return matches
    ? { valid: true, timestamp }
    : { valid: false, reason: 'Invalid HMAC signature' };
}
