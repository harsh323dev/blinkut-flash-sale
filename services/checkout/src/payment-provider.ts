import { randomUUID } from 'node:crypto';
import type { Logger } from 'pino';
import { signWebhookPayload } from './hmac';

export type PaymentSimulationMode = 'succeed' | 'fail' | 'timeout' | 'manual';

export interface ScheduleMockPaymentInput {
  orderId: string;
  webhookUrl: string;
  webhookSecret: string;
  correlationId: string;
  mode?: PaymentSimulationMode;
  delayMs?: number;
  logger: Logger;
}

/**
 * Built-in mock payment provider that asynchronously delivers a delayed,
 * HMAC-SHA256 signed webhook callback to POST /api/payments/webhook.
 */
export function scheduleMockPaymentCallback(input: ScheduleMockPaymentInput): void {
  const mode = input.mode ?? 'succeed';
  if (mode === 'manual') {
    return;
  }

  const delayMs = input.delayMs ?? (mode === 'timeout' ? 150 : 80);

  const timer = setTimeout(async () => {
    const status =
      mode === 'succeed' ? 'SUCCEEDED' : mode === 'timeout' ? 'TIMEOUT' : 'FAILED';
    const reason =
      mode === 'succeed'
        ? undefined
        : mode === 'timeout'
          ? 'PAYMENT_GATEWAY_TIMEOUT'
          : 'PAYMENT_DECLINED';

    const payload = {
      event_id: `pay_evt_${randomUUID()}`,
      order_id: input.orderId,
      status,
      provider_ref: `pay_${randomUUID().slice(0, 12)}`,
      ...(reason ? { reason } : {}),
    };

    const rawBody = JSON.stringify(payload);
    const signature = signWebhookPayload(rawBody, input.webhookSecret);

    try {
      const response = await fetch(input.webhookUrl, {
        method: 'POST',
        headers: {
          'content-type': 'application/json',
          'x-signature': signature,
          'x-correlation-id': input.correlationId,
        },
        body: rawBody,
      });

      if (!response.ok) {
        input.logger.warn(
          { orderId: input.orderId, statusCode: response.status },
          'Mock payment provider webhook delivery returned non-2xx',
        );
      }
    } catch (err) {
      input.logger.error(
        { err, orderId: input.orderId, webhookUrl: input.webhookUrl },
        'Mock payment provider failed to deliver webhook',
      );
    }
  }, delayMs);

  timer.unref();
}
