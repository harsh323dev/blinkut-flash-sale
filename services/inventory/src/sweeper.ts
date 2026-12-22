import { randomUUID } from 'node:crypto';
import type { Pool } from 'pg';
import type { Logger } from 'pino';
import { runWithCorrelationId, withTransaction } from '@blinkut/shared';

export interface SweepResult {
  expiredCount: number;
  releasedReservationIds: string[];
}

/**
 * Atomically find expired ACTIVE reservations (using FOR UPDATE SKIP LOCKED),
 * restore reserved stock back to available, and record InventoryReleased outbox events.
 */
export async function sweepExpiredReservations(
  pool: Pool,
  logger: Logger,
): Promise<SweepResult> {
  const correlationId = `sweeper-${randomUUID()}`;

  return runWithCorrelationId(correlationId, async () => {
    return withTransaction(pool, async (client) => {
      const { rows: expiredRows } = await client.query<{
        id: string;
        store_id: string;
        product_id: string;
        user_id: string;
        qty: number;
      }>(
        `SELECT id, store_id, product_id, user_id, qty
         FROM inventory.reservations
         WHERE status = 'ACTIVE' AND expires_at <= NOW()
         ORDER BY expires_at ASC
         LIMIT 50
         FOR UPDATE SKIP LOCKED`,
      );

      if (expiredRows.length === 0) {
        return { expiredCount: 0, releasedReservationIds: [] };
      }

      const releasedIds: string[] = [];

      for (const res of expiredRows) {
        await client.query(
          `UPDATE inventory.reservations
           SET status = 'EXPIRED', updated_at = NOW()
           WHERE id = $1`,
          [res.id],
        );

        const { rows: stockRows } = await client.query<{
          available: number;
          reserved: number;
        }>(
          `UPDATE inventory.stock
           SET available = available + $3,
               reserved = reserved - $3,
               updated_at = NOW()
           WHERE store_id = $1
             AND product_id = $2
             AND reserved >= $3
           RETURNING available, reserved`,
          [res.store_id, res.product_id, res.qty],
        );

        const updatedStock = stockRows[0] ?? { available: 0, reserved: 0 };
        const eventId = randomUUID();

        await client.query(
          `INSERT INTO inventory.outbox_events
             (id, aggregate_type, aggregate_id, event_type, store_id, product_id, correlation_id, payload)
           VALUES ($1, 'reservation', $2, 'InventoryReleased', $3, $4, $5, $6)`,
          [
            eventId,
            res.id,
            res.store_id,
            res.product_id,
            correlationId,
            JSON.stringify({
              reservation_id: res.id,
              user_id: res.user_id,
              store_id: res.store_id,
              product_id: res.product_id,
              qty: res.qty,
              reason: 'EXPIRED',
              available: updatedStock.available,
              reserved: updatedStock.reserved,
            }),
          ],
        );

        releasedIds.push(res.id);
      }

      logger.info(
        { expiredCount: releasedIds.length, reservationIds: releasedIds },
        'Released expired inventory reservations back to available',
      );

      return {
        expiredCount: releasedIds.length,
        releasedReservationIds: releasedIds,
      };
    });
  });
}

/** Start background TTL expiry sweeper interval with overlap protection. */
export function startTtlSweeper(
  pool: Pool,
  logger: Logger,
  intervalMs = 1000,
): { stop: () => void } {
  let running = false;

  const timer = setInterval(async () => {
    if (running) {
      return;
    }
    running = true;
    try {
      await sweepExpiredReservations(pool, logger);
    } catch (err) {
      logger.error({ err }, 'TTL expiry sweeper failed');
    } finally {
      running = false;
    }
  }, intervalMs);

  timer.unref();

  return {
    stop: () => clearInterval(timer),
  };
}
