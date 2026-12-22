import fs from 'node:fs';
import path from 'node:path';
import { Pool, type PoolClient } from 'pg';

let sharedPool: Pool | null = null;

/** Create or return a singleton PostgreSQL connection pool. */
export function getPgPool(databaseUrl: string): Pool {
  if (!sharedPool) {
    sharedPool = new Pool({
      connectionString: databaseUrl,
      max: 25,
      idleTimeoutMillis: 30_000,
      connectionTimeoutMillis: 5_000,
    });
  }
  return sharedPool;
}

/** Create an independent PostgreSQL pool (useful for isolated tests or services). */
export function createPgPool(databaseUrl: string, max = 20): Pool {
  return new Pool({
    connectionString: databaseUrl,
    max,
    idleTimeoutMillis: 30_000,
    connectionTimeoutMillis: 5_000,
  });
}

/** Execute a callback inside an explicit BEGIN / COMMIT / ROLLBACK transaction. */
export async function withTransaction<T>(
  pool: Pool,
  fn: (client: PoolClient) => Promise<T>,
): Promise<T> {
  const client = await pool.connect();
  try {
    await client.query('BEGIN');
    const result = await fn(client);
    await client.query('COMMIT');
    return result;
  } catch (err) {
    try {
      await client.query('ROLLBACK');
    } catch {
      // Ignore rollback errors if connection already aborted
    }
    throw err;
  } finally {
    client.release();
  }
}

/** Idempotently apply infra/postgres/init.sql if schemas/tables are not yet initialized. */
export async function ensureDatabaseSchemas(pool: Pool): Promise<void> {
  const candidates = [
    path.resolve(process.cwd(), 'infra/postgres/init.sql'),
    path.resolve(__dirname, '../../../infra/postgres/init.sql'),
  ];
  const sqlPath = candidates.find((p) => fs.existsSync(p));
  if (!sqlPath) {
    throw new Error(`Could not locate infra/postgres/init.sql from ${process.cwd()}`);
  }
  const sql = fs.readFileSync(sqlPath, 'utf8');
  const client = await pool.connect();
  try {
    await client.query('SELECT pg_advisory_lock(982451653)');
    await client.query(sql);
  } finally {
    await client.query('SELECT pg_advisory_unlock(982451653)').catch(() => {});
    client.release();
  }
}

export async function closeSharedPgPool(): Promise<void> {
  if (sharedPool) {
    const pool = sharedPool;
    sharedPool = null;
    await pool.end();
  }
}
