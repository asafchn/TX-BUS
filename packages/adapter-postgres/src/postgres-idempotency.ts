import { randomUUID } from 'node:crypto';
import type { IdempotencyAcquireResult, IdempotencyStore } from '@txbus/core';
import { normalizePositiveInt, qualifyPgTable, type SqlExecutor } from './sql-executor.js';

export interface PostgresIdempotencyOptions {
  schema?: string;
  tableName?: string;
}

const DEFAULT_PURGE_BATCH_SIZE = 10_000;

interface IdempotencyRow {
  key: string;
  status: 'IN_PROGRESS' | 'COMPLETED';
  fence_token: string;
  owner_id: string | null;
  result: unknown;
  created_at: Date | string;
  completed_at: Date | string | null;
  expires_at: Date | string;
}

/**
 * Unwraps a JSONB result envelope `{ v: result }` stored in `txbus_idempotency.result`
 * so `undefined`, `null`, booleans, numbers, and numeric/JSON-like strings (`"12345"`,
 * `"true"`, `'{"a":1}'`) round-trip with exact `typeof` fidelity.
 */
function unwrapResultEnvelope<TResult>(
  raw: unknown,
): { hasResult: false } | { hasResult: true; value: TResult } {
  if (raw === null || raw === undefined) {
    return { hasResult: false };
  }

  let decoded: unknown = raw;
  if (typeof raw === 'string') {
    try {
      decoded = JSON.parse(raw) as unknown;
    } catch {
      return { hasResult: true, value: raw as unknown as TResult };
    }
  }

  if (typeof decoded === 'object' && decoded !== null && 'v' in decoded) {
    return { hasResult: true, value: (decoded as { v: TResult }).v };
  }

  return { hasResult: true, value: decoded as TResult };
}

function toOptionalDate(value: Date | string | null | undefined): Date | undefined {
  if (value === null || value === undefined) {
    return undefined;
  }
  return value instanceof Date ? value : new Date(value);
}

/**
 * PostgreSQL-backed distributed idempotency store using atomic upsert acquisition
 * and `fence_token` owner fencing on `complete`, `release`, and `extendLease`.
 */
export class PostgresIdempotencyStore implements IdempotencyStore {
  private readonly qualifiedTable: string;

  constructor(
    private readonly db: SqlExecutor,
    opts: PostgresIdempotencyOptions = {},
  ) {
    this.qualifiedTable = qualifyPgTable(
      opts.schema ?? 'public',
      opts.tableName ?? 'txbus_idempotency',
    );
  }

  async acquire<TResult = unknown>(
    key: string,
    ttlSeconds: number,
    ownerId?: string,
  ): Promise<IdempotencyAcquireResult<TResult>> {
    const ttl = normalizePositiveInt(ttlSeconds, 'ttlSeconds');
    const maxAttempts = 3;

    for (let attempt = 0; attempt < maxAttempts; attempt += 1) {
      const fenceToken = randomUUID();
      const upsertSql = `
        INSERT INTO ${this.qualifiedTable} (
          key,
          status,
          fence_token,
          owner_id,
          result,
          created_at,
          completed_at,
          expires_at
        )
        VALUES (
          $1,
          'IN_PROGRESS',
          $2,
          $3,
          NULL,
          NOW(),
          NULL,
          NOW() + ($4::bigint * INTERVAL '1 second')
        )
        ON CONFLICT (key) DO UPDATE
        SET status = 'IN_PROGRESS',
            fence_token = EXCLUDED.fence_token,
            owner_id = EXCLUDED.owner_id,
            result = NULL,
            created_at = NOW(),
            completed_at = NULL,
            expires_at = EXCLUDED.expires_at
        WHERE ${this.qualifiedTable}.expires_at < NOW()
        RETURNING key, status, fence_token
      `;

      const upsertRes = await this.db.query<{
        key: string;
        status: string;
        fence_token: string;
      }>(upsertSql, [key, fenceToken, ownerId ?? null, ttl]);

      const acquired = upsertRes.rows[0];
      if (acquired) {
        return {
          status: 'ACQUIRED',
          fenceToken: acquired.fence_token,
        };
      }

      const selectSql = `
        SELECT status, result, completed_at
        FROM ${this.qualifiedTable}
        WHERE key = $1
          AND expires_at >= NOW()
      `;

      const existingRes = await this.db.query<
        Pick<IdempotencyRow, 'status' | 'result' | 'completed_at'>
      >(selectSql, [key]);

      const existing = existingRes.rows[0];
      if (!existing) {
        // Key expired in the narrow window between UPSERT and SELECT; retry acquisition.
        continue;
      }

      if (existing.status === 'COMPLETED') {
        const unwrapped = unwrapResultEnvelope<TResult>(existing.result);
        return unwrapped.hasResult
          ? { status: 'COMPLETED', result: unwrapped.value }
          : { status: 'COMPLETED' };
      }

      return { status: 'IN_PROGRESS' };
    }

    return { status: 'IN_PROGRESS' };
  }

  async complete<TResult = unknown>(
    key: string,
    fenceToken: string,
    ttlSeconds: number,
    result?: TResult,
  ): Promise<void> {
    const ttl = normalizePositiveInt(ttlSeconds, 'ttlSeconds');
    const serializedEnvelope =
      result === undefined ? null : JSON.stringify({ v: result });

    const sql = `
      UPDATE ${this.qualifiedTable}
      SET status = 'COMPLETED',
          result = $3::jsonb,
          completed_at = NOW(),
          expires_at = NOW() + ($4::bigint * INTERVAL '1 second')
      WHERE key = $1
        AND fence_token = $2
        AND status = 'IN_PROGRESS'
    `;

    await this.db.query(sql, [key, fenceToken, serializedEnvelope, ttl]);
  }

  async release(key: string, fenceToken: string): Promise<void> {
    const sql = `
      DELETE FROM ${this.qualifiedTable}
      WHERE key = $1
        AND fence_token = $2
        AND status = 'IN_PROGRESS'
    `;

    await this.db.query(sql, [key, fenceToken]);
  }

  async extendLease(
    key: string,
    fenceToken: string,
    ttlSeconds: number,
  ): Promise<boolean> {
    const ttl = normalizePositiveInt(ttlSeconds, 'ttlSeconds');
    const sql = `
      UPDATE ${this.qualifiedTable}
      SET expires_at = NOW() + ($3::bigint * INTERVAL '1 second')
      WHERE key = $1
        AND fence_token = $2
        AND status = 'IN_PROGRESS'
        AND expires_at >= NOW()
      RETURNING key
    `;

    const result = await this.db.query<{ key: string }>(sql, [key, fenceToken, ttl]);
    return result.rows.length > 0;
  }

  async get<TResult = unknown>(
    key: string,
  ): Promise<{
    status: 'IN_PROGRESS' | 'COMPLETED';
    result?: TResult;
    completedAt?: Date;
  } | null> {
    const sql = `
      SELECT status, result, completed_at
      FROM ${this.qualifiedTable}
      WHERE key = $1
        AND expires_at >= NOW()
    `;

    const res = await this.db.query<
      Pick<IdempotencyRow, 'status' | 'result' | 'completed_at'>
    >(sql, [key]);
    const row = res.rows[0];
    if (!row) {
      return null;
    }

    const unwrapped = unwrapResultEnvelope<TResult>(row.result);
    const completedAt = toOptionalDate(row.completed_at);

    return {
      status: row.status,
      ...(unwrapped.hasResult ? { result: unwrapped.value } : {}),
      ...(completedAt !== undefined ? { completedAt } : {}),
    };
  }

  async purgeExpired(batchSize = DEFAULT_PURGE_BATCH_SIZE): Promise<number> {
    const limit = normalizePositiveInt(batchSize, 'batchSize');
    const sql = `
      WITH doomed AS (
        SELECT key
        FROM ${this.qualifiedTable}
        WHERE expires_at < NOW()
        LIMIT $1
      )
      DELETE FROM ${this.qualifiedTable}
      WHERE key IN (SELECT key FROM doomed)
    `;

    const res = await this.db.query(sql, [limit]);
    return res.rowCount ?? 0;
  }
}

/**
 * Factory helper for creating a `PostgresIdempotencyStore`.
 */
export function postgresIdempotency(
  db: SqlExecutor,
  opts?: PostgresIdempotencyOptions,
): PostgresIdempotencyStore {
  return new PostgresIdempotencyStore(db, opts);
}
