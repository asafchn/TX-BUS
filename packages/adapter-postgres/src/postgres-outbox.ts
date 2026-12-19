import type {
  ClaimBatchOptions,
  MessageHeaders,
  OutboxMessage,
  OutboxStoreAdapter,
} from '@txbus/core';
import { normalizePositiveInt, qualifyPgTable, type SqlExecutor } from './sql-executor.js';

export interface PostgresOutboxOptions {
  schema?: string;
  tableName?: string;
}

const INSERT_BATCH_CHUNK_SIZE = 500;

interface OutboxRow {
  id: string;
  destination: string;
  payload: unknown;
  headers: unknown;
  partition_key: string | null;
  priority: number | null;
  idempotency_key: string;
  correlation_id: string | null;
  causation_id: string | null;
  delay_ms: number | null;
  attempts: number | string;
  created_at: Date | string;
  next_attempt_at?: Date | string;
  published_at: Date | string | null;
  dead_lettered_at?: Date | string | null;
  locked_by: string | null;
  locked_until: Date | string | null;
  last_error: string | null;
}

function parseHeaders(value: unknown): MessageHeaders {
  if (value === null || value === undefined) {
    return {};
  }
  if (typeof value === 'string') {
    try {
      const parsed = JSON.parse(value) as unknown;
      return typeof parsed === 'object' && parsed !== null ? (parsed as MessageHeaders) : {};
    } catch {
      return {};
    }
  }
  return typeof value === 'object' ? (value as MessageHeaders) : {};
}

function toDate(value: Date | string): Date {
  return value instanceof Date ? value : new Date(value);
}

function toOptionalDate(value: Date | string | null | undefined): Date | null {
  if (value === null || value === undefined) {
    return null;
  }
  return toDate(value);
}

function mapOutboxRow(row: OutboxRow): OutboxMessage {
  // `payload` is stored as JSONB and already decoded by `pg` / SQL drivers.
  // Do NOT re-parse string values here, or JSON strings like "12345" become numbers.
  return {
    id: row.id,
    destination: row.destination,
    payload: row.payload ?? null,
    headers: parseHeaders(row.headers),
    partitionKey: row.partition_key ?? undefined,
    priority: row.priority === null || row.priority === undefined ? undefined : Number(row.priority),
    idempotencyKey: row.idempotency_key,
    correlationId: row.correlation_id ?? undefined,
    causationId: row.causation_id ?? undefined,
    delayMs: row.delay_ms === null || row.delay_ms === undefined ? undefined : Number(row.delay_ms),
    attempts: Number(row.attempts ?? 0),
    createdAt: toDate(row.created_at),
    publishedAt: toOptionalDate(row.published_at),
    lockedBy: row.locked_by ?? null,
    lockedUntil: toOptionalDate(row.locked_until),
    lastError: row.last_error ?? null,
  };
}

function normalizePriority(priority: number | undefined): number | null {
  if (priority === undefined) {
    return null;
  }
  if (typeof priority !== 'number' || !Number.isFinite(priority)) {
    throw new RangeError(`priority must be a finite number, received ${String(priority)}`);
  }
  const truncated = Math.trunc(priority);
  if (truncated < -32768 || truncated > 32767) {
    throw new RangeError(`priority must fit in SMALLINT (-32768..32767), received ${String(priority)}`);
  }
  return truncated;
}

function normalizeDelayMs(delayMs: number | undefined): number | null {
  if (delayMs === undefined) {
    return null;
  }
  if (typeof delayMs !== 'number' || !Number.isFinite(delayMs) || delayMs < 0) {
    throw new RangeError(`delayMs must be a non-negative finite number, received ${String(delayMs)}`);
  }
  return Math.trunc(delayMs);
}

function computeInitialNextAttemptAt(event: OutboxMessage, delayMs: number | null): Date | null {
  if (delayMs !== null && delayMs > 0) {
    return new Date(event.createdAt.getTime() + delayMs);
  }
  return null;
}

function buildRowParams(event: OutboxMessage): unknown[] {
  const priority = normalizePriority(event.priority);
  const delayMs = normalizeDelayMs(event.delayMs);
  const attempts =
    typeof event.attempts === 'number' && Number.isFinite(event.attempts) && event.attempts >= 0
      ? Math.trunc(event.attempts)
      : 0;

  return [
    event.id,
    event.destination,
    JSON.stringify(event.payload ?? null),
    JSON.stringify(event.headers ?? {}),
    event.partitionKey ?? null,
    priority,
    event.idempotencyKey,
    event.correlationId ?? null,
    event.causationId ?? null,
    delayMs,
    attempts,
    event.createdAt,
    computeInitialNextAttemptAt(event, delayMs),
  ];
}

/**
 * PostgreSQL-backed transactional outbox store using `FOR UPDATE SKIP LOCKED`
 * and owner-fenced leases (`locked_by` / `locked_until`) so concurrent relay
 * workers cannot double-claim or overwrite newer leases after crash recovery.
 */
export class PostgresOutboxStore implements OutboxStoreAdapter<SqlExecutor> {
  private readonly qualifiedTable: string;

  constructor(
    private readonly db: SqlExecutor,
    opts: PostgresOutboxOptions = {},
  ) {
    this.qualifiedTable = qualifyPgTable(
      opts.schema ?? 'public',
      opts.tableName ?? 'txbus_outbox',
    );
  }

  async insertInTx(tx: SqlExecutor, event: OutboxMessage): Promise<void> {
    const sql = `
      INSERT INTO ${this.qualifiedTable} (
        id,
        destination,
        payload,
        headers,
        partition_key,
        priority,
        idempotency_key,
        correlation_id,
        causation_id,
        delay_ms,
        attempts,
        created_at,
        next_attempt_at
      )
      VALUES ($1, $2, $3::jsonb, $4::jsonb, $5, $6, $7, $8, $9, $10, $11, $12, COALESCE($13, NOW()))
    `;

    await tx.query(sql, buildRowParams(event));
  }

  async insertBatchInTx(tx: SqlExecutor, events: OutboxMessage[]): Promise<void> {
    if (events.length === 0) {
      return;
    }

    const columnsPerRow = 13;

    for (let start = 0; start < events.length; start += INSERT_BATCH_CHUNK_SIZE) {
      const chunk = events.slice(start, start + INSERT_BATCH_CHUNK_SIZE);
      const valueClauses: string[] = [];
      const params: unknown[] = [];

      for (let i = 0; i < chunk.length; i += 1) {
        const event = chunk[i]!;
        const offset = i * columnsPerRow;
        valueClauses.push(
          `($${offset + 1}, $${offset + 2}, $${offset + 3}::jsonb, $${offset + 4}::jsonb, $${offset + 5}, $${offset + 6}, $${offset + 7}, $${offset + 8}, $${offset + 9}, $${offset + 10}, $${offset + 11}, $${offset + 12}, COALESCE($${offset + 13}, NOW()))`,
        );
        params.push(...buildRowParams(event));
      }

      const sql = `
        INSERT INTO ${this.qualifiedTable} (
          id,
          destination,
          payload,
          headers,
          partition_key,
          priority,
          idempotency_key,
          correlation_id,
          causation_id,
          delay_ms,
          attempts,
          created_at,
          next_attempt_at
        )
        VALUES ${valueClauses.join(', ')}
      `;

      await tx.query(sql, params);
    }
  }

  async claimBatch(opts: ClaimBatchOptions): Promise<OutboxMessage[]> {
    const limit = normalizePositiveInt(opts.limit, 'limit');
    const leaseDurationMs = normalizePositiveInt(opts.leaseDurationMs, 'leaseDurationMs');

    // Atomic single-statement claim: acquires lease inside the same statement as
    // FOR UPDATE SKIP LOCKED and increments `attempts` when reclaiming an expired lease.
    const sql = `
      UPDATE ${this.qualifiedTable}
      SET locked_by = $1,
          locked_until = NOW() + ($2::bigint * INTERVAL '1 millisecond'),
          attempts = CASE
            WHEN locked_until IS NOT NULL AND locked_until < NOW() THEN attempts + 1
            ELSE attempts
          END
      WHERE id IN (
        SELECT id FROM ${this.qualifiedTable}
        WHERE published_at IS NULL
          AND dead_lettered_at IS NULL
          AND next_attempt_at <= NOW()
          AND (locked_until IS NULL OR locked_until < NOW())
        ORDER BY created_at ASC, id ASC
        LIMIT $3
        FOR UPDATE SKIP LOCKED
      )
      RETURNING *
    `;

    const result = await this.db.query<OutboxRow>(sql, [
      opts.workerId,
      leaseDurationMs,
      limit,
    ]);

    return result.rows
      .map(mapOutboxRow)
      .sort(
        (a, b) =>
          a.createdAt.getTime() - b.createdAt.getTime() ||
          (a.id < b.id ? -1 : a.id > b.id ? 1 : 0),
      );
  }

  async markPublished(id: string, workerId: string): Promise<void> {
    const sql = `
      UPDATE ${this.qualifiedTable}
      SET published_at = NOW(),
          locked_by = NULL,
          locked_until = NULL,
          last_error = NULL
      WHERE id = $1
        AND locked_by = $2
        AND published_at IS NULL
    `;

    await this.db.query(sql, [id, workerId]);
  }

  async markFailed(
    id: string,
    workerId: string,
    error: string,
    nextAttemptAt?: Date,
  ): Promise<void> {
    const sql = `
      UPDATE ${this.qualifiedTable}
      SET attempts = attempts + 1,
          locked_by = NULL,
          locked_until = NULL,
          last_error = $3,
          next_attempt_at = $4
      WHERE id = $1
        AND locked_by = $2
        AND published_at IS NULL
        AND dead_lettered_at IS NULL
    `;

    await this.db.query(sql, [id, workerId, error, nextAttemptAt ?? new Date()]);
  }

  async moveToDeadLetter(id: string, workerId: string, error: string): Promise<void> {
    const sql = `
      UPDATE ${this.qualifiedTable}
      SET attempts = attempts + 1,
          dead_lettered_at = NOW(),
          locked_by = NULL,
          locked_until = NULL,
          last_error = $3
      WHERE id = $1
        AND locked_by = $2
        AND published_at IS NULL
        AND dead_lettered_at IS NULL
    `;

    await this.db.query(sql, [id, workerId, error]);
  }

  async releaseLease(id: string, workerId: string): Promise<void> {
    const sql = `
      UPDATE ${this.qualifiedTable}
      SET locked_by = NULL,
          locked_until = NULL
      WHERE id = $1
        AND locked_by = $2
    `;

    await this.db.query(sql, [id, workerId]);
  }

  async countPending(): Promise<number> {
    const sql = `
      SELECT COUNT(*)::int AS count
      FROM ${this.qualifiedTable}
      WHERE published_at IS NULL
        AND dead_lettered_at IS NULL
    `;

    const result = await this.db.query<{ count: number | string }>(sql);
    const first = result.rows[0];
    return first ? Number(first.count) : 0;
  }
}

/**
 * Factory helper for creating a `PostgresOutboxStore`.
 */
export function postgresOutbox(
  db: SqlExecutor,
  opts?: PostgresOutboxOptions,
): PostgresOutboxStore {
  return new PostgresOutboxStore(db, opts);
}
