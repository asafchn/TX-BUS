import { randomUUID } from 'node:crypto';
import {
  DeadLetterReplayError,
  stripDeadLetterHeaders,
  type DeadLetterRecord,
  type DeadLetterStatus,
  type DeadLetterStore,
  type MessageHeaders,
  type NewDeadLetterEntry,
  type OutboxMessage,
  type OutboxStoreAdapter,
} from '@txbus/core';
import { qualifyPgTable, type SqlExecutor } from './sql-executor.js';

export interface PostgresDeadLetterOptions {
  schema?: string;
  tableName?: string;
}

export interface PostgresDeadLetterReplayOptions {
  overridePayload?: string;
  extraHeaders?: MessageHeaders;
  idempotencyKey?: string;
}

interface DeadLetterRow {
  id: string;
  original_destination: string;
  broker_name: string;
  payload: string;
  headers: unknown;
  partition_key: string | null;
  priority: number | null;
  idempotency_key?: string | null;
  failure_reason: string;
  discard_reason?: string | null;
  death_count: number | string;
  status: DeadLetterStatus;
  created_at: Date | string;
  replayed_at: Date | string | null;
  discarded_at: Date | string | null;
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

function mapDeadLetterRow(row: DeadLetterRow): DeadLetterRecord {
  return {
    id: row.id,
    originalDestination: row.original_destination,
    brokerName: row.broker_name,
    payload: row.payload,
    headers: parseHeaders(row.headers),
    partitionKey: row.partition_key ?? undefined,
    priority: row.priority === null || row.priority === undefined ? undefined : Number(row.priority),
    failureReason: row.failure_reason,
    deathCount: Number(row.death_count ?? 1),
    status: row.status,
    createdAt: toDate(row.created_at),
    replayedAt: toOptionalDate(row.replayed_at),
    discardedAt: toOptionalDate(row.discarded_at),
  };
}

function parseDeadLetterPayloadForOutbox(raw: string): unknown {
  const trimmed = raw.trim();
  if (
    trimmed.startsWith('{') ||
    trimmed.startsWith('[') ||
    trimmed === 'null'
  ) {
    try {
      return JSON.parse(raw) as unknown;
    } catch {
      return raw;
    }
  }
  return raw;
}

function pickNonEmptyHeaderString(
  headers: MessageHeaders,
  keys: readonly string[],
): string | undefined {
  for (const key of keys) {
    const val = headers[key];
    if (typeof val === 'string' && val.length > 0) {
      return val;
    }
  }
  return undefined;
}

/**
 * PostgreSQL-backed dead-letter store supporting idempotent recording (`ON CONFLICT DO NOTHING`)
 * and atomic transactional replay into `OutboxStoreAdapter` with stale DLQ header stripping
 * and preservation of the original `idempotencyKey`.
 */
export class PostgresDeadLetterStore implements DeadLetterStore<SqlExecutor> {
  private readonly qualifiedTable: string;

  constructor(
    private readonly db: SqlExecutor,
    opts: PostgresDeadLetterOptions = {},
  ) {
    this.qualifiedTable = qualifyPgTable(
      opts.schema ?? 'public',
      opts.tableName ?? 'txbus_dead_letters',
    );
  }

  async record(entry: NewDeadLetterEntry): Promise<{ inserted: boolean }> {
    const headerKey = entry.headers['x-txbus-idempotency-key'];
    const idempotencyKey =
      typeof headerKey === 'string' && headerKey.length > 0 ? headerKey : entry.id;

    const sql = `
      INSERT INTO ${this.qualifiedTable} (
        id,
        original_destination,
        broker_name,
        payload,
        headers,
        partition_key,
        priority,
        idempotency_key,
        failure_reason,
        death_count
      )
      VALUES ($1, $2, $3, $4, $5::jsonb, $6, $7, $8, $9, $10)
      ON CONFLICT (id) DO NOTHING
      RETURNING id
    `;

    const result = await this.db.query<{ id: string }>(sql, [
      entry.id,
      entry.originalDestination,
      entry.brokerName,
      entry.payload,
      JSON.stringify(entry.headers ?? {}),
      entry.partitionKey ?? null,
      entry.priority ?? null,
      idempotencyKey,
      entry.failureReason,
      entry.deathCount,
    ]);

    return { inserted: result.rows.length > 0 };
  }

  async getById(id: string): Promise<DeadLetterRecord | null> {
    const sql = `
      SELECT *
      FROM ${this.qualifiedTable}
      WHERE id = $1
    `;

    const result = await this.db.query<DeadLetterRow>(sql, [id]);
    const row = result.rows[0];
    return row ? mapDeadLetterRow(row) : null;
  }

  async list(filter?: {
    status?: DeadLetterStatus;
    originalDestination?: string;
    limit?: number;
  }): Promise<DeadLetterRecord[]> {
    const conditions: string[] = [];
    const params: unknown[] = [];

    if (filter?.status !== undefined) {
      params.push(filter.status);
      conditions.push(`status = $${params.length}`);
    }

    if (filter?.originalDestination !== undefined) {
      params.push(filter.originalDestination);
      conditions.push(`original_destination = $${params.length}`);
    }

    const whereClause = conditions.length > 0 ? `WHERE ${conditions.join(' AND ')}` : '';
    let limitClause = '';
    if (filter?.limit !== undefined) {
      if (typeof filter.limit !== 'number' || !Number.isFinite(filter.limit) || filter.limit < 0) {
        throw new RangeError('limit must be a finite non-negative number');
      }
      params.push(Math.trunc(filter.limit));
      limitClause = ` LIMIT $${params.length}`;
    }

    const sql = `
      SELECT *
      FROM ${this.qualifiedTable}
      ${whereClause}
      ORDER BY created_at DESC${limitClause}
    `;

    const result = await this.db.query<DeadLetterRow>(sql, params);
    return result.rows.map(mapDeadLetterRow);
  }

  async replayInTx(
    tx: SqlExecutor,
    deadLetterId: string,
    outbox: OutboxStoreAdapter<SqlExecutor>,
    opts?: PostgresDeadLetterReplayOptions,
  ): Promise<OutboxMessage> {
    const sql = `
      UPDATE ${this.qualifiedTable}
      SET status = 'REPLAYED',
          replayed_at = NOW()
      WHERE id = $1
        AND status = 'PENDING_REVIEW'
      RETURNING *
    `;

    const result = await tx.query<DeadLetterRow>(sql, [deadLetterId]);
    const row = result.rows[0];
    if (!row) {
      throw new DeadLetterReplayError(
        deadLetterId,
        `Dead-letter record "${deadLetterId}" was not found or is not in PENDING_REVIEW status`,
      );
    }

    const record = mapDeadLetterRow(row);
    const replayId = randomUUID();
    const cleanedHeaders = stripDeadLetterHeaders(record.headers);

    const existingKeyFromColumn =
      typeof row.idempotency_key === 'string' && row.idempotency_key.length > 0
        ? row.idempotency_key
        : undefined;
    const existingKeyFromHeader = pickNonEmptyHeaderString(cleanedHeaders, [
      'x-txbus-idempotency-key',
    ]);
    const idempotencyKey =
      opts?.idempotencyKey ?? existingKeyFromColumn ?? existingKeyFromHeader ?? deadLetterId;

    const correlationId = pickNonEmptyHeaderString(cleanedHeaders, [
      'x-correlation-id',
      'correlation-id',
      'correlationId',
    ]);
    const causationId = pickNonEmptyHeaderString(cleanedHeaders, [
      'x-causation-id',
      'causation-id',
      'causationId',
    ]);

    const originalOccurredAt = cleanedHeaders['x-txbus-original-occurred-at'];
    const headers: MessageHeaders = {
      ...cleanedHeaders,
      ...(opts?.extraHeaders ?? {}),
      'x-txbus-replayed-from': deadLetterId,
      ...(originalOccurredAt !== undefined
        ? { 'x-txbus-original-occurred-at': originalOccurredAt }
        : opts?.extraHeaders?.['x-txbus-original-occurred-at'] !== undefined
          ? {}
          : { 'x-txbus-original-occurred-at': record.createdAt.toISOString() }),
    };

    const rawPayload = opts?.overridePayload ?? record.payload;
    const outboxMsg: OutboxMessage = {
      id: replayId,
      destination: record.originalDestination,
      payload: parseDeadLetterPayloadForOutbox(rawPayload),
      headers,
      partitionKey: record.partitionKey,
      priority: record.priority,
      idempotencyKey,
      correlationId,
      causationId,
      attempts: 0,
      createdAt: new Date(),
      publishedAt: null,
      lockedBy: null,
      lockedUntil: null,
      lastError: null,
    };

    await outbox.insertInTx(tx, outboxMsg);
    return outboxMsg;
  }

  async discard(deadLetterId: string, reason?: string): Promise<boolean> {
    const sql = `
      UPDATE ${this.qualifiedTable}
      SET status = 'DISCARDED',
          discarded_at = NOW(),
          discard_reason = $2
      WHERE id = $1
        AND status = 'PENDING_REVIEW'
      RETURNING id
    `;

    const result = await this.db.query<{ id: string }>(sql, [
      deadLetterId,
      reason ?? null,
    ]);
    return result.rows.length > 0;
  }
}

/**
 * Factory helper for creating a `PostgresDeadLetterStore`.
 */
export function postgresDeadLetters(
  db: SqlExecutor,
  opts?: PostgresDeadLetterOptions,
): PostgresDeadLetterStore {
  return new PostgresDeadLetterStore(db, opts);
}
