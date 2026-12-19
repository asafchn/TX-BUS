import { describe, expect, it, vi } from 'vitest';
import {
  DeadLetterReplayError,
  OutboxRelay,
  ReplayController,
  type DeadLetterStatus,
  type MessageBrokerAdapter,
  type OutboxMessage,
} from '@txbus/core';
import {
  getPostgresMigrationSql,
  normalizePositiveInt,
  postgresDeadLetters,
  PostgresDeadLetterStore,
  postgresIdempotency,
  PostgresIdempotencyStore,
  postgresOutbox,
  PostgresOutboxStore,
  qualifyPgTable,
  TXBUS_POSTGRES_MIGRATION_SQL,
  validatePgIdentifier,
  withPostgresTransaction,
  type SqlExecutor,
  type SqlPoolClientLike,
  type SqlPoolLike,
  type SqlQueryResult,
} from '../src/index.js';

interface RecordedQuery {
  text: string;
  params: readonly unknown[];
}

interface FakeOutboxRow {
  id: string;
  destination: string;
  payload: unknown;
  headers: Record<string, unknown>;
  partition_key: string | null;
  priority: number | null;
  idempotency_key: string;
  correlation_id: string | null;
  causation_id: string | null;
  delay_ms: number | null;
  attempts: number;
  created_at: Date;
  next_attempt_at: Date;
  published_at: Date | null;
  dead_lettered_at: Date | null;
  locked_by: string | null;
  locked_until: Date | null;
  last_error: string | null;
}

interface FakeDeadLetterRow {
  id: string;
  original_destination: string;
  broker_name: string;
  payload: string;
  headers: Record<string, unknown>;
  partition_key: string | null;
  priority: number | null;
  idempotency_key: string | null;
  failure_reason: string;
  discard_reason: string | null;
  death_count: number;
  status: DeadLetterStatus;
  created_at: Date;
  replayed_at: Date | null;
  discarded_at: Date | null;
}

interface FakeIdempotencyRow {
  key: string;
  status: 'IN_PROGRESS' | 'COMPLETED';
  fence_token: string;
  owner_id: string | null;
  result: unknown;
  created_at: Date;
  completed_at: Date | null;
  expires_at: Date;
}

/**
 * Faithful stateful Postgres test double simulating transactional commit/rollback,
 * `FOR UPDATE SKIP LOCKED`, expired-lease attempt increment, owner-fenced updates,
 * `ON CONFLICT` upserts, CTE bounded deletes, and controllable clock.
 */
class FakePostgresDb implements SqlPoolLike {
  nowMs = Date.parse('2026-01-01T00:00:00.000Z');
  queries: RecordedQuery[] = [];

  outbox = new Map<string, FakeOutboxRow>();
  deadLetters = new Map<string, FakeDeadLetterRow>();
  idempotency = new Map<string, FakeIdempotencyRow>();

  private activeTx: {
    outbox: Map<string, FakeOutboxRow>;
    deadLetters: Map<string, FakeDeadLetterRow>;
    idempotency: Map<string, FakeIdempotencyRow>;
  } | null = null;

  private now(): Date {
    return new Date(this.nowMs);
  }

  private cloneState() {
    const cloneMap = <K, V>(m: Map<K, V>): Map<K, V> => {
      const next = new Map<K, V>();
      for (const [k, v] of m.entries()) {
        next.set(k, structuredClone(v));
      }
      return next;
    };
    return {
      outbox: cloneMap(this.outbox),
      deadLetters: cloneMap(this.deadLetters),
      idempotency: cloneMap(this.idempotency),
    };
  }

  private state() {
    return (
      this.activeTx ?? {
        outbox: this.outbox,
        deadLetters: this.deadLetters,
        idempotency: this.idempotency,
      }
    );
  }

  async connect(): Promise<SqlPoolClientLike> {
    const self = this;
    return {
      query: (text, params) => self.query(text, params),
      release: () => {},
    };
  }

  async query<TRow = Record<string, unknown>>(
    text: string,
    params: readonly unknown[] = [],
  ): Promise<SqlQueryResult<TRow>> {
    this.queries.push({ text: text.trim(), params });
    const normalized = text.replace(/\s+/g, ' ').trim();
    const s = this.state();

    if (normalized === 'BEGIN') {
      this.activeTx = this.cloneState();
      return { rows: [], rowCount: 0 };
    }
    if (normalized === 'COMMIT') {
      if (this.activeTx) {
        this.outbox = this.activeTx.outbox;
        this.deadLetters = this.activeTx.deadLetters;
        this.idempotency = this.activeTx.idempotency;
        this.activeTx = null;
      }
      return { rows: [], rowCount: 0 };
    }
    if (normalized === 'ROLLBACK') {
      this.activeTx = null;
      return { rows: [], rowCount: 0 };
    }

    // --- OUTBOX ---
    if (normalized.startsWith('INSERT INTO') && normalized.includes('"txbus_outbox"')) {
      const colsPerRow = 13;
      const rowCount = params.length / colsPerRow;
      for (let i = 0; i < rowCount; i += 1) {
        const o = i * colsPerRow;
        const id = params[o] as string;
        if (s.outbox.has(id)) {
          throw new Error(
            `duplicate key value violates unique constraint "txbus_outbox_pkey": ${id}`,
          );
        }
        s.outbox.set(id, {
          id,
          destination: params[o + 1] as string,
          payload: JSON.parse(params[o + 2] as string),
          headers: JSON.parse(params[o + 3] as string),
          partition_key: (params[o + 4] as string | null) ?? null,
          priority: (params[o + 5] as number | null) ?? null,
          idempotency_key: params[o + 6] as string,
          correlation_id: (params[o + 7] as string | null) ?? null,
          causation_id: (params[o + 8] as string | null) ?? null,
          delay_ms: (params[o + 9] as number | null) ?? null,
          attempts: Number(params[o + 10] ?? 0),
          created_at: new Date(params[o + 11] as Date),
          next_attempt_at: params[o + 12] ? new Date(params[o + 12] as Date) : this.now(),
          published_at: null,
          dead_lettered_at: null,
          locked_by: null,
          locked_until: null,
          last_error: null,
        });
      }
      return { rows: [], rowCount };
    }

    if (normalized.includes('FOR UPDATE SKIP LOCKED') && normalized.includes('"txbus_outbox"')) {
      const workerId = params[0] as string;
      const leaseMs = Number(params[1]);
      const limit = Number(params[2]);
      const now = this.now();

      const candidates = Array.from(s.outbox.values())
        .filter(
          (r) =>
            r.published_at === null &&
            r.dead_lettered_at === null &&
            r.next_attempt_at.getTime() <= now.getTime() &&
            (r.locked_until === null || r.locked_until.getTime() < now.getTime()),
        )
        .sort(
          (a, b) =>
            a.created_at.getTime() - b.created_at.getTime() ||
            (a.id < b.id ? -1 : a.id > b.id ? 1 : 0),
        )
        .slice(0, limit);

      const lockedUntil = new Date(now.getTime() + leaseMs);
      for (const row of candidates) {
        if (row.locked_until !== null && row.locked_until.getTime() < now.getTime()) {
          row.attempts += 1;
        }
        row.locked_by = workerId;
        row.locked_until = lockedUntil;
      }
      return {
        rows: candidates.map((c) => structuredClone(c)) as unknown as TRow[],
        rowCount: candidates.length,
      };
    }

    if (
      normalized.startsWith('UPDATE') &&
      normalized.includes('"txbus_outbox"') &&
      normalized.includes('SET published_at = NOW()')
    ) {
      const id = params[0] as string;
      const workerId = params[1] as string;
      const row = s.outbox.get(id);
      if (row && row.locked_by === workerId && row.published_at === null) {
        row.published_at = this.now();
        row.locked_by = null;
        row.locked_until = null;
        row.last_error = null;
        return { rows: [], rowCount: 1 };
      }
      return { rows: [], rowCount: 0 };
    }

    if (
      normalized.startsWith('UPDATE') &&
      normalized.includes('"txbus_outbox"') &&
      normalized.includes('dead_lettered_at = NOW()')
    ) {
      const id = params[0] as string;
      const workerId = params[1] as string;
      const error = params[2] as string;
      const row = s.outbox.get(id);
      if (
        row &&
        row.locked_by === workerId &&
        row.published_at === null &&
        row.dead_lettered_at === null
      ) {
        row.attempts += 1;
        row.dead_lettered_at = this.now();
        row.locked_by = null;
        row.locked_until = null;
        row.last_error = error;
        return { rows: [], rowCount: 1 };
      }
      return { rows: [], rowCount: 0 };
    }

    if (
      normalized.startsWith('UPDATE') &&
      normalized.includes('"txbus_outbox"') &&
      normalized.includes('next_attempt_at = $4')
    ) {
      const id = params[0] as string;
      const workerId = params[1] as string;
      const error = params[2] as string;
      const nextAttemptAt = params[3] as Date;
      const row = s.outbox.get(id);
      if (
        row &&
        row.locked_by === workerId &&
        row.published_at === null &&
        row.dead_lettered_at === null
      ) {
        row.attempts += 1;
        row.locked_by = null;
        row.locked_until = null;
        row.last_error = error;
        row.next_attempt_at = new Date(nextAttemptAt);
        return { rows: [], rowCount: 1 };
      }
      return { rows: [], rowCount: 0 };
    }

    if (
      normalized.startsWith('UPDATE') &&
      normalized.includes('"txbus_outbox"') &&
      normalized.includes('SET locked_by = NULL, locked_until = NULL')
    ) {
      const id = params[0] as string;
      const workerId = params[1] as string;
      const row = s.outbox.get(id);
      if (row && row.locked_by === workerId) {
        row.locked_by = null;
        row.locked_until = null;
        return { rows: [], rowCount: 1 };
      }
      return { rows: [], rowCount: 0 };
    }

    if (
      normalized.startsWith('SELECT COUNT(*)::int AS count') &&
      normalized.includes('"txbus_outbox"')
    ) {
      const count = Array.from(s.outbox.values()).filter(
        (r) => r.published_at === null && r.dead_lettered_at === null,
      ).length;
      return { rows: [{ count }] as unknown as TRow[], rowCount: 1 };
    }

    // --- DEAD LETTERS ---
    if (normalized.startsWith('INSERT INTO') && normalized.includes('"txbus_dead_letters"')) {
      const id = params[0] as string;
      if (s.deadLetters.has(id)) {
        return { rows: [], rowCount: 0 };
      }
      s.deadLetters.set(id, {
        id,
        original_destination: params[1] as string,
        broker_name: params[2] as string,
        payload: params[3] as string,
        headers: JSON.parse(params[4] as string),
        partition_key: (params[5] as string | null) ?? null,
        priority: (params[6] as number | null) ?? null,
        idempotency_key: (params[7] as string | null) ?? null,
        failure_reason: params[8] as string,
        discard_reason: null,
        death_count: Number(params[9]),
        status: 'PENDING_REVIEW',
        created_at: this.now(),
        replayed_at: null,
        discarded_at: null,
      });
      return { rows: [{ id }] as unknown as TRow[], rowCount: 1 };
    }

    if (
      normalized.startsWith('SELECT * FROM') &&
      normalized.includes('"txbus_dead_letters"') &&
      normalized.includes('WHERE id = $1')
    ) {
      const row = s.deadLetters.get(params[0] as string);
      return {
        rows: row ? ([structuredClone(row)] as unknown as TRow[]) : [],
        rowCount: row ? 1 : 0,
      };
    }

    if (normalized.startsWith('SELECT * FROM') && normalized.includes('"txbus_dead_letters"')) {
      let list = Array.from(s.deadLetters.values());
      let idx = 0;
      if (normalized.includes('status = $')) {
        const status = params[idx++] as DeadLetterStatus;
        list = list.filter((r) => r.status === status);
      }
      if (normalized.includes('original_destination = $')) {
        const dest = params[idx++] as string;
        list = list.filter((r) => r.original_destination === dest);
      }
      list.sort((a, b) => b.created_at.getTime() - a.created_at.getTime());
      if (normalized.includes('LIMIT $')) {
        const limit = Number(params[idx]);
        list = list.slice(0, limit);
      }
      return {
        rows: list.map((r) => structuredClone(r)) as unknown as TRow[],
        rowCount: list.length,
      };
    }

    if (
      normalized.startsWith('UPDATE') &&
      normalized.includes('"txbus_dead_letters"') &&
      normalized.includes("SET status = 'REPLAYED'")
    ) {
      const id = params[0] as string;
      const row = s.deadLetters.get(id);
      if (row && row.status === 'PENDING_REVIEW') {
        row.status = 'REPLAYED';
        row.replayed_at = this.now();
        return { rows: [structuredClone(row)] as unknown as TRow[], rowCount: 1 };
      }
      return { rows: [], rowCount: 0 };
    }

    if (
      normalized.startsWith('UPDATE') &&
      normalized.includes('"txbus_dead_letters"') &&
      normalized.includes("SET status = 'DISCARDED'")
    ) {
      const id = params[0] as string;
      const reason = (params[1] as string | null) ?? null;
      const row = s.deadLetters.get(id);
      if (row && row.status === 'PENDING_REVIEW') {
        row.status = 'DISCARDED';
        row.discarded_at = this.now();
        row.discard_reason = reason;
        return { rows: [{ id }] as unknown as TRow[], rowCount: 1 };
      }
      return { rows: [], rowCount: 0 };
    }

    // --- IDEMPOTENCY ---
    if (normalized.startsWith('INSERT INTO') && normalized.includes('"txbus_idempotency"')) {
      const key = params[0] as string;
      const fenceToken = params[1] as string;
      const ownerId = (params[2] as string | null) ?? null;
      const ttlSeconds = Number(params[3]);
      const now = this.now();
      const expiresAt = new Date(now.getTime() + ttlSeconds * 1000);

      const existing = s.idempotency.get(key);
      if (!existing || existing.expires_at.getTime() < now.getTime()) {
        s.idempotency.set(key, {
          key,
          status: 'IN_PROGRESS',
          fence_token: fenceToken,
          owner_id: ownerId,
          result: null,
          created_at: now,
          completed_at: null,
          expires_at: expiresAt,
        });
        return {
          rows: [{ key, status: 'IN_PROGRESS', fence_token: fenceToken }] as unknown as TRow[],
          rowCount: 1,
        };
      }
      return { rows: [], rowCount: 0 };
    }

    if (
      normalized.startsWith('SELECT status, result, completed_at') &&
      normalized.includes('"txbus_idempotency"')
    ) {
      const key = params[0] as string;
      const now = this.now();
      const row = s.idempotency.get(key);
      if (!row || row.expires_at.getTime() < now.getTime()) {
        return { rows: [], rowCount: 0 };
      }
      return {
        rows: [
          {
            status: row.status,
            result: structuredClone(row.result),
            completed_at: row.completed_at,
          },
        ] as unknown as TRow[],
        rowCount: 1,
      };
    }

    if (
      normalized.startsWith('UPDATE') &&
      normalized.includes('"txbus_idempotency"') &&
      normalized.includes("SET status = 'COMPLETED'")
    ) {
      const key = params[0] as string;
      const fenceToken = params[1] as string;
      const resultJson = params[2] as string | null;
      const ttlSeconds = Number(params[3]);
      const row = s.idempotency.get(key);
      if (row && row.fence_token === fenceToken && row.status === 'IN_PROGRESS') {
        row.status = 'COMPLETED';
        row.result = resultJson === null ? null : JSON.parse(resultJson);
        row.completed_at = this.now();
        row.expires_at = new Date(this.nowMs + ttlSeconds * 1000);
        return { rows: [], rowCount: 1 };
      }
      return { rows: [], rowCount: 0 };
    }

    if (
      normalized.startsWith('DELETE FROM') &&
      normalized.includes('"txbus_idempotency"') &&
      normalized.includes('fence_token = $2')
    ) {
      const key = params[0] as string;
      const fenceToken = params[1] as string;
      const row = s.idempotency.get(key);
      if (row && row.fence_token === fenceToken && row.status === 'IN_PROGRESS') {
        s.idempotency.delete(key);
        return { rows: [], rowCount: 1 };
      }
      return { rows: [], rowCount: 0 };
    }

    if (
      normalized.startsWith('UPDATE') &&
      normalized.includes('"txbus_idempotency"') &&
      normalized.includes('SET expires_at = NOW()')
    ) {
      const key = params[0] as string;
      const fenceToken = params[1] as string;
      const ttlSeconds = Number(params[2]);
      const now = this.now();
      const row = s.idempotency.get(key);
      if (
        row &&
        row.fence_token === fenceToken &&
        row.status === 'IN_PROGRESS' &&
        row.expires_at.getTime() >= now.getTime()
      ) {
        row.expires_at = new Date(this.nowMs + ttlSeconds * 1000);
        return { rows: [{ key }] as unknown as TRow[], rowCount: 1 };
      }
      return { rows: [], rowCount: 0 };
    }

    if (
      normalized.startsWith('WITH doomed AS') &&
      normalized.includes('"txbus_idempotency"')
    ) {
      const batchSize = Number(params[0]);
      const now = this.now();
      let count = 0;
      for (const [k, row] of s.idempotency.entries()) {
        if (count >= batchSize) {
          break;
        }
        if (row.expires_at.getTime() < now.getTime()) {
          s.idempotency.delete(k);
          count += 1;
        }
      }
      return { rows: [], rowCount: count };
    }

    throw new Error(`Unhandled SQL in FakePostgresDb: ${normalized}`);
  }
}

function makeOutboxMsg(overrides: Partial<OutboxMessage> = {}): OutboxMessage {
  return {
    id: 'msg-1',
    destination: 'orders.created',
    payload: { orderId: 'o-1', amountCents: 4200 },
    headers: { 'x-correlation-id': 'corr-1' },
    partitionKey: 'acct-1',
    priority: 5,
    idempotencyKey: 'idem-1',
    correlationId: 'corr-1',
    causationId: 'cause-1',
    attempts: 0,
    createdAt: new Date('2026-01-01T00:00:00.000Z'),
    publishedAt: null,
    lockedBy: null,
    lockedUntil: null,
    lastError: null,
    ...overrides,
  };
}

describe('@txbus/adapter-postgres migrations & identifier validation', () => {
  it('generates quoted DDL with all tables, columns, and partial indexes', () => {
    expect(TXBUS_POSTGRES_MIGRATION_SQL).toContain(
      'CREATE TABLE IF NOT EXISTS "public"."txbus_outbox"',
    );
    expect(TXBUS_POSTGRES_MIGRATION_SQL).toContain(
      'next_attempt_at TIMESTAMPTZ NOT NULL DEFAULT NOW()',
    );
    expect(TXBUS_POSTGRES_MIGRATION_SQL).toContain(
      'ON "public"."txbus_outbox" (next_attempt_at ASC, created_at ASC)',
    );
    expect(TXBUS_POSTGRES_MIGRATION_SQL).toContain(
      'CREATE INDEX IF NOT EXISTS idx_txbus_outbox_published',
    );
    expect(TXBUS_POSTGRES_MIGRATION_SQL).toContain(
      'CREATE TABLE IF NOT EXISTS "public"."txbus_dead_letters"',
    );
    expect(TXBUS_POSTGRES_MIGRATION_SQL).toContain('idempotency_key TEXT');
    expect(TXBUS_POSTGRES_MIGRATION_SQL).toContain('discard_reason TEXT');
    expect(TXBUS_POSTGRES_MIGRATION_SQL).toContain(
      'CREATE INDEX IF NOT EXISTS idx_txbus_dead_letters_pending',
    );
    expect(TXBUS_POSTGRES_MIGRATION_SQL).toContain(
      'CREATE TABLE IF NOT EXISTS "public"."txbus_idempotency"',
    );
    expect(TXBUS_POSTGRES_MIGRATION_SQL).toContain(
      'CREATE INDEX IF NOT EXISTS idx_txbus_idempotency_expires_at',
    );
  });

  it('supports custom schemas and validates identifier length & character rules', () => {
    const customSql = getPostgresMigrationSql('ledger');
    expect(customSql).toContain('CREATE SCHEMA IF NOT EXISTS "ledger";');
    expect(customSql).toContain('CREATE TABLE IF NOT EXISTS "ledger"."txbus_outbox"');
    expect(customSql).toContain('ON "ledger"."txbus_outbox"');
    expect(customSql).toContain('CREATE TABLE IF NOT EXISTS "ledger"."txbus_dead_letters"');
    expect(customSql).toContain('CREATE TABLE IF NOT EXISTS "ledger"."txbus_idempotency"');

    expect(qualifyPgTable('payments', 'txbus_outbox')).toBe('"payments"."txbus_outbox"');
    expect(() => validatePgIdentifier('')).toThrow(/Invalid PostgreSQL/);
    expect(() => validatePgIdentifier('a'.repeat(64))).toThrow(/Invalid PostgreSQL/);
    expect(() => getPostgresMigrationSql('bad; DROP TABLE users')).toThrow(
      /Invalid PostgreSQL schema/,
    );
  });

  it('validates positive integers with normalizePositiveInt', () => {
    expect(normalizePositiveInt(10, 'ttl')).toBe(10);
    expect(normalizePositiveInt(10.9, 'ttl')).toBe(10);
    for (const bad of [0, -1, 0.5, Number.NaN, Number.POSITIVE_INFINITY]) {
      expect(() => normalizePositiveInt(bad, 'ttl')).toThrow(RangeError);
    }
  });
});

describe('withPostgresTransaction', () => {
  it('checks out a dedicated pool client, commits on success, and releases cleanly', async () => {
    const events: string[] = [];
    const client: SqlPoolClientLike = {
      async query(text) {
        events.push(text);
        return { rows: [], rowCount: 0 };
      },
      release(err) {
        events.push(`RELEASE:${String(err)}`);
      },
    };
    const pool: SqlPoolLike = {
      async query() {
        throw new Error('Should not use pool.query when pool.connect() exists');
      },
      async connect() {
        events.push('CONNECT');
        return client;
      },
    };

    const result = await withPostgresTransaction(pool, async (tx) => {
      await tx.query('INSERT INTO test VALUES (1)');
      return 'ok';
    });

    expect(result).toBe('ok');
    expect(events).toEqual([
      'CONNECT',
      'BEGIN',
      'INSERT INTO test VALUES (1)',
      'COMMIT',
      'RELEASE:undefined',
    ]);
  });

  it('distinguishes pg.Client/PoolClient (has both connect and release) from pg.Pool', async () => {
    const events: string[] = [];
    const alreadyCheckedOutClient = {
      async connect() {
        throw new Error('Should not call connect() on an already-checked-out client');
      },
      async query(text: string) {
        events.push(text);
        return { rows: [], rowCount: 0 };
      },
      release() {
        events.push('CLIENT_RELEASE_CALLED_UNEXPECTEDLY');
      },
    };

    await withPostgresTransaction(alreadyCheckedOutClient, async (tx) => {
      await tx.query('SELECT 42');
    });

    expect(events).toEqual(['BEGIN', 'SELECT 42', 'COMMIT']);
  });

  it('distinguishes standalone pg.Client (connect/end/escapeLiteral/_connected, no release) from pg.Pool', async () => {
    const events: string[] = [];
    const standaloneClient = {
      _connected: true,
      processID: 12345,
      async connect() {
        throw new Error('Should not call connect() on a standalone pg.Client');
      },
      async end() {},
      escapeLiteral(val: string) {
        return `'${val}'`;
      },
      async query(text: string) {
        events.push(text);
        return { rows: [], rowCount: 0 };
      },
    };

    const result = await withPostgresTransaction(standaloneClient, async (tx) => {
      await tx.query('SELECT 99');
      return 'standalone-ok';
    });

    expect(result).toBe('standalone-ok');
    expect(events).toEqual(['BEGIN', 'SELECT 99', 'COMMIT']);
  });

  it('passes releaseErr to client.release(err) when BEGIN fails or ROLLBACK throws', async () => {
    // Case 1: BEGIN fails -> do not call ROLLBACK, pass error to release(err)
    const beginFailEvents: string[] = [];
    const releaseArgs1: unknown[] = [];
    const beginErr = new Error('connection terminated');

    const poolBeginFails: SqlPoolLike = {
      async query() {
        return { rows: [], rowCount: 0 };
      },
      async connect() {
        return {
          async query(text) {
            beginFailEvents.push(text);
            throw beginErr;
          },
          release(err) {
            releaseArgs1.push(err);
          },
        };
      },
    };

    await expect(
      withPostgresTransaction(poolBeginFails, async () => 'unreachable'),
    ).rejects.toThrow('connection terminated');
    expect(beginFailEvents).toEqual(['BEGIN']);
    expect(releaseArgs1).toEqual([beginErr]);

    // Case 2: fn throws AND ROLLBACK throws -> pass rollbackErr to release(err)
    const rollbackErr = new Error('socket closed during rollback');
    const releaseArgs2: unknown[] = [];

    const poolRollbackFails: SqlPoolLike = {
      async query() {
        return { rows: [], rowCount: 0 };
      },
      async connect() {
        return {
          async query(text) {
            if (text === 'ROLLBACK') {
              throw rollbackErr;
            }
            return { rows: [], rowCount: 0 };
          },
          release(err) {
            releaseArgs2.push(err);
          },
        };
      },
    };

    await expect(
      withPostgresTransaction(poolRollbackFails, async () => {
        throw new Error('domain error');
      }),
    ).rejects.toThrow('domain error');
    expect(releaseArgs2).toEqual([rollbackErr]);
  });
});

describe('PostgresOutboxStore', () => {
  it('emits quoted SQL, attempts increment on expired lease reclaim, and id ASC tie-breaker', async () => {
    const db = new FakePostgresDb();
    const outbox = new PostgresOutboxStore(db, { schema: 'payments' });

    await outbox.claimBatch({
      workerId: 'worker-42',
      leaseDurationMs: 15_000,
      limit: 25,
    });

    const lastQuery = db.queries.at(-1)!;
    expect(lastQuery.text).toContain('UPDATE "payments"."txbus_outbox"');
    expect(lastQuery.text).toContain('SET locked_by = $1');
    expect(lastQuery.text).toContain(
      'WHEN locked_until IS NOT NULL AND locked_until < NOW() THEN attempts + 1',
    );
    expect(lastQuery.text).toContain('ORDER BY created_at ASC, id ASC');
    expect(lastQuery.text).toContain('FOR UPDATE SKIP LOCKED');
    expect(lastQuery.params).toEqual(['worker-42', 15_000, 25]);

    await expect(
      outbox.claimBatch({ workerId: 'w', leaseDurationMs: 0, limit: 10 }),
    ).rejects.toThrow(RangeError);
    await expect(
      outbox.claimBatch({ workerId: 'w', leaseDurationMs: 1000, limit: -5 }),
    ).rejects.toThrow(RangeError);
  });

  it('chunks insertBatchInTx into 500-row batches and validates priority & delayMs', async () => {
    const db = new FakePostgresDb();
    const outbox = postgresOutbox(db);

    const events: OutboxMessage[] = Array.from({ length: 1205 }, (_, i) =>
      makeOutboxMsg({ id: `batch-${String(i).padStart(4, '0')}` }),
    );

    await withPostgresTransaction(db, async (tx) => {
      await outbox.insertBatchInTx(tx, events);
    });

    const insertQueries = db.queries.filter((q) =>
      q.text.startsWith('INSERT INTO "public"."txbus_outbox"'),
    );
    expect(insertQueries).toHaveLength(3);
    expect(insertQueries[0]?.params.length).toBe(500 * 13);
    expect(insertQueries[1]?.params.length).toBe(500 * 13);
    expect(insertQueries[2]?.params.length).toBe(205 * 13);
    expect(await outbox.countPending()).toBe(1205);

    await expect(
      outbox.insertInTx(db, makeOutboxMsg({ id: 'bad-prio', priority: 99999 })),
    ).rejects.toThrow(RangeError);
    await expect(
      outbox.insertInTx(db, makeOutboxMsg({ id: 'bad-delay', delayMs: -10 })),
    ).rejects.toThrow(RangeError);
  });

  it('round-trips JSONB string payloads without double-parsing ("12345", "true", json string)', async () => {
    const db = new FakePostgresDb();
    const outbox = postgresOutbox(db);

    await withPostgresTransaction(db, async (tx) => {
      await outbox.insertInTx(
        tx,
        makeOutboxMsg({ id: 'str-num', payload: '12345', createdAt: new Date(db.nowMs + 1) }),
      );
      await outbox.insertInTx(
        tx,
        makeOutboxMsg({ id: 'str-bool', payload: 'true', createdAt: new Date(db.nowMs + 2) }),
      );
      await outbox.insertInTx(
        tx,
        makeOutboxMsg({ id: 'str-json', payload: '{"a":1}', createdAt: new Date(db.nowMs + 3) }),
      );
    });

    const claimed = await outbox.claimBatch({
      limit: 10,
      workerId: 'w-1',
      leaseDurationMs: 10_000,
    });

    expect(claimed.map((m) => [m.id, typeof m.payload, m.payload])).toEqual([
      ['str-num', 'string', '12345'],
      ['str-bool', 'string', 'true'],
      ['str-json', 'string', '{"a":1}'],
    ]);
  });

  it('increments attempts on expired-lease reclaim and enforces owner fencing', async () => {
    const db = new FakePostgresDb();
    const outbox = postgresOutbox(db);

    await withPostgresTransaction(db, async (tx) => {
      await outbox.insertInTx(tx, makeOutboxMsg({ id: 'm-fence' }));
    });

    const [claimedA] = await outbox.claimBatch({
      limit: 1,
      workerId: 'worker-a',
      leaseDurationMs: 5_000,
    });
    expect(claimedA?.lockedBy).toBe('worker-a');
    expect(claimedA?.attempts).toBe(0);

    // Worker A crashes while holding lease -> Worker B reclaims -> attempts increments to 1!
    db.nowMs += 6_000;
    const [claimedB] = await outbox.claimBatch({
      limit: 1,
      workerId: 'worker-b',
      leaseDurationMs: 10_000,
    });
    expect(claimedB?.lockedBy).toBe('worker-b');
    expect(claimedB?.attempts).toBe(1);

    // Zombie Worker A cannot mutate row owned by Worker B
    await outbox.markPublished('m-fence', 'worker-a');
    await outbox.markFailed('m-fence', 'worker-a', 'stale error', new Date(db.nowMs + 1000));
    await outbox.releaseLease('m-fence', 'worker-a');
    await outbox.moveToDeadLetter('m-fence', 'worker-a', 'stale dlq');

    const row = db.outbox.get('m-fence')!;
    expect(row.published_at).toBeNull();
    expect(row.dead_lettered_at).toBeNull();
    expect(row.attempts).toBe(1);
    expect(row.locked_by).toBe('worker-b');

    await outbox.markPublished('m-fence', 'worker-b');
    expect(db.outbox.get('m-fence')?.published_at).not.toBeNull();
    expect(await outbox.countPending()).toBe(0);
  });

  it('integrates with @txbus/core OutboxRelay for dead-lettering', async () => {
    const db = new FakePostgresDb();
    const outbox = postgresOutbox(db);
    const deadLetters = postgresDeadLetters(db);

    await withPostgresTransaction(db, async (tx) => {
      await outbox.insertInTx(tx, makeOutboxMsg({ id: 'm-ok' }));
      await outbox.insertInTx(
        tx,
        makeOutboxMsg({
          id: 'm-fail',
          createdAt: new Date('2026-01-01T00:00:02.000Z'),
        }),
      );
    });

    const publishedIds: string[] = [];
    const broker: MessageBrokerAdapter = {
      name: 'mock-broker',
      capabilities: {
        nativeRetries: false,
        nativeDlq: false,
        priorityQueues: false,
        orderedPartitions: true,
        visibilityExtension: false,
        delayedDelivery: false,
        replayable: false,
      },
      async publish(msg) {
        if (msg.id === 'm-fail') {
          throw new Error('Broker down');
        }
        publishedIds.push(msg.id);
      },
      async subscribe() {
        return { stop: async () => {} };
      },
    };

    const relay = new OutboxRelay({
      outbox,
      deadLetters,
      resolveBroker: () => broker,
      maxPublishAttempts: 1,
      workerId: 'relay-pg-1',
    });

    const summary = await relay.runOnce();
    expect(summary).toEqual({ claimed: 2, published: 1, failed: 0, deadLettered: 1 });
    expect(publishedIds).toEqual(['m-ok']);
    expect(await outbox.countPending()).toBe(0);
  });
});

describe('PostgresDeadLetterStore', () => {
  it('preserves failure_reason when discarding into discard_reason', async () => {
    const db = new FakePostgresDb();
    const dlq = new PostgresDeadLetterStore(db);

    await dlq.record({
      id: 'dlq-discard-1',
      originalDestination: 'orders.created',
      brokerName: 'sqs',
      payload: '{"orderId":"o-2"}',
      headers: {},
      failureReason: 'Root cause: downstream 422',
      deathCount: 2,
    });

    expect(await dlq.discard('dlq-discard-1', 'Customer cancelled manually')).toBe(true);
    expect(await dlq.discard('dlq-discard-1')).toBe(false);

    const record = await dlq.getById('dlq-discard-1');
    expect(record?.status).toBe('DISCARDED');
    expect(record?.failureReason).toBe('Root cause: downstream 422');
    expect(db.deadLetters.get('dlq-discard-1')?.discard_reason).toBe(
      'Customer cancelled manually',
    );
  });

  it('validates filter.limit in list() against NaN, Infinity, and negative numbers', async () => {
    const db = new FakePostgresDb();
    const dlq = new PostgresDeadLetterStore(db);

    for (const badLimit of [Number.NaN, Number.POSITIVE_INFINITY, Number.NEGATIVE_INFINITY, -1]) {
      await expect(dlq.list({ limit: badLimit })).rejects.toThrow(RangeError);
    }

    await expect(dlq.list({ limit: 0 })).resolves.toEqual([]);
  });

  it('preserves original idempotencyKey, correlationId, causationId, and occurred-at on replay', async () => {
    const db = new FakePostgresDb();
    const outbox = postgresOutbox(db);
    const dlq = postgresDeadLetters(db);

    // Original outbox row still exists in txbus_outbox as dead_lettered -> replay must NOT PK-collide!
    await withPostgresTransaction(db, async (tx) => {
      await outbox.insertInTx(tx, makeOutboxMsg({ id: 'orig-msg-99', idempotencyKey: 'pay-idem-99' }));
    });
    const [claimed] = await outbox.claimBatch({
      limit: 1,
      workerId: 'relay-1',
      leaseDurationMs: 5000,
    });
    expect(claimed?.id).toBe('orig-msg-99');
    await outbox.moveToDeadLetter('orig-msg-99', 'relay-1', 'Schema error');

    await dlq.record({
      id: 'orig-msg-99',
      originalDestination: 'payments.charge',
      brokerName: 'rabbitmq',
      payload: JSON.stringify({ chargeId: 'ch-1', cents: 1500 }),
      headers: {
        'x-death': '2',
        'x-first-death-exchange': 'payments',
        'x-first-death-queue': 'payments.charge',
        'x-first-death-reason': 'rejected',
        'x-txbus-dlq-reason': 'Schema error',
        'x-txbus-original-destination': 'payments.charge',
        'x-txbus-death-count': 5,
        'x-txbus-idempotency-key': 'pay-idem-99',
        'x-txbus-original-occurred-at': '2025-12-01T12:00:00.000Z',
        'x-correlation-id': 'corr-77',
        'x-causation-id': 'cause-88',
      },
      partitionKey: 'cust-7',
      priority: 9,
      failureReason: 'Schema error',
      deathCount: 5,
    });

    // Simulate outbox failure during replay -> transaction must roll back DLQ status!
    const failingOutbox = {
      insertInTx: vi.fn(async () => {
        throw new Error('disk full');
      }),
      claimBatch: outbox.claimBatch.bind(outbox),
      markPublished: outbox.markPublished.bind(outbox),
      markFailed: outbox.markFailed.bind(outbox),
    };
    await expect(
      withPostgresTransaction(db, (tx) =>
        dlq.replayInTx(tx, 'orig-msg-99', failingOutbox),
      ),
    ).rejects.toThrow('disk full');
    expect((await dlq.getById('orig-msg-99'))?.status).toBe('PENDING_REVIEW');

    const controller = new ReplayController({
      runInTx: (fn) => withPostgresTransaction(db, fn),
      deadLetters: dlq,
      outbox,
    });

    const replayedMsg = await controller.replayOne('orig-msg-99', {
      overridePayload: JSON.stringify({ chargeId: 'ch-1', cents: 1600 }),
      extraHeaders: { 'x-operator': 'oncall' },
    });

    expect(replayedMsg.id).not.toBe('orig-msg-99');
    expect(replayedMsg.idempotencyKey).toBe('pay-idem-99');
    expect(replayedMsg.correlationId).toBe('corr-77');
    expect(replayedMsg.causationId).toBe('cause-88');
    expect(replayedMsg.headers).toEqual({
      'x-txbus-idempotency-key': 'pay-idem-99',
      'x-txbus-original-occurred-at': '2025-12-01T12:00:00.000Z',
      'x-correlation-id': 'corr-77',
      'x-causation-id': 'cause-88',
      'x-operator': 'oncall',
      'x-txbus-replayed-from': 'orig-msg-99',
    });
    expect(replayedMsg.payload).toEqual({ chargeId: 'ch-1', cents: 1600 });
    expect((await dlq.getById('orig-msg-99'))?.status).toBe('REPLAYED');

    // Second replay must fail
    await expect(controller.replayOne('orig-msg-99')).rejects.toBeInstanceOf(
      DeadLetterReplayError,
    );
  });
});

describe('PostgresIdempotencyStore', () => {
  it('round-trips undefined, null, false, 0, "", "12345", "true", and json strings with exact typeof fidelity', async () => {
    const db = new FakePostgresDb();
    const store = new PostgresIdempotencyStore(db);

    const cases: Array<{ key: string; value: unknown }> = [
      { key: 'k-undef', value: undefined },
      { key: 'k-null', value: null },
      { key: 'k-false', value: false },
      { key: 'k-zero', value: 0 },
      { key: 'k-empty', value: '' },
      { key: 'k-numstr', value: '12345' },
      { key: 'k-boolstr', value: 'true' },
      { key: 'k-jsonstr', value: '{"a":1}' },
      { key: 'k-obj', value: { receiptId: 'rcpt-1', cents: 500 } },
    ];

    for (const c of cases) {
      const acq = await store.acquire(c.key, 60);
      if (acq.status !== 'ACQUIRED') throw new Error('expected ACQUIRED');
      await store.complete(c.key, acq.fenceToken, 60, c.value);

      const replay = await store.acquire(c.key, 60);
      expect(replay.status).toBe('COMPLETED');
      if (replay.status === 'COMPLETED') {
        expect(replay.result).toEqual(c.value);
        expect(typeof replay.result).toBe(typeof c.value);
      }

      const got = await store.get(c.key);
      expect(got?.status).toBe('COMPLETED');
      expect(got?.result).toEqual(c.value);
      expect(typeof got?.result).toBe(typeof c.value);
    }
  });

  it('bounds purgeExpired(batchSize) via CTE LIMIT and validates TTL/batchSize', async () => {
    const db = new FakePostgresDb();
    const store = postgresIdempotency(db);

    for (let i = 0; i < 5; i += 1) {
      const acq = await store.acquire(`exp-${i}`, 5);
      if (acq.status === 'ACQUIRED') {
        await store.complete(`exp-${i}`, acq.fenceToken, 5, { i });
      }
    }

    db.nowMs += 10_000;
    expect(await store.purgeExpired(2)).toBe(2);
    expect(await store.purgeExpired(2)).toBe(2);
    expect(await store.purgeExpired(2)).toBe(1);
    expect(await store.purgeExpired(2)).toBe(0);

    await expect(store.acquire('k', 0)).rejects.toThrow(RangeError);
    await expect(store.complete('k', 'tok', -1)).rejects.toThrow(RangeError);
    await expect(store.extendLease('k', 'tok', Number.NaN)).rejects.toThrow(RangeError);
    await expect(store.purgeExpired(0)).rejects.toThrow(RangeError);
  });

  it('enforces owner fencing on expired lease recovery', async () => {
    const db = new FakePostgresDb();
    const store = postgresIdempotency(db);

    const acqA = await store.acquire('job-1', 5, 'worker-a');
    if (acqA.status !== 'ACQUIRED') throw new Error('expected ACQUIRED');

    db.nowMs += 6_000;
    const acqB = await store.acquire('job-1', 30, 'worker-b');
    if (acqB.status !== 'ACQUIRED') throw new Error('expected ACQUIRED');

    // Zombie Worker A cannot hijack or delete Worker B's lease
    await store.complete('job-1', acqA.fenceToken, 30, { stale: true });
    await store.release('job-1', acqA.fenceToken);
    expect(await store.extendLease('job-1', acqA.fenceToken, 30)).toBe(false);
    expect((await store.get('job-1'))?.status).toBe('IN_PROGRESS');

    await store.complete('job-1', acqB.fenceToken, 30, { ok: true });
    expect(await store.acquire('job-1', 30)).toEqual({
      status: 'COMPLETED',
      result: { ok: true },
    });
  });
});
