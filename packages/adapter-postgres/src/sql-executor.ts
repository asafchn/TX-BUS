/**
 * Minimal query result contract compatible with `pg.QueryResult`, Drizzle raw executors,
 * and custom Postgres test doubles.
 */
export interface SqlQueryResult<TRow = Record<string, unknown>> {
  rows: TRow[];
  rowCount?: number | null;
}

/**
 * Minimal structural Postgres query executor interface.
 * Compatible with `pg.Pool`, `pg.PoolClient`, `pg.Client`, and custom transaction wrappers.
 */
export interface SqlExecutor {
  query<TRow = Record<string, unknown>>(
    text: string,
    params?: readonly unknown[],
  ): Promise<SqlQueryResult<TRow>>;
}

/**
 * Pooled connection handle acquired via `SqlPoolLike.connect()`.
 */
export interface SqlPoolClientLike extends SqlExecutor {
  release(err?: Error | boolean): void;
}

/**
 * Minimal pool-like Postgres client capable of checking out a dedicated connection
 * for multi-statement `BEGIN` / `COMMIT` / `ROLLBACK` transactions.
 */
export interface SqlPoolLike extends SqlExecutor {
  connect?(): Promise<SqlPoolClientLike>;
}

const PG_IDENTIFIER_RE = /^[a-zA-Z_][a-zA-Z0-9_]*$/;
const MAX_PG_IDENTIFIER_LENGTH = 63;

/**
 * Validates a PostgreSQL schema or table identifier (1..63 chars) so dynamic
 * table qualification cannot introduce SQL injection or silent truncation.
 */
export function validatePgIdentifier(identifier: string, label = 'identifier'): string {
  if (
    typeof identifier !== 'string' ||
    identifier.length < 1 ||
    identifier.length > MAX_PG_IDENTIFIER_LENGTH ||
    !PG_IDENTIFIER_RE.test(identifier)
  ) {
    throw new Error(
      `Invalid PostgreSQL ${label} "${String(identifier)}": must be 1..${MAX_PG_IDENTIFIER_LENGTH} chars matching ${PG_IDENTIFIER_RE.source}`,
    );
  }
  return identifier;
}

/**
 * Qualifies a PostgreSQL table name as `"<schema>"."<table>"` after validating both identifiers.
 */
export function qualifyPgTable(schema: string, tableName: string): string {
  const safeSchema = validatePgIdentifier(schema, 'schema');
  const safeTable = validatePgIdentifier(tableName, 'tableName');
  return `"${safeSchema}"."${safeTable}"`;
}

/**
 * Validates and truncates a positive finite integer option (TTL, batch limit, lease duration).
 */
export function normalizePositiveInt(value: number, name: string): number {
  if (typeof value !== 'number' || !Number.isFinite(value) || value <= 0) {
    throw new RangeError(
      `${name} must be a positive finite number, received ${String(value)}`,
    );
  }
  const truncated = Math.trunc(value);
  if (truncated < 1) {
    throw new RangeError(`${name} must be at least 1, received ${String(value)}`);
  }
  return truncated;
}

/**
 * Executes `fn` inside a PostgreSQL transaction (`BEGIN` / `COMMIT` / `ROLLBACK`).
 *
 * Distinguishes `pg.Pool` (has `connect()`, lacks `release()`) from already-checked-out
 * `pg.Client` / `pg.PoolClient` instances. When `BEGIN` fails or `ROLLBACK` throws,
 * passes `releaseErr` to `client.release(releaseErr)` so `pg.Pool` destroys the tainted
 * connection instead of recycling an aborted transaction.
 */
export async function withPostgresTransaction<TResult>(
  pool: SqlPoolLike,
  fn: (tx: SqlExecutor) => Promise<TResult>,
): Promise<TResult> {
  const candidate = pool as unknown as Record<string, unknown>;
  const isSingleClient =
    typeof candidate['release'] === 'function' ||
    typeof candidate['escapeLiteral'] === 'function' ||
    '_connected' in candidate ||
    'processID' in candidate;
  const isPoolWithConnect = typeof pool.connect === 'function' && !isSingleClient;

  if (isPoolWithConnect) {
    const client = await pool.connect!();
    if (
      !client ||
      typeof client.query !== 'function' ||
      typeof client.release !== 'function'
    ) {
      throw new TypeError(
        'SqlPoolLike.connect() must return a client with query() and release() methods',
      );
    }

    let begun = false;
    let releaseErr: Error | boolean | undefined;

    try {
      try {
        await client.query('BEGIN');
        begun = true;
      } catch (beginErr) {
        releaseErr = beginErr instanceof Error ? beginErr : true;
        throw beginErr;
      }

      const result = await fn(client);
      await client.query('COMMIT');
      return result;
    } catch (err) {
      if (begun) {
        try {
          await client.query('ROLLBACK');
        } catch (rollbackErr) {
          releaseErr = rollbackErr instanceof Error ? rollbackErr : true;
        }
      }
      throw err;
    } finally {
      if (releaseErr !== undefined) {
        client.release(releaseErr);
      } else {
        client.release();
      }
    }
  }

  let begun = false;
  try {
    await pool.query('BEGIN');
    begun = true;
    const result = await fn(pool);
    await pool.query('COMMIT');
    return result;
  } catch (err) {
    if (begun) {
      try {
        await pool.query('ROLLBACK');
      } catch {
        // Preserve the original error.
      }
    }
    throw err;
  }
}
