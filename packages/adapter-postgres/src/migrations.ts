import { validatePgIdentifier } from './sql-executor.js';

/**
 * Returns the idempotent PostgreSQL DDL migration script for all `txbus` tables
 * and indexes scoped to `schema` (defaults to `"public"`).
 */
export function getPostgresMigrationSql(schema = 'public'): string {
  const safeSchema = validatePgIdentifier(schema, 'schema');
  const schemaPrefix =
    safeSchema === 'public' ? '' : `CREATE SCHEMA IF NOT EXISTS "${safeSchema}";\n\n`;

  return `${schemaPrefix}CREATE TABLE IF NOT EXISTS "${safeSchema}"."txbus_outbox" (
  id TEXT PRIMARY KEY,
  destination TEXT NOT NULL,
  payload JSONB NOT NULL,
  headers JSONB NOT NULL DEFAULT '{}'::jsonb,
  partition_key TEXT,
  priority SMALLINT,
  idempotency_key TEXT NOT NULL,
  correlation_id TEXT,
  causation_id TEXT,
  delay_ms INTEGER,
  attempts INTEGER NOT NULL DEFAULT 0,
  created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
  next_attempt_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
  published_at TIMESTAMPTZ,
  dead_lettered_at TIMESTAMPTZ,
  locked_by TEXT,
  locked_until TIMESTAMPTZ,
  last_error TEXT
);

CREATE INDEX IF NOT EXISTS idx_txbus_outbox_pending
  ON "${safeSchema}"."txbus_outbox" (next_attempt_at ASC, created_at ASC)
  WHERE published_at IS NULL AND dead_lettered_at IS NULL;

CREATE INDEX IF NOT EXISTS idx_txbus_outbox_published
  ON "${safeSchema}"."txbus_outbox" (published_at)
  WHERE published_at IS NOT NULL;

CREATE TABLE IF NOT EXISTS "${safeSchema}"."txbus_dead_letters" (
  id TEXT PRIMARY KEY,
  original_destination TEXT NOT NULL,
  broker_name TEXT NOT NULL,
  payload TEXT NOT NULL,
  headers JSONB NOT NULL DEFAULT '{}'::jsonb,
  partition_key TEXT,
  priority SMALLINT,
  idempotency_key TEXT,
  failure_reason TEXT NOT NULL,
  discard_reason TEXT,
  death_count INTEGER NOT NULL DEFAULT 1,
  status TEXT NOT NULL DEFAULT 'PENDING_REVIEW'
    CHECK (status IN ('PENDING_REVIEW', 'REPLAYED', 'DISCARDED')),
  created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
  replayed_at TIMESTAMPTZ,
  discarded_at TIMESTAMPTZ
);

CREATE INDEX IF NOT EXISTS idx_txbus_dead_letters_pending
  ON "${safeSchema}"."txbus_dead_letters" (original_destination, created_at DESC)
  WHERE status = 'PENDING_REVIEW';

CREATE TABLE IF NOT EXISTS "${safeSchema}"."txbus_idempotency" (
  key TEXT PRIMARY KEY,
  status TEXT NOT NULL CHECK (status IN ('IN_PROGRESS', 'COMPLETED')),
  fence_token TEXT NOT NULL,
  owner_id TEXT,
  result JSONB,
  created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
  completed_at TIMESTAMPTZ,
  expires_at TIMESTAMPTZ NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_txbus_idempotency_expires_at
  ON "${safeSchema}"."txbus_idempotency" (expires_at);
`;
}

/**
 * Default PostgreSQL migration SQL for the `public` schema.
 */
export const TXBUS_POSTGRES_MIGRATION_SQL: string = getPostgresMigrationSql('public');
