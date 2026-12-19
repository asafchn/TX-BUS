-- TxBus Live Demo PostgreSQL Schema
-- Matches packages/adapter-postgres/sql/001_txbus_schema.sql plus demo domain tables.

CREATE TABLE IF NOT EXISTS public.txbus_outbox (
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
  ON public.txbus_outbox (next_attempt_at ASC, created_at ASC)
  WHERE published_at IS NULL AND dead_lettered_at IS NULL;

CREATE INDEX IF NOT EXISTS idx_txbus_outbox_published
  ON public.txbus_outbox (published_at)
  WHERE published_at IS NOT NULL;

CREATE TABLE IF NOT EXISTS public.txbus_dead_letters (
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
  ON public.txbus_dead_letters (original_destination, created_at DESC)
  WHERE status = 'PENDING_REVIEW';

CREATE TABLE IF NOT EXISTS public.txbus_idempotency (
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
  ON public.txbus_idempotency (expires_at);

CREATE TABLE IF NOT EXISTS public.demo_orders (
  id TEXT PRIMARY KEY,
  idempotency_key TEXT UNIQUE NOT NULL,
  amount_cents INTEGER NOT NULL,
  tier TEXT NOT NULL,
  status TEXT NOT NULL DEFAULT 'CREATED',
  created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS public.demo_payments (
  id TEXT PRIMARY KEY,
  order_id TEXT NOT NULL,
  external_idempotency_key TEXT UNIQUE NOT NULL,
  stripe_charge_id TEXT NOT NULL,
  amount_cents INTEGER NOT NULL,
  status TEXT NOT NULL DEFAULT 'CHARGED',
  created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS public.demo_shipments (
  id TEXT PRIMARY KEY,
  order_id TEXT UNIQUE NOT NULL,
  tracking_code TEXT NOT NULL,
  created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS public.demo_notifications (
  id TEXT PRIMARY KEY,
  order_id TEXT NOT NULL,
  tier TEXT NOT NULL,
  priority INTEGER NOT NULL DEFAULT 0,
  channel TEXT NOT NULL,
  created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS public.demo_analytics (
  id TEXT PRIMARY KEY,
  order_id TEXT NOT NULL,
  event_type TEXT NOT NULL,
  amount_cents INTEGER NOT NULL,
  created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS public.demo_fraud_checks (
  id TEXT PRIMARY KEY,
  order_id TEXT UNIQUE NOT NULL,
  risk_score INTEGER NOT NULL,
  decision TEXT NOT NULL,
  created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS public.demo_inventory (
  sku TEXT PRIMARY KEY,
  reserved INTEGER NOT NULL DEFAULT 0,
  updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS public.demo_audit_log (
  id TEXT PRIMARY KEY,
  order_id TEXT NOT NULL,
  actor TEXT NOT NULL,
  action TEXT NOT NULL,
  created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);
