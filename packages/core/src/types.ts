import { inspect } from 'node:util';

export type MessageHeaders = Record<string, string | number | boolean | undefined>;

/**
 * Capability matrix exposed by each broker adapter so core routing, validation,
 * and middleware know which features are native vs. polyfilled in `@txbus/core`.
 */
export interface BrokerCapabilities {
  nativeRetries: boolean;
  nativeDlq: boolean;
  priorityQueues: boolean;
  orderedPartitions: boolean;
  visibilityExtension: boolean;
  delayedDelivery: boolean;
  replayable: boolean;
}

/**
 * Event input supplied by application code inside a database transaction
 * before `@txbus/core` normalizes defaults into an `OutboxMessage`.
 */
export interface NewOutboxEvent<TPayload = unknown> {
  id?: string;
  destination: string;
  payload: TPayload;
  headers?: MessageHeaders;
  partitionKey?: string;
  priority?: number;
  idempotencyKey?: string;
  correlationId?: string;
  causationId?: string;
  delayMs?: number;
  occurredAt?: Date;
}

/**
 * Normalized transactional outbox record persisted atomically with domain state
 * and later published to a message broker by `OutboxRelay`.
 */
export interface OutboxMessage<TPayload = unknown> {
  id: string;
  destination: string;
  payload: TPayload;
  headers: MessageHeaders;
  partitionKey?: string;
  priority?: number;
  idempotencyKey: string;
  correlationId?: string;
  causationId?: string;
  delayMs?: number;
  attempts: number;
  createdAt: Date;
  publishedAt?: Date | null;
  lockedBy?: string | null;
  lockedUntil?: Date | null;
  lastError?: string | null;
}

/**
 * Message delivered to a consumer handler by a broker adapter.
 */
export interface IncomingMessage<TPayload = unknown> {
  id: string;
  destination: string;
  payload: TPayload;
  rawPayload: string | Uint8Array;
  headers: MessageHeaders;
  partitionKey?: string;
  priority?: number;
  idempotencyKey: string;
  correlationId?: string;
  attempt: number;
  timestamp: Date;
  brokerName: string;
  metadata?: Record<string, unknown>;
}

/**
 * Execution context passed to consumer handlers.
 */
export interface ConsumerContext {
  signal: AbortSignal;
  brokerName: string;
  extendVisibility?: (extraSeconds: number) => Promise<void>;
  heartbeat?: () => Promise<void>;
}

export type ConsumerHandler<TPayload = unknown> = (
  msg: IncomingMessage<TPayload>,
  ctx: ConsumerContext,
) => Promise<void>;

export type ConsumerMiddleware = (next: ConsumerHandler) => ConsumerHandler;

/**
 * Options controlling consumer subscription, concurrency, idempotency,
 * retry/DLQ polyfills, and broker-specific routing filters.
 */
export interface SubscribeOptions {
  consumerGroup?: string;
  concurrency?: number;
  prefetch?: number;
  maxRetries?: number;
  retryBackoffMs?: number;
  maxRetryBackoffMs?: number;
  dlqDestination?: string;
  idempotencyTtlSeconds?: number;
  idempotencyLeaseTtlSeconds?: number;
  idempotencyKeyExtractor?: (msg: IncomingMessage) => string;
  disableIdempotency?: boolean;
  visibilityTimeoutSeconds?: number;
  autoExtendVisibility?: boolean;
  priority?: { maxPriority?: number };
  routingKeys?: string[];
  headersMatch?: {
    match: 'all' | 'any';
    headers: Record<string, string | number | boolean>;
  };
  middlewares?: ConsumerMiddleware[];
}

export interface SubscriptionHandle {
  stop(): Promise<void>;
}

/**
 * Unified contract implemented by all broker adapters (Kafka, SQS, RabbitMQ, Memory).
 */
export interface MessageBrokerAdapter {
  readonly name: string;
  readonly capabilities: BrokerCapabilities;
  publish(msg: OutboxMessage): Promise<void>;
  publishBatch?(msgs: OutboxMessage[]): Promise<void>;
  subscribe(
    topic: string,
    handler: ConsumerHandler,
    opts?: SubscribeOptions,
  ): Promise<SubscriptionHandle>;
  publishToDlq?(
    dlqDestination: string,
    msg: IncomingMessage,
    reason: string,
    error?: unknown,
  ): Promise<void>;
  healthCheck?(): Promise<boolean>;
  close?(): Promise<void>;
}

export interface ClaimBatchOptions {
  limit: number;
  workerId: string;
  leaseDurationMs: number;
}

/**
 * Transactional outbox persistence interface implemented by DB adapters
 * (e.g., Postgres, Memory). Uses owner-fenced leases (`workerId`) so crashed or
 * zombie relay workers cannot overwrite newer leases.
 */
export interface OutboxStoreAdapter<TTx = unknown> {
  insertInTx(tx: TTx, event: OutboxMessage): Promise<void>;
  insertBatchInTx?(tx: TTx, events: OutboxMessage[]): Promise<void>;
  claimBatch(opts: ClaimBatchOptions): Promise<OutboxMessage[]>;
  markPublished(id: string, workerId: string): Promise<void>;
  markFailed(id: string, workerId: string, error: string, nextAttemptAt?: Date): Promise<void>;
  moveToDeadLetter?(id: string, workerId: string, error: string): Promise<void>;
  releaseLease?(id: string, workerId: string): Promise<void>;
  countPending?(): Promise<number>;
}

/**
 * Transaction-agnostic slice of `OutboxStoreAdapter` used by background relay workers.
 */
export type OutboxRelayStore = Omit<OutboxStoreAdapter<never>, 'insertInTx' | 'insertBatchInTx'>;

export type IdempotencyAcquireResult<TResult = unknown> =
  | { status: 'ACQUIRED'; fenceToken: string }
  | { status: 'IN_PROGRESS' }
  | { status: 'COMPLETED'; result?: TResult };

/**
 * Distributed idempotency store with owner-fenced leases (`fenceToken`).
 */
export interface IdempotencyStore {
  acquire<TResult = unknown>(
    key: string,
    ttlSeconds: number,
    ownerId?: string,
  ): Promise<IdempotencyAcquireResult<TResult>>;
  complete<TResult = unknown>(
    key: string,
    fenceToken: string,
    ttlSeconds: number,
    result?: TResult,
  ): Promise<void>;
  release(key: string, fenceToken: string): Promise<void>;
  extendLease?(key: string, fenceToken: string, ttlSeconds: number): Promise<boolean>;
  get?<TResult = unknown>(
    key: string,
  ): Promise<{
    status: 'IN_PROGRESS' | 'COMPLETED';
    result?: TResult;
    completedAt?: Date;
  } | null>;
}

export type DeadLetterStatus = 'PENDING_REVIEW' | 'REPLAYED' | 'DISCARDED';

export interface DeadLetterRecord {
  id: string;
  originalDestination: string;
  brokerName: string;
  payload: string;
  headers: MessageHeaders;
  partitionKey?: string;
  priority?: number;
  failureReason: string;
  deathCount: number;
  status: DeadLetterStatus;
  createdAt: Date;
  replayedAt?: Date | null;
  discardedAt?: Date | null;
}

export type NewDeadLetterEntry = Omit<
  DeadLetterRecord,
  'status' | 'createdAt' | 'replayedAt' | 'discardedAt'
>;

export interface DeadLetterStore<TTx = unknown> {
  record(entry: NewDeadLetterEntry): Promise<{ inserted: boolean }>;
  getById(id: string): Promise<DeadLetterRecord | null>;
  list(filter?: {
    status?: DeadLetterStatus;
    originalDestination?: string;
    limit?: number;
  }): Promise<DeadLetterRecord[]>;
  replayInTx(
    tx: TTx,
    deadLetterId: string,
    outbox: OutboxStoreAdapter<TTx>,
    opts?: { overridePayload?: string; extraHeaders?: MessageHeaders },
  ): Promise<OutboxMessage>;
  discard(deadLetterId: string, reason?: string): Promise<boolean>;
}

/**
 * Transaction-agnostic slice of `DeadLetterStore` used by background recording workers.
 */
export type DeadLetterRelayStore = Omit<DeadLetterStore<never>, 'replayInTx'>;

export interface Logger {
  debug(message: string, meta?: Record<string, unknown>): void;
  info(message: string, meta?: Record<string, unknown>): void;
  warn(message: string, meta?: Record<string, unknown>): void;
  error(message: string, meta?: Record<string, unknown>): void;
}

export const noopLogger: Logger = {
  debug() {},
  info() {},
  warn() {},
  error() {},
};

export function consoleLogger(prefix = 'txbus'): Logger {
  const format = (level: string, message: string, meta?: Record<string, unknown>): string => {
    const base = `[${prefix}] ${level}: ${message}`;
    if (!meta || Object.keys(meta).length === 0) {
      return base;
    }
    try {
      return `${base} ${JSON.stringify(meta, (_k, v: unknown) =>
        typeof v === 'bigint' ? v.toString() : v,
      )}`;
    } catch {
      return `${base} ${inspect(meta, { depth: 4, breakLength: Infinity })}`;
    }
  };

  return {
    debug(message, meta) {
      console.debug(format('DEBUG', message, meta));
    },
    info(message, meta) {
      console.info(format('INFO', message, meta));
    },
    warn(message, meta) {
      console.warn(format('WARN', message, meta));
    },
    error(message, meta) {
      console.error(format('ERROR', message, meta));
    },
  };
}
