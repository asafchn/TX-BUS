export interface TxBusErrorOptions {
  code?: string;
  cause?: unknown;
}

/**
 * Base error class for all errors emitted or recognized by `@txbus/core`.
 */
export class TxBusError extends Error {
  readonly code: string;

  constructor(message: string, code = 'TXBUS_ERROR', options?: { cause?: unknown }) {
    super(message, options?.cause !== undefined ? { cause: options.cause } : undefined);
    this.name = new.target.name;
    this.code = code;
    Object.setPrototypeOf(this, new.target.prototype);
  }
}

/**
 * Transient error indicating the operation can be safely retried after an optional delay.
 */
export class RetryableError extends TxBusError {
  readonly retryAfterMs?: number;

  constructor(
    message: string,
    options?: { retryAfterMs?: number; code?: string; cause?: unknown },
  ) {
    super(message, options?.code ?? 'RETRYABLE_ERROR', { cause: options?.cause });
    this.retryAfterMs = options?.retryAfterMs;
  }
}

/**
 * Permanent failure (e.g., 4xx validation, schema mismatch, business invariant violation)
 * that must skip retries and route directly to the dead-letter queue.
 */
export class NonRetryableError extends TxBusError {
  constructor(message: string, options?: TxBusErrorOptions) {
    super(message, options?.code ?? 'NON_RETRYABLE_ERROR', { cause: options?.cause });
  }
}

/**
 * Raised when a message exceeds its maximum delivery or publish attempts.
 */
export class PoisonMessageError extends TxBusError {
  readonly attempts: number;

  constructor(
    message: string,
    attempts: number,
    options?: TxBusErrorOptions,
  ) {
    super(message, options?.code ?? 'POISON_MESSAGE', { cause: options?.cause });
    this.attempts = attempts;
  }
}

/**
 * Raised when a concurrent worker or request already holds the active lease
 * for the same idempotency key.
 *
 * Intentionally treated as retryable by default so message brokers redeliver
 * after the active holder finishes or its lease expires.
 */
export class IdempotencyConflictError extends TxBusError {
  readonly idempotencyKey: string;

  constructor(
    idempotencyKey: string,
    message = `Concurrent in-flight execution detected for idempotency key "${idempotencyKey}"`,
    options?: TxBusErrorOptions,
  ) {
    super(message, options?.code ?? 'IDEMPOTENCY_CONFLICT', { cause: options?.cause });
    this.idempotencyKey = idempotencyKey;
  }
}

/**
 * Raised when a requested messaging capability (e.g., native priority queues)
 * is not supported by the target broker adapter.
 */
export class BrokerCapabilityError extends TxBusError {
  readonly brokerName: string;
  readonly capability: string;

  constructor(
    brokerName: string,
    capability: string,
    message?: string,
    options?: TxBusErrorOptions,
  ) {
    super(
      message ?? `Broker "${brokerName}" does not support capability "${capability}"`,
      options?.code ?? 'BROKER_CAPABILITY_UNSUPPORTED',
      { cause: options?.cause },
    );
    this.brokerName = brokerName;
    this.capability = capability;
  }
}

/**
 * Raised when a destination cannot be mapped to any configured broker route.
 */
export class RoutingError extends TxBusError {
  readonly destination: string;

  constructor(
    destination: string,
    message = `No broker route matched destination "${destination}"`,
    options?: TxBusErrorOptions,
  ) {
    super(message, options?.code ?? 'ROUTING_ERROR', { cause: options?.cause });
    this.destination = destination;
  }
}

/**
 * Raised when attempting to replay or discard a dead-letter record that does not
 * exist or is no longer in a replayable state.
 */
export class DeadLetterReplayError extends TxBusError {
  readonly deadLetterId: string;

  constructor(
    deadLetterId: string,
    message = `Dead-letter record "${deadLetterId}" cannot be replayed`,
    options?: TxBusErrorOptions,
  ) {
    super(message, options?.code ?? 'DEAD_LETTER_REPLAY_ERROR', { cause: options?.cause });
    this.deadLetterId = deadLetterId;
  }
}

/**
 * Determines whether an error should be retried.
 *
 * Returns `false` only for explicit permanent failures (`NonRetryableError`,
 * `PoisonMessageError`). All unknown errors default to `true` to prevent
 * silent data loss on unexpected network, timeout, or runtime errors.
 */
export function isRetryableError(err: unknown): boolean {
  if (err instanceof NonRetryableError || err instanceof PoisonMessageError) {
    return false;
  }
  return true;
}

/**
 * Extracts a concise, safe, non-empty error message string from an unknown thrown value.
 */
export function formatErrorMessage(err: unknown): string {
  if (err instanceof Error) {
    return err.message || err.name || 'Error';
  }
  if (typeof err === 'string') {
    return err.length > 0 ? err : 'Unknown error';
  }
  if (err === undefined) {
    return 'undefined';
  }
  if (err === null) {
    return 'null';
  }
  if (typeof err === 'symbol' || typeof err === 'bigint') {
    return err.toString();
  }
  try {
    const serialized = JSON.stringify(err);
    if (typeof serialized === 'string' && serialized.length > 0) {
      return serialized;
    }
  } catch {
    // Fall through to String(err) for circular references or custom toJSON failures.
  }
  const str = String(err);
  return str.length > 0 ? str : 'Unknown error';
}
