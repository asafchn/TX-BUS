import {
  formatErrorMessage,
  IdempotencyConflictError,
  isRetryableError,
  PoisonMessageError,
  RetryableError,
} from './errors.js';
import {
  noopLogger,
  type ConsumerContext,
  type ConsumerHandler,
  type ConsumerMiddleware,
  type IdempotencyStore,
  type IncomingMessage,
  type Logger,
  type MessageBrokerAdapter,
  type MessageHeaders,
} from './types.js';

/**
 * Composes consumer middlewares in execution order (first middleware runs outermost).
 */
export function composeMiddleware(
  middlewares: readonly ConsumerMiddleware[],
  handler: ConsumerHandler,
): ConsumerHandler {
  return middlewares.reduceRight<ConsumerHandler>((next, middleware) => middleware(next), handler);
}

export interface IdempotencyMiddlewareOptions {
  /** Retention TTL for completed idempotency records (default: 86_400s / 24h). */
  ttlSeconds?: number;
  /** In-flight processing lease TTL (default: 60s). */
  leaseTtlSeconds?: number;
  keyExtractor?: (msg: IncomingMessage) => string;
  onDuplicate?: (msg: IncomingMessage, state: 'IN_PROGRESS' | 'COMPLETED') => void;
  onInProgressConflict?: 'throw' | 'skip';
  logger?: Logger;
}

/**
 * Consumer middleware enforcing exactly-once side effects via an owner-fenced
 * `IdempotencyStore`.
 *
 * - Uses a short `leaseTtlSeconds` for in-flight locks (auto-renewed if `extendLease` is
 *   supported) and a separate `ttlSeconds` for completed record retention.
 * - `COMPLETED`: skips handler and returns cleanly so the broker can ack duplicates.
 * - `IN_PROGRESS`: throws `IdempotencyConflictError` (retryable) by default, or skips if configured.
 * - `ACQUIRED`: runs handler; marks `complete` on success, or `release` ONLY if the
 *   handler itself failed before completion (never releasing an already-executed side effect).
 */
export function createIdempotencyMiddleware(
  store: IdempotencyStore,
  opts: IdempotencyMiddlewareOptions = {},
): ConsumerMiddleware {
  const completedTtlSeconds = opts.ttlSeconds ?? 86_400;
  const leaseTtlSeconds = opts.leaseTtlSeconds ?? 60;
  const keyExtractor = opts.keyExtractor ?? ((msg: IncomingMessage) => msg.idempotencyKey || msg.id);
  const onInProgressConflict = opts.onInProgressConflict ?? 'throw';
  const logger = opts.logger ?? noopLogger;

  const invokeOnDuplicate = (msg: IncomingMessage, state: 'IN_PROGRESS' | 'COMPLETED'): void => {
    if (!opts.onDuplicate) {
      return;
    }
    try {
      opts.onDuplicate(msg, state);
    } catch (hookErr) {
      logger.warn('Idempotency onDuplicate hook threw an error', {
        messageId: msg.id,
        state,
        error: formatErrorMessage(hookErr),
      });
    }
  };

  return (next: ConsumerHandler): ConsumerHandler => {
    return async (msg: IncomingMessage, ctx: ConsumerContext): Promise<void> => {
      const key = keyExtractor(msg);
      const acquisition = await store.acquire(key, leaseTtlSeconds);

      if (acquisition.status === 'COMPLETED') {
        invokeOnDuplicate(msg, 'COMPLETED');
        return;
      }

      if (acquisition.status === 'IN_PROGRESS') {
        invokeOnDuplicate(msg, 'IN_PROGRESS');
        if (onInProgressConflict === 'skip') {
          return;
        }
        throw new IdempotencyConflictError(key);
      }

      let renewalTimer: ReturnType<typeof setInterval> | undefined;
      if (store.extendLease) {
        const extendLease = store.extendLease.bind(store);
        const intervalMs = Math.max(1000, Math.floor((leaseTtlSeconds * 1000) / 3));
        renewalTimer = setInterval(() => {
          Promise.resolve()
            .then(() => extendLease(key, acquisition.fenceToken, leaseTtlSeconds))
            .catch((renewErr) => {
              logger.warn('Failed to extend idempotency lease', {
                key,
                error: formatErrorMessage(renewErr),
              });
            });
        }, intervalMs);
      }

      let workSucceeded = false;
      try {
        await next(msg, ctx);
        workSucceeded = true;
        await store.complete(key, acquisition.fenceToken, completedTtlSeconds);
      } catch (err) {
        if (!workSucceeded) {
          try {
            await store.release(key, acquisition.fenceToken);
          } catch (releaseErr) {
            logger.warn('Failed to release idempotency lease after handler error', {
              key,
              error: formatErrorMessage(releaseErr),
            });
          }
        }
        throw err;
      } finally {
        if (renewalTimer !== undefined) {
          clearInterval(renewalTimer);
        }
      }
    };
  };
}

export interface RetryAndDlqMiddlewareOptions {
  broker: MessageBrokerAdapter;
  maxRetries: number;
  retryBackoffMs: number;
  maxRetryBackoffMs: number;
  dlqDestination: string;
  onRetry?: (msg: IncomingMessage, attempt: number, error: unknown, delayMs: number) => void;
  onDlq?: (msg: IncomingMessage, dlqDestination: string, reason: string, error: unknown) => void;
  logger?: Logger;
}

function sleepWithAbort(ms: number, ctx: ConsumerContext, logger: Logger): Promise<void> {
  const signal = ctx.signal;
  if (ms <= 0) {
    return signal.aborted ? Promise.reject(signal.reason ?? new Error('Aborted')) : Promise.resolve();
  }

  return new Promise<void>((resolve, reject) => {
    if (signal.aborted) {
      reject(signal.reason ?? new Error('Consumer aborted during retry backoff'));
      return;
    }

    let heartbeatTimer: ReturnType<typeof setInterval> | undefined;

    const cleanup = (): void => {
      signal.removeEventListener('abort', onAbort);
      if (heartbeatTimer !== undefined) {
        clearInterval(heartbeatTimer);
        heartbeatTimer = undefined;
      }
    };

    const onAbort = (): void => {
      clearTimeout(timer);
      cleanup();
      reject(signal.reason ?? new Error('Consumer aborted during retry backoff'));
    };

    const timer = setTimeout(() => {
      cleanup();
      resolve();
    }, ms);

    if (ctx.heartbeat && ms >= 50) {
      const heartbeatFn = ctx.heartbeat;
      const heartbeatIntervalMs = Math.min(10_000, Math.max(25, Math.floor(ms / 2)));
      heartbeatTimer = setInterval(() => {
        Promise.resolve()
          .then(() => heartbeatFn())
          .catch((hbErr) => {
            logger.warn('Consumer heartbeat failed during retry backoff', {
              brokerName: ctx.brokerName,
              error: formatErrorMessage(hbErr),
            });
          });
      }, heartbeatIntervalMs);
    }

    signal.addEventListener('abort', onAbort, { once: true });
  });
}

function computeRetryDelayMs(
  retryIndex: number,
  baseMs: number,
  maxMs: number,
  err: unknown,
): number {
  if (err instanceof RetryableError && err.retryAfterMs !== undefined) {
    if (Number.isFinite(err.retryAfterMs) && err.retryAfterMs >= 0) {
      return Math.min(maxMs, err.retryAfterMs);
    }
  }
  const exp = Math.min(maxMs, baseMs * Math.pow(2, Math.max(0, retryIndex)));
  // Equal jitter [0.5x .. 1.0x] prevents thundering-herd retry storms.
  return Math.round(exp * (0.5 + Math.random() * 0.5));
}

/**
 * Polyfills retries with equal-jitter exponential backoff and dead-letter publishing
 * for brokers lacking native retries/DLQ (e.g., Kafka, Memory), and immediately routes
 * `NonRetryableError`s to DLQ without wasting retry attempts.
 *
 * `IdempotencyConflictError` is always rethrown immediately without dead-lettering so
 * a healthy sibling worker holding the lease is not interrupted and offsets do not advance.
 *
 * Returns cleanly ONLY after `publishToDlq` succeeds so the broker may safely commit
 * the offset/ack without blocking the partition on poison messages.
 */
export function createRetryAndDlqMiddleware(
  opts: RetryAndDlqMiddlewareOptions,
): ConsumerMiddleware {
  const maxRetries = Math.max(0, opts.maxRetries);
  const baseBackoffMs = Math.max(0, opts.retryBackoffMs);
  const maxRetryBackoffMs = Math.max(baseBackoffMs, opts.maxRetryBackoffMs);
  const logger = opts.logger ?? noopLogger;

  const routeToDlq = async (
    msg: IncomingMessage,
    reason: string,
    err: unknown,
  ): Promise<void> => {
    if (!opts.broker.publishToDlq) {
      throw err;
    }
    await opts.broker.publishToDlq(opts.dlqDestination, msg, reason, err);
    if (opts.onDlq) {
      try {
        opts.onDlq(msg, opts.dlqDestination, reason, err);
      } catch (hookErr) {
        logger.warn('RetryAndDlqMiddleware onDlq hook threw an error', {
          messageId: msg.id,
          dlqDestination: opts.dlqDestination,
          error: formatErrorMessage(hookErr),
        });
      }
    }
  };

  return (next: ConsumerHandler): ConsumerHandler => {
    return async (msg: IncomingMessage, ctx: ConsumerContext): Promise<void> => {
      let retriesPerformed = 0;

      while (true) {
        try {
          await next(msg, ctx);
          return;
        } catch (err) {
          // Never dead-letter an active sibling's in-flight lock conflict.
          if (err instanceof IdempotencyConflictError) {
            throw err;
          }

          // Permanent errors skip retries on all brokers and go straight to DLQ.
          if (!isRetryableError(err)) {
            const reason = formatErrorMessage(err);
            await routeToDlq(msg, reason, err);
            return;
          }

          // When the broker provides native retries (e.g., SQS visibility timeout or
          // RabbitMQ nack/DLX), delegate retry scheduling to the broker unless
          // native DLQ is unavailable and attempts are exhausted.
          if (opts.broker.capabilities.nativeRetries) {
            if (!opts.broker.capabilities.nativeDlq && msg.attempt > maxRetries) {
              const poisonErr = new PoisonMessageError(
                `Exceeded max retries (${maxRetries}): ${formatErrorMessage(err)}`,
                msg.attempt,
                { cause: err },
              );
              await routeToDlq(msg, formatErrorMessage(poisonErr), poisonErr);
              return;
            }
            throw err;
          }

          if (retriesPerformed >= maxRetries) {
            const totalAttempts = retriesPerformed + 1;
            const poisonErr = new PoisonMessageError(
              `Exceeded max retries (${maxRetries}): ${formatErrorMessage(err)}`,
              totalAttempts,
              { cause: err },
            );
            await routeToDlq(msg, formatErrorMessage(poisonErr), poisonErr);
            return;
          }

          const delayMs = computeRetryDelayMs(
            retriesPerformed,
            baseBackoffMs,
            maxRetryBackoffMs,
            err,
          );
          retriesPerformed += 1;

          if (opts.onRetry) {
            try {
              opts.onRetry(msg, retriesPerformed, err, delayMs);
            } catch (hookErr) {
              logger.warn('RetryAndDlqMiddleware onRetry hook threw an error', {
                messageId: msg.id,
                attempt: retriesPerformed,
                error: formatErrorMessage(hookErr),
              });
            }
          }

          try {
            await sleepWithAbort(delayMs, ctx, logger);
          } catch {
            // Consumer is shutting down: throw original error so offset/ack is NOT committed.
            throw err;
          }
        }
      }
    };
  };
}

/**
 * Normalizes `correlationId` on incoming messages from standard correlation headers
 * or falls back to `msg.id`, without mutating the caller's message object in place.
 */
export function createCorrelationMiddleware(): ConsumerMiddleware {
  return (next: ConsumerHandler): ConsumerHandler => {
    return async (msg: IncomingMessage, ctx: ConsumerContext): Promise<void> => {
      const headerCorrelation =
        msg.headers['x-correlation-id'] ??
        msg.headers['correlation-id'] ??
        msg.headers['correlationId'];

      const correlationId =
        msg.correlationId ??
        (typeof headerCorrelation === 'string' && headerCorrelation.length > 0
          ? headerCorrelation
          : msg.id);

      const nextHeaders: MessageHeaders = { ...msg.headers };
      if (nextHeaders['x-correlation-id'] === undefined && correlationId) {
        nextHeaders['x-correlation-id'] = correlationId;
      }

      const nextMsg: IncomingMessage = {
        ...msg,
        correlationId,
        headers: nextHeaders,
      };

      await next(nextMsg, ctx);
    };
  };
}
