import { formatErrorMessage, IdempotencyConflictError, NonRetryableError } from './errors.js';
import { noopLogger, type IdempotencyStore, type Logger, type MessageHeaders } from './types.js';

export interface HttpIdempotencyGuardOptions {
  /** Retention TTL for completed responses (default: 86_400s / 24h). */
  ttlSeconds?: number;
  /** In-flight processing lease TTL (default: 60s). */
  leaseTtlSeconds?: number;
  keyPrefix?: string;
  logger?: Logger;
}

export interface HttpIdempotencyGuardResult<TResult> {
  replayed: boolean;
  result: TResult;
}

export interface HttpIdempotencyGuard {
  execute<TResult>(
    idempotencyKey: string,
    work: () => Promise<TResult>,
  ): Promise<HttpIdempotencyGuardResult<TResult>>;
}

/**
 * Creates an HTTP/command idempotency guard backed by an owner-fenced `IdempotencyStore`.
 *
 * - Uses `leaseTtlSeconds` (default 60s) for in-flight acquisition and `ttlSeconds`
 *   (default 86_400s) for completed response retention.
 * - Returns cached response with `replayed: true` when already completed.
 * - Throws `IdempotencyConflictError` on concurrent in-flight duplicates.
 * - Releases the lease ONLY if `work()` itself fails (never releasing if `work()`
 *   succeeded and `complete()` transiently failed).
 */
export function createHttpIdempotencyGuard(
  store: IdempotencyStore,
  opts: HttpIdempotencyGuardOptions = {},
): HttpIdempotencyGuard {
  const completedTtlSeconds = opts.ttlSeconds ?? 86_400;
  const leaseTtlSeconds = opts.leaseTtlSeconds ?? 60;
  const keyPrefix = opts.keyPrefix ?? 'http:';
  const logger = opts.logger ?? noopLogger;

  return {
    async execute<TResult>(
      idempotencyKey: string,
      work: () => Promise<TResult>,
    ): Promise<HttpIdempotencyGuardResult<TResult>> {
      if (!idempotencyKey) {
        throw new NonRetryableError('Idempotency key must be a non-empty string');
      }

      const scopedKey = `${keyPrefix}${idempotencyKey}`;
      const acquisition = await store.acquire<TResult>(scopedKey, leaseTtlSeconds);

      if (acquisition.status === 'COMPLETED') {
        return {
          replayed: true,
          result: acquisition.result as TResult,
        };
      }

      if (acquisition.status === 'IN_PROGRESS') {
        throw new IdempotencyConflictError(idempotencyKey);
      }

      let workSucceeded = false;
      try {
        const result = await work();
        workSucceeded = true;
        await store.complete(scopedKey, acquisition.fenceToken, completedTtlSeconds, result);
        return {
          replayed: false,
          result,
        };
      } catch (err) {
        if (!workSucceeded) {
          try {
            await store.release(scopedKey, acquisition.fenceToken);
          } catch (releaseErr) {
            logger.warn('Failed to release HTTP idempotency lease after work error', {
              key: scopedKey,
              error: formatErrorMessage(releaseErr),
            });
          }
        }
        throw err;
      }
    },
  };
}

export interface MoneyMovementHooks<TExternal, TLocal> {
  onAfterExternalBeforeCommit?: (externalResult: TExternal) => Promise<void> | void;
  onReconciledFromProvider?: (externalResult: TExternal) => void;
  onLocalShortCircuit?: (local: TLocal) => void;
}

export interface MoneyMovementOptions<TExternal, TLocal> {
  externalIdempotencyKey: string;
  findExistingLocalRecord: () => Promise<TLocal | null | undefined>;
  executeExternalEffect: (externalIdempotencyKey: string) => Promise<TExternal>;
  reconcileExternalProvider?: (
    externalIdempotencyKey: string,
  ) => Promise<TExternal | null | undefined>;
  commitInTransaction: (externalResult: TExternal) => Promise<TLocal>;
  headers?: MessageHeaders;
  messageTimestamp?: Date;
  messageAgeMs?: number;
  now?: () => Date;
  externalIdempotencyWindowMs?: number;
  hooks?: MoneyMovementHooks<TExternal, TLocal>;
}

export type MoneyMovementResult<TExternal, TLocal> =
  | { status: 'ALREADY_COMMITTED'; local: TLocal }
  | {
      status: 'EXECUTED';
      external: TExternal;
      local: TLocal;
      reconciledFromProvider: boolean;
    };

// Conservative 23h window against ~24h provider idempotency TTLs + clock skew.
const DEFAULT_EXTERNAL_IDEMPOTENCY_WINDOW_MS = 23 * 60 * 60 * 1000;

function resolveMessageAgeMs(opts: {
  messageAgeMs?: number;
  headers?: MessageHeaders;
  messageTimestamp?: Date;
  now?: () => Date;
}): number | undefined {
  if (opts.messageAgeMs !== undefined) {
    return Number.isFinite(opts.messageAgeMs) ? opts.messageAgeMs : undefined;
  }

  const nowMs = (opts.now?.() ?? new Date()).getTime();
  const originalHeader = opts.headers?.['x-txbus-original-occurred-at'];
  if (typeof originalHeader === 'string' && originalHeader.length > 0) {
    const parsedMs = Date.parse(originalHeader);
    if (Number.isFinite(parsedMs)) {
      return nowMs - parsedMs;
    }
  } else if (typeof originalHeader === 'number' && Number.isFinite(originalHeader)) {
    return nowMs - originalHeader;
  }

  if (opts.messageTimestamp !== undefined) {
    const tsMs = opts.messageTimestamp.getTime();
    if (Number.isFinite(tsMs)) {
      return nowMs - tsMs;
    }
  }

  return undefined;
}

/**
 * Executes an external money-moving side effect (e.g., Stripe charge / bank payout)
 * safely across the crash window between external API success and local DB commit:
 *
 * 1. Short-circuits immediately if the local ledger already recorded this operation.
 * 2. Fail-safe reconciliation: if `reconcileExternalProvider` is provided and the
 *    message age is unknown/stale (`>= 23h` default) or flagged as a DLQ replay
 *    (`x-txbus-replayed-from`), queries the provider first to avoid double-charging.
 * 3. Otherwise calls `executeExternalEffect(externalIdempotencyKey)`.
 * 4. Persists local state + outbox events atomically via `commitInTransaction`,
 *    converting concurrent unique-commit races into `ALREADY_COMMITTED` if the
 *    local record already materialized.
 */
export async function executeMoneyMovement<TExternal, TLocal>(
  opts: MoneyMovementOptions<TExternal, TLocal>,
): Promise<MoneyMovementResult<TExternal, TLocal>> {
  if (!opts.externalIdempotencyKey) {
    throw new NonRetryableError('externalIdempotencyKey must be a non-empty string');
  }

  const existing = await opts.findExistingLocalRecord();
  if (existing !== null && existing !== undefined) {
    opts.hooks?.onLocalShortCircuit?.(existing);
    return {
      status: 'ALREADY_COMMITTED',
      local: existing,
    };
  }

  const windowMs = opts.externalIdempotencyWindowMs ?? DEFAULT_EXTERNAL_IDEMPOTENCY_WINDOW_MS;
  const ageMs = resolveMessageAgeMs(opts);
  const isReplayedMessage = opts.headers?.['x-txbus-replayed-from'] !== undefined;
  const shouldReconcile =
    opts.reconcileExternalProvider !== undefined &&
    (ageMs === undefined || Number.isNaN(ageMs) || isReplayedMessage || ageMs >= windowMs);

  let externalResult: TExternal | null | undefined;
  let reconciledFromProvider = false;

  if (shouldReconcile && opts.reconcileExternalProvider) {
    externalResult = await opts.reconcileExternalProvider(opts.externalIdempotencyKey);
    if (externalResult !== null && externalResult !== undefined) {
      reconciledFromProvider = true;
      opts.hooks?.onReconciledFromProvider?.(externalResult);
    }
  }

  if (externalResult === null || externalResult === undefined) {
    externalResult = await opts.executeExternalEffect(opts.externalIdempotencyKey);
  }

  await opts.hooks?.onAfterExternalBeforeCommit?.(externalResult);

  try {
    const local = await opts.commitInTransaction(externalResult);
    return {
      status: 'EXECUTED',
      external: externalResult,
      local,
      reconciledFromProvider,
    };
  } catch (commitErr) {
    try {
      const committedByRace = await opts.findExistingLocalRecord();
      if (committedByRace !== null && committedByRace !== undefined) {
        return {
          status: 'ALREADY_COMMITTED',
          local: committedByRace,
        };
      }
    } catch {
      // Fall through to rethrow the original commit error.
    }
    throw commitErr;
  }
}
