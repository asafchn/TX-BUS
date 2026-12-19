import { randomUUID } from 'node:crypto';
import { inspect } from 'node:util';
import { formatErrorMessage, isRetryableError, PoisonMessageError } from './errors.js';
import {
  noopLogger,
  type DeadLetterRelayStore,
  type Logger,
  type MessageBrokerAdapter,
  type OutboxMessage,
  type OutboxRelayStore,
} from './types.js';

export interface OutboxRelayHooks {
  onBeforePublish?: (msg: OutboxMessage) => Promise<void> | void;
  onAfterPublishBeforeMark?: (msg: OutboxMessage) => Promise<void> | void;
  onPublished?: (msg: OutboxMessage, brokerName: string) => void;
  onPublishError?: (msg: OutboxMessage, error: unknown) => void;
  onDeadLettered?: (msg: OutboxMessage, error: unknown) => void;
}

export interface OutboxRelayOptions {
  outbox: OutboxRelayStore;
  resolveBroker: (destination: string) => MessageBrokerAdapter;
  deadLetters?: DeadLetterRelayStore;
  workerId?: string;
  batchSize?: number;
  pollIntervalMs?: number;
  leaseDurationMs?: number;
  maxPublishAttempts?: number;
  baseBackoffMs?: number;
  maxBackoffMs?: number;
  publishConcurrency?: number;
  hooks?: OutboxRelayHooks;
  logger?: Logger;
}

export interface OutboxRelayRunResult {
  claimed: number;
  published: number;
  failed: number;
  deadLettered: number;
}

function serializePayload(payload: unknown): string {
  if (typeof payload === 'string') {
    return payload;
  }
  if (payload instanceof Uint8Array) {
    return Buffer.from(payload).toString('utf8');
  }
  try {
    const serialized = JSON.stringify(payload ?? null, (_k, v: unknown) =>
      typeof v === 'bigint' ? v.toString() : v,
    );
    return typeof serialized === 'string' ? serialized : String(payload);
  } catch {
    return inspect(payload, { depth: 4, breakLength: Infinity });
  }
}

/**
 * Polls the transactional outbox using owner-fenced leases, publishes messages
 * to the resolved broker, and marks them published only AFTER broker confirmation.
 *
 * Preserves per-`partitionKey` ordering even when `publishConcurrency > 1` by
 * serializing messages that share a `partitionKey` into ordered lanes.
 */
export class OutboxRelay {
  readonly workerId: string;

  private readonly outbox: OutboxRelayStore;
  private readonly resolveBroker: (destination: string) => MessageBrokerAdapter;
  private readonly deadLetters?: DeadLetterRelayStore;
  private readonly batchSize: number;
  private readonly pollIntervalMs: number;
  private readonly leaseDurationMs: number;
  private readonly maxPublishAttempts: number;
  private readonly baseBackoffMs: number;
  private readonly maxBackoffMs: number;
  private readonly publishConcurrency: number;
  private readonly hooks: OutboxRelayHooks;
  private readonly logger: Logger;

  private running = false;
  private stopRequested = false;
  private loopPromise: Promise<void> | null = null;
  private sleepCancel: (() => void) | null = null;

  constructor(options: OutboxRelayOptions) {
    this.outbox = options.outbox;
    this.resolveBroker = options.resolveBroker;
    this.deadLetters = options.deadLetters;
    this.workerId = options.workerId ?? `relay-${randomUUID()}`;
    this.batchSize = Math.max(1, options.batchSize ?? 50);
    this.pollIntervalMs = Math.max(1, options.pollIntervalMs ?? 500);
    this.leaseDurationMs = Math.max(100, options.leaseDurationMs ?? 30_000);
    this.maxPublishAttempts = Math.max(1, options.maxPublishAttempts ?? 5);
    this.baseBackoffMs = Math.max(0, options.baseBackoffMs ?? 1000);
    this.maxBackoffMs = Math.max(this.baseBackoffMs, options.maxBackoffMs ?? 60_000);
    this.publishConcurrency = Math.max(1, Math.floor(options.publishConcurrency ?? 1));
    this.hooks = options.hooks ?? {};
    this.logger = options.logger ?? noopLogger;
  }

  isRunning(): boolean {
    return this.running;
  }

  start(): void {
    if (this.running) {
      return;
    }
    this.running = true;
    this.stopRequested = false;
    this.loopPromise = this.pollLoop();
  }

  async stop(): Promise<void> {
    if (!this.running && !this.loopPromise) {
      return;
    }
    this.stopRequested = true;
    if (this.sleepCancel) {
      this.sleepCancel();
      this.sleepCancel = null;
    }
    const activeLoop = this.loopPromise;
    if (activeLoop) {
      await activeLoop;
    }
    this.running = false;
    this.loopPromise = null;
  }

  async runOnce(): Promise<OutboxRelayRunResult> {
    const batch = await this.outbox.claimBatch({
      limit: this.batchSize,
      workerId: this.workerId,
      leaseDurationMs: this.leaseDurationMs,
    });

    const result: OutboxRelayRunResult = {
      claimed: batch.length,
      published: 0,
      failed: 0,
      deadLettered: 0,
    };

    if (batch.length === 0) {
      return result;
    }

    if (this.publishConcurrency === 1) {
      const failedKeys = new Set<string>();
      for (let i = 0; i < batch.length; i += 1) {
        const msg = batch[i]!;
        if (this.stopRequested) {
          await this.releaseRemainingLeases(batch, i);
          break;
        }
        if (msg.partitionKey && failedKeys.has(msg.partitionKey)) {
          await this.safeReleaseLease(msg.id);
          continue;
        }
        const ok = await this.processMessage(msg, result);
        if (!ok && msg.partitionKey) {
          failedKeys.add(msg.partitionKey);
        }
      }
      return result;
    }

    // Group messages with a non-empty partitionKey into ordered lanes; unkeyed
    // messages each form an independent single-message lane.
    const lanes: Array<{ keyed: boolean; messages: OutboxMessage[] }> = [];
    const keyedLanes = new Map<string, OutboxMessage[]>();

    for (const msg of batch) {
      if (msg.partitionKey && msg.partitionKey.length > 0) {
        let lane = keyedLanes.get(msg.partitionKey);
        if (!lane) {
          lane = [];
          keyedLanes.set(msg.partitionKey, lane);
          lanes.push({ keyed: true, messages: lane });
        }
        lane.push(msg);
      } else {
        lanes.push({ keyed: false, messages: [msg] });
      }
    }

    let laneIndex = 0;
    const workerCount = Math.min(this.publishConcurrency, lanes.length);
    const workers = Array.from({ length: workerCount }, async () => {
      while (laneIndex < lanes.length) {
        const lane = lanes[laneIndex];
        laneIndex += 1;
        if (!lane) {
          break;
        }

        for (let i = 0; i < lane.messages.length; i += 1) {
          const msg = lane.messages[i]!;
          if (this.stopRequested) {
            await this.releaseRemainingLeases(lane.messages, i);
            break;
          }
          const ok = await this.processMessage(msg, result);
          if (!ok && lane.keyed) {
            await this.releaseRemainingLeases(lane.messages, i + 1);
            break;
          }
        }
      }
    });

    await Promise.all(workers);
    return result;
  }

  private async releaseRemainingLeases(
    messages: readonly OutboxMessage[],
    startIndex: number,
  ): Promise<void> {
    for (let i = startIndex; i < messages.length; i += 1) {
      const msg = messages[i];
      if (msg) {
        await this.safeReleaseLease(msg.id);
      }
    }
  }

  private async safeReleaseLease(id: string): Promise<void> {
    if (!this.outbox.releaseLease) {
      return;
    }
    try {
      await this.outbox.releaseLease(id, this.workerId);
    } catch (err) {
      this.logger.warn('Failed to release outbox lease', {
        messageId: id,
        workerId: this.workerId,
        error: formatErrorMessage(err),
      });
    }
  }

  private safeInvokeHook(name: string, fn: () => void): void {
    try {
      fn();
    } catch (hookErr) {
      this.logger.warn(`OutboxRelay ${name} hook threw an error`, {
        workerId: this.workerId,
        error: formatErrorMessage(hookErr),
      });
    }
  }

  private safeResolveBrokerName(destination: string): string {
    try {
      return this.resolveBroker(destination).name;
    } catch {
      return 'unresolved';
    }
  }

  private async processMessage(
    msg: OutboxMessage,
    result: OutboxRelayRunResult,
  ): Promise<boolean> {
    // Pre-publish poison guard: if attempts already reached maxPublishAttempts
    // (e.g., after repeated crashes/expired leases), dead-letter immediately
    // without calling broker.publish again.
    if (msg.attempts >= this.maxPublishAttempts) {
      const brokerName = this.safeResolveBrokerName(msg.destination);
      const reasonBase = msg.lastError ? `: ${msg.lastError}` : '';
      const poisonErr = new PoisonMessageError(
        `Outbox publish already reached maxPublishAttempts (${this.maxPublishAttempts})${reasonBase}`,
        msg.attempts,
      );
      const reason = formatErrorMessage(poisonErr);

      try {
        await this.deadLetterMessage(msg, brokerName, reason, msg.attempts);
        result.deadLettered += 1;
        this.safeInvokeHook('onDeadLettered', () => this.hooks.onDeadLettered?.(msg, poisonErr));
        this.logger.error('Outbox message dead-lettered by pre-publish poison guard', {
          messageId: msg.id,
          destination: msg.destination,
          attempts: msg.attempts,
          error: reason,
        });
      } catch (dlqErr) {
        result.failed += 1;
        this.logger.error('Failed to dead-letter pre-publish poison outbox message', {
          messageId: msg.id,
          destination: msg.destination,
          error: formatErrorMessage(dlqErr),
        });
      }
      return false;
    }

    let brokerName = 'unresolved';
    let publishedToBroker = false;
    let markedPublished = false;

    try {
      const broker = this.resolveBroker(msg.destination);
      brokerName = broker.name;

      await this.hooks.onBeforePublish?.(msg);
      await broker.publish(msg);
      publishedToBroker = true;
      await this.hooks.onAfterPublishBeforeMark?.(msg);

      try {
        await this.outbox.markPublished(msg.id, this.workerId);
        markedPublished = true;
      } catch (markErr) {
        // Broker already accepted the message; NEVER dead-letter it.
        // Log warning and let the lease expire for at-least-once recovery.
        result.failed += 1;
        this.logger.warn(
          'Outbox markPublished failed after broker confirmation; letting lease expire for recovery',
          {
            messageId: msg.id,
            destination: msg.destination,
            workerId: this.workerId,
            error: formatErrorMessage(markErr),
          },
        );
        return false;
      }
    } catch (err) {
      this.safeInvokeHook('onPublishError', () => this.hooks.onPublishError?.(msg, err));
      const errMsg = formatErrorMessage(err);
      const nextAttemptCount = msg.attempts + 1;
      const shouldDeadLetter =
        !publishedToBroker &&
        (!isRetryableError(err) || nextAttemptCount >= this.maxPublishAttempts);

      if (shouldDeadLetter) {
        const finalError =
          isRetryableError(err) && nextAttemptCount >= this.maxPublishAttempts
            ? new PoisonMessageError(
                `Outbox publish exceeded maxPublishAttempts (${this.maxPublishAttempts}): ${errMsg}`,
                nextAttemptCount,
                { cause: err },
              )
            : err;

        const reason = formatErrorMessage(finalError);
        try {
          await this.deadLetterMessage(msg, brokerName, reason, nextAttemptCount);
          result.deadLettered += 1;
          this.safeInvokeHook('onDeadLettered', () =>
            this.hooks.onDeadLettered?.(msg, finalError),
          );
          this.logger.error('Outbox message moved to dead letter', {
            messageId: msg.id,
            destination: msg.destination,
            attempts: nextAttemptCount,
            error: reason,
          });
        } catch (dlqErr) {
          result.failed += 1;
          this.logger.error('Failed to move outbox message to dead letter', {
            messageId: msg.id,
            destination: msg.destination,
            error: formatErrorMessage(dlqErr),
          });
        }
        return false;
      }

      const backoffMs = this.computeBackoffMs(msg.attempts, err);
      const nextAttemptAt = new Date(Date.now() + backoffMs);
      try {
        await this.outbox.markFailed(msg.id, this.workerId, errMsg, nextAttemptAt);
      } catch (markFailErr) {
        this.logger.error('Failed to mark outbox message as failed', {
          messageId: msg.id,
          destination: msg.destination,
          error: formatErrorMessage(markFailErr),
        });
      }
      result.failed += 1;
      this.logger.warn('Outbox publish failed; scheduled retry', {
        messageId: msg.id,
        destination: msg.destination,
        attempt: nextAttemptCount,
        nextAttemptAt: nextAttemptAt.toISOString(),
        error: errMsg,
      });
      return false;
    }

    if (markedPublished) {
      result.published += 1;
      this.safeInvokeHook('onPublished', () => this.hooks.onPublished?.(msg, brokerName));
      return true;
    }

    return false;
  }

  private async deadLetterMessage(
    msg: OutboxMessage,
    brokerName: string,
    reason: string,
    deathCount: number,
  ): Promise<void> {
    if (this.deadLetters) {
      await this.deadLetters.record({
        id: msg.id,
        originalDestination: msg.destination,
        brokerName,
        payload: serializePayload(msg.payload),
        headers: { ...msg.headers },
        partitionKey: msg.partitionKey,
        priority: msg.priority,
        failureReason: reason,
        deathCount,
      });
    }

    if (this.outbox.moveToDeadLetter) {
      await this.outbox.moveToDeadLetter(msg.id, this.workerId, reason);
    } else {
      await this.outbox.markFailed(
        msg.id,
        this.workerId,
        reason,
        new Date(Date.now() + this.maxBackoffMs),
      );
    }
  }

  private computeBackoffMs(attemptsSoFar: number, err: unknown): number {
    if (
      err !== null &&
      typeof err === 'object' &&
      'retryAfterMs' in err &&
      typeof (err as { retryAfterMs?: unknown }).retryAfterMs === 'number'
    ) {
      const requested = (err as { retryAfterMs: number }).retryAfterMs;
      if (Number.isFinite(requested) && requested >= 0) {
        return Math.min(this.maxBackoffMs, requested);
      }
    }
    const exp = Math.min(
      this.maxBackoffMs,
      this.baseBackoffMs * Math.pow(2, Math.max(0, attemptsSoFar)),
    );
    // Equal jitter [0.5x .. 1.0x] prevents synchronized retry waves across workers.
    return Math.round(exp * (0.5 + Math.random() * 0.5));
  }

  private async pollLoop(): Promise<void> {
    try {
      while (!this.stopRequested) {
        let shouldSleep = true;
        try {
          const runResult = await this.runOnce();
          if (runResult.claimed >= this.batchSize && runResult.published > 0) {
            shouldSleep = false;
          }
        } catch (err) {
          this.logger.error('OutboxRelay poll cycle failed', {
            workerId: this.workerId,
            error: formatErrorMessage(err),
          });
        }

        if (this.stopRequested) {
          break;
        }
        if (shouldSleep) {
          await this.sleepAbortable(this.pollIntervalMs);
        } else {
          // Yield to the event loop before draining the next full batch.
          await Promise.resolve();
        }
      }
    } finally {
      this.running = false;
    }
  }

  private sleepAbortable(ms: number): Promise<void> {
    return new Promise<void>((resolve) => {
      if (this.stopRequested) {
        resolve();
        return;
      }
      const timer = setTimeout(() => {
        this.sleepCancel = null;
        resolve();
      }, ms);
      this.sleepCancel = () => {
        clearTimeout(timer);
        this.sleepCancel = null;
        resolve();
      };
    });
  }
}
