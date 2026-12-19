import type { ClaimBatchOptions, OutboxMessage, OutboxStoreAdapter } from '@txbus/core';
import { SystemClock, type Clock } from './clock.js';
import type { MemoryTransaction } from './memory-tx.js';

export interface MemoryOutboxStoreOptions {
  clock?: Clock;
}

interface OutboxRow<TPayload = unknown> {
  message: OutboxMessage<TPayload>;
  nextAttemptAt: number;
  deadLettered: boolean;
  seq: number;
}

function cloneOutboxMessage<TPayload>(msg: OutboxMessage<TPayload>): OutboxMessage<TPayload> {
  return {
    ...msg,
    payload: structuredClone(msg.payload),
    headers: { ...msg.headers },
    createdAt: new Date(msg.createdAt.getTime()),
    publishedAt: msg.publishedAt ? new Date(msg.publishedAt.getTime()) : msg.publishedAt ?? null,
    lockedUntil: msg.lockedUntil ? new Date(msg.lockedUntil.getTime()) : msg.lockedUntil ?? null,
  };
}

/**
 * Transactional, owner-fenced in-memory implementation of `OutboxStoreAdapter`.
 *
 * Staged inserts remain invisible to `claimBatch` until the enclosing
 * `MemoryTransaction` commits, and are atomically discarded if it rolls back.
 */
export class MemoryOutboxStore implements OutboxStoreAdapter<MemoryTransaction> {
  private readonly clock: Clock;
  private readonly rows = new Map<string, OutboxRow>();
  private readonly stagedByTx = new WeakMap<MemoryTransaction, Map<string, OutboxMessage>>();
  private seqCounter = 0;

  constructor(options: MemoryOutboxStoreOptions = {}) {
    this.clock = options.clock ?? new SystemClock();
  }

  async insertInTx(tx: MemoryTransaction, event: OutboxMessage): Promise<void> {
    await this.insertBatchInTx(tx, [event]);
  }

  async insertBatchInTx(tx: MemoryTransaction, events: OutboxMessage[]): Promise<void> {
    tx.assertActive();
    if (events.length === 0) {
      return;
    }

    const existingStaging = this.stagedByTx.get(tx);
    const batchIds = new Set<string>();
    for (const event of events) {
      if (batchIds.has(event.id) || existingStaging?.has(event.id) || this.rows.has(event.id)) {
        throw new Error(`Duplicate outbox message id "${event.id}"`);
      }
      batchIds.add(event.id);
    }

    const isFirstForTx = existingStaging === undefined;
    const txStaging = existingStaging ?? new Map<string, OutboxMessage>();

    for (const event of events) {
      txStaging.set(event.id, cloneOutboxMessage(event));
    }

    if (isFirstForTx) {
      this.stagedByTx.set(tx, txStaging);
      const committedIds: string[] = [];

      tx.onCommit(() => {
        const now = this.clock.now();
        for (const [id, msg] of txStaging.entries()) {
          if (this.rows.has(id)) {
            throw new Error(`Duplicate outbox message id "${id}" on commit`);
          }
          const delayMs = msg.delayMs !== undefined && msg.delayMs > 0 ? msg.delayMs : 0;
          const nextAttemptAt = delayMs > 0 ? msg.createdAt.getTime() + delayMs : now;
          this.seqCounter += 1;
          this.rows.set(id, {
            message: cloneOutboxMessage(msg),
            nextAttemptAt,
            deadLettered: false,
            seq: this.seqCounter,
          });
          committedIds.push(id);
        }
        txStaging.clear();
      });

      tx.onRollback(() => {
        txStaging.clear();
        for (const id of committedIds) {
          this.rows.delete(id);
        }
      });
    }
  }

  async claimBatch(opts: ClaimBatchOptions): Promise<OutboxMessage[]> {
    if (!Number.isFinite(opts.limit) || opts.limit < 0) {
      throw new RangeError(`claimBatch limit must be a finite non-negative number, got ${opts.limit}`);
    }
    if (!Number.isFinite(opts.leaseDurationMs) || opts.leaseDurationMs <= 0) {
      throw new RangeError(
        `claimBatch leaseDurationMs must be a finite positive number, got ${opts.leaseDurationMs}`,
      );
    }

    const limit = Math.floor(opts.limit);
    if (limit === 0) {
      return [];
    }

    const now = this.clock.now();
    const eligible: OutboxRow[] = [];

    for (const row of this.rows.values()) {
      if (row.deadLettered || row.message.publishedAt != null) {
        continue;
      }
      if (row.nextAttemptAt > now) {
        continue;
      }
      const lockedUntilMs = row.message.lockedUntil?.getTime() ?? null;
      if (lockedUntilMs !== null && lockedUntilMs > now) {
        continue;
      }
      eligible.push(row);
    }

    eligible.sort((a, b) => {
      const createdDiff = a.message.createdAt.getTime() - b.message.createdAt.getTime();
      if (createdDiff !== 0) {
        return createdDiff;
      }
      return a.seq - b.seq;
    });

    const claimed: OutboxMessage[] = [];
    const leaseUntil = new Date(now + opts.leaseDurationMs);

    for (const row of eligible) {
      if (claimed.length >= limit) {
        break;
      }
      // Increment attempts when reclaiming an expired lease (matches SQL UPDATE behavior).
      if (row.message.lockedUntil != null && row.message.lockedUntil.getTime() <= now) {
        row.message.attempts += 1;
      }
      row.message.lockedBy = opts.workerId;
      row.message.lockedUntil = new Date(leaseUntil.getTime());
      claimed.push(cloneOutboxMessage(row.message));
    }

    return claimed;
  }

  async markPublished(id: string, workerId: string): Promise<void> {
    const row = this.rows.get(id);
    if (!row || row.deadLettered || row.message.publishedAt != null) {
      return;
    }
    if (row.message.lockedBy !== workerId) {
      return;
    }
    row.message.publishedAt = new Date(this.clock.now());
    row.message.lockedBy = null;
    row.message.lockedUntil = null;
  }

  async markFailed(
    id: string,
    workerId: string,
    error: string,
    nextAttemptAt?: Date,
  ): Promise<void> {
    const row = this.rows.get(id);
    if (!row || row.deadLettered || row.message.publishedAt != null) {
      return;
    }
    if (row.message.lockedBy !== workerId) {
      return;
    }
    row.message.attempts += 1;
    row.message.lastError = error;
    row.message.lockedBy = null;
    row.message.lockedUntil = null;
    row.nextAttemptAt = nextAttemptAt ? nextAttemptAt.getTime() : this.clock.now();
  }

  async moveToDeadLetter(id: string, workerId: string, error: string): Promise<void> {
    const row = this.rows.get(id);
    if (!row || row.deadLettered || row.message.publishedAt != null) {
      return;
    }
    if (row.message.lockedBy !== workerId) {
      return;
    }
    row.message.attempts += 1;
    row.message.lastError = error;
    row.message.lockedBy = null;
    row.message.lockedUntil = null;
    row.deadLettered = true;
  }

  async releaseLease(id: string, workerId: string): Promise<void> {
    const row = this.rows.get(id);
    if (!row || row.message.lockedBy !== workerId) {
      return;
    }
    row.message.lockedBy = null;
    row.message.lockedUntil = null;
  }

  async countPending(): Promise<number> {
    let pending = 0;
    for (const row of this.rows.values()) {
      if (!row.deadLettered && row.message.publishedAt == null) {
        pending += 1;
      }
    }
    return pending;
  }

  getAll(): OutboxMessage[] {
    return Array.from(this.rows.values()).map((row) => cloneOutboxMessage(row.message));
  }

  getById(id: string): OutboxMessage | null {
    const row = this.rows.get(id);
    return row ? cloneOutboxMessage(row.message) : null;
  }

  isDeadLettered(id: string): boolean {
    return this.rows.get(id)?.deadLettered ?? false;
  }

  clear(): void {
    this.rows.clear();
  }
}
