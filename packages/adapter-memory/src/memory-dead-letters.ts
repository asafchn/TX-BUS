import { randomUUID } from 'node:crypto';
import {
  DeadLetterReplayError,
  stripDeadLetterHeaders,
  type DeadLetterRecord,
  type DeadLetterStatus,
  type DeadLetterStore,
  type MessageHeaders,
  type NewDeadLetterEntry,
  type OutboxMessage,
  type OutboxStoreAdapter,
} from '@txbus/core';
import { SystemClock, type Clock } from './clock.js';
import type { MemoryTransaction } from './memory-tx.js';

export interface MemoryDeadLetterStoreOptions {
  clock?: Clock;
}

function cloneRecord(record: DeadLetterRecord): DeadLetterRecord {
  return {
    ...record,
    headers: { ...record.headers },
    createdAt: new Date(record.createdAt.getTime()),
    replayedAt: record.replayedAt ? new Date(record.replayedAt.getTime()) : null,
    discardedAt: record.discardedAt ? new Date(record.discardedAt.getTime()) : null,
  };
}

/**
 * In-memory implementation of `DeadLetterStore<MemoryTransaction>` with idempotent
 * recording (`ON CONFLICT DO NOTHING` semantics) and atomic transactional replay.
 */
export class MemoryDeadLetterStore implements DeadLetterStore<MemoryTransaction> {
  private readonly clock: Clock;
  private readonly records = new Map<string, DeadLetterRecord>();
  private readonly pendingTxReplays = new Set<string>();
  private readonly discardReasons = new Map<string, string>();

  constructor(options: MemoryDeadLetterStoreOptions = {}) {
    this.clock = options.clock ?? new SystemClock();
  }

  async record(entry: NewDeadLetterEntry): Promise<{ inserted: boolean }> {
    if (this.records.has(entry.id)) {
      return { inserted: false };
    }

    this.records.set(entry.id, {
      ...entry,
      headers: { ...entry.headers },
      status: 'PENDING_REVIEW',
      createdAt: new Date(this.clock.now()),
      replayedAt: null,
      discardedAt: null,
    });
    return { inserted: true };
  }

  async getById(id: string): Promise<DeadLetterRecord | null> {
    const found = this.records.get(id);
    return found ? cloneRecord(found) : null;
  }

  async list(filter?: {
    status?: DeadLetterStatus;
    originalDestination?: string;
    limit?: number;
  }): Promise<DeadLetterRecord[]> {
    let items = Array.from(this.records.values());
    if (filter?.status !== undefined) {
      items = items.filter((r) => r.status === filter.status);
    }
    if (filter?.originalDestination !== undefined) {
      items = items.filter((r) => r.originalDestination === filter.originalDestination);
    }
    if (filter?.limit !== undefined) {
      items = items.slice(0, Math.max(0, filter.limit));
    }
    return items.map(cloneRecord);
  }

  async replayInTx(
    tx: MemoryTransaction,
    deadLetterId: string,
    outbox: OutboxStoreAdapter<MemoryTransaction>,
    opts?: { overridePayload?: string; extraHeaders?: MessageHeaders },
  ): Promise<OutboxMessage> {
    tx.assertActive();

    const record = this.records.get(deadLetterId);
    if (!record) {
      throw new DeadLetterReplayError(
        deadLetterId,
        `Dead-letter record "${deadLetterId}" does not exist`,
      );
    }
    if (record.status !== 'PENDING_REVIEW' || this.pendingTxReplays.has(deadLetterId)) {
      throw new DeadLetterReplayError(
        deadLetterId,
        `Dead-letter record "${deadLetterId}" cannot be replayed from status "${record.status}"`,
      );
    }

    this.pendingTxReplays.add(deadLetterId);
    let committedInThisTx = false;

    const cleanedHeaders = stripDeadLetterHeaders(record.headers);
    const mergedHeaders: MessageHeaders = {
      ...cleanedHeaders,
      ...(opts?.extraHeaders ?? {}),
      'x-txbus-replayed-from': deadLetterId,
    };
    if (mergedHeaders['x-txbus-original-occurred-at'] === undefined) {
      mergedHeaders['x-txbus-original-occurred-at'] = record.createdAt.toISOString();
    }

    const headerIdemKey = record.headers['x-txbus-idempotency-key'];
    const preservedIdempotencyKey =
      typeof headerIdemKey === 'string' && headerIdemKey.length > 0
        ? headerIdemKey
        : deadLetterId;

    const newMessageId = randomUUID();
    const outboxMsg: OutboxMessage = {
      id: newMessageId,
      destination: record.originalDestination,
      payload: opts?.overridePayload !== undefined ? opts.overridePayload : record.payload,
      headers: mergedHeaders,
      partitionKey: record.partitionKey,
      priority: record.priority,
      idempotencyKey: preservedIdempotencyKey,
      attempts: 0,
      createdAt: new Date(this.clock.now()),
      publishedAt: null,
      lockedBy: null,
      lockedUntil: null,
      lastError: null,
    };

    try {
      await outbox.insertInTx(tx, outboxMsg);
    } catch (err) {
      this.pendingTxReplays.delete(deadLetterId);
      throw err;
    }

    tx.onRollback(() => {
      this.pendingTxReplays.delete(deadLetterId);
      if (committedInThisTx) {
        record.status = 'PENDING_REVIEW';
        record.replayedAt = null;
      }
    });

    tx.onCommit(() => {
      record.status = 'REPLAYED';
      record.replayedAt = new Date(this.clock.now());
      committedInThisTx = true;
      this.pendingTxReplays.delete(deadLetterId);
    });

    return outboxMsg;
  }

  async discard(deadLetterId: string, reason?: string): Promise<boolean> {
    const record = this.records.get(deadLetterId);
    if (!record || record.status !== 'PENDING_REVIEW' || this.pendingTxReplays.has(deadLetterId)) {
      return false;
    }
    record.status = 'DISCARDED';
    record.discardedAt = new Date(this.clock.now());
    if (reason !== undefined) {
      this.discardReasons.set(deadLetterId, reason);
    }
    return true;
  }

  getDiscardReason(deadLetterId: string): string | undefined {
    return this.discardReasons.get(deadLetterId);
  }

  clear(): void {
    this.records.clear();
    this.pendingTxReplays.clear();
    this.discardReasons.clear();
  }
}
