import { describe, expect, it, vi } from 'vitest';
import {
  NonRetryableError,
  OutboxRelay,
  RetryableError,
  type BrokerCapabilities,
  type ClaimBatchOptions,
  type DeadLetterRecord,
  type DeadLetterStore,
  type MessageBrokerAdapter,
  type NewDeadLetterEntry,
  type OutboxMessage,
  type OutboxStoreAdapter,
} from '../src/index.js';

interface TestRow {
  msg: OutboxMessage;
  nextAttemptAt: Date;
  deadLettered: boolean;
}

class InMemoryTestOutbox implements OutboxStoreAdapter<unknown> {
  readonly rows = new Map<string, TestRow>();
  readonly releaseLeaseCalls: Array<{ id: string; workerId: string }> = [];
  failMarkPublishedForId?: string;
  failMarkFailedForId?: string;

  seed(msg: OutboxMessage): void {
    this.rows.set(msg.id, {
      msg: { ...msg, headers: { ...msg.headers } },
      nextAttemptAt: new Date(0),
      deadLettered: false,
    });
  }

  async insertInTx(_tx: unknown, event: OutboxMessage): Promise<void> {
    this.seed(event);
  }

  async claimBatch(opts: ClaimBatchOptions): Promise<OutboxMessage[]> {
    const now = Date.now();
    const claimed: OutboxMessage[] = [];

    for (const row of this.rows.values()) {
      if (claimed.length >= opts.limit) break;
      if (row.deadLettered || row.msg.publishedAt) continue;
      if (row.nextAttemptAt.getTime() > now) continue;
      if (row.msg.lockedUntil && row.msg.lockedUntil.getTime() > now) continue;

      row.msg.lockedBy = opts.workerId;
      row.msg.lockedUntil = new Date(now + opts.leaseDurationMs);
      claimed.push({ ...row.msg });
    }

    return claimed;
  }

  async markPublished(id: string, workerId: string): Promise<void> {
    if (this.failMarkPublishedForId === id) {
      throw new Error(`Fence violation on markPublished for ${id}`);
    }
    const row = this.rows.get(id);
    if (!row || row.msg.lockedBy !== workerId) {
      throw new Error(`Fence violation on markPublished for ${id}`);
    }
    row.msg.publishedAt = new Date();
    row.msg.lockedBy = null;
    row.msg.lockedUntil = null;
  }

  async markFailed(
    id: string,
    workerId: string,
    error: string,
    nextAttemptAt?: Date,
  ): Promise<void> {
    if (this.failMarkFailedForId === id) {
      throw new Error(`DB error on markFailed for ${id}`);
    }
    const row = this.rows.get(id);
    if (!row || row.msg.lockedBy !== workerId) {
      throw new Error(`Fence violation on markFailed for ${id}`);
    }
    row.msg.attempts += 1;
    row.msg.lastError = error;
    row.msg.lockedBy = null;
    row.msg.lockedUntil = null;
    row.nextAttemptAt = nextAttemptAt ?? new Date(0);
  }

  async moveToDeadLetter(id: string, workerId: string, error: string): Promise<void> {
    const row = this.rows.get(id);
    if (!row || row.msg.lockedBy !== workerId) {
      throw new Error(`Fence violation on moveToDeadLetter for ${id}`);
    }
    row.msg.attempts += 1;
    row.msg.lastError = error;
    row.msg.lockedBy = null;
    row.msg.lockedUntil = null;
    row.deadLettered = true;
  }

  async releaseLease(id: string, workerId: string): Promise<void> {
    this.releaseLeaseCalls.push({ id, workerId });
    const row = this.rows.get(id);
    if (row && row.msg.lockedBy === workerId) {
      row.msg.lockedBy = null;
      row.msg.lockedUntil = null;
    }
  }
}

class InMemoryTestDeadLetters implements DeadLetterStore<unknown> {
  readonly records = new Map<string, DeadLetterRecord>();

  async record(entry: NewDeadLetterEntry): Promise<{ inserted: boolean }> {
    if (this.records.has(entry.id)) {
      return { inserted: false };
    }
    this.records.set(entry.id, {
      ...entry,
      status: 'PENDING_REVIEW',
      createdAt: new Date(),
      replayedAt: null,
      discardedAt: null,
    });
    return { inserted: true };
  }

  async getById(id: string): Promise<DeadLetterRecord | null> {
    return this.records.get(id) ?? null;
  }

  async list(): Promise<DeadLetterRecord[]> {
    return Array.from(this.records.values());
  }

  async replayInTx(): Promise<OutboxMessage> {
    throw new Error('Not used in outbox-relay tests');
  }

  async discard(): Promise<boolean> {
    return false;
  }
}

const defaultCaps: BrokerCapabilities = {
  nativeRetries: false,
  nativeDlq: false,
  priorityQueues: false,
  orderedPartitions: true,
  visibilityExtension: false,
  delayedDelivery: false,
  replayable: true,
};

function makeOutboxMsg(
  id: string,
  overrides: Partial<OutboxMessage> = {},
): OutboxMessage {
  return {
    id,
    destination: 'orders.created',
    payload: { orderId: id },
    headers: {},
    idempotencyKey: `idem-${id}`,
    attempts: 0,
    createdAt: new Date(),
    ...overrides,
  };
}

function makeBroker(
  publishImpl: (msg: OutboxMessage) => Promise<void>,
): MessageBrokerAdapter {
  return {
    name: 'mock-kafka',
    capabilities: defaultCaps,
    publish: publishImpl,
    subscribe: async () => ({ stop: async () => {} }),
  };
}

describe('OutboxRelay', () => {
  it('claims, publishes sequentially, and marks messages published', async () => {
    const outbox = new InMemoryTestOutbox();
    outbox.seed(makeOutboxMsg('m1'));
    outbox.seed(makeOutboxMsg('m2'));

    const publishedOrder: string[] = [];
    const broker = makeBroker(async (msg) => {
      publishedOrder.push(msg.id);
    });

    const relay = new OutboxRelay({
      outbox,
      resolveBroker: () => broker,
      workerId: 'relay-1',
    });

    const res = await relay.runOnce();
    expect(res).toEqual({ claimed: 2, published: 2, failed: 0, deadLettered: 0 });
    expect(publishedOrder).toEqual(['m1', 'm2']);
    expect(outbox.rows.get('m1')?.msg.publishedAt).toBeInstanceOf(Date);
    expect(outbox.rows.get('m2')?.msg.publishedAt).toBeInstanceOf(Date);
  });

  it('survives crash between broker publish and markPublished without silent data loss', async () => {
    const outbox = new InMemoryTestOutbox();
    outbox.seed(makeOutboxMsg('crash-1'));

    const publishedToBroker: string[] = [];
    const broker = makeBroker(async (msg) => {
      publishedToBroker.push(msg.id);
    });

    const crashingRelay = new OutboxRelay({
      outbox,
      resolveBroker: () => broker,
      workerId: 'relay-crasher',
      leaseDurationMs: 100,
      hooks: {
        onAfterPublishBeforeMark: async () => {
          throw new Error('Simulated SIGKILL before markPublished');
        },
      },
    });

    const crashRun = await crashingRelay.runOnce();
    expect(crashRun).toEqual({ claimed: 1, published: 0, failed: 1, deadLettered: 0 });
    expect(publishedToBroker).toEqual(['crash-1']);
    expect(outbox.rows.get('crash-1')?.msg.publishedAt).toBeUndefined();

    const recoveryRelay = new OutboxRelay({
      outbox,
      resolveBroker: () => broker,
      workerId: 'relay-recovery',
      baseBackoffMs: 0,
    });

    outbox.rows.get('crash-1')!.nextAttemptAt = new Date(0);
    const recRun = await recoveryRelay.runOnce();
    expect(recRun).toEqual({ claimed: 1, published: 1, failed: 0, deadLettered: 0 });
    expect(publishedToBroker).toEqual(['crash-1', 'crash-1']);
    expect(outbox.rows.get('crash-1')?.msg.publishedAt).toBeInstanceOf(Date);
  });

  it('does NOT dead-letter when markPublished fails after broker confirmation', async () => {
    const outbox = new InMemoryTestOutbox();
    const deadLetters = new InMemoryTestDeadLetters();
    outbox.seed(makeOutboxMsg('fence-lost', { attempts: 4 }));
    outbox.failMarkPublishedForId = 'fence-lost';

    const publishSpy = vi.fn(async () => {});
    const broker = makeBroker(publishSpy);

    const relay = new OutboxRelay({
      outbox,
      deadLetters,
      resolveBroker: () => broker,
      workerId: 'relay-1',
      maxPublishAttempts: 5,
    });

    const res = await relay.runOnce();
    expect(res).toEqual({ claimed: 1, published: 0, failed: 1, deadLettered: 0 });
    expect(publishSpy).toHaveBeenCalledTimes(1);
    expect(deadLetters.records.size).toBe(0);
    expect(outbox.rows.get('fence-lost')?.deadLettered).toBe(false);
  });

  it('pre-publish poison guard dead-letters messages already at maxPublishAttempts without calling broker.publish', async () => {
    const outbox = new InMemoryTestOutbox();
    const deadLetters = new InMemoryTestDeadLetters();
    outbox.seed(makeOutboxMsg('pre-poison', { attempts: 3, lastError: 'OOM on last try' }));

    const publishSpy = vi.fn(async () => {});
    const broker = makeBroker(publishSpy);

    const relay = new OutboxRelay({
      outbox,
      deadLetters,
      resolveBroker: () => broker,
      maxPublishAttempts: 3,
    });

    const res = await relay.runOnce();
    expect(res).toEqual({ claimed: 1, published: 0, failed: 0, deadLettered: 1 });
    expect(publishSpy).not.toHaveBeenCalled();
    expect(outbox.rows.get('pre-poison')?.deadLettered).toBe(true);
    expect(deadLetters.records.get('pre-poison')?.failureReason).toContain('OOM on last try');
  });

  it('isolates throwing hooks and DB markFailed errors so sibling messages still publish', async () => {
    const outbox = new InMemoryTestOutbox();
    outbox.seed(makeOutboxMsg('bad-db'));
    outbox.seed(makeOutboxMsg('good-msg'));
    outbox.failMarkFailedForId = 'bad-db';

    const broker = makeBroker(async (msg) => {
      if (msg.id === 'bad-db') {
        throw new RetryableError('Broker hiccup');
      }
    });

    const relay = new OutboxRelay({
      outbox,
      resolveBroker: () => broker,
      hooks: {
        onPublished: () => {
          throw new Error('metrics sink crashed');
        },
        onPublishError: () => {
          throw new Error('error hook crashed');
        },
      },
    });

    const res = await relay.runOnce();
    expect(res).toEqual({ claimed: 2, published: 1, failed: 1, deadLettered: 0 });
    expect(outbox.rows.get('good-msg')?.msg.publishedAt).toBeInstanceOf(Date);
  });

  it('schedules nextAttemptAt with maxBackoffMs when moveToDeadLetter is missing', async () => {
    const row = makeOutboxMsg('no-move-dlq');
    const markFailedSpy = vi.fn<OutboxStoreAdapter<unknown>['markFailed']>(async () => {});
    const minimalOutbox: OutboxStoreAdapter<unknown> = {
      insertInTx: async () => {},
      claimBatch: async () => [row],
      markPublished: async () => {},
      markFailed: markFailedSpy,
    };

    const broker = makeBroker(async () => {
      throw new NonRetryableError('Permanent error');
    });

    const relay = new OutboxRelay({
      outbox: minimalOutbox,
      resolveBroker: () => broker,
      maxBackoffMs: 60_000,
    });

    const before = Date.now();
    const res = await relay.runOnce();
    expect(res.deadLettered).toBe(1);
    expect(markFailedSpy).toHaveBeenCalledTimes(1);
    const nextAttemptAt = markFailedSpy.mock.calls[0]?.[3];
    expect(nextAttemptAt).toBeInstanceOf(Date);
    expect(nextAttemptAt!.getTime()).toBeGreaterThanOrEqual(before + 59_000);
  });

  it('preserves per-partitionKey ordering when publishConcurrency > 1 and releases remaining lane on failure', async () => {
    const outbox = new InMemoryTestOutbox();
    outbox.seed(makeOutboxMsg('a1', { partitionKey: 'acct-a' }));
    outbox.seed(makeOutboxMsg('b1', { partitionKey: 'acct-b' }));
    outbox.seed(makeOutboxMsg('a2', { partitionKey: 'acct-a' }));
    outbox.seed(makeOutboxMsg('b2', { partitionKey: 'acct-b' }));
    outbox.seed(makeOutboxMsg('a3', { partitionKey: 'acct-a' }));

    const orderA: string[] = [];
    const orderB: string[] = [];
    let maxInFlight = 0;
    let inFlight = 0;

    const broker = makeBroker(async (msg) => {
      inFlight += 1;
      maxInFlight = Math.max(maxInFlight, inFlight);
      await new Promise((r) => setTimeout(r, 10));
      inFlight -= 1;

      if (msg.partitionKey === 'acct-a') {
        if (msg.id === 'a2') {
          throw new RetryableError('Transient failure on a2');
        }
        orderA.push(msg.id);
      } else if (msg.partitionKey === 'acct-b') {
        orderB.push(msg.id);
      }
    });

    const relay = new OutboxRelay({
      outbox,
      resolveBroker: () => broker,
      publishConcurrency: 4,
      workerId: 'relay-lanes',
    });

    const res = await relay.runOnce();
    expect(res).toEqual({ claimed: 5, published: 3, failed: 1, deadLettered: 0 });
    expect(maxInFlight).toBeGreaterThanOrEqual(2);
    expect(orderA).toEqual(['a1']); // a3 MUST NOT publish out of order after a2 failed!
    expect(orderB).toEqual(['b1', 'b2']);
    expect(outbox.releaseLeaseCalls.some((c) => c.id === 'a3')).toBe(true);
  });

  it('safely serializes circular or BigInt payloads when dead-lettering', async () => {
    const outbox = new InMemoryTestOutbox();
    const deadLetters = new InMemoryTestDeadLetters();
    const circular: Record<string, unknown> = { amount: 42n };
    circular['self'] = circular;
    outbox.seed(makeOutboxMsg('circ-1', { payload: circular }));

    const broker = makeBroker(async () => {
      throw new NonRetryableError('Bad payload');
    });

    const relay = new OutboxRelay({
      outbox,
      deadLetters,
      resolveBroker: () => broker,
    });

    const res = await relay.runOnce();
    expect(res.deadLettered).toBe(1);
    const saved = await deadLetters.getById('circ-1');
    expect(saved?.payload).toContain('42');
  });

  it('schedules equal-jitter exponential backoff and honors RetryableError.retryAfterMs', async () => {
    const outbox = new InMemoryTestOutbox();
    outbox.seed(makeOutboxMsg('retry-1'));

    const broker = makeBroker(async () => {
      throw new RetryableError('Broker temporarily overloaded', { retryAfterMs: 5000 });
    });

    const relay = new OutboxRelay({
      outbox,
      resolveBroker: () => broker,
      workerId: 'relay-1',
      maxPublishAttempts: 5,
      maxBackoffMs: 30_000,
    });

    const before = Date.now();
    const res = await relay.runOnce();
    expect(res).toEqual({ claimed: 1, published: 0, failed: 1, deadLettered: 0 });

    const row = outbox.rows.get('retry-1')!;
    expect(row.msg.attempts).toBe(1);
    expect(row.msg.lastError).toContain('Broker temporarily overloaded');
    expect(row.nextAttemptAt.getTime()).toBeGreaterThanOrEqual(before + 4500);
  });

  it('moves NonRetryableError immediately to dead letter without retrying', async () => {
    const outbox = new InMemoryTestOutbox();
    const deadLetters = new InMemoryTestDeadLetters();
    outbox.seed(makeOutboxMsg('bad-1'));

    const onDeadLettered = vi.fn();
    const broker = makeBroker(async () => {
      throw new NonRetryableError('Serialization schema invalid');
    });

    const relay = new OutboxRelay({
      outbox,
      deadLetters,
      resolveBroker: () => broker,
      workerId: 'relay-1',
      maxPublishAttempts: 5,
      hooks: { onDeadLettered },
    });

    const res = await relay.runOnce();
    expect(res).toEqual({ claimed: 1, published: 0, failed: 0, deadLettered: 1 });
    expect(outbox.rows.get('bad-1')?.deadLettered).toBe(true);
    expect(deadLetters.records.get('bad-1')?.failureReason).toBe('Serialization schema invalid');
    expect(deadLetters.records.get('bad-1')?.deathCount).toBe(1);
    expect(onDeadLettered).toHaveBeenCalledTimes(1);
  });

  it('moves poison message to dead letter once maxPublishAttempts is exhausted', async () => {
    const outbox = new InMemoryTestOutbox();
    const deadLetters = new InMemoryTestDeadLetters();
    outbox.seed(makeOutboxMsg('poison-1'));

    const broker = makeBroker(async () => {
      throw new Error('ECONNREFUSED');
    });

    const relay = new OutboxRelay({
      outbox,
      deadLetters,
      resolveBroker: () => broker,
      workerId: 'relay-1',
      maxPublishAttempts: 3,
      baseBackoffMs: 0,
      maxBackoffMs: 0,
    });

    expect(await relay.runOnce()).toEqual({ claimed: 1, published: 0, failed: 1, deadLettered: 0 });
    expect(await relay.runOnce()).toEqual({ claimed: 1, published: 0, failed: 1, deadLettered: 0 });
    expect(await relay.runOnce()).toEqual({ claimed: 1, published: 0, failed: 0, deadLettered: 1 });

    expect(outbox.rows.get('poison-1')?.deadLettered).toBe(true);
    const dlqRecord = deadLetters.records.get('poison-1');
    expect(dlqRecord?.deathCount).toBe(3);
    expect(dlqRecord?.failureReason).toContain('exceeded maxPublishAttempts (3)');
  });

  it('drains full batches immediately, releases leases on mid-batch stop(), and stops gracefully', async () => {
    const outbox = new InMemoryTestOutbox();
    outbox.seed(makeOutboxMsg('c1'));
    outbox.seed(makeOutboxMsg('c2'));
    outbox.seed(makeOutboxMsg('c3'));
    outbox.seed(makeOutboxMsg('c4'));

    const broker = makeBroker(async () => {
      await new Promise((r) => setTimeout(r, 15));
    });

    // Long pollIntervalMs (5000ms) proves full batches (batchSize=2) drain immediately without sleeping!
    const relay = new OutboxRelay({
      outbox,
      resolveBroker: () => broker,
      batchSize: 2,
      pollIntervalMs: 5000,
    });

    relay.start();
    expect(relay.isRunning()).toBe(true);
    await new Promise((r) => setTimeout(r, 90));
    await relay.stop();
    expect(relay.isRunning()).toBe(false);
    expect(outbox.rows.get('c1')?.msg.publishedAt).toBeInstanceOf(Date);
    expect(outbox.rows.get('c2')?.msg.publishedAt).toBeInstanceOf(Date);
    expect(outbox.rows.get('c3')?.msg.publishedAt).toBeInstanceOf(Date);
    expect(outbox.rows.get('c4')?.msg.publishedAt).toBeInstanceOf(Date);
  });
});
