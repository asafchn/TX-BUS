import { describe, expect, it } from 'vitest';
import {
  createTxBus,
  OutboxRelay,
  type IncomingMessage,
  type OutboxMessage,
} from '@txbus/core';
import {
  ManualClock,
  MemoryBrokerAdapter,
  MemoryDatabase,
  MemoryDeadLetterStore,
  MemoryIdempotencyStore,
  MemoryOutboxStore,
  MemoryTransaction,
  verifyDeadLetterStoreContract,
  verifyIdempotencyStoreContract,
  verifyOutboxStoreContract,
} from '../src/index.js';

function makeOutboxMsg(
  id: string,
  destination: string,
  overrides: Partial<OutboxMessage> = {},
): OutboxMessage {
  return {
    id,
    destination,
    payload: { id },
    headers: {},
    idempotencyKey: `idem-${id}`,
    attempts: 0,
    createdAt: new Date(1_700_000_000_000),
    publishedAt: null,
    lockedBy: null,
    lockedUntil: null,
    lastError: null,
    ...overrides,
  };
}

describe('adapter-memory contract suites', () => {
  it('passes verifyOutboxStoreContract', async () => {
    await verifyOutboxStoreContract(() => {
      const clock = new ManualClock(1_700_000_000_000);
      const db = new MemoryDatabase();
      const outbox = new MemoryOutboxStore({ clock });
      return {
        outbox,
        runInTx: (fn) => db.runInTx(fn),
        now: () => clock.now(),
        advanceTime: (ms) => {
          clock.advance(ms);
        },
      };
    });
  });

  it('passes verifyIdempotencyStoreContract', async () => {
    await verifyIdempotencyStoreContract(() => {
      const clock = new ManualClock(1_700_000_000_000);
      const store = new MemoryIdempotencyStore({ clock });
      return {
        store,
        advanceTime: (ms) => {
          clock.advance(ms);
        },
      };
    });
  });

  it('passes verifyDeadLetterStoreContract', async () => {
    await verifyDeadLetterStoreContract(() => {
      const clock = new ManualClock(1_700_000_000_000);
      const db = new MemoryDatabase();
      const outbox = new MemoryOutboxStore({ clock });
      const deadLetters = new MemoryDeadLetterStore({ clock });
      return {
        deadLetters,
        outbox,
        runInTx: (fn) => db.runInTx(fn),
        now: () => clock.now(),
      };
    });
  });
});

describe('MemoryDatabase rollback semantics', () => {
  it('rolls back user tables and outbox inserts if tx throws or an onCommit hook fails', async () => {
    const clock = new ManualClock(1_700_000_000_000);
    const db = new MemoryDatabase();
    const outbox = new MemoryOutboxStore({ clock });
    const orders = new Map<string, { status: string }>();

    await expect(
      db.runInTx(async (tx) => {
        const snapshot = new Map(orders);
        tx.onRollback(() => {
          orders.clear();
          for (const [k, v] of snapshot) {
            orders.set(k, v);
          }
        });

        orders.set('ord-1', { status: 'PAID' });
        await outbox.insertInTx(tx, makeOutboxMsg('m-rollback', 'orders.paid'));

        tx.onCommit(() => {
          throw new Error('Commit constraint violation');
        });
      }),
    ).rejects.toThrow('Commit constraint violation');

    expect(orders.size).toBe(0);
    expect(outbox.getAll()).toHaveLength(0);
  });
});

describe('MemoryBrokerAdapter profiles, routing, and capabilities', () => {
  it('exposes realistic BrokerCapabilities per profile and allows overrides', () => {
    const sqs = new MemoryBrokerAdapter({ profile: 'sqs' });
    expect(sqs.name).toBe('memory-sqs');
    expect(sqs.capabilities).toEqual({
      nativeRetries: true,
      nativeDlq: true,
      priorityQueues: false,
      orderedPartitions: false,
      visibilityExtension: true,
      delayedDelivery: true,
      replayable: false,
    });

    const rabbit = new MemoryBrokerAdapter({ profile: 'rabbitmq' });
    expect(rabbit.name).toBe('memory-rabbitmq');
    expect(rabbit.capabilities.priorityQueues).toBe(true);
    expect(rabbit.capabilities.nativeRetries).toBe(true);

    const kafka = new MemoryBrokerAdapter({ profile: 'kafka' });
    expect(kafka.name).toBe('memory-kafka');
    expect(kafka.capabilities.orderedPartitions).toBe(true);
    expect(kafka.capabilities.nativeRetries).toBe(false);
    expect(kafka.capabilities.replayable).toBe(true);

    const custom = new MemoryBrokerAdapter({
      name: 'custom-bus',
      profile: 'kafka',
      capabilities: { delayedDelivery: true },
    });
    expect(custom.name).toBe('custom-bus');
    expect(custom.capabilities.delayedDelivery).toBe(true);
    expect(custom.capabilities.orderedPartitions).toBe(true);
  });

  it('delivers in descending priority order when priorityQueues is enabled', async () => {
    const clock = new ManualClock(1_700_000_000_000);
    const broker = new MemoryBrokerAdapter({
      profile: 'rabbitmq',
      clock,
      autoDeliver: false,
    });

    const order: string[] = [];
    await broker.subscribe('jobs.*', async (msg) => {
      order.push(msg.id);
    });

    await broker.publishBatch([
      makeOutboxMsg('low', 'jobs.email', { priority: 1 }),
      makeOutboxMsg('high', 'jobs.email', { priority: 10 }),
      makeOutboxMsg('med', 'jobs.email', { priority: 5 }),
    ]);

    await broker.deliverPending();
    expect(order).toEqual(['high', 'med', 'low']);
    await broker.close();
  });

  it('matches wildcards, routingKeys, and headersMatch (all vs any)', async () => {
    const clock = new ManualClock(1_700_000_000_000);
    const broker = new MemoryBrokerAdapter({
      profile: 'rabbitmq',
      clock,
      autoDeliver: false,
    });

    const vipUs: string[] = [];
    const anyAlert: string[] = [];

    await broker.subscribe(
      'orders-vip-queue',
      async (msg) => {
        vipUs.push(msg.id);
      },
      {
        consumerGroup: 'vip-us',
        routingKeys: ['orders.*.created'],
        headersMatch: {
          match: 'all',
          headers: { region: 'us', tier: 'vip' },
        },
      },
    );

    await broker.subscribe(
      'orders.#',
      async (msg) => {
        anyAlert.push(msg.id);
      },
      {
        consumerGroup: 'alerts',
        headersMatch: {
          match: 'any',
          headers: { urgent: true, tier: 'vip' },
        },
      },
    );

    await broker.publishBatch([
      makeOutboxMsg('m1', 'orders.us.created', {
        headers: { region: 'us', tier: 'vip' },
      }),
      makeOutboxMsg('m2', 'orders.eu.created', {
        headers: { region: 'eu', urgent: true },
      }),
      makeOutboxMsg('m3', 'orders.us.cancelled', {
        headers: { region: 'us', tier: 'standard' },
      }),
    ]);

    await broker.deliverPending();
    expect(vipUs).toEqual(['m1']);
    expect(anyAlert).toEqual(['m1', 'm2']);
    await broker.close();
  });

  it('supports delayedDelivery and visibility extension with ManualClock', async () => {
    const clock = new ManualClock(1_700_000_000_000);
    const broker = new MemoryBrokerAdapter({
      profile: 'sqs',
      clock,
      visibilityTimeoutMs: 5_000,
      autoDeliver: false,
    });

    const received: IncomingMessage[] = [];
    let extendCalled = false;

    await broker.subscribe('timers.run', async (msg, ctx) => {
      received.push(msg);
      if (!extendCalled && ctx.extendVisibility) {
        extendCalled = true;
        await ctx.extendVisibility(10);
      }
    });

    await broker.publish(makeOutboxMsg('delayed-1', 'timers.run', { delayMs: 3_000 }));
    expect(await broker.deliverPending()).toBe(0);
    expect(received).toHaveLength(0);

    clock.advance(3_000);
    expect(await broker.deliverPending()).toBe(1);
    expect(received).toHaveLength(1);
    expect(extendCalled).toBe(true);
    expect(await broker.healthCheck()).toBe(true);

    await broker.close();
    expect(await broker.healthCheck()).toBe(false);
  });

  it('integrates end-to-end with createTxBus', async () => {
    const clock = new ManualClock(1_700_000_000_000);
    const db = new MemoryDatabase();
    const outbox = new MemoryOutboxStore({ clock });
    const idempotency = new MemoryIdempotencyStore({ clock });
    const deadLetters = new MemoryDeadLetterStore({ clock });
    const broker = new MemoryBrokerAdapter({ profile: 'sqs', clock, autoDeliver: false });

    const bus = createTxBus({
      outbox,
      idempotency,
      deadLetters,
      brokers: { sqs: broker },
      defaultBroker: 'sqs',
    });

    const handled: unknown[] = [];
    await bus.subscribe('orders.created', async (msg) => {
      handled.push(msg.payload);
    });

    await db.runInTx(async (tx) => {
      await bus.enqueueInTx(tx, {
        destination: 'orders.created',
        payload: { orderId: 'o-100', amount: 2500 },
        correlationId: 'corr-100',
      });
    });

    const relay = bus.createRelay();
    await relay.runOnce();
    await broker.deliverPending();

    expect(handled).toEqual([{ orderId: 'o-100', amount: 2500 }]);
    await bus.close();
  });

  it('enforces orderedPartitions for same partitionKey while allowing parallel partitions', async () => {
    const clock = new ManualClock(1_700_000_000_000);
    const broker = new MemoryBrokerAdapter({
      profile: 'kafka',
      clock,
      autoDeliver: false,
    });

    const started: string[] = [];
    let releaseFirst!: () => void;
    const firstGate = new Promise<void>((r) => {
      releaseFirst = r;
    });

    await broker.subscribe(
      'orders.partitioned',
      async (msg) => {
        started.push(msg.id);
        if (msg.id === 'p1-a') {
          await firstGate;
        }
      },
      { concurrency: 2 },
    );

    await broker.publishBatch([
      makeOutboxMsg('p1-a', 'orders.partitioned', { partitionKey: 'user-1' }),
      makeOutboxMsg('p1-b', 'orders.partitioned', { partitionKey: 'user-1' }),
      makeOutboxMsg('p2-a', 'orders.partitioned', { partitionKey: 'user-2' }),
    ]);

    const drainPromise = broker.deliverPending();
    await Promise.resolve();
    await Promise.resolve();

    // p1-a and p2-a can start concurrently, while p1-b must wait until p1-a finishes
    expect(started).toContain('p1-a');
    expect(started).toContain('p2-a');
    expect(started).not.toContain('p1-b');

    releaseFirst();
    await drainPromise;

    await broker.deliverPending();
    expect(started).toEqual(['p1-a', 'p2-a', 'p1-b']);
    await broker.close();
  });

  it('supports autoDeliver: true and inspection helpers on MemoryOutboxStore', async () => {
    const clock = new ManualClock(1_700_000_000_000);
    const db = new MemoryDatabase();
    const outbox = new MemoryOutboxStore({ clock });
    const broker = new MemoryBrokerAdapter({ profile: 'sqs', clock, autoDeliver: true });

    const received: string[] = [];
    await broker.subscribe('events.auto', async (msg) => {
      received.push(msg.id);
    });

    await db.runInTx(async (tx) => {
      await outbox.insertInTx(tx, makeOutboxMsg('auto-1', 'events.auto'));
    });

    expect(outbox.getAll()).toHaveLength(1);
    expect(outbox.getById('auto-1')?.destination).toBe('events.auto');

    const claimed = await outbox.claimBatch({
      limit: 10,
      workerId: 'w-auto',
      leaseDurationMs: 5000,
    });
    expect(claimed).toHaveLength(1);
    await broker.publish(claimed[0]!);
    await outbox.markPublished('auto-1', 'w-auto');

    await new Promise<void>((r) => setTimeout(r, 25));
    expect(received).toEqual(['auto-1']);
    expect(await outbox.countPending()).toBe(0);
    await broker.close();
  });
});

describe('P0/P1 adversarial review regression tests', () => {
  it('P0-1: MemoryOutboxStore does not lose staged inserts when a duplicate insertInTx is caught', async () => {
    const clock = new ManualClock(1_700_000_000_000);
    const db = new MemoryDatabase();
    const outbox = new MemoryOutboxStore({ clock });

    await db.runInTx(async (tx) => {
      await outbox.insertInTx(tx, makeOutboxMsg('m1', 'orders.created'));
      await expect(outbox.insertInTx(tx, makeOutboxMsg('m1', 'orders.created'))).rejects.toThrow(
        'Duplicate outbox message id',
      );
      await outbox.insertInTx(tx, makeOutboxMsg('m2', 'orders.created'));
    });

    expect(outbox.getById('m1')).not.toBeNull();
    expect(outbox.getById('m2')).not.toBeNull();

    // Caught duplicate against an already-committed row leaves no dangling hooks
    await db.runInTx(async (tx) => {
      await expect(outbox.insertInTx(tx, makeOutboxMsg('m1', 'orders.created'))).rejects.toThrow(
        'Duplicate outbox message id',
      );
      await outbox.insertInTx(tx, makeOutboxMsg('m3', 'orders.created'));
    });

    expect(await outbox.countPending()).toBe(3);
  });

  it('P0-2: MemoryBrokerAdapter fences zombie handlers after visibility timeout reclaim', async () => {
    const clock = new ManualClock(1_700_000_000_000);
    const broker = new MemoryBrokerAdapter({
      profile: 'sqs',
      clock,
      visibilityTimeoutMs: 5_000,
      maxReceiveCount: 3,
      autoDeliver: false,
    });

    let releaseZombie!: () => void;
    const zombieStuck = new Promise<void>((r) => {
      releaseZombie = r;
    });
    const attemptsSeen: number[] = [];

    await broker.subscribe('jobs.fence', async (msg, ctx) => {
      attemptsSeen.push(msg.attempt);
      if (msg.attempt === 1) {
        await zombieStuck;
        // Zombie wakes up after attempt 2 already acked: extendVisibility/heartbeat/throw must be ignored
        await ctx.extendVisibility?.(60);
        await ctx.heartbeat?.();
        throw new Error('Zombie late failure');
      }
    });

    await broker.publish(makeOutboxMsg('fence-job-1', 'jobs.fence'));

    // Start delivery 1 (stalls in flight without completing)
    const firstDrain = broker.deliverPending();
    await Promise.resolve();
    expect(attemptsSeen).toEqual([1]);

    // Visibility timeout expires -> attempt 2 runs and succeeds!
    clock.advance(5_000);
    await broker.deliverPending();
    expect(attemptsSeen).toEqual([1, 2]);
    expect(broker.getPendingCount('jobs.fence')).toBe(0);

    // Zombie wakes up and throws -> must be fenced and NOT re-enqueue or DLQ!
    releaseZombie();
    await firstDrain;

    expect(broker.getPendingCount('jobs.fence')).toBe(0);
    expect(broker.getDlqMessages('jobs.fence.dlq')).toHaveLength(0);
    await broker.close();
  });

  it('P0-3: orderedPartitions blocks m2 while m1 on same partitionKey is retrying/delayed', async () => {
    const clock = new ManualClock(1_700_000_000_000);
    const broker = new MemoryBrokerAdapter({
      profile: 'kafka',
      clock,
      visibilityTimeoutMs: 2_000,
      autoDeliver: false,
    });

    const delivered: string[] = [];
    let failM1Once = true;

    await broker.subscribe('orders.seq', async (msg) => {
      if (msg.id === 'm1' && failM1Once) {
        failM1Once = false;
        throw new Error('Transient m1 failure');
      }
      delivered.push(msg.id);
    });

    await broker.publishBatch([
      makeOutboxMsg('m1', 'orders.seq', { partitionKey: 'pk-1' }),
      makeOutboxMsg('m2', 'orders.seq', { partitionKey: 'pk-1' }),
      makeOutboxMsg('m3', 'orders.seq', { partitionKey: 'pk-2' }),
    ]);

    // m1 fails and enters retry backoff; m2 MUST wait for m1, while m3 (pk-2) proceeds!
    await broker.deliverPending();
    expect(delivered).toEqual(['m3']);

    // Still before m1's retry deadline -> m2 still must NOT leapfrog m1
    clock.advance(1_000);
    await broker.deliverPending();
    expect(delivered).toEqual(['m3']);

    // Retry deadline passes -> m1 succeeds, then m2 delivers in strict order
    clock.advance(1_000);
    await broker.deliverPending();
    expect(delivered).toEqual(['m3', 'm1', 'm2']);
    await broker.close();
  });

  it('P0-4 & P0-5: DeadLetterStore preserves original idempotencyKey and x-txbus-original-occurred-at & does not wedge on insert failure', async () => {
    const clock = new ManualClock(1_700_000_000_000);
    const db = new MemoryDatabase();
    const outbox = new MemoryOutboxStore({ clock });
    const deadLetters = new MemoryDeadLetterStore({ clock });

    const originalOccurredAt = '2026-01-01T00:00:00.000Z';
    await deadLetters.record({
      id: 'dlq-p05',
      originalDestination: 'payments.charge',
      brokerName: 'memory-sqs',
      payload: '{"orderId":"o-5"}',
      headers: {
        'x-txbus-idempotency-key': 'charge-order-o-5',
        'x-txbus-original-occurred-at': originalOccurredAt,
        'x-txbus-dlq-reason': '503',
      },
      failureReason: '503',
      deathCount: 3,
    });

    const failingOutbox: typeof outbox = Object.assign(Object.create(Object.getPrototypeOf(outbox)), outbox, {
      insertInTx: async () => {
        throw new Error('Outbox insert failed');
      },
    });

    await expect(
      db.runInTx((tx) => deadLetters.replayInTx(tx, 'dlq-p05', failingOutbox)),
    ).rejects.toThrow('Outbox insert failed');

    // Must not be wedged in pendingTxReplays
    const replayed = await db.runInTx((tx) => deadLetters.replayInTx(tx, 'dlq-p05', outbox));
    expect(replayed.id).not.toBe('dlq-p05');
    expect(replayed.idempotencyKey).toBe('charge-order-o-5');
    expect(replayed.headers['x-txbus-original-occurred-at']).toBe(originalOccurredAt);
  });

  it('P1-6: competing consumers round-robin without head-of-line blocking', async () => {
    const clock = new ManualClock(1_700_000_000_000);
    const broker = new MemoryBrokerAdapter({
      profile: 'sqs',
      clock,
      autoDeliver: false,
    });

    let releaseSlow!: () => void;
    const slowGate = new Promise<void>((r) => {
      releaseSlow = r;
    });
    const handledBySub1: string[] = [];
    const handledBySub2: string[] = [];

    await broker.subscribe(
      'jobs.rr',
      async (msg) => {
        handledBySub1.push(msg.id);
        if (msg.id === 'j1') {
          await slowGate;
        }
      },
      { consumerGroup: 'pool', concurrency: 1 },
    );

    await broker.subscribe(
      'jobs.rr',
      async (msg) => {
        handledBySub2.push(msg.id);
      },
      { consumerGroup: 'pool', concurrency: 1 },
    );

    await broker.publish(makeOutboxMsg('j1', 'jobs.rr'));
    const drain1 = broker.deliverPending();
    await Promise.resolve();

    // While sub1 is blocked on j1, j2 is routed immediately to sub2 (no HoL blocking)
    await broker.publish(makeOutboxMsg('j2', 'jobs.rr'));
    await broker.deliverPending();
    expect(handledBySub1).toEqual(['j1']);
    expect(handledBySub2).toEqual(['j2']);

    releaseSlow();
    await drain1;

    // Now both are free: j3 and j4 round-robin across sub1 and sub2
    await broker.publishBatch([makeOutboxMsg('j3', 'jobs.rr'), makeOutboxMsg('j4', 'jobs.rr')]);
    await broker.deliverPending();
    expect(handledBySub1.length).toBe(2);
    expect(handledBySub2.length).toBe(2);
    await broker.close();
  });

  it('P1-7: respects capabilities.nativeDlq=false (kafka) on hard-crash visibility reaping', async () => {
    const clock = new ManualClock(1_700_000_000_000);
    const broker = new MemoryBrokerAdapter({
      profile: 'kafka',
      clock,
      visibilityTimeoutMs: 1_000,
      maxReceiveCount: 2,
      autoDeliver: false,
    });

    const delivered: number[] = [];
    await broker.subscribe('stream.events', async (msg) => {
      delivered.push(msg.attempt);
    });

    await broker.publish(makeOutboxMsg('k-1', 'stream.events'));
    broker.simulateHardCrashOnNextDelivery('stream.events', 3);

    for (let i = 0; i < 3; i += 1) {
      await broker.deliverPending();
      clock.advance(1_000);
    }

    // Never auto-moved to DLQ on Kafka profile; 4th attempt delivers cleanly!
    expect(broker.getDlqMessages('stream.events.dlq')).toHaveLength(0);
    await broker.deliverPending();
    expect(delivered).toEqual([4]);
    await broker.close();
  });

  it('P1-8: autoDeliver with SystemClock wakes up automatically for future delayMs deadlines', async () => {
    const broker = new MemoryBrokerAdapter({
      profile: 'sqs',
      autoDeliver: true,
    });

    const delivered: string[] = [];
    const done = new Promise<void>((resolve) => {
      void broker.subscribe('timers.system', async (msg) => {
        delivered.push(msg.id);
        resolve();
      });
    });

    await broker.publish(
      makeOutboxMsg('sys-delay-1', 'timers.system', {
        createdAt: new Date(),
        delayMs: 25,
      }),
    );
    expect(delivered).toEqual([]);

    await done;
    expect(delivered).toEqual(['sys-delay-1']);
    await broker.close();
  });

  it('P1-9: Outbox -> OutboxRelay -> MemoryBrokerAdapter delays 1x (not 2x)', async () => {
    const clock = new ManualClock(1_700_000_000_000);
    const db = new MemoryDatabase();
    const outbox = new MemoryOutboxStore({ clock });
    const broker = new MemoryBrokerAdapter({ profile: 'sqs', clock, autoDeliver: false });

    const delivered: string[] = [];
    await broker.subscribe('jobs.delayed', async (msg) => {
      delivered.push(msg.id);
    });

    await db.runInTx(async (tx) => {
      await outbox.insertInTx(
        tx,
        makeOutboxMsg('delay-1x', 'jobs.delayed', {
          createdAt: clock.nowDate(),
          delayMs: 5_000,
        }),
      );
    });

    const relay = new OutboxRelay({ outbox, resolveBroker: () => broker });

    // Before 5s: not claimable
    clock.advance(4_999);
    expect((await relay.runOnce()).claimed).toBe(0);

    // At exactly 5s: relay claims & publishes, and broker delivers IMMEDIATELY (not another 5s!)
    clock.advance(1);
    expect((await relay.runOnce()).published).toBe(1);
    await broker.deliverPending();
    expect(delivered).toEqual(['delay-1x']);
    await broker.close();
  });

  it('P1-10: MemoryTransaction.rollback() runs all hooks on error, rejects on COMMITTED, and guards COMMITTING', async () => {
    const tx = new MemoryTransaction();
    const order: string[] = [];

    tx.onRollback(() => {
      order.push('hook-1');
    });
    tx.onRollback(() => {
      order.push('hook-2-throws');
      throw new Error('hook-2 failed');
    });
    tx.onRollback(() => {
      order.push('hook-3');
    });

    await expect(tx.rollback()).rejects.toThrow('hook-2 failed');
    expect(order).toEqual(['hook-3', 'hook-2-throws', 'hook-1']);

    const committedTx = new MemoryTransaction();
    let activeDuringCommit = true;
    committedTx.onCommit(() => {
      activeDuringCommit = committedTx.isActive();
      expect(() => committedTx.onRollback(() => {})).toThrow('COMMITTING');
    });
    await committedTx.commit();
    expect(activeDuringCommit).toBe(false);
    await expect(committedTx.rollback()).rejects.toThrow('already COMMITTED');
  });

  it('P1-11: deep clones payloads and results via structuredClone', async () => {
    const clock = new ManualClock(1_700_000_000_000);
    const db = new MemoryDatabase();
    const outbox = new MemoryOutboxStore({ clock });
    const idempotency = new MemoryIdempotencyStore({ clock });
    const broker = new MemoryBrokerAdapter({ profile: 'sqs', clock, autoDeliver: false });

    const mutablePayload = { nested: { count: 1 } };
    await db.runInTx(async (tx) => {
      await outbox.insertInTx(
        tx,
        makeOutboxMsg('clone-1', 'orders.clone', {
          createdAt: clock.nowDate(),
          payload: mutablePayload,
        }),
      );
    });
    mutablePayload.nested.count = 999;
    expect((outbox.getById('clone-1')?.payload as { nested: { count: number } }).nested.count).toBe(
      1,
    );

    let receivedPayload: unknown;
    await broker.subscribe('orders.clone', async (msg) => {
      receivedPayload = msg.payload;
      (msg.payload as { nested: { count: number } }).nested.count = 777;
    });
    await broker.publish(outbox.getById('clone-1')!);
    await broker.deliverPending();
    expect((receivedPayload as { nested: { count: number } }).nested.count).toBe(777);
    expect(
      (broker.getPublishedMessages('orders.clone')[0]?.payload as { nested: { count: number } })
        .nested.count,
    ).toBe(1);

    const acq = await idempotency.acquire('clone-k', 60);
    if (acq.status === 'ACQUIRED') {
      const resObj = { items: [1, 2] };
      await idempotency.complete('clone-k', acq.fenceToken, 60, resObj);
      resObj.items.push(3);
    }
    const replayed = await idempotency.acquire<{ items: number[] }>('clone-k', 60);
    expect(replayed.status).toBe('COMPLETED');
    if (replayed.status === 'COMPLETED') {
      expect(replayed.result).toEqual({ items: [1, 2] });
      replayed.result?.items.push(4);
    }
    expect((await idempotency.get<{ items: number[] }>('clone-k'))?.result).toEqual({
      items: [1, 2],
    });
    await broker.close();
  });

  it('P1-12: validates invalid TTL / limit / leaseDurationMs and increments attempts on expired reclaim', async () => {
    const clock = new ManualClock(1_700_000_000_000);
    const db = new MemoryDatabase();
    const outbox = new MemoryOutboxStore({ clock });
    const idempotency = new MemoryIdempotencyStore({ clock });

    await expect(idempotency.acquire('bad-ttl', 0)).rejects.toBeInstanceOf(RangeError);
    await expect(idempotency.acquire('bad-ttl', Number.NaN)).rejects.toBeInstanceOf(RangeError);
    await expect(idempotency.complete('bad-ttl', 'f', -5)).rejects.toBeInstanceOf(RangeError);
    await expect(idempotency.extendLease('bad-ttl', 'f', 0)).rejects.toBeInstanceOf(RangeError);

    await expect(
      outbox.claimBatch({ limit: -1, workerId: 'w', leaseDurationMs: 1000 }),
    ).rejects.toBeInstanceOf(RangeError);
    await expect(
      outbox.claimBatch({ limit: 1, workerId: 'w', leaseDurationMs: 0 }),
    ).rejects.toBeInstanceOf(RangeError);

    await db.runInTx(async (tx) => {
      await outbox.insertInTx(tx, makeOutboxMsg('attempt-inc', 'orders.created'));
    });

    const c1 = await outbox.claimBatch({ limit: 10, workerId: 'w1', leaseDurationMs: 1_000 });
    expect(c1[0]?.attempts).toBe(0);

    clock.advance(1_000);
    const c2 = await outbox.claimBatch({ limit: 10, workerId: 'w2', leaseDurationMs: 1_000 });
    expect(c2[0]?.attempts).toBe(1);
  });

  it('P1-13: pre-subscribe fan-out delivers pre-published messages to multiple distinct consumerGroups', async () => {
    const clock = new ManualClock(1_700_000_000_000);
    const broker = new MemoryBrokerAdapter({
      profile: 'kafka',
      clock,
      autoDeliver: false,
    });

    await broker.publish(makeOutboxMsg('pre-1', 'orders.fanout'));
    expect(broker.getPendingCount('orders.fanout')).toBe(1);

    const analyticsReceived: string[] = [];
    const paymentsReceived: string[] = [];

    await broker.subscribe(
      'orders.fanout',
      async (msg) => {
        analyticsReceived.push(msg.id);
      },
      { consumerGroup: 'analytics' },
    );

    await broker.subscribe(
      'orders.fanout',
      async (msg) => {
        paymentsReceived.push(msg.id);
      },
      { consumerGroup: 'payments' },
    );

    expect(broker.getPendingCount('orders.fanout')).toBe(2);
    await broker.deliverPending();

    expect(analyticsReceived).toEqual(['pre-1']);
    expect(paymentsReceived).toEqual(['pre-1']);
    expect(broker.getPendingCount('orders.fanout')).toBe(0);
    await broker.close();
  });

  it('Round2 P1-3: 50ms retry wakeup is not starved by an existing 10s delayed message timer', async () => {
    const broker = new MemoryBrokerAdapter({
      profile: 'sqs',
      visibilityTimeoutMs: 50,
      maxReceiveCount: 3,
      autoDeliver: true,
    });

    let retryAttempts = 0;
    const retrySucceeded = new Promise<void>((resolve) => {
      void broker.subscribe('jobs.mixed', async (msg) => {
        if (msg.id === 'fast-retry') {
          retryAttempts += 1;
          if (retryAttempts === 1) {
            throw new Error('Transient failure');
          }
          resolve();
        }
      });
    });

    // First publish a 10s delayed message (arms pumpTimer for +10_000ms)
    await broker.publish(
      makeOutboxMsg('slow-10s', 'jobs.mixed', {
        createdAt: new Date(),
        delayMs: 10_000,
      }),
    );

    // Let the 10s timer arm, then publish a message that fails and needs a 50ms retry wakeup
    await new Promise<void>((r) => setTimeout(r, 15));
    const start = Date.now();
    await broker.publish(makeOutboxMsg('fast-retry', 'jobs.mixed', { createdAt: new Date() }));

    await retrySucceeded;
    const elapsedMs = Date.now() - start;
    expect(retryAttempts).toBe(2);
    expect(elapsedMs).toBeLessThan(2_000);
    await broker.close();
  });
});
