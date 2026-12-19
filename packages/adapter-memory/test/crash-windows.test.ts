import { describe, expect, it } from 'vitest';
import {
  createTxBus,
  DlqRemediationWorker,
  executeMoneyMovement,
  OutboxRelay,
  ReplayController,
  type OutboxMessage,
} from '@txbus/core';
import {
  ManualClock,
  MemoryBrokerAdapter,
  MemoryDatabase,
  MemoryDeadLetterStore,
  MemoryIdempotencyStore,
  MemoryOutboxStore,
} from '../src/index.js';

interface OrderRow {
  orderId: string;
  amountCents: number;
  status: 'PENDING' | 'PAID';
  chargeId?: string;
}

class SimulatedStripeGateway {
  readonly charges: Array<{ chargeId: string; orderId: string; key: string; amountCents: number }> =
    [];
  private readonly cache = new Map<string, { chargeId: string; expiresAt: number }>();

  constructor(private readonly clock: ManualClock) {}

  async charge(
    orderId: string,
    amountCents: number,
    idempotencyKey: string,
  ): Promise<{ chargeId: string }> {
    const now = this.clock.now();
    const cached = this.cache.get(idempotencyKey);
    if (cached && cached.expiresAt > now) {
      return { chargeId: cached.chargeId };
    }
    const chargeId = `ch_${this.charges.length + 1}`;
    this.charges.push({ chargeId, orderId, key: idempotencyKey, amountCents });
    // Stripe idempotency keys expire after 24 hours
    this.cache.set(idempotencyKey, {
      chargeId,
      expiresAt: now + 24 * 60 * 60 * 1000,
    });
    return { chargeId };
  }

  async findExistingChargeByKey(idempotencyKey: string): Promise<{ chargeId: string } | null> {
    const found = this.charges.find((c) => c.key === idempotencyKey);
    return found ? { chargeId: found.chargeId } : null;
  }
}

describe('7 crash-window chaos scenarios (zero infra)', () => {
  it('1. DB transaction rollback leaves zero phantom outbox messages', async () => {
    const clock = new ManualClock(1_700_000_000_000);
    const db = new MemoryDatabase();
    const outbox = new MemoryOutboxStore({ clock });
    const broker = new MemoryBrokerAdapter({ profile: 'sqs', clock, autoDeliver: false });
    const orders = new Map<string, OrderRow>();

    const bus = createTxBus({
      outbox,
      brokers: { sqs: broker },
      defaultBroker: 'sqs',
    });

    await expect(
      db.runInTx(async (tx) => {
        const snapshot = new Map(orders);
        tx.onRollback(() => {
          orders.clear();
          for (const [k, v] of snapshot) {
            orders.set(k, v);
          }
        });

        orders.set('ord-1', { orderId: 'ord-1', amountCents: 5000, status: 'PENDING' });
        await bus.enqueueInTx(tx, {
          destination: 'payments.charge',
          payload: { orderId: 'ord-1', amountCents: 5000 },
        });

        throw new Error('Foreign key constraint failed after enqueueInTx');
      }),
    ).rejects.toThrow('Foreign key constraint failed');

    expect(orders.size).toBe(0);
    expect(await outbox.countPending()).toBe(0);

    const relay = bus.createRelay();
    const runResult = await relay.runOnce();
    expect(runResult).toEqual({ claimed: 0, published: 0, failed: 0, deadLettered: 0 });
    expect(broker.getPublishedMessages()).toHaveLength(0);
  });

  it('2. Crash after DB commit, before relay publishes -> zero data loss on relay recovery', async () => {
    const clock = new ManualClock(1_700_000_000_000);
    const db = new MemoryDatabase();
    const outbox = new MemoryOutboxStore({ clock });
    const broker = new MemoryBrokerAdapter({ profile: 'kafka', clock, autoDeliver: false });
    const orders = new Map<string, OrderRow>();

    const bus = createTxBus({
      outbox,
      brokers: { kafka: broker },
      defaultBroker: 'kafka',
    });

    const delivered: unknown[] = [];
    await bus.subscribe('orders.created', async (msg) => {
      delivered.push(msg.payload);
    });

    // App commits DB + outbox, then process crashes before relay runs
    await db.runInTx(async (tx) => {
      orders.set('ord-2', { orderId: 'ord-2', amountCents: 1999, status: 'PENDING' });
      await bus.enqueueInTx(tx, {
        destination: 'orders.created',
        payload: { orderId: 'ord-2', amountCents: 1999 },
      });
    });

    // Simulated process crash before relay starts -> message sits safely in outbox
    expect(await outbox.countPending()).toBe(1);
    expect(broker.getPublishedMessages()).toHaveLength(0);

    // New relay recovers after restart and publishes the committed event
    const recoveredRelay = bus.createRelay({ workerId: 'relay-recovered' });
    const res = await recoveredRelay.runOnce();
    expect(res).toEqual({ claimed: 1, published: 1, failed: 0, deadLettered: 0 });
    expect(await outbox.countPending()).toBe(0);

    await broker.deliverPending();
    expect(delivered).toEqual([{ orderId: 'ord-2', amountCents: 1999 }]);
  });

  it('3. Crash after relay publishes to broker, before markPublished -> lease expires, owner fencing blocks zombie, idempotent consumer deduplicates', async () => {
    const clock = new ManualClock(1_700_000_000_000);
    const db = new MemoryDatabase();
    const outbox = new MemoryOutboxStore({ clock });
    const idempotency = new MemoryIdempotencyStore({ clock });
    const broker = new MemoryBrokerAdapter({ profile: 'kafka', clock, autoDeliver: false });

    const bus = createTxBus({
      outbox,
      idempotency,
      brokers: { kafka: broker },
      defaultBroker: 'kafka',
    });

    let sideEffectCount = 0;
    await bus.subscribe('ledger.post', async () => {
      sideEffectCount += 1;
    });

    let msgId = '';
    await db.runInTx(async (tx) => {
      const msg = await bus.enqueueInTx(tx, {
        destination: 'ledger.post',
        payload: { entryId: 'e-1', amount: 4200 },
        idempotencyKey: 'ledger-e-1',
      });
      msgId = msg.id;
    });

    // Worker 1 claims with 5s lease, publishes to broker, then freezes/crashes before markPublished
    const batch1 = await outbox.claimBatch({
      limit: 10,
      workerId: 'relay-zombie',
      leaseDurationMs: 5_000,
    });
    expect(batch1).toHaveLength(1);
    await broker.publish(batch1[0]!);

    // Lease expires while relay-zombie is stalled
    clock.advance(6_000);

    // Worker 2 recovers and republishes duplicate messageId
    const relay2 = new OutboxRelay({
      outbox,
      resolveBroker: () => broker,
      workerId: 'relay-2',
      leaseDurationMs: 5_000,
    });
    const res2 = await relay2.runOnce();
    expect(res2).toEqual({ claimed: 1, published: 1, failed: 0, deadLettered: 0 });

    // Stale zombie wakes up and tries markPublished -> silently fenced/ignored
    await outbox.markPublished(msgId, 'relay-zombie');
    expect(outbox.getById(msgId)?.publishedAt).toBeInstanceOf(Date);

    // Broker delivers BOTH duplicate publications; idempotency store deduplicates cleanly
    expect(broker.getPublishedMessages('ledger.post')).toHaveLength(2);
    await broker.deliverPending();
    expect(sideEffectCount).toBe(1);
  });

  it('4. Crash after external Stripe charge succeeds, before DB commit -> redelivery uses deterministic key -> zero double charge', async () => {
    const clock = new ManualClock(1_700_000_000_000);
    const db = new MemoryDatabase();
    const outbox = new MemoryOutboxStore({ clock });
    const broker = new MemoryBrokerAdapter({
      profile: 'sqs',
      clock,
      visibilityTimeoutMs: 5_000,
      maxReceiveCount: 3,
      autoDeliver: false,
    });
    const stripe = new SimulatedStripeGateway(clock);
    const ledger = new Map<string, OrderRow>();

    let crashOnceBeforeDbCommit = true;

    const bus = createTxBus({
      outbox,
      brokers: { sqs: broker },
      defaultBroker: 'sqs',
    });

    await bus.subscribe<{ orderId: string; amountCents: number }>(
      'payments.charge',
      async (msg) => {
        const { orderId, amountCents } = msg.payload;
        await executeMoneyMovement({
          externalIdempotencyKey: `charge-order-${orderId}`,
          messageTimestamp: msg.timestamp,
          now: () => clock.nowDate(),
          findExistingLocalRecord: async () => ledger.get(orderId) ?? null,
          executeExternalEffect: async (key) => stripe.charge(orderId, amountCents, key),
          reconcileExternalProvider: async (key) => stripe.findExistingChargeByKey(key),
          hooks: {
            onAfterExternalBeforeCommit: async () => {
              if (crashOnceBeforeDbCommit) {
                crashOnceBeforeDbCommit = false;
                throw new Error('Crash after Stripe charge before DB commit');
              }
            },
          },
          commitInTransaction: async (external) =>
            db.runInTx(async (tx) => {
              const row: OrderRow = {
                orderId,
                amountCents,
                status: 'PAID',
                chargeId: external.chargeId,
              };
              tx.onCommit(() => {
                ledger.set(orderId, row);
              });
              await outbox.insertInTx(tx, {
                id: `receipt-${orderId}`,
                destination: 'payments.succeeded',
                payload: row,
                headers: {},
                idempotencyKey: `receipt-${orderId}`,
                attempts: 0,
                createdAt: clock.nowDate(),
              });
              return row;
            }),
        });
      },
    );

    await db.runInTx(async (tx) => {
      await bus.enqueueInTx(tx, {
        destination: 'payments.charge',
        payload: { orderId: 'ord-4', amountCents: 9900 },
        occurredAt: clock.nowDate(),
      });
    });

    const relay = bus.createRelay();
    await relay.runOnce();

    // Attempt 1: Stripe charges once, then crashes before DB commit
    await broker.deliverPending();
    expect(stripe.charges).toHaveLength(1);
    expect(ledger.size).toBe(0);

    // Visibility timeout expires -> redelivery hits Stripe 24h cache -> commits DB + outbox
    clock.advance(5_000);
    await broker.deliverPending();

    expect(stripe.charges).toHaveLength(1);
    expect(ledger.get('ord-4')).toEqual({
      orderId: 'ord-4',
      amountCents: 9900,
      status: 'PAID',
      chargeId: 'ch_1',
    });
    expect(outbox.getById('receipt-ord-4')).not.toBeNull();
  });

  it('5. Stale DLQ replay >24h after external charge cache expired -> reconcileExternalProvider prevents double charge', async () => {
    const clock = new ManualClock(1_700_000_000_000);
    const db = new MemoryDatabase();
    const outbox = new MemoryOutboxStore({ clock });
    const deadLetters = new MemoryDeadLetterStore({ clock });
    const broker = new MemoryBrokerAdapter({
      profile: 'sqs',
      clock,
      visibilityTimeoutMs: 5_000,
      maxReceiveCount: 3,
      autoDeliver: false,
    });
    const stripe = new SimulatedStripeGateway(clock);
    const ledger = new Map<string, OrderRow>();

    // Simulate yesterday's charge succeeded on Stripe, but local DB commit failed and message went to DLQ
    const originalTime = clock.nowDate();
    await stripe.charge('ord-5', 7500, 'charge-order-ord-5');
    expect(stripe.charges).toHaveLength(1);

    await deadLetters.record({
      id: 'dlq-ord-5',
      originalDestination: 'payments.charge',
      brokerName: broker.name,
      payload: JSON.stringify({ orderId: 'ord-5', amountCents: 7500 }),
      headers: {
        'x-txbus-original-occurred-at': originalTime.toISOString(),
        'x-txbus-dlq-reason': 'DB outage yesterday',
        'x-txbus-death-count': 3,
      },
      failureReason: 'DB outage yesterday',
      deathCount: 3,
    });

    // 25 hours pass: Stripe's 24h idempotency cache has expired!
    clock.advance(25 * 60 * 60 * 1000);

    let reconciledCount = 0;
    const bus = createTxBus({
      outbox,
      deadLetters,
      brokers: { sqs: broker },
      defaultBroker: 'sqs',
    });

    await bus.subscribe<{ orderId: string; amountCents: number }>(
      'payments.charge',
      async (msg) => {
        const occurredAtHeader = msg.headers['x-txbus-original-occurred-at'];
        const originalTimestamp =
          typeof occurredAtHeader === 'string' ? new Date(occurredAtHeader) : msg.timestamp;

        await executeMoneyMovement({
          externalIdempotencyKey: `charge-order-${msg.payload.orderId}`,
          messageTimestamp: originalTimestamp,
          now: () => clock.nowDate(),
          findExistingLocalRecord: async () => ledger.get(msg.payload.orderId) ?? null,
          executeExternalEffect: async (key) =>
            stripe.charge(msg.payload.orderId, msg.payload.amountCents, key),
          reconcileExternalProvider: async (key) => stripe.findExistingChargeByKey(key),
          hooks: {
            onReconciledFromProvider: () => {
              reconciledCount += 1;
            },
          },
          commitInTransaction: async (external) =>
            db.runInTx(async (tx) => {
              const row: OrderRow = {
                orderId: msg.payload.orderId,
                amountCents: msg.payload.amountCents,
                status: 'PAID',
                chargeId: external.chargeId,
              };
              tx.onCommit(() => {
                ledger.set(msg.payload.orderId, row);
              });
              return row;
            }),
        });
      },
    );

    const replayController = bus.createReplayController((fn) => db.runInTx(fn));
    await replayController.replayOne('dlq-ord-5');

    const relay = bus.createRelay();
    await relay.runOnce();
    await broker.deliverPending();

    expect(reconciledCount).toBe(1);
    expect(stripe.charges).toHaveLength(1);
    expect(ledger.get('ord-5')).toEqual({
      orderId: 'ord-5',
      amountCents: 7500,
      status: 'PAID',
      chargeId: 'ch_1',
    });
  });

  it('6. Crash after DB commit, before broker ack -> redelivery hits idempotency/local ledger -> zero double processing', async () => {
    const clock = new ManualClock(1_700_000_000_000);
    const db = new MemoryDatabase();
    const outbox = new MemoryOutboxStore({ clock });
    const idempotency = new MemoryIdempotencyStore({ clock });
    const broker = new MemoryBrokerAdapter({
      profile: 'sqs',
      clock,
      visibilityTimeoutMs: 5_000,
      maxReceiveCount: 3,
      autoDeliver: false,
    });

    const walletBalances = new Map<string, number>([['acct-1', 100]]);
    const committedTransfers = new Set<string>();
    let crashBeforeAckOnce = true;

    const bus = createTxBus({
      outbox,
      idempotency,
      brokers: { sqs: broker },
      defaultBroker: 'sqs',
    });

    await bus.subscribe<{ transferId: string; accountId: string; credit: number }>(
      'wallet.credit',
      async (msg) => {
        if (!committedTransfers.has(msg.payload.transferId)) {
          await db.runInTx(async (tx) => {
            tx.onCommit(() => {
              committedTransfers.add(msg.payload.transferId);
              walletBalances.set(
                msg.payload.accountId,
                (walletBalances.get(msg.payload.accountId) ?? 0) + msg.payload.credit,
              );
            });
          });
        }

        if (crashBeforeAckOnce) {
          crashBeforeAckOnce = false;
          // Simulates crash after DB commit, before returning so broker does NOT ack
          throw new Error('Lost connection before broker ACK');
        }
      },
    );

    const outboxMsg: OutboxMessage = {
      id: 'msg-wallet-1',
      destination: 'wallet.credit',
      payload: { transferId: 'txf-1', accountId: 'acct-1', credit: 50 },
      headers: {},
      idempotencyKey: 'wallet-txf-1',
      attempts: 0,
      createdAt: clock.nowDate(),
    };
    await broker.publish(outboxMsg);

    // Delivery 1: DB commits (+50 => 150), then crashes before broker ACK
    await broker.deliverPending();
    expect(walletBalances.get('acct-1')).toBe(150);
    expect(broker.getPendingCount('wallet.credit')).toBe(1);

    // Visibility timeout expires -> redelivery hits local ledger & idempotency -> acks cleanly
    clock.advance(5_000);
    await broker.deliverPending();
    expect(walletBalances.get('acct-1')).toBe(150);
    expect(broker.getPendingCount('wallet.credit')).toBe(0);
  });

  it('7. Hard pod crash (SIGKILL where catch never runs) -> auto-DLQ after maxReceiveCount -> DlqRemediationWorker -> ReplayController -> zero data loss', async () => {
    const clock = new ManualClock(1_700_000_000_000);
    const db = new MemoryDatabase();
    const outbox = new MemoryOutboxStore({ clock });
    const deadLetters = new MemoryDeadLetterStore({ clock });
    const broker = new MemoryBrokerAdapter({
      profile: 'sqs',
      clock,
      visibilityTimeoutMs: 5_000,
      maxReceiveCount: 3,
      autoDeliver: false,
    });

    const bus = createTxBus({
      outbox,
      deadLetters,
      brokers: { sqs: broker },
      defaultBroker: 'sqs',
    });

    const processedOrders: string[] = [];
    const alerts: string[] = [];

    await bus.subscribe<{ orderId: string }>('orders.process', async (msg) => {
      processedOrders.push(msg.payload.orderId);
    });

    const dlqWorker: DlqRemediationWorker = bus.createDlqRemediationWorker({
      dlqTopic: 'orders.process.dlq',
      onAlert: async (record) => {
        alerts.push(record.id);
      },
    });
    await dlqWorker.start();

    await db.runInTx(async (tx) => {
      await bus.enqueueInTx(tx, {
        id: 'poison-ord-7',
        destination: 'orders.process',
        payload: { orderId: 'ord-7' },
        headers: { 'x-correlation-id': 'corr-7' },
      });
    });

    const relay = bus.createRelay();
    await relay.runOnce();

    // Simulate 3 consecutive SIGKILL hard crashes on delivery (catch never runs!)
    broker.simulateHardCrashOnNextDelivery('orders.process', 3);

    // Attempt 1 -> SIGKILL -> visibility expires
    await broker.deliverPending();
    expect(processedOrders).toEqual([]);
    expect(broker.getDlqMessages('orders.process.dlq')).toHaveLength(0);

    // Attempt 2 -> SIGKILL -> visibility expires
    clock.advance(5_000);
    await broker.deliverPending();
    expect(processedOrders).toEqual([]);
    expect(broker.getDlqMessages('orders.process.dlq')).toHaveLength(0);

    // Attempt 3 -> SIGKILL -> visibility expires -> broker auto-moves to DLQ -> DlqRemediationWorker persists
    clock.advance(5_000);
    await broker.deliverPending();
    expect(processedOrders).toEqual([]);

    // Reap 3rd visibility timeout so broker auto-DLQs & DlqRemediationWorker consumes it
    clock.advance(5_000);
    await broker.deliverPending();

    expect(broker.getDlqMessages('orders.process.dlq')).toHaveLength(1);
    expect(alerts).toEqual(['poison-ord-7']);

    const dlqRecord = await deadLetters.getById('poison-ord-7');
    expect(dlqRecord?.status).toBe('PENDING_REVIEW');
    expect(dlqRecord?.deathCount).toBe(3);
    expect(dlqRecord?.originalDestination).toBe('orders.process');
    expect(dlqRecord?.headers['x-correlation-id']).toBe('corr-7');
    expect(dlqRecord?.headers['x-txbus-original-destination']).toBe('orders.process');
    expect(dlqRecord?.headers['x-txbus-death-count']).toBe(3);

    // Operator replays via ReplayController -> transactional outbox -> recovered pod processes cleanly
    const replayController: ReplayController<typeof db extends MemoryDatabase ? Parameters<Parameters<MemoryDatabase['runInTx']>[0]>[0] : never> =
      bus.createReplayController((fn) => db.runInTx(fn));

    const replayedOutboxMsg = await replayController.replayOne('poison-ord-7', {
      extraHeaders: { 'x-operator': 'sre-1' },
    });
    expect(replayedOutboxMsg.headers['x-txbus-replayed-from']).toBe('poison-ord-7');
    expect(replayedOutboxMsg.headers['x-correlation-id']).toBe('corr-7');
    expect(replayedOutboxMsg.headers['x-txbus-dlq-reason']).toBeUndefined();
    expect(replayedOutboxMsg.headers['x-txbus-death-count']).toBeUndefined();
    expect(replayedOutboxMsg.headers['x-txbus-original-destination']).toBeUndefined();
    expect((await deadLetters.getById('poison-ord-7'))?.status).toBe('REPLAYED');

    await relay.runOnce();
    await broker.deliverPending();

    expect(processedOrders).toEqual(['ord-7']);
    await bus.close();
  });
});
