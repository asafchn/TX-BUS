import { describe, expect, it, vi } from 'vitest';
import {
  assertBrokerCapabilities,
  BrokerCapabilityError,
  createTxBus,
  DeadLetterReplayError,
  DlqRemediationWorker,
  NonRetryableError,
  recommendBroker,
  ReplayController,
  RoutingError,
  stripDeadLetterHeaders,
  type BrokerCapabilities,
  type ConsumerHandler,
  type DeadLetterRecord,
  type DeadLetterStatus,
  type DeadLetterStore,
  type IncomingMessage,
  type MessageBrokerAdapter,
  type NewDeadLetterEntry,
  type OutboxMessage,
  type OutboxStoreAdapter,
} from '../src/index.js';

interface FakeTx {
  outboxWrites: OutboxMessage[];
  replayedIds: string[];
  committed: boolean;
}

class InMemoryDeadLetterAndOutbox {
  readonly outboxRows = new Map<string, OutboxMessage>();
  readonly deadLetters = new Map<string, DeadLetterRecord>();
  lastListFilter?: { status?: DeadLetterStatus; originalDestination?: string; limit?: number };

  readonly outbox: OutboxStoreAdapter<FakeTx> = {
    insertInTx: async (tx, event) => {
      tx.outboxWrites.push(event);
    },
    claimBatch: async () => [],
    markPublished: async () => {},
    markFailed: async () => {},
  };

  readonly deadLetterStore: DeadLetterStore<FakeTx> = {
    record: async (entry: NewDeadLetterEntry) => {
      if (this.deadLetters.has(entry.id)) {
        return { inserted: false };
      }
      this.deadLetters.set(entry.id, {
        ...entry,
        status: 'PENDING_REVIEW',
        createdAt: new Date(),
        replayedAt: null,
        discardedAt: null,
      });
      return { inserted: true };
    },
    getById: async (id) => this.deadLetters.get(id) ?? null,
    list: async (filter) => {
      this.lastListFilter = filter;
      let list = Array.from(this.deadLetters.values());
      if (filter?.status) {
        list = list.filter((r) => r.status === filter.status);
      }
      if (filter?.originalDestination) {
        list = list.filter((r) => r.originalDestination === filter.originalDestination);
      }
      if (filter?.limit !== undefined) {
        list = list.slice(0, filter.limit);
      }
      return list;
    },
    replayInTx: async (tx, deadLetterId, outbox, opts) => {
      const rec = this.deadLetters.get(deadLetterId);
      if (!rec) {
        throw new DeadLetterReplayError(deadLetterId, 'Dead letter not found');
      }
      if (rec.status !== 'PENDING_REVIEW') {
        throw new DeadLetterReplayError(deadLetterId, `Already ${rec.status}`);
      }
      tx.replayedIds.push(deadLetterId);
      const replayedMsg: OutboxMessage = {
        id: `replay-${deadLetterId}`,
        destination: rec.originalDestination,
        payload: opts?.overridePayload ?? rec.payload,
        headers: {
          ...stripDeadLetterHeaders(rec.headers),
          ...(opts?.extraHeaders ?? {}),
          'x-txbus-replayed-from': deadLetterId,
        },
        partitionKey: rec.partitionKey,
        priority: rec.priority,
        idempotencyKey: `replay-${deadLetterId}`,
        attempts: 0,
        createdAt: new Date(),
      };
      await outbox.insertInTx(tx, replayedMsg);
      return replayedMsg;
    },
    discard: async (deadLetterId) => {
      const rec = this.deadLetters.get(deadLetterId);
      if (!rec || rec.status !== 'PENDING_REVIEW') {
        return false;
      }
      rec.status = 'DISCARDED';
      rec.discardedAt = new Date();
      return true;
    },
  };

  runInTx = async <T>(fn: (tx: FakeTx) => Promise<T>): Promise<T> => {
    const tx: FakeTx = { outboxWrites: [], replayedIds: [], committed: false };
    const result = await fn(tx);
    for (const id of tx.replayedIds) {
      const rec = this.deadLetters.get(id)!;
      rec.status = 'REPLAYED';
      rec.replayedAt = new Date();
    }
    for (const msg of tx.outboxWrites) {
      this.outboxRows.set(msg.id, msg);
    }
    tx.committed = true;
    return result;
  };
}

const kafkaCaps: BrokerCapabilities = {
  nativeRetries: false,
  nativeDlq: false,
  priorityQueues: false,
  orderedPartitions: true,
  visibilityExtension: false,
  delayedDelivery: false,
  replayable: true,
};

const rabbitCaps: BrokerCapabilities = {
  nativeRetries: true,
  nativeDlq: true,
  priorityQueues: true,
  orderedPartitions: false,
  visibilityExtension: false,
  delayedDelivery: true,
  replayable: false,
};

describe('stripDeadLetterHeaders', () => {
  it('removes AMQP/Quorum and txbus DLQ metadata headers while preserving business & timing headers', () => {
    const cleaned = stripDeadLetterHeaders({
      'x-death': '1',
      'x-delivery-count': 5,
      'x-first-death-exchange': 'ex',
      'x-first-death-queue': 'orders',
      'x-first-death-reason': 'rejected',
      'x-last-death-exchange': 'ex2',
      'x-last-death-queue': 'orders.retry',
      'x-last-death-reason': 'expired',
      'x-txbus-dlq-reason': 'Poison',
      'x-txbus-original-destination': 'orders.created',
      'x-txbus-death-count': 3,
      'x-txbus-original-occurred-at': '2026-12-19T00:00:00.000Z',
      'x-txbus-idempotency-key': 'idem-99',
      'x-correlation-id': 'corr-99',
      'content-type': 'application/json',
    });

    expect(cleaned).toEqual({
      'x-txbus-original-occurred-at': '2026-12-19T00:00:00.000Z',
      'x-txbus-idempotency-key': 'idem-99',
      'x-correlation-id': 'corr-99',
      'content-type': 'application/json',
    });
  });
});

describe('DlqRemediationWorker & ReplayController', () => {
  it('preserves raw headers forensically, strips on replay, and prevents double replay', async () => {
    const store = new InMemoryDeadLetterAndOutbox();
    let capturedHandler: ConsumerHandler | undefined;
    const stopMock = vi.fn(async () => {});

    const broker: MessageBrokerAdapter = {
      name: 'kafka-main',
      capabilities: kafkaCaps,
      publish: async () => {},
      subscribe: async (_topic, handler) => {
        capturedHandler = handler;
        return { stop: stopMock };
      },
    };

    let failAlertOnce = true;
    const onAlert = vi.fn(async () => {
      if (failAlertOnce) {
        failAlertOnce = false;
        throw new Error('Slack 503');
      }
    });

    const worker = new DlqRemediationWorker({
      broker,
      dlqTopic: 'orders.dlq',
      deadLetters: store.deadLetterStore,
      onAlert,
    });

    // Guard concurrent start() calls
    await Promise.all([worker.start(), worker.start()]);
    expect(worker.isRunning()).toBe(true);

    const dlqMsg: IncomingMessage = {
      id: 'dead-1',
      destination: 'orders.dlq',
      payload: { orderId: 'o-1' },
      rawPayload: '{"orderId":"o-1"}',
      headers: {
        'x-txbus-original-destination': 'orders.created',
        'x-txbus-dlq-reason': 'Validation failed',
        'x-txbus-death-count': 4,
        'x-txbus-original-occurred-at': '2026-12-18T10:00:00.000Z',
        'x-correlation-id': 'corr-1',
      },
      idempotencyKey: 'dead-1',
      attempt: 1,
      timestamp: new Date(),
      brokerName: 'kafka-main',
    };

    const ctx = { signal: new AbortController().signal, brokerName: 'kafka-main' };
    // First attempt: record succeeds, alert throws 503 -> message NOT acked
    await expect(capturedHandler!(dlqMsg, ctx)).rejects.toThrow('Slack 503');

    // Redelivery: inserted=false, BUT status is still PENDING_REVIEW -> alert STILL fires!
    await capturedHandler!(dlqMsg, ctx);
    expect(onAlert).toHaveBeenCalledTimes(2);

    const saved = await store.deadLetterStore.getById('dead-1');
    expect(saved?.originalDestination).toBe('orders.created');
    expect(saved?.failureReason).toBe('Validation failed');
    expect(saved?.deathCount).toBe(4);
    // Raw headers preserved forensically in DeadLetterStore
    expect(saved?.headers['x-txbus-dlq-reason']).toBe('Validation failed');

    const replayController = new ReplayController({
      runInTx: store.runInTx,
      deadLetters: store.deadLetterStore,
      outbox: store.outbox,
    });

    const replayed = await replayController.replayOne('dead-1', {
      extraHeaders: { 'x-operator': 'alice' },
    });
    expect(replayed.destination).toBe('orders.created');
    expect(replayed.headers['x-txbus-replayed-from']).toBe('dead-1');
    expect(replayed.headers['x-txbus-original-occurred-at']).toBe('2026-12-18T10:00:00.000Z');
    expect(replayed.headers['x-txbus-dlq-reason']).toBeUndefined();
    expect(replayed.headers['x-operator']).toBe('alice');
    expect(store.outboxRows.has(replayed.id)).toBe(true);
    expect((await store.deadLetterStore.getById('dead-1'))?.status).toBe('REPLAYED');

    // Redelivery AFTER replay does NOT re-alert
    await capturedHandler!(dlqMsg, ctx);
    expect(onAlert).toHaveBeenCalledTimes(2);

    // Second replay must fail
    await expect(replayController.replayOne('dead-1')).rejects.toBeInstanceOf(
      DeadLetterReplayError,
    );

    await worker.stop();
    expect(stopMock).toHaveBeenCalledTimes(1);
    expect(worker.isRunning()).toBe(false);
  });

  it('extracts RabbitMQ x-death JSON, SQS ApproximateReceiveCount, and rejects replay-to-DLQ loop', async () => {
    const store = new InMemoryDeadLetterAndOutbox();
    let capturedHandler: ConsumerHandler | undefined;

    const broker: MessageBrokerAdapter = {
      name: 'rabbitmq',
      capabilities: rabbitCaps,
      publish: async () => {},
      subscribe: async (_topic, handler) => {
        capturedHandler = handler;
        return { stop: async () => {} };
      },
    };

    const worker = new DlqRemediationWorker({
      broker,
      dlqTopic: 'orders.dlq',
      deadLetters: store.deadLetterStore,
    });
    await worker.start();

    const ctx = { signal: new AbortController().signal, brokerName: 'rabbitmq' };

    // RabbitMQ x-death serialized JSON + empty msg.id fallback
    await capturedHandler!(
      {
        id: '',
        destination: 'orders.dlq',
        payload: { x: 1 },
        rawPayload: '{"x":1}',
        headers: {
          'x-death': JSON.stringify([{ queue: 'orders.process', reason: 'maxlen', count: 7 }]),
        },
        idempotencyKey: 'k1',
        attempt: 1,
        timestamp: new Date(),
        brokerName: 'rabbitmq',
      },
      ctx,
    );

    const all = await store.deadLetterStore.list();
    expect(all).toHaveLength(1);
    expect(all[0]!.id.length).toBeGreaterThan(0);
    expect(all[0]!.originalDestination).toBe('orders.process');
    expect(all[0]!.failureReason).toBe('maxlen');
    expect(all[0]!.deathCount).toBe(7);

    // Rejects message whose resolved originalDestination equals dlqTopic
    await expect(
      capturedHandler!(
        {
          id: 'loop-1',
          destination: 'orders.dlq',
          payload: {},
          rawPayload: '{}',
          headers: {},
          idempotencyKey: 'loop-1',
          attempt: 1,
          timestamp: new Date(),
          brokerName: 'rabbitmq',
        },
        ctx,
      ),
    ).rejects.toBeInstanceOf(NonRetryableError);

    await worker.stop();
  });

  it('uses defaultOriginalDestination, ApproximateReceiveCount, and default replayBatch limit 100', async () => {
    const store = new InMemoryDeadLetterAndOutbox();
    let capturedHandler: ConsumerHandler | undefined;

    const broker: MessageBrokerAdapter = {
      name: 'sqs',
      capabilities: rabbitCaps,
      publish: async () => {},
      subscribe: async (_topic, handler) => {
        capturedHandler = handler;
        return { stop: async () => {} };
      },
    };

    const worker = new DlqRemediationWorker({
      broker,
      dlqTopic: 'payments.dlq',
      defaultOriginalDestination: 'payments.charge',
      deadLetters: store.deadLetterStore,
    });
    await worker.start();

    await capturedHandler!(
      {
        id: 'sqs-1',
        destination: 'payments.dlq',
        payload: '{"a":1}',
        rawPayload: '{"a":1}',
        headers: {},
        metadata: { ApproximateReceiveCount: '5' },
        idempotencyKey: 'sqs-1',
        attempt: 1,
        timestamp: new Date(),
        brokerName: 'sqs',
      },
      { signal: new AbortController().signal, brokerName: 'sqs' },
    );

    const saved = await store.deadLetterStore.getById('sqs-1');
    expect(saved?.originalDestination).toBe('payments.charge');
    expect(saved?.deathCount).toBe(5);

    const controller = new ReplayController({
      runInTx: store.runInTx,
      deadLetters: store.deadLetterStore,
      outbox: store.outbox,
    });

    const batchResult = await controller.replayBatch({ originalDestination: 'payments.charge' });
    expect(store.lastListFilter?.limit).toBe(100);
    expect(batchResult.attempted).toBe(1);
    expect(batchResult.replayed).toHaveLength(1);
    expect(batchResult.failed).toHaveLength(0);
    expect((await store.deadLetterStore.getById('sqs-1'))?.status).toBe(
      'REPLAYED' satisfies DeadLetterStatus,
    );

    await worker.stop();
  });

  it("ReplayController.replayOne merges 'x-txbus-replayed-from' and strips DLQ headers from extraHeaders", async () => {
    const store = new InMemoryDeadLetterAndOutbox();
    await store.deadLetterStore.record({
      id: 'dlq-1',
      originalDestination: 'orders.created',
      brokerName: 'kafka',
      payload: '{"ok":true}',
      headers: {},
      failureReason: 'timeout',
      deathCount: 2,
    });

    const replayInTxSpy = vi.spyOn(store.deadLetterStore, 'replayInTx');
    const controller = new ReplayController({
      runInTx: store.runInTx,
      deadLetters: store.deadLetterStore,
      outbox: store.outbox,
    });

    await controller.replayOne('dlq-1', {
      extraHeaders: {
        'x-operator': 'bob',
        'x-txbus-dlq-reason': 'should-be-stripped',
      },
    });

    expect(replayInTxSpy).toHaveBeenCalledTimes(1);
    const passedOpts = replayInTxSpy.mock.calls[0]?.[3];
    expect(passedOpts?.extraHeaders).toEqual({
      'x-operator': 'bob',
      'x-txbus-replayed-from': 'dlq-1',
    });
  });

  it('persists a new PENDING_REVIEW record and alerts when a REPLAYED message dies again with x-txbus-replayed-from', async () => {
    const store = new InMemoryDeadLetterAndOutbox();
    let capturedHandler: ConsumerHandler | undefined;

    const broker: MessageBrokerAdapter = {
      name: 'kafka-main',
      capabilities: kafkaCaps,
      publish: async () => {},
      subscribe: async (_topic, handler) => {
        capturedHandler = handler;
        return { stop: async () => {} };
      },
    };

    const onAlert = vi.fn(async () => {});
    const worker = new DlqRemediationWorker({
      broker,
      dlqTopic: 'orders.dlq',
      deadLetters: store.deadLetterStore,
      onAlert,
    });
    await worker.start();

    const ctx = { signal: new AbortController().signal, brokerName: 'kafka-main' };
    await capturedHandler!(
      {
        id: 'm-1',
        destination: 'orders.dlq',
        payload: { orderId: 'o-1' },
        rawPayload: '{"orderId":"o-1"}',
        headers: {
          'x-txbus-original-destination': 'orders.created',
          'x-txbus-dlq-reason': 'First failure',
        },
        idempotencyKey: 'm-1',
        attempt: 1,
        timestamp: new Date(),
        brokerName: 'kafka-main',
      },
      ctx,
    );

    expect(onAlert).toHaveBeenCalledTimes(1);

    // Operator replays m-1 -> marks m-1 as REPLAYED
    const controller = new ReplayController({
      runInTx: store.runInTx,
      deadLetters: store.deadLetterStore,
      outbox: store.outbox,
    });
    await controller.replayOne('m-1');
    expect((await store.deadLetterStore.getById('m-1'))?.status).toBe('REPLAYED');

    // Replayed message fails again and returns to DLQ with same id 'm-1' and x-txbus-replayed-from
    await capturedHandler!(
      {
        id: 'm-1',
        destination: 'orders.dlq',
        payload: { orderId: 'o-1' },
        rawPayload: '{"orderId":"o-1"}',
        headers: {
          'x-txbus-original-destination': 'orders.created',
          'x-txbus-dlq-reason': 'Failed again after replay',
          'x-txbus-replayed-from': 'm-1',
        },
        idempotencyKey: 'm-1',
        attempt: 1,
        timestamp: new Date(),
        brokerName: 'kafka-main',
      },
      ctx,
    );

    expect(onAlert).toHaveBeenCalledTimes(2);
    const pendingRecords = await store.deadLetterStore.list({ status: 'PENDING_REVIEW' });
    expect(pendingRecords).toHaveLength(1);
    expect(pendingRecords[0]!.id).not.toBe('m-1');
    expect(pendingRecords[0]!.headers['x-txbus-original-message-id']).toBe('m-1');
    expect(pendingRecords[0]!.failureReason).toBe('Failed again after replay');

    await worker.stop();
  });
});

describe('decision-advisor', () => {
  it('recommends kafka for replay / high-throughput / multi-consumer / strictOrderingByKey', () => {
    const rec = recommendBroker({ needsReplay: true, multiConsumerStream: true });
    expect(rec.broker).toBe('kafka');
    expect(rec.txbusPolyfillsNeeded).toContain('retries-with-backoff');

    const orderedRec = recommendBroker({ strictOrderingByKey: true });
    expect(orderedRec.broker).toBe('kafka');
  });

  it('recommends rabbitmq for native priority queues or complex routing with Quorum/TTL caveats', () => {
    const rec = recommendBroker({ needsPriorityQueues: true, complexRouting: true });
    expect(rec.broker).toBe('rabbitmq');
    expect(rec.pitfalls.some((p) => p.includes('Quorum Queues'))).toBe(true);
    expect(rec.pitfalls.some((p) => p.includes('head-of-line'))).toBe(true);
  });

  it('recommends sqs for slow/flaky background jobs and AWS microservices', () => {
    const rec = recommendBroker({ slowOrFlakyJobs: true, awsMicroservices: true });
    expect(rec.broker).toBe('sqs');
  });

  it('assertBrokerCapabilities throws BrokerCapabilityError on unsupported capability', () => {
    const kafkaBroker: MessageBrokerAdapter = {
      name: 'kafka',
      capabilities: kafkaCaps,
      publish: async () => {},
      subscribe: async () => ({ stop: async () => {} }),
    };

    expect(() =>
      assertBrokerCapabilities(kafkaBroker, { orderedPartitions: true }),
    ).not.toThrow();

    expect(() =>
      assertBrokerCapabilities(kafkaBroker, { priorityQueues: true }, 'Priority job'),
    ).toThrowError(BrokerCapabilityError);
  });
});

describe('createTxBus integration', () => {
  it('stamps x-txbus-original-occurred-at, resolves DLQ worker by stripped .dlq or brokerKey, and closes cleanly with AggregateError', async () => {
    const store = new InMemoryDeadLetterAndOutbox();
    const closeKafka = vi.fn(async () => {});
    const closeRabbit = vi.fn(async () => {});
    const stopFailingSub = vi.fn(async () => {
      throw new Error('sub stop boom');
    });

    const kafka: MessageBrokerAdapter = {
      name: 'kafka',
      capabilities: kafkaCaps,
      publish: async () => {},
      subscribe: async () => ({ stop: stopFailingSub }),
      close: closeKafka,
    };
    const rabbit: MessageBrokerAdapter = {
      name: 'rabbitmq',
      capabilities: rabbitCaps,
      publish: async () => {},
      subscribe: async () => ({ stop: async () => {} }),
      close: closeRabbit,
    };

    const bus = createTxBus({
      outbox: store.outbox,
      brokers: { kafka, rabbit },
      routes: {
        'payments.*': 'kafka',
        'jobs.priority.#': 'rabbit',
      },
      deadLetters: store.deadLetterStore,
      strictCapabilities: true,
    });

    const occurredAt = new Date('2026-12-19T01:00:00.000Z');
    const built = bus.buildOutboxMessage({
      destination: 'payments.charge',
      payload: { id: 1 },
      occurredAt,
    });
    expect(built.headers['x-txbus-original-occurred-at']).toBe('2026-12-19T01:00:00.000Z');

    // Strips .dlq to resolve 'payments.charge' -> kafka
    const dlqWorkerFromStripped = bus.createDlqRemediationWorker({
      dlqTopic: 'payments.charge.dlq',
    });
    expect(dlqWorkerFromStripped).toBeInstanceOf(DlqRemediationWorker);

    // Explicit brokerKey overrides route lookup
    const dlqWorkerByKey = bus.createDlqRemediationWorker({
      dlqTopic: 'custom.dead-letters',
      brokerKey: 'rabbit',
    });
    expect(dlqWorkerByKey).toBeInstanceOf(DlqRemediationWorker);

    // Unroutable dlqTopic throws RoutingError
    expect(() =>
      bus.createDlqRemediationWorker({ dlqTopic: 'unknown.topic.dlq' }),
    ).toThrowError(RoutingError);

    await store.runInTx(async (tx) => {
      await expect(
        bus.enqueueInTx(tx, {
          destination: 'payments.charge',
          payload: { id: 1 },
          priority: 9,
        }),
      ).rejects.toBeInstanceOf(BrokerCapabilityError);

      const msgs = await bus.enqueueBatchInTx(tx, [
        {
          destination: 'jobs.priority.urgent',
          payload: { id: 2 },
          priority: 9,
          correlationId: 'c-2',
        },
      ]);
      expect(msgs).toHaveLength(1);
      expect(msgs[0]!.headers['x-correlation-id']).toBe('c-2');
    });

    await bus.subscribe('payments.charge', async () => {});

    // Even when subscription stop() rejects, BOTH brokers are still closed and AggregateError is thrown
    await expect(bus.close()).rejects.toBeInstanceOf(AggregateError);
    expect(stopFailingSub).toHaveBeenCalledTimes(1);
    expect(closeKafka).toHaveBeenCalledTimes(1);
    expect(closeRabbit).toHaveBeenCalledTimes(1);
  });
});
