import { describe, expect, it, vi } from 'vitest';
import {
  NonRetryableError,
  PoisonMessageError,
  type IncomingMessage,
  type OutboxMessage,
} from '@txbus/core';
import {
  createConcurrencyLimiter,
  kafkaBroker,
  type EachBatchPayloadLike,
  type EachMessagePayloadLike,
  type KafkaClientLike,
  type KafkaConsumerLike,
  type KafkaConsumerRunConfig,
  type KafkaMessageLike,
  type KafkaProducerLike,
  type KafkaProducerSendBatchInput,
  type KafkaProducerSendInput,
  type KafkaTopicPartitionOffset,
} from '../src/index.js';

interface MockKafkaHarness {
  client: KafkaClientLike;
  sentRecords: KafkaProducerSendInput[];
  sentBatches: KafkaProducerSendBatchInput[];
  producerConnects: number;
  producerDisconnects: number;
  committedOffsets: KafkaTopicPartitionOffset[][];
  consumerConnects: number;
  consumerStops: number;
  consumerDisconnects: number;
  lifecycleEvents: string[];
  getRunConfig(): KafkaConsumerRunConfig;
}

interface MockKafkaOptions {
  omitCommitOffsets?: boolean;
  connectProducerDelayMs?: number;
  onSubscribe?: () => Promise<void>;
  onRun?: () => Promise<void>;
}

function createMockKafkaHarness(opts: MockKafkaOptions = {}): MockKafkaHarness {
  const sentRecords: KafkaProducerSendInput[] = [];
  const sentBatches: KafkaProducerSendBatchInput[] = [];
  let producerConnects = 0;
  let producerDisconnects = 0;
  const committedOffsets: KafkaTopicPartitionOffset[][] = [];
  let consumerConnects = 0;
  let consumerStops = 0;
  let consumerDisconnects = 0;
  const lifecycleEvents: string[] = [];
  let lastRunConfig: KafkaConsumerRunConfig | null = null;

  const producer: KafkaProducerLike = {
    async connect() {
      producerConnects += 1;
      if (opts.connectProducerDelayMs) {
        await new Promise((r) => setTimeout(r, opts.connectProducerDelayMs));
      }
      lifecycleEvents.push('producer.connect');
    },
    async disconnect() {
      producerDisconnects += 1;
      lifecycleEvents.push('producer.disconnect');
    },
    async send(record) {
      sentRecords.push(record);
    },
    async sendBatch(batch) {
      sentBatches.push(batch);
    },
  };

  const consumer: KafkaConsumerLike = {
    async connect() {
      consumerConnects += 1;
      lifecycleEvents.push('consumer.connect');
    },
    async stop() {
      consumerStops += 1;
      lifecycleEvents.push('consumer.stop');
    },
    async disconnect() {
      consumerDisconnects += 1;
      lifecycleEvents.push('consumer.disconnect');
    },
    async subscribe() {
      if (opts.onSubscribe) {
        await opts.onSubscribe();
      }
    },
    async run(config) {
      if (opts.onRun) {
        await opts.onRun();
      }
      lastRunConfig = config;
    },
    ...(opts.omitCommitOffsets
      ? {}
      : {
          async commitOffsets(topicPartitions: KafkaTopicPartitionOffset[]) {
            committedOffsets.push(topicPartitions);
          },
        }),
  };

  const client: KafkaClientLike = {
    producer: () => producer,
    consumer: () => consumer,
  };

  return {
    client,
    sentRecords,
    sentBatches,
    get producerConnects() {
      return producerConnects;
    },
    get producerDisconnects() {
      return producerDisconnects;
    },
    committedOffsets,
    get consumerConnects() {
      return consumerConnects;
    },
    get consumerStops() {
      return consumerStops;
    },
    get consumerDisconnects() {
      return consumerDisconnects;
    },
    lifecycleEvents,
    getRunConfig() {
      if (!lastRunConfig) {
        throw new Error('Consumer run() has not been called');
      }
      return lastRunConfig;
    },
  };
}

function makeOutboxMsg(overrides: Partial<OutboxMessage> = {}): OutboxMessage {
  return {
    id: 'msg-1',
    destination: 'orders.created',
    payload: { orderId: 'ord-1', amountCents: 2500 },
    headers: {},
    idempotencyKey: 'idem-1',
    attempts: 0,
    createdAt: new Date('2026-01-01T00:00:00.000Z'),
    ...overrides,
  };
}

function makeKafkaMsg(
  offset: string,
  payload: unknown,
  id = `id-${offset}`,
  key: Buffer | string | null = Buffer.from(`entity-${offset}`),
): KafkaMessageLike {
  return {
    key,
    value: Buffer.from(typeof payload === 'string' ? payload : JSON.stringify(payload)),
    headers: {
      'x-txbus-id': Buffer.from(id),
      'x-txbus-idempotency-key': Buffer.from(`idem-${id}`),
    },
    offset,
    timestamp: String(Date.parse('2026-01-01T00:00:00.000Z')),
  };
}

describe('createConcurrencyLimiter', () => {
  it('enforces bounded concurrency and preserves FIFO order', async () => {
    const limit = createConcurrencyLimiter(2);
    let active = 0;
    let maxActive = 0;
    const started: number[] = [];

    await Promise.all(
      [1, 2, 3, 4, 5].map((n) =>
        limit(async () => {
          started.push(n);
          active += 1;
          maxActive = Math.max(maxActive, active);
          await new Promise((r) => setTimeout(r, 15));
          active -= 1;
        }),
      ),
    );

    expect(maxActive).toBe(2);
    expect(started).toEqual([1, 2, 3, 4, 5]);
  });

  it('rejects invalid concurrency values', () => {
    expect(() => createConcurrencyLimiter(0)).toThrow(RangeError);
    expect(() => createConcurrencyLimiter(-2)).toThrow(RangeError);
    expect(() => createConcurrencyLimiter(Number.NaN)).toThrow(RangeError);
  });
});

describe('KafkaBrokerAdapter', () => {
  it('exposes accurate Kafka capabilities', () => {
    const harness = createMockKafkaHarness();
    const broker = kafkaBroker({ client: harness.client });

    expect(broker.name).toBe('kafka');
    expect(broker.capabilities).toEqual({
      nativeRetries: false,
      nativeDlq: false,
      priorityQueues: false,
      orderedPartitions: true,
      visibilityExtension: false,
      delayedDelivery: false,
      replayable: true,
    });
  });

  it('validates numeric options against NaN and out-of-range values', async () => {
    const harness = createMockKafkaHarness();
    expect(() => kafkaBroker({ client: harness.client, defaultConcurrency: Number.NaN })).toThrow(
      RangeError,
    );
    expect(() => kafkaBroker({ client: harness.client, heartbeatIntervalMs: -1 })).toThrow(
      RangeError,
    );

    const broker = kafkaBroker({ client: harness.client });
    await expect(
      broker.subscribe('topic', async () => {}, { concurrency: Number.NaN }),
    ).rejects.toThrow(RangeError);
    await expect(
      broker.subscribe('topic', async () => {}, { heartbeatIntervalMs: Number.POSITIVE_INFINITY }),
    ).rejects.toThrow(RangeError);
  });

  it('publishes messages with partitionKey ordering and txbus headers', async () => {
    const harness = createMockKafkaHarness();
    const broker = kafkaBroker({ client: harness.client, acks: -1 });

    await broker.publish(
      makeOutboxMsg({
        id: 'evt-42',
        partitionKey: 'acct-999',
        idempotencyKey: 'pay-999',
        correlationId: 'corr-123',
        headers: { 'x-tenant': 'acme', 'x-retry-limit': 3 },
      }),
    );

    await broker.publish(
      makeOutboxMsg({
        id: 'evt-43',
        partitionKey: undefined,
        payload: '{"already":"json"}',
      }),
    );

    expect(harness.producerConnects).toBe(1);
    expect(harness.sentRecords).toHaveLength(2);

    const first = harness.sentRecords[0]!;
    expect(first.topic).toBe('orders.created');
    expect(first.acks).toBe(-1);
    expect(first.messages[0]).toEqual({
      key: 'acct-999',
      value: '{"orderId":"ord-1","amountCents":2500}',
      headers: {
        'x-tenant': 'acme',
        'x-retry-limit': '3',
        'x-txbus-id': 'evt-42',
        'x-txbus-idempotency-key': 'pay-999',
        'x-txbus-correlation-id': 'corr-123',
      },
    });

    const second = harness.sentRecords[1]!;
    expect(second.messages[0]?.key).toBe('evt-43');
    expect(second.messages[0]?.value).toBe('{"already":"json"}');
  });

  it('publishes batches across multiple topics via sendBatch', async () => {
    const harness = createMockKafkaHarness();
    const broker = kafkaBroker({ client: harness.client });

    await broker.publishBatch([
      makeOutboxMsg({ id: 'm1', destination: 'topic.a' }),
      makeOutboxMsg({ id: 'm2', destination: 'topic.b' }),
      makeOutboxMsg({ id: 'm3', destination: 'topic.a' }),
    ]);

    expect(harness.sentBatches).toHaveLength(1);
    expect(harness.sentBatches[0]?.topicMessages).toHaveLength(2);
    expect(harness.sentBatches[0]?.topicMessages[0]?.messages).toHaveLength(2);
    expect(harness.sentBatches[0]?.topicMessages[1]?.messages).toHaveLength(1);
  });

  it('P0-1: explicitly commits (lastOffset + 1n) via consumer.commitOffsets in eachBatch mode', async () => {
    const harness = createMockKafkaHarness();
    const broker = kafkaBroker({ client: harness.client, heartbeatIntervalMs: 0 });

    let active = 0;
    let maxActive = 0;
    const callOrder: string[] = [];

    const handle = await broker.subscribe(
      'payments.settled',
      async (msg) => {
        active += 1;
        maxActive = Math.max(maxActive, active);
        await new Promise((r) => setTimeout(r, 15));
        callOrder.push(`handled:${msg.id}`);
        active -= 1;
      },
      { concurrency: 3 },
    );

    const runConfig = harness.getRunConfig();
    expect(runConfig.autoCommit).toBe(false);
    expect(runConfig.eachBatchAutoResolve).toBe(false);

    const resolveOffset = vi.fn((offset: string) => {
      callOrder.push(`resolveOffset:${offset}`);
    });
    const commitOffsetsIfNecessary = vi.fn(async () => {
      callOrder.push('commitOffsetsIfNecessary');
    });
    const heartbeat = vi.fn(async () => {
      callOrder.push('heartbeat');
    });

    const messages = Array.from({ length: 6 }, (_, i) =>
      makeKafkaMsg(String(100 + i), { seq: i }, `m-${i}`),
    );

    await runConfig.eachBatch!({
      batch: {
        topic: 'payments.settled',
        partition: 0,
        highWatermark: '106',
        messages,
        lastOffset: () => '105',
      },
      resolveOffset,
      commitOffsetsIfNecessary,
      heartbeat,
      isRunning: () => true,
      isStale: () => false,
    });

    expect(maxActive).toBe(3);
    expect(resolveOffset).toHaveBeenCalledWith('105');
    expect(harness.committedOffsets).toEqual([
      [{ topic: 'payments.settled', partition: 0, offset: '106' }],
    ]);
    expect(commitOffsetsIfNecessary).not.toHaveBeenCalled();
    expect(heartbeat).toHaveBeenCalledTimes(1);
    expect(callOrder.slice(-2)).toEqual(['resolveOffset:105', 'heartbeat']);

    await handle.stop();
    expect(harness.lifecycleEvents).toContain('consumer.stop');
    expect(harness.lifecycleEvents.indexOf('consumer.stop')).toBeLessThan(
      harness.lifecycleEvents.indexOf('consumer.disconnect'),
    );
  });

  it('P0-1 fallback: uses commitOffsetsIfNecessary(uncommittedOffsets) when consumer.commitOffsets is absent', async () => {
    const harness = createMockKafkaHarness({ omitCommitOffsets: true });
    const broker = kafkaBroker({ client: harness.client, heartbeatIntervalMs: 0 });

    const handle = await broker.subscribe('payments.fallback', async () => {});

    const uncommittedToken = { topics: [{ topic: 'payments.fallback', partitions: [{ partition: 0, offset: '10' }] }] };
    const resolveOffset = vi.fn();
    const commitOffsetsIfNecessary = vi.fn(async () => {});
    const uncommittedOffsets = vi.fn(() => uncommittedToken);

    await harness.getRunConfig().eachBatch!({
      batch: {
        topic: 'payments.fallback',
        partition: 0,
        highWatermark: '11',
        messages: [makeKafkaMsg('10', { ok: true })],
        lastOffset: () => '10',
      },
      resolveOffset,
      commitOffsetsIfNecessary,
      uncommittedOffsets,
      heartbeat: async () => {},
      isRunning: () => true,
      isStale: () => false,
    });

    expect(resolveOffset).toHaveBeenCalledWith('10');
    expect(uncommittedOffsets).toHaveBeenCalledTimes(1);
    expect(commitOffsetsIfNecessary).toHaveBeenCalledWith(uncommittedToken);

    await handle.stop();
  });

  it('P0-2: preserves strict per-key order while running distinct keys concurrently without pool deadlock', async () => {
    const harness = createMockKafkaHarness();
    const broker = kafkaBroker({ client: harness.client, heartbeatIntervalMs: 0 });

    const order1Events: string[] = [];
    let activeOrder1 = 0;
    let maxActiveOrder1 = 0;
    let maxTotalActive = 0;
    let totalActive = 0;

    // Even with concurrency = 1, chaining prev before acquiring limit() must NOT deadlock!
    const handle1 = await broker.subscribe(
      'orders.events',
      async (msg) => {
        totalActive += 1;
        maxTotalActive = Math.max(maxTotalActive, totalActive);
        if (msg.partitionKey === 'order-1') {
          activeOrder1 += 1;
          maxActiveOrder1 = Math.max(maxActiveOrder1, activeOrder1);
          await new Promise((r) => setTimeout(r, msg.id === 'o1-1' ? 25 : 5));
          order1Events.push(msg.id);
          activeOrder1 -= 1;
        } else {
          await new Promise((r) => setTimeout(r, 20));
        }
        totalActive -= 1;
      },
      { concurrency: 3 },
    );

    await harness.getRunConfig().eachBatch!({
      batch: {
        topic: 'orders.events',
        partition: 0,
        highWatermark: '6',
        messages: [
          makeKafkaMsg('1', { step: 1 }, 'o1-1', 'order-1'),
          makeKafkaMsg('2', { step: 2 }, 'o1-2', 'order-1'),
          makeKafkaMsg('3', { step: 1 }, 'o2-1', 'order-2'),
          makeKafkaMsg('4', { step: 1 }, 'o3-1', 'order-3'),
          makeKafkaMsg('5', { step: 3 }, 'o1-3', 'order-1'),
        ],
        lastOffset: () => '5',
      },
      resolveOffset: () => {},
      commitOffsetsIfNecessary: async () => {},
      heartbeat: async () => {},
      isRunning: () => true,
      isStale: () => false,
    });

    expect(order1Events).toEqual(['o1-1', 'o1-2', 'o1-3']);
    expect(maxActiveOrder1).toBe(1);
    expect(maxTotalActive).toBe(3); // order-1, order-2, order-3 ran concurrently!
    await handle1.stop();

    // Verify failure propagation: if msg #1 for order-1 fails, msg #2 for order-1 NEVER runs!
    const executedIds: string[] = [];
    const handle2 = await broker.subscribe(
      'orders.events',
      async (msg) => {
        executedIds.push(msg.id);
        if (msg.id === 'o1-fail-1') {
          throw new Error('order-1 step 1 failed');
        }
      },
      { concurrency: 1 },
    );

    await expect(
      harness.getRunConfig().eachBatch!({
        batch: {
          topic: 'orders.events',
          partition: 0,
          highWatermark: '3',
          messages: [
            makeKafkaMsg('1', { step: 1 }, 'o1-fail-1', 'order-1'),
            makeKafkaMsg('2', { step: 2 }, 'o1-fail-2', 'order-1'),
          ],
          lastOffset: () => '2',
        },
        resolveOffset: () => {},
        commitOffsetsIfNecessary: async () => {},
        heartbeat: async () => {},
        isRunning: () => true,
        isStale: () => false,
      }),
    ).rejects.toThrow('order-1 step 1 failed');

    expect(executedIds).toEqual(['o1-fail-1']);
    await handle2.stop();
  });

  it('prevents high-water-mark bug & P1-5: aborts queued tasks on first error and settles in-flight before clearing heartbeat', async () => {
    const harness = createMockKafkaHarness();
    const broker = kafkaBroker({ client: harness.client, heartbeatIntervalMs: 15 });
    const completedIds: string[] = [];
    const startedIds: string[] = [];

    const handle = await broker.subscribe(
      'ledger.entries',
      async (msg, ctx) => {
        startedIds.push(msg.id);
        if (msg.id === 'msg-1') {
          await new Promise((r) => setTimeout(r, 20));
          throw new Error('DB connection lost while processing msg-1');
        }
        if (msg.id === 'msg-2') {
          // Slow in-flight sibling that settles after msg-1 fails
          await new Promise((r) => setTimeout(r, 55));
          expect(ctx.signal.aborted).toBe(true);
        } else {
          await new Promise((r) => setTimeout(r, 5));
        }
        completedIds.push(msg.id);
      },
      { concurrency: 3 },
    );

    const resolveOffset = vi.fn();
    const commitOffsetsIfNecessary = vi.fn(async () => {});
    let heartbeatCallsDuringSettle = 0;
    const heartbeat = vi.fn(async () => {
      heartbeatCallsDuringSettle += 1;
    });

    const messages = Array.from({ length: 10 }, (_, idx) => {
      const num = idx + 1;
      return makeKafkaMsg(String(num), { num }, `msg-${num}`);
    });

    await expect(
      harness.getRunConfig().eachBatch!({
        batch: {
          topic: 'ledger.entries',
          partition: 2,
          highWatermark: '11',
          messages,
          lastOffset: () => '10',
        },
        resolveOffset,
        commitOffsetsIfNecessary,
        heartbeat,
        isRunning: () => true,
        isStale: () => false,
      }),
    ).rejects.toThrow('DB connection lost while processing msg-1');

    // #3 finished before #1 threw, yet resolveOffset & commitOffsets MUST have 0 calls!
    expect(completedIds).toContain('msg-3');
    // #2 completed its in-flight settle BEFORE eachBatch resolved/rejected
    expect(completedIds).toContain('msg-2');
    // Queued messages (#6..#10) were aborted and NEVER invoked handler!
    expect(startedIds.length).toBeLessThan(10);
    expect(resolveOffset).not.toHaveBeenCalled();
    expect(commitOffsetsIfNecessary).not.toHaveBeenCalled();
    expect(heartbeatCallsDuringSettle).toBeGreaterThanOrEqual(2);

    await handle.stop();
  });

  it('sends resilient background heartbeats (surviving sync throws) and clears timer afterward', async () => {
    const harness = createMockKafkaHarness();
    const broker = kafkaBroker({ client: harness.client, heartbeatIntervalMs: 20 });

    const handle = await broker.subscribe('slow.jobs', async () => {
      await new Promise((r) => setTimeout(r, 110));
    });

    let hbCount = 0;
    const heartbeat = vi.fn(() => {
      hbCount += 1;
      if (hbCount === 1) {
        // Synchronous throw on first heartbeat must NOT wedge subsequent heartbeats!
        throw new Error('sync heartbeat hiccup');
      }
      return Promise.resolve();
    });

    await harness.getRunConfig().eachBatch!({
      batch: {
        topic: 'slow.jobs',
        partition: 0,
        highWatermark: '2',
        messages: [makeKafkaMsg('1', { job: 'slow' })],
        lastOffset: () => '1',
      },
      resolveOffset: () => {},
      commitOffsetsIfNecessary: async () => {},
      heartbeat,
      isRunning: () => true,
      isStale: () => false,
    });

    const countAtFinish = heartbeat.mock.calls.length;
    expect(countAtFinish).toBeGreaterThanOrEqual(3);

    await new Promise((r) => setTimeout(r, 60));
    expect(heartbeat.mock.calls.length).toBe(countAtFinish);

    await handle.stop();
  });

  it('P1-6: validates commitOffsets before connect() and heartbeats during eachMessageManualCommit', async () => {
    const noCommitHarness = createMockKafkaHarness({ omitCommitOffsets: true });
    const badBroker = kafkaBroker({ client: noCommitHarness.client });

    await expect(
      badBroker.subscribe('transfers', async () => {}, { mode: 'eachMessageManualCommit' }),
    ).rejects.toThrow('does not implement commitOffsets()');
    expect(noCommitHarness.consumerConnects).toBe(0);

    const harness = createMockKafkaHarness();
    const broker = kafkaBroker({ client: harness.client, heartbeatIntervalMs: 20 });

    let shouldFail = false;
    const handle = await broker.subscribe(
      'transfers',
      async () => {
        await new Promise((r) => setTimeout(r, 70));
        if (shouldFail) {
          throw new Error('transient error');
        }
      },
      { mode: 'eachMessageManualCommit' },
    );

    const heartbeat = vi.fn(async () => {});
    const okPayload: EachMessagePayloadLike = {
      topic: 'transfers',
      partition: 3,
      message: makeKafkaMsg('9007199254740993', { amount: 500 }),
      heartbeat,
    };

    await harness.getRunConfig().eachMessage!(okPayload);

    expect(heartbeat.mock.calls.length).toBeGreaterThanOrEqual(2);
    expect(harness.committedOffsets).toEqual([
      [{ topic: 'transfers', partition: 3, offset: '9007199254740994' }],
    ]);

    shouldFail = true;
    await expect(
      harness.getRunConfig().eachMessage!({
        topic: 'transfers',
        partition: 3,
        message: makeKafkaMsg('9007199254740994', { amount: 600 }),
        heartbeat: async () => {},
      }),
    ).rejects.toThrow('transient error');
    expect(harness.committedOffsets).toHaveLength(1);

    await handle.stop();
  });

  it('P1-12 & P2: disconnects on subscribe/run failure, awaits producer connect on close, and commits already-succeeded batch on graceful stop', async () => {
    const failHarness = createMockKafkaHarness({
      onSubscribe: async () => {
        throw new Error('broker unavailable');
      },
    });
    const failBroker = kafkaBroker({ client: failHarness.client });
    await expect(failBroker.subscribe('bad.topic', async () => {})).rejects.toThrow(
      'broker unavailable',
    );
    expect(failHarness.consumerConnects).toBe(1);
    expect(failHarness.consumerDisconnects).toBe(1);

    // Concurrent close() awaits in-flight producerConnectPromise before disconnecting
    const slowConnectHarness = createMockKafkaHarness({ connectProducerDelayMs: 40 });
    const slowBroker = kafkaBroker({ client: slowConnectHarness.client });
    const pubPromise = slowBroker.publish(makeOutboxMsg());
    await slowBroker.close();
    await pubPromise;
    expect(slowConnectHarness.lifecycleEvents).toEqual([
      'producer.connect',
      'producer.disconnect',
    ]);

    // Graceful stop() commits already-succeeded batch and memoizes stopPromise
    const stopHarness = createMockKafkaHarness();
    const stopBroker = kafkaBroker({ client: stopHarness.client, heartbeatIntervalMs: 0 });
    let handle!: Awaited<ReturnType<typeof stopBroker.subscribe>>;
    handle = await stopBroker.subscribe('graceful.topic', async () => {
      // Simulate stop() triggered just as handler succeeds
      void handle.stop();
    });

    await stopHarness.getRunConfig().eachBatch!({
      batch: {
        topic: 'graceful.topic',
        partition: 0,
        highWatermark: '2',
        messages: [makeKafkaMsg('1', { ok: true })],
        lastOffset: () => '1',
      },
      resolveOffset: () => {},
      commitOffsetsIfNecessary: async () => {},
      heartbeat: async () => {},
      isRunning: () => true,
      isStale: () => false,
    });

    await Promise.all([handle.stop(), handle.stop()]);
    expect(stopHarness.committedOffsets).toEqual([
      [{ topic: 'graceful.topic', partition: 0, offset: '2' }],
    ]);
    expect(stopHarness.consumerStops).toBe(1);
    expect(stopHarness.consumerDisconnects).toBe(1);
  });

  it('P2: throws NonRetryableError on corrupt JSON in strict-json mode and records PoisonMessageError attempts in DLQ', async () => {
    const harness = createMockKafkaHarness();
    const broker = kafkaBroker({
      client: harness.client,
      heartbeatIntervalMs: 0,
      payloadMode: 'strict-json',
    });

    const handle = await broker.subscribe('strict.topic', async () => {});

    let caughtErr: unknown;
    try {
      await harness.getRunConfig().eachBatch!({
        batch: {
          topic: 'strict.topic',
          partition: 0,
          highWatermark: '2',
          messages: [makeKafkaMsg('1', '{not-valid-json')],
          lastOffset: () => '1',
        },
        resolveOffset: () => {},
        commitOffsetsIfNecessary: async () => {},
        heartbeat: async () => {},
        isRunning: () => true,
        isStale: () => false,
      });
    } catch (err) {
      caughtErr = err;
    }

    expect(caughtErr).toBeInstanceOf(NonRetryableError);
    await handle.stop();

    const rawBytes = Buffer.from('{"corrupt":true');
    const incoming: IncomingMessage = {
      id: 'msg-bad',
      destination: 'orders.created',
      payload: '{"corrupt":true',
      rawPayload: rawBytes,
      headers: { 'x-tenant': 'beta' },
      partitionKey: 'ord-bad',
      idempotencyKey: 'idem-bad',
      correlationId: 'corr-bad',
      attempt: 1,
      timestamp: new Date(),
      brokerName: 'kafka',
    };

    const poisonErr = new PoisonMessageError('Exceeded max retries', 5);
    await broker.publishToDlq('orders.created.dlq', incoming, 'Max retries exceeded', poisonErr);

    expect(harness.sentRecords).toHaveLength(1);
    const dlqRecord = harness.sentRecords[0]!;
    expect(dlqRecord.topic).toBe('orders.created.dlq');
    expect(dlqRecord.messages[0]?.headers?.['x-txbus-death-count']).toBe('5');
    expect(dlqRecord.messages[0]?.headers?.['x-txbus-error']).toBe('Exceeded max retries');

    await broker.close();
  });

  it('P1-1: routes corrupt JSON to dlqDestination in strict-json mode without stalling batch or manual commit', async () => {
    const harness = createMockKafkaHarness();
    const broker = kafkaBroker({ client: harness.client, heartbeatIntervalMs: 0 });

    const handledBatchIds: string[] = [];
    const batchHandle = await broker.subscribe(
      'orders.strict',
      async (msg) => {
        handledBatchIds.push(msg.id);
      },
      { payloadMode: 'strict-json', dlqDestination: 'orders.dlq' },
    );

    const resolveOffset = vi.fn();
    await harness.getRunConfig().eachBatch!({
      batch: {
        topic: 'orders.strict',
        partition: 0,
        highWatermark: '12',
        messages: [
          makeKafkaMsg('10', '{not-valid-json', 'bad-json-1', 'ord-1'),
          makeKafkaMsg('11', { orderId: 'ord-2' }, 'valid-json-2', 'ord-2'),
        ],
        lastOffset: () => '11',
      },
      resolveOffset,
      commitOffsetsIfNecessary: async () => {},
      heartbeat: async () => {},
      isRunning: () => true,
      isStale: () => false,
    });

    expect(handledBatchIds).toEqual(['valid-json-2']);
    expect(harness.sentRecords).toHaveLength(1);
    expect(harness.sentRecords[0]?.topic).toBe('orders.dlq');
    expect((harness.sentRecords[0]?.messages[0]?.value as Buffer).toString('utf8')).toBe(
      '{not-valid-json',
    );
    expect(resolveOffset).toHaveBeenCalledWith('11');
    expect(harness.committedOffsets[0]).toEqual([
      { topic: 'orders.strict', partition: 0, offset: '12' },
    ]);
    await batchHandle.stop();

    // Also verify eachMessageManualCommit routes corrupt JSON to DLQ and advances offset
    const handledManualIds: string[] = [];
    const manualHandle = await broker.subscribe(
      'orders.strict.manual',
      async (msg) => {
        handledManualIds.push(msg.id);
      },
      {
        mode: 'eachMessageManualCommit',
        payloadMode: 'strict-json',
        dlqDestination: 'orders.dlq',
      },
    );

    await harness.getRunConfig().eachMessage!({
      topic: 'orders.strict.manual',
      partition: 1,
      message: makeKafkaMsg('20', '{corrupt-manual', 'bad-manual-20'),
      heartbeat: async () => {},
    });

    expect(handledManualIds).toEqual([]);
    expect(harness.sentRecords).toHaveLength(2);
    expect(harness.sentRecords[1]?.topic).toBe('orders.dlq');
    expect(harness.committedOffsets[1]).toEqual([
      { topic: 'orders.strict.manual', partition: 1, offset: '21' },
    ]);

    await manualHandle.stop();
    await broker.close();
  });
});
