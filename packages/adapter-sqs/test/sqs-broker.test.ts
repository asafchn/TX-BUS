import { describe, expect, it, vi } from 'vitest';
import {
  BrokerCapabilityError,
  NonRetryableError,
  PoisonMessageError,
  RetryableError,
  type OutboxMessage,
} from '@txbus/core';
import {
  createPrioritySqsConsumer,
  fromAwsSnsClient,
  fromAwsSqsClient,
  SnsFanoutPublisher,
  SQS_MAX_DELAY_SECONDS,
  SQS_MAX_VISIBILITY_SECONDS,
  sqsBroker,
  type AwsSdkCommandLike,
  type SnsPublishRequest,
  type SnsTransport,
  type SqsChangeMessageVisibilityRequest,
  type SqsDeleteMessageRequest,
  type SqsRawMessage,
  type SqsReceiveMessagesRequest,
  type SqsSendMessageRequest,
  type SqsTransport,
} from '../src/index.js';

interface MockSqsHarness {
  transport: SqsTransport;
  queues: Map<string, SqsRawMessage[]>;
  sent: SqsSendMessageRequest[];
  received: SqsReceiveMessagesRequest[];
  deleted: SqsDeleteMessageRequest[];
  visibilityChanges: SqsChangeMessageVisibilityRequest[];
  enqueue(queueUrl: string, msg: SqsRawMessage): void;
}

function createMockSqsHarness(): MockSqsHarness {
  const queues = new Map<string, SqsRawMessage[]>();
  const sent: SqsSendMessageRequest[] = [];
  const received: SqsReceiveMessagesRequest[] = [];
  const deleted: SqsDeleteMessageRequest[] = [];
  const visibilityChanges: SqsChangeMessageVisibilityRequest[] = [];
  let seq = 0;

  const getQueue = (url: string): SqsRawMessage[] => {
    let q = queues.get(url);
    if (!q) {
      q = [];
      queues.set(url, q);
    }
    return q;
  };

  const transport: SqsTransport = {
    async sendMessage(req) {
      sent.push(req);
      seq += 1;
      const messageId = `sqs-msg-${seq}`;
      getQueue(req.QueueUrl).push({
        MessageId: messageId,
        ReceiptHandle: `rh-${seq}`,
        Body: req.MessageBody,
        MessageAttributes: req.MessageAttributes,
        Attributes: {
          ApproximateReceiveCount: '1',
          SentTimestamp: String(Date.now()),
          ...(req.MessageGroupId ? { MessageGroupId: req.MessageGroupId } : {}),
        },
      });
      return { MessageId: messageId };
    },

    async receiveMessages(req) {
      received.push(req);
      const q = getQueue(req.QueueUrl);
      const count = Math.min(req.MaxNumberOfMessages ?? 10, q.length);
      if (count === 0) {
        return [];
      }
      return q.splice(0, count);
    },

    async deleteMessage(req) {
      deleted.push(req);
    },

    async changeMessageVisibility(req) {
      visibilityChanges.push(req);
    },
  };

  return {
    transport,
    queues,
    sent,
    received,
    deleted,
    visibilityChanges,
    enqueue(queueUrl: string, msg: SqsRawMessage) {
      getQueue(queueUrl).push(msg);
    },
  };
}

function makeOutboxMsg(overrides: Partial<OutboxMessage> = {}): OutboxMessage {
  return {
    id: 'msg-1',
    destination: 'orders.process',
    payload: { orderId: 'ord-1', amountCents: 4900 },
    headers: {},
    idempotencyKey: 'idem-1',
    attempts: 0,
    createdAt: new Date(),
    ...overrides,
  };
}

async function waitUntil(
  predicate: () => boolean,
  timeoutMs = 3000,
  intervalMs = 10,
): Promise<void> {
  const deadline = Date.now() + timeoutMs;
  while (!predicate()) {
    if (Date.now() > deadline) {
      throw new Error(`Condition not met within ${timeoutMs}ms`);
    }
    await new Promise((r) => setTimeout(r, intervalMs));
  }
}

describe('SqsBrokerAdapter', () => {
  it('exposes accurate SQS capabilities and constants', () => {
    const harness = createMockSqsHarness();
    const broker = sqsBroker({ transport: harness.transport });

    expect(SQS_MAX_VISIBILITY_SECONDS).toBe(43_200);
    expect(SQS_MAX_DELAY_SECONDS).toBe(900);
    expect(broker.name).toBe('sqs');
    expect(broker.capabilities).toEqual({
      nativeRetries: true,
      nativeDlq: true,
      priorityQueues: false,
      orderedPartitions: false,
      visibilityExtension: true,
      delayedDelivery: true,
      replayable: false,
    });
  });

  it('validates numeric options against NaN and out-of-range values', async () => {
    const harness = createMockSqsHarness();
    expect(() =>
      sqsBroker({ transport: harness.transport, defaultConcurrency: Number.NaN }),
    ).toThrow(RangeError);
    expect(() =>
      sqsBroker({ transport: harness.transport, defaultVisibilityTimeoutSeconds: 0 }),
    ).toThrow(RangeError);
    expect(() =>
      createPrioritySqsConsumer({
        transport: harness.transport,
        vipQueueUrl: 'https://sqs/vip',
        standardQueueUrl: 'https://sqs/std',
        handler: async () => {},
        concurrency: Number.NaN,
      }),
    ).toThrow(RangeError);

    const broker = sqsBroker({
      transport: harness.transport,
      queueUrls: { q: 'https://sqs.example/q' },
    });
    await expect(
      broker.subscribe('q', async () => {}, { concurrency: Number.NaN }),
    ).rejects.toThrow(RangeError);
  });

  it('publishes messages with clamped DelaySeconds, MessageAttributes, and automatic FIFO fields', async () => {
    const harness = createMockSqsHarness();
    const broker = sqsBroker({
      transport: harness.transport,
      queueUrls: {
        'orders.standard': 'https://sqs.us-east-1.amazonaws.com/123/orders',
        'orders.fifo': 'https://sqs.us-east-1.amazonaws.com/123/orders.fifo',
      },
    });

    await broker.publish(
      makeOutboxMsg({
        id: 'evt-std',
        destination: 'orders.standard',
        delayMs: 2_000_000, // 2000s -> clamped to 900s max
        correlationId: 'corr-1',
        headers: { 'x-tenant': 'acme', 'x-priority-tier': 2 },
      }),
    );

    await broker.publish(
      makeOutboxMsg({
        id: 'evt-fifo',
        destination: 'orders.fifo',
        partitionKey: 'acct-777',
        idempotencyKey: 'dedup-777',
      }),
    );

    expect(harness.sent).toHaveLength(2);

    const std = harness.sent[0]!;
    expect(std.QueueUrl).toBe('https://sqs.us-east-1.amazonaws.com/123/orders');
    expect(std.DelaySeconds).toBe(900);
    expect(std.MessageGroupId).toBeUndefined();
    expect(std.MessageDeduplicationId).toBeUndefined();
    expect(std.MessageAttributes).toEqual({
      'x-tenant': { DataType: 'String', StringValue: 'acme' },
      'x-priority-tier': { DataType: 'Number', StringValue: '2' },
      txbus_id: { DataType: 'String', StringValue: 'evt-std' },
      txbus_idempotency_key: { DataType: 'String', StringValue: 'idem-1' },
      txbus_correlation_id: { DataType: 'String', StringValue: 'corr-1' },
    });

    const fifo = harness.sent[1]!;
    expect(fifo.QueueUrl).toBe('https://sqs.us-east-1.amazonaws.com/123/orders.fifo');
    expect(fifo.MessageGroupId).toBe('acct-777');
    expect(fifo.MessageDeduplicationId).toBe('dedup-777');
  });

  it('P0-4: enforces 10-MessageAttributes cap, skips empty strings, sanitizes keys, and round-trips overflow via txbus_headers', async () => {
    const harness = createMockSqsHarness();
    const queueUrl = 'https://sqs.us-east-1.amazonaws.com/123/many-headers';
    const broker = sqsBroker({
      transport: harness.transport,
      queueUrls: { 'many.headers': queueUrl },
      emptyPollDelayMs: 5,
    });

    const manyHeaders: Record<string, string | number | boolean> = {
      'empty-should-skip': '',
      'bad/key name!': 'sanitized-val',
    };
    for (let i = 1; i <= 12; i += 1) {
      manyHeaders[`h_${i}`] = `v_${i}`;
    }

    await broker.publish(
      makeOutboxMsg({
        id: 'evt-cap',
        destination: 'many.headers',
        correlationId: 'corr-cap',
        headers: manyHeaders,
      }),
    );

    const sentReq = harness.sent[0]!;
    const attrKeys = Object.keys(sentReq.MessageAttributes ?? {});
    expect(attrKeys.length).toBeLessThanOrEqual(10);
    expect(sentReq.MessageAttributes?.['txbus_id']?.StringValue).toBe('evt-cap');
    expect(sentReq.MessageAttributes?.['txbus_idempotency_key']?.StringValue).toBe('idem-1');
    expect(sentReq.MessageAttributes?.['txbus_correlation_id']?.StringValue).toBe('corr-cap');
    expect(sentReq.MessageAttributes?.['bad_key_name_']?.StringValue).toBe('sanitized-val');
    expect(sentReq.MessageAttributes?.['empty-should-skip']).toBeUndefined();
    expect(sentReq.MessageAttributes?.['txbus_headers']?.StringValue).toBeDefined();

    let receivedHeaders: Record<string, unknown> | undefined;
    const handle = await broker.subscribe(
      'many.headers',
      async (msg) => {
        receivedHeaders = msg.headers;
      },
      { waitTimeSeconds: 0, autoExtendVisibility: false },
    );

    await waitUntil(() => receivedHeaders !== undefined);
    await handle.stop();

    for (let i = 1; i <= 12; i += 1) {
      expect(receivedHeaders?.[`h_${i}`]).toBe(`v_${i}`);
    }
    expect(receivedHeaders?.['bad_key_name_']).toBe('sanitized-val');
    expect(receivedHeaders?.['txbus_headers']).toBeUndefined();
  });

  it('P1-11: rejects delayMs > 0 on FIFO queues and preserves per-group FIFO order in publishBatch', async () => {
    const publishOrder: string[] = [];
    let activeCount = 0;
    const transport: SqsTransport = {
      async sendMessage(req) {
        activeCount += 1;
        const body = JSON.parse(req.MessageBody) as { seq: string };
        // First message for group-a is slower than second; sequential chaining must still enforce seq 1 before 2
        await new Promise((r) => setTimeout(r, body.seq === 'a-1' ? 25 : 5));
        publishOrder.push(body.seq);
        activeCount -= 1;
        return { MessageId: body.seq };
      },
      async receiveMessages() {
        return [];
      },
      async deleteMessage() {},
      async changeMessageVisibility() {},
    };

    const broker = sqsBroker({
      transport,
      queueUrls: { 'fifo.q': 'https://sqs.us-east-1.amazonaws.com/123/orders.fifo' },
    });

    await expect(
      broker.publish(makeOutboxMsg({ destination: 'fifo.q', delayMs: 5000 })),
    ).rejects.toThrow(BrokerCapabilityError);

    await broker.publishBatch([
      makeOutboxMsg({ id: '1', destination: 'fifo.q', partitionKey: 'group-a', payload: { seq: 'a-1' } }),
      makeOutboxMsg({ id: '2', destination: 'fifo.q', partitionKey: 'group-a', payload: { seq: 'a-2' } }),
      makeOutboxMsg({ id: '3', destination: 'fifo.q', partitionKey: 'group-b', payload: { seq: 'b-1' } }),
    ]);

    expect(publishOrder.indexOf('a-1')).toBeLessThan(publishOrder.indexOf('a-2'));
    expect(publishOrder).toContain('b-1');
    expect(activeCount).toBe(0);
  });

  it('bridges AWS SDK v3 style clients via fromAwsSqsClient (forwarding abortSignal) and fromAwsSnsClient', async () => {
    const sentCmds: Array<{ cmd: AwsSdkCommandLike; options?: { abortSignal?: AbortSignal } }> = [];
    const mockSqsClient = {
      async send(cmd: AwsSdkCommandLike, options?: { abortSignal?: AbortSignal }) {
        sentCmds.push({ cmd, options });
        const name = cmd.constructor.name;
        if (name === 'SendMessageCommand') {
          return { MessageId: 'aws-msg-1' };
        }
        if (name === 'ReceiveMessageCommand') {
          return { Messages: [{ MessageId: 'aws-msg-1', ReceiptHandle: 'rh-aws', Body: '{"ok":true}' }] };
        }
        return {};
      },
    };

    const controller = new AbortController();
    const transport = fromAwsSqsClient(mockSqsClient);
    const sendRes = await transport.sendMessage({
      QueueUrl: 'https://sqs.example/q',
      MessageBody: '{"ok":true}',
    });
    expect(sendRes.MessageId).toBe('aws-msg-1');

    const msgs = await transport.receiveMessages({
      QueueUrl: 'https://sqs.example/q',
      signal: controller.signal,
    });
    expect(msgs).toHaveLength(1);
    expect(sentCmds[1]?.options?.abortSignal).toBe(controller.signal);
    expect((sentCmds[1]?.cmd.input as Record<string, unknown>)['signal']).toBeUndefined();

    await transport.changeMessageVisibility({
      QueueUrl: 'https://sqs.example/q',
      ReceiptHandle: 'rh-aws',
      VisibilityTimeout: 60,
    });
    await transport.deleteMessage({
      QueueUrl: 'https://sqs.example/q',
      ReceiptHandle: 'rh-aws',
    });
    expect(sentCmds).toHaveLength(4);

    const mockSnsClient = {
      async send(cmd: AwsSdkCommandLike) {
        sentCmds.push({ cmd });
        return { MessageId: 'sns-msg-1' };
      },
    };
    const snsTransport = fromAwsSnsClient(mockSnsClient);
    const snsRes = await snsTransport.publish({
      TopicArn: 'arn:aws:sns:us-east-1:123:payment-ok',
      Message: '{"paid":true}',
    });
    expect(snsRes.MessageId).toBe('sns-msg-1');
  });

  it('P0-3: clamps MaxNumberOfMessages to concurrency and omits deprecated AttributeNames', async () => {
    const harness = createMockSqsHarness();
    const queueUrl = 'https://sqs.us-east-1.amazonaws.com/123/clamped';
    const broker = sqsBroker({
      transport: harness.transport,
      queueUrls: { clamped: queueUrl },
      emptyPollDelayMs: 5,
    });

    const handle = await broker.subscribe(
      'clamped',
      async () => {},
      { concurrency: 3, maxNumberOfMessages: 10, waitTimeSeconds: 0 },
    );

    await waitUntil(() => harness.received.length >= 1);
    await handle.stop();

    const firstReq = harness.received[0]!;
    expect(firstReq.MaxNumberOfMessages).toBe(3);
    expect(firstReq.MessageSystemAttributeNames).toEqual([
      'ApproximateReceiveCount',
      'SentTimestamp',
      'MessageGroupId',
    ]);
    expect((firstReq as unknown as Record<string, unknown>)['AttributeNames']).toBeUndefined();
  });

  it('enforces strict delete-only-after-success invariant', async () => {
    const harness = createMockSqsHarness();
    const queueUrl = 'https://sqs.us-east-1.amazonaws.com/123/payments';
    const broker = sqsBroker({
      transport: harness.transport,
      queueUrls: { payments: queueUrl },
      emptyPollDelayMs: 5,
    });

    const events: string[] = [];
    harness.enqueue(queueUrl, {
      MessageId: 'm-ok',
      ReceiptHandle: 'rh-ok',
      Body: '{"amount":100}',
      Attributes: { ApproximateReceiveCount: '1' },
    });

    const handle = await broker.subscribe(
      'payments',
      async (msg) => {
        expect(harness.deleted).toHaveLength(0);
        events.push(`handled:${msg.id}`);
      },
      { waitTimeSeconds: 0, autoExtendVisibility: false },
    );

    await waitUntil(() => harness.deleted.length === 1);
    expect(events).toEqual(['handled:m-ok']);
    expect(harness.deleted[0]).toEqual({ QueueUrl: queueUrl, ReceiptHandle: 'rh-ok' });

    await handle.stop();
  });

  it('P1-7: auto-extends visibility safely, awaits in-flight extend before delete, clamps to 12h budget, and aborts on 12h exhaustion', async () => {
    const events: string[] = [];
    let callNum = 0;
    const queueUrl = 'https://sqs.us-east-1.amazonaws.com/123/slow-jobs';
    let delivered = false;

    const transport: SqsTransport = {
      async sendMessage() {
        return {};
      },
      async receiveMessages() {
        if (delivered) {
          return [];
        }
        delivered = true;
        return [
          {
            MessageId: 'm-slow',
            ReceiptHandle: 'rh-slow',
            Body: '{"task":"report"}',
            Attributes: { ApproximateReceiveCount: '1' },
          },
        ];
      },
      async changeMessageVisibility(req) {
        callNum += 1;
        if (callNum === 1) {
          // Synchronous throw on first auto-extend must NOT crash or wedge extender!
          throw new Error('sync visibility glitch');
        }
        // Delay to prove stopExtender awaits in-flight extend BEFORE deleteMessage runs!
        await new Promise((r) => setTimeout(r, 30));
        events.push(`extend:${req.VisibilityTimeout}`);
      },
      async deleteMessage() {
        events.push('delete');
      },
    };

    const broker = sqsBroker({
      transport,
      queueUrls: { 'slow-jobs': queueUrl },
      emptyPollDelayMs: 5,
    });

    const handle = await broker.subscribe(
      'slow-jobs',
      async (_msg, ctx) => {
        await new Promise((r) => setTimeout(r, 1150));
        await ctx.extendVisibility?.(99_999);
      },
      { waitTimeSeconds: 0, visibilityTimeoutSeconds: 1, autoExtendVisibility: true },
    );

    await waitUntil(() => events.includes('delete'), 5000);
    await handle.stop();

    const deleteIdx = events.indexOf('delete');
    expect(deleteIdx).toBeGreaterThanOrEqual(2);
    // Manual extend clamped to remaining 12h budget (43200 - elapsedSec)
    const manualEvt = events[deleteIdx - 1]!;
    const manualVal = Number(manualEvt.split(':')[1]);
    expect(manualVal).toBeLessThanOrEqual(SQS_MAX_VISIBILITY_SECONDS);
    expect(manualVal).toBeGreaterThanOrEqual(SQS_MAX_VISIBILITY_SECONDS - 2);
    // No extend completions occurred after delete!
    expect(events.slice(deleteIdx + 1)).toEqual([]);

    // Verify 12h cap exhaustion aborts per-message signal
    vi.useFakeTimers();
    try {
      let abortedOnCap = false;
      const capTransport: SqsTransport = {
        async sendMessage() {
          return {};
        },
        async receiveMessages() {
          if (abortedOnCap) return [];
          return [{ MessageId: 'm-12h', ReceiptHandle: 'rh-12h', Body: '{}' }];
        },
        async changeMessageVisibility() {},
        async deleteMessage() {},
      };
      const capBroker = sqsBroker({
        transport: capTransport,
        queueUrls: { 'cap.q': 'https://sqs/cap' },
        emptyPollDelayMs: 100,
      });
      const capHandle = await capBroker.subscribe(
        'cap.q',
        async (_msg, ctx) => {
          await new Promise<void>((resolve) => {
            ctx.signal.addEventListener('abort', () => {
              abortedOnCap = true;
              resolve();
            });
          });
        },
        { waitTimeSeconds: 0, visibilityTimeoutSeconds: 3600, autoExtendVisibility: true },
      );

      // Advance 12h + 1 interval (1800s) so remainingMax <= 0 triggers abort
      await vi.advanceTimersByTimeAsync((SQS_MAX_VISIBILITY_SECONDS + 1800) * 1000);
      expect(abortedOnCap).toBe(true);
      await capHandle.stop();
    } finally {
      vi.useRealTimers();
    }
  });

  it('applies exponential backoff via changeMessageVisibility on RetryableError and NEVER deletes', async () => {
    const harness = createMockSqsHarness();
    const queueUrl = 'https://sqs.us-east-1.amazonaws.com/123/retries';
    const broker = sqsBroker({
      transport: harness.transport,
      queueUrls: { retries: queueUrl },
      emptyPollDelayMs: 5,
    });

    harness.enqueue(queueUrl, {
      MessageId: 'm-retry-1',
      ReceiptHandle: 'rh-1',
      Body: '{"attempt":1}',
      Attributes: { ApproximateReceiveCount: '1' },
    });
    harness.enqueue(queueUrl, {
      MessageId: 'm-retry-2',
      ReceiptHandle: 'rh-2',
      Body: '{"attempt":2}',
      Attributes: { ApproximateReceiveCount: '2' },
    });
    harness.enqueue(queueUrl, {
      MessageId: 'm-retry-3',
      ReceiptHandle: 'rh-3',
      Body: '{"attempt":3}',
      Attributes: { ApproximateReceiveCount: '3' },
    });
    harness.enqueue(queueUrl, {
      MessageId: 'm-retry-explicit',
      ReceiptHandle: 'rh-4',
      Body: '{"explicit":true}',
      Attributes: { ApproximateReceiveCount: '2' },
    });

    const handle = await broker.subscribe(
      'retries',
      async (msg) => {
        if ((msg.payload as { explicit?: boolean }).explicit) {
          throw new RetryableError('Rate limited', { retryAfterMs: 12_500 });
        }
        throw new RetryableError('Downstream 503');
      },
      {
        waitTimeSeconds: 0,
        concurrency: 1,
        autoExtendVisibility: false,
        baseBackoffSeconds: 5,
        maxBackoffSeconds: 60,
      },
    );

    await waitUntil(() => harness.visibilityChanges.length === 4);

    expect(harness.deleted).toHaveLength(0);
    expect(harness.visibilityChanges).toEqual([
      { QueueUrl: queueUrl, ReceiptHandle: 'rh-1', VisibilityTimeout: 5 },
      { QueueUrl: queueUrl, ReceiptHandle: 'rh-2', VisibilityTimeout: 10 },
      { QueueUrl: queueUrl, ReceiptHandle: 'rh-3', VisibilityTimeout: 20 },
      { QueueUrl: queueUrl, ReceiptHandle: 'rh-4', VisibilityTimeout: 13 },
    ]);

    await handle.stop();
  });

  it('routes NonRetryableError & strict-json corrupt JSON immediately to DLQ (including base-topic dlqUrls key & PoisonMessageError count)', async () => {
    const harness = createMockSqsHarness();
    const mainUrl = 'https://sqs.us-east-1.amazonaws.com/123/shipping';
    const dlqUrl = 'https://sqs.us-east-1.amazonaws.com/123/shipping-dlq';
    const noDlqUrl = 'https://sqs.us-east-1.amazonaws.com/123/no-dlq';

    const broker = sqsBroker({
      transport: harness.transport,
      queueUrls: { 'shipping.label': mainUrl, 'no-dlq': noDlqUrl },
      // Configured under base topic name 'shipping.label', while dlqDestination is 'shipping.label.dlq'
      dlqUrls: { 'shipping.label': dlqUrl },
      emptyPollDelayMs: 5,
      payloadMode: 'strict-json',
    });

    harness.enqueue(mainUrl, {
      MessageId: 'bad-json',
      ReceiptHandle: 'rh-bad-json',
      Body: '{corrupt-json',
      Attributes: { ApproximateReceiveCount: '2' },
    });

    const handle1 = await broker.subscribe(
      'shipping.label',
      async () => {},
      { waitTimeSeconds: 0, dlqDestination: 'shipping.label.dlq', autoExtendVisibility: false },
    );

    await waitUntil(() => harness.deleted.length === 1);
    expect(harness.sent).toHaveLength(1);
    expect(harness.sent[0]?.QueueUrl).toBe(dlqUrl);
    expect(harness.sent[0]?.MessageBody).toBe('{corrupt-json');
    expect(harness.sent[0]?.MessageAttributes?.['txbus_death_count']?.StringValue).toBe('2');
    await handle1.stop();

    // Direct publishToDlq with PoisonMessageError preserves attempts
    await broker.publishToDlq(
      'shipping.label.dlq',
      {
        id: 'evt-p',
        destination: 'shipping.label',
        payload: {},
        rawPayload: '{}',
        headers: {},
        idempotencyKey: 'idem-p',
        attempt: 1,
        timestamp: new Date(),
        brokerName: 'sqs',
      },
      'Poisoned',
      new PoisonMessageError('Exceeded max retries', 6),
    );
    expect(harness.sent[1]?.QueueUrl).toBe(dlqUrl);
    expect(harness.sent[1]?.MessageAttributes?.['txbus_death_count']?.StringValue).toBe('6');

    // Without configured DLQ, NonRetryableError leaves message un-deleted for RedrivePolicy
    harness.enqueue(noDlqUrl, {
      MessageId: 'bad-2',
      ReceiptHandle: 'rh-bad-2',
      Body: '{"invalid":true}',
      Attributes: { ApproximateReceiveCount: '1' },
    });

    let seenBad2 = false;
    const handle2 = await broker.subscribe(
      'no-dlq',
      async () => {
        seenBad2 = true;
        throw new NonRetryableError('Schema mismatch');
      },
      { waitTimeSeconds: 0, autoExtendVisibility: false },
    );

    await waitUntil(() => seenBad2);
    await new Promise((r) => setTimeout(r, 30));
    expect(harness.deleted).toHaveLength(1);
    await handle2.stop();
  });

  it('P1-8 & P1-9: resets visibility on messages received during shutdown and applies jittered backoff on receive errors', async () => {
    const queueUrl = 'https://sqs.us-east-1.amazonaws.com/123/shutdown-reset';
    const visibilityReset: SqsChangeMessageVisibilityRequest[] = [];
    let receiveAttempts = 0;
    let handle!: Awaited<ReturnType<typeof broker.subscribe>>;

    const transport: SqsTransport = {
      async sendMessage() {
        return {};
      },
      async receiveMessages() {
        receiveAttempts += 1;
        if (receiveAttempts === 1) {
          throw new Error('SQS 500 temporary error');
        }
        if (receiveAttempts === 2) {
          throw new Error('SQS 500 temporary error 2');
        }
        // On 3rd attempt, stop() is triggered right before receiveMessages resolves
        void handle.stop();
        return [{ MessageId: 'abandoned-1', ReceiptHandle: 'rh-abandoned', Body: '{}' }];
      },
      async deleteMessage() {},
      async changeMessageVisibility(req) {
        visibilityReset.push(req);
      },
    };

    const broker = sqsBroker({
      transport,
      queueUrls: { 'shutdown.q': queueUrl },
      errorPollDelayMs: 15,
      maxErrorPollDelayMs: 40,
      emptyPollDelayMs: 5,
    });

    let handlerInvoked = false;
    handle = await broker.subscribe(
      'shutdown.q',
      async () => {
        handlerInvoked = true;
      },
      { waitTimeSeconds: 0, autoExtendVisibility: false },
    );

    await waitUntil(() => receiveAttempts >= 3);
    await Promise.all([handle.stop(), handle.stop()]);

    expect(handlerInvoked).toBe(false);
    expect(visibilityReset).toEqual([
      { QueueUrl: queueUrl, ReceiptHandle: 'rh-abandoned', VisibilityTimeout: 0 },
    ]);
  });

  it('P2: unwraps SNS Notification envelopes when unwrapSnsEnvelope is true', async () => {
    const harness = createMockSqsHarness();
    const queueUrl = 'https://sqs.us-east-1.amazonaws.com/123/sns-sub';
    const broker = sqsBroker({
      transport: harness.transport,
      queueUrls: { 'sns.sub': queueUrl },
      emptyPollDelayMs: 5,
      unwrapSnsEnvelope: true,
    });

    harness.enqueue(queueUrl, {
      MessageId: 'sqs-wrap-1',
      ReceiptHandle: 'rh-wrap-1',
      Body: JSON.stringify({
        Type: 'Notification',
        MessageId: 'sns-orig-1',
        TopicArn: 'arn:aws:sns:us-east-1:123:payment-events',
        Message: JSON.stringify({ paymentId: 'p-99', status: 'ok' }),
        MessageAttributes: {
          txbus_id: { Type: 'String', Value: 'evt-sns-99' },
          txbus_idempotency_key: { Type: 'String', Value: 'idem-sns-99' },
          amountCents: { Type: 'Number', Value: '4500' },
        },
      }),
    });

    let receivedMsg: { id: string; payload: unknown; headers: Record<string, unknown>; metadata?: Record<string, unknown> } | undefined;
    const handle = await broker.subscribe(
      'sns.sub',
      async (msg) => {
        receivedMsg = {
          id: msg.id,
          payload: msg.payload,
          headers: msg.headers,
          metadata: msg.metadata,
        };
      },
      { waitTimeSeconds: 0, autoExtendVisibility: false },
    );

    await waitUntil(() => receivedMsg !== undefined);
    await handle.stop();

    expect(receivedMsg?.id).toBe('evt-sns-99');
    expect(receivedMsg?.payload).toEqual({ paymentId: 'p-99', status: 'ok' });
    expect(receivedMsg?.headers['amountCents']).toBe(4500);
    expect(receivedMsg?.metadata?.['snsTopicArn']).toBe(
      'arn:aws:sns:us-east-1:123:payment-events',
    );
  });
});

describe('createPrioritySqsConsumer', () => {
  it('drains VIP first, enforces maxConsecutiveVipPolls anti-starvation, and defaults standardWaitTimeSeconds to 2', async () => {
    const harness = createMockSqsHarness();
    const vipUrl = 'https://sqs.us-east-1.amazonaws.com/123/vip';
    const standardUrl = 'https://sqs.us-east-1.amazonaws.com/123/standard';

    for (let i = 1; i <= 6; i += 1) {
      harness.enqueue(vipUrl, {
        MessageId: `vip-${i}`,
        ReceiptHandle: `rh-vip-${i}`,
        Body: JSON.stringify({ tier: 'vip', i }),
      });
    }
    harness.enqueue(standardUrl, {
      MessageId: 'std-1',
      ReceiptHandle: 'rh-std-1',
      Body: JSON.stringify({ tier: 'standard', i: 1 }),
    });

    const processed: string[] = [];
    const consumer = createPrioritySqsConsumer({
      transport: harness.transport,
      vipQueueUrl: vipUrl,
      standardQueueUrl: standardUrl,
      maxConsecutiveVipPolls: 4,
      maxNumberOfMessages: 1,
      autoExtendVisibility: false,
      handler: async (msg) => {
        processed.push(msg.id);
      },
    });

    for (let c = 0; c < 7; c += 1) {
      await consumer.pollOnce();
    }

    expect(processed).toEqual([
      'vip-1',
      'vip-2',
      'vip-3',
      'vip-4',
      'std-1',
      'vip-5',
      'vip-6',
    ]);

    const stdPollReq = harness.received.find((r) => r.QueueUrl === standardUrl);
    expect(stdPollReq?.WaitTimeSeconds).toBe(2);
  });

  it('P1-9: immediately falls through to VIP when anti-starvation standard poll is empty', async () => {
    const harness = createMockSqsHarness();
    const vipUrl = 'https://sqs.us-east-1.amazonaws.com/123/vip';
    const standardUrl = 'https://sqs.us-east-1.amazonaws.com/123/standard';

    harness.enqueue(vipUrl, { MessageId: 'vip-1', ReceiptHandle: 'rh-1', Body: '{}' });
    harness.enqueue(vipUrl, { MessageId: 'vip-2', ReceiptHandle: 'rh-2', Body: '{}' });
    harness.enqueue(vipUrl, { MessageId: 'vip-3', ReceiptHandle: 'rh-3', Body: '{}' });

    const processed: string[] = [];
    const consumer = createPrioritySqsConsumer({
      transport: harness.transport,
      vipQueueUrl: vipUrl,
      standardQueueUrl: standardUrl,
      maxConsecutiveVipPolls: 2,
      maxNumberOfMessages: 1,
      standardWaitTimeSeconds: 0,
      autoExtendVisibility: false,
      handler: async (msg) => {
        processed.push(msg.id);
      },
    });

    // Cycle 1 -> vip-1, Cycle 2 -> vip-2, Cycle 3 -> standard empty -> falls through immediately to vip-3!
    await consumer.pollOnce();
    await consumer.pollOnce();
    await consumer.pollOnce();

    expect(processed).toEqual(['vip-1', 'vip-2', 'vip-3']);
  });

  it('falls back to standard immediately when VIP queue is empty', async () => {
    const harness = createMockSqsHarness();
    const vipUrl = 'https://sqs.us-east-1.amazonaws.com/123/vip';
    const standardUrl = 'https://sqs.us-east-1.amazonaws.com/123/standard';

    harness.enqueue(standardUrl, {
      MessageId: 'std-only',
      ReceiptHandle: 'rh-std-only',
      Body: '{"tier":"standard"}',
    });

    const processed: Array<{ id: string; tier: unknown }> = [];
    const consumer = createPrioritySqsConsumer({
      transport: harness.transport,
      vipQueueUrl: vipUrl,
      standardQueueUrl: standardUrl,
      standardWaitTimeSeconds: 0,
      autoExtendVisibility: false,
      emptyPollDelayMs: 5,
      handler: async (msg) => {
        processed.push({ id: msg.id, tier: msg.metadata?.['queueTier'] });
      },
    });

    await consumer.start();
    expect(consumer.isRunning()).toBe(true);
    await waitUntil(() => processed.length === 1);
    await Promise.all([consumer.stop(), consumer.stop()]);
    expect(consumer.isRunning()).toBe(false);

    expect(processed).toEqual([{ id: 'std-only', tier: 'standard' }]);
  });
});

describe('SnsFanoutPublisher', () => {
  it('publishes events with MessageAttributes (capped <= 10) and FIFO dedup fallback', async () => {
    const published: SnsPublishRequest[] = [];
    const transport: SnsTransport = {
      publish: vi.fn(async (req: SnsPublishRequest) => {
        published.push(req);
        return { MessageId: `sns-${published.length}` };
      }),
    };

    const sns = new SnsFanoutPublisher({
      transport,
      topicArns: {
        'payment.ok': 'arn:aws:sns:us-east-1:123456789012:payment-events',
        'ledger.fifo': 'arn:aws:sns:us-east-1:123456789012:ledger-events.fifo',
      },
      defaultFilterAttributes: { env: 'prod' },
    });

    await sns.publish(
      makeOutboxMsg({
        id: 'pay-1',
        destination: 'payment.ok',
        payload: { paymentId: 'p-1', amountCents: 9900 },
        correlationId: 'corr-pay-1',
        headers: { currency: 'USD', amountCents: 9900, emptyVal: '' },
      }),
    );

    const fifoRes = await sns.publishWithResult(
      makeOutboxMsg({
        id: 'led-1',
        destination: 'ledger.fifo',
        partitionKey: 'acct-1',
        idempotencyKey: 'idem-led-1',
        payload: { entry: 1 },
      }),
    );

    // publishEvent on .fifo without idempotencyKey generates fallback MessageDeduplicationId
    await sns.publishEvent({
      destination: 'ledger.fifo',
      payload: { entry: 2 },
    });

    expect(fifoRes.MessageId).toBe('sns-2');
    expect(published).toHaveLength(3);

    expect(published[0]).toEqual({
      TopicArn: 'arn:aws:sns:us-east-1:123456789012:payment-events',
      Message: '{"paymentId":"p-1","amountCents":9900}',
      MessageAttributes: {
        env: { DataType: 'String', StringValue: 'prod' },
        currency: { DataType: 'String', StringValue: 'USD' },
        amountCents: { DataType: 'Number', StringValue: '9900' },
        event_type: { DataType: 'String', StringValue: 'payment.ok' },
        txbus_id: { DataType: 'String', StringValue: 'pay-1' },
        txbus_idempotency_key: { DataType: 'String', StringValue: 'idem-1' },
        txbus_correlation_id: { DataType: 'String', StringValue: 'corr-pay-1' },
      },
    });

    expect(published[1]?.MessageGroupId).toBe('acct-1');
    expect(published[1]?.MessageDeduplicationId).toBe('idem-led-1');
    expect(published[2]?.MessageGroupId).toBe('default');
    expect(typeof published[2]?.MessageDeduplicationId).toBe('string');
    expect((published[2]?.MessageDeduplicationId ?? '').length).toBeGreaterThan(0);

    await expect(
      sns.subscribe('payment.ok', async () => {}),
    ).rejects.toThrow(BrokerCapabilityError);
  });

  it('P1-2: SnsFanoutPublisher.publishBatch preserves per-group FIFO order and bounds concurrency', async () => {
    const finishOrder: string[] = [];
    let active = 0;
    let maxActive = 0;

    const transport: SnsTransport = {
      async publish(req) {
        active += 1;
        maxActive = Math.max(maxActive, active);
        const body = JSON.parse(req.Message) as { seq: string };
        await new Promise((r) => setTimeout(r, body.seq === 'a-1' ? 25 : 5));
        finishOrder.push(body.seq);
        active -= 1;
        return { MessageId: body.seq };
      },
    };

    expect(() =>
      new SnsFanoutPublisher({
        transport,
        publishBatchConcurrency: Number.NaN,
      }),
    ).toThrow(RangeError);

    const sns = new SnsFanoutPublisher({
      transport,
      topicArns: {
        'events.fifo': 'arn:aws:sns:us-east-1:123456789012:events.fifo',
      },
      publishBatchConcurrency: 2,
    });

    await sns.publishBatch([
      makeOutboxMsg({
        id: '1',
        destination: 'events.fifo',
        partitionKey: 'group-a',
        payload: { seq: 'a-1' },
      }),
      makeOutboxMsg({
        id: '2',
        destination: 'events.fifo',
        partitionKey: 'group-a',
        payload: { seq: 'a-2' },
      }),
      makeOutboxMsg({
        id: '3',
        destination: 'events.fifo',
        partitionKey: 'group-b',
        payload: { seq: 'b-1' },
      }),
    ]);

    expect(finishOrder.indexOf('a-1')).toBeLessThan(finishOrder.indexOf('a-2'));
    expect(finishOrder).toContain('b-1');
    expect(maxActive).toBeLessThanOrEqual(2);
    expect(active).toBe(0);
  });
});
