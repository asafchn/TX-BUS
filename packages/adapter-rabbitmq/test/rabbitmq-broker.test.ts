import { EventEmitter } from 'node:events';
import {
  NonRetryableError,
  PoisonMessageError,
  RetryableError,
  type IncomingMessage,
  type Logger,
  type OutboxMessage,
} from '@txbus/core';
import { describe, expect, it, vi } from 'vitest';
import {
  assertDelayedRetryQueue,
  assertPriorityQueueTopology,
  assertQuorumQueueTopology,
  assertTopicOrHeadersBindings,
  createPriorityResolver,
  extractRabbitMqDeathInfo,
  rabbitmqBroker,
  RabbitMqBrokerAdapter,
  type AmqpAssertExchangeOptions,
  type AmqpAssertQueueOptions,
  type AmqpConfirmChannelLike,
  type AmqpConsumeMessageLike,
  type AmqpConsumeOptions,
  type AmqpPublishOptions,
} from '../src/index.js';

interface RecordedCall {
  op: string;
  args: unknown[];
}

interface PublishedRecord {
  kind: 'publish' | 'sendToQueue';
  exchange?: string;
  routingKey?: string;
  queue?: string;
  content: Buffer;
  options?: AmqpPublishOptions;
}

function stableStringify(value: unknown): string {
  if (value === null || typeof value !== 'object') {
    return JSON.stringify(value);
  }
  if (Array.isArray(value)) {
    return `[${value.map((item) => stableStringify(item)).join(',')}]`;
  }
  const entries = Object.entries(value as Record<string, unknown>)
    .filter(([, v]) => v !== undefined)
    .sort(([a], [b]) => a.localeCompare(b));
  return `{${entries.map(([k, v]) => `${JSON.stringify(k)}:${stableStringify(v)}`).join(',')}}`;
}

class MockConfirmChannel extends EventEmitter implements AmqpConfirmChannelLike {
  readonly calls: RecordedCall[] = [];
  readonly assertedExchanges: Array<{
    exchange: string;
    type: string;
    options?: AmqpAssertExchangeOptions;
  }> = [];
  readonly assertedQueues: Array<{
    queue: string;
    options?: AmqpAssertQueueOptions;
  }> = [];
  readonly boundQueues: Array<{
    queue: string;
    source: string;
    pattern: string;
    args?: Record<string, unknown>;
  }> = [];
  readonly published: PublishedRecord[] = [];
  readonly prefetches: Array<{ count: number; global?: boolean }> = [];
  readonly acks: Array<{ msg: AmqpConsumeMessageLike; allUpTo?: boolean }> = [];
  readonly nacks: Array<{
    msg: AmqpConsumeMessageLike;
    allUpTo?: boolean;
    requeue?: boolean;
  }> = [];
  readonly cancelledTags: string[] = [];
  closed = false;

  private readonly declaredExchanges = new Map<string, string>();
  private readonly declaredQueues = new Map<string, string>();
  private readonly consumers = new Map<
    string,
    { queue: string; onMessage: (msg: AmqpConsumeMessageLike | null) => void }
  >();
  private consumerSeq = 0;

  waitForConfirmsImpl: () => Promise<void> = async () => {};
  prefetchImpl?: (count: number, global?: boolean) => Promise<void>;
  cancelImpl?: (consumerTag: string) => Promise<void>;
  ackImpl?: (message: AmqpConsumeMessageLike, allUpTo?: boolean) => void;
  nextWriteReturnsFalse = false;

  async assertExchange(
    exchange: string,
    type: string,
    options?: AmqpAssertExchangeOptions,
  ): Promise<unknown> {
    const signature = stableStringify({
      type,
      durable: options?.durable ?? true,
      autoDelete: options?.autoDelete ?? false,
      internal: options?.internal ?? false,
      alternateExchange: options?.alternateExchange,
      arguments: options?.arguments ?? {},
    });
    const existing = this.declaredExchanges.get(exchange);
    if (existing !== undefined && existing !== signature) {
      throw new Error(
        `406 PRECONDITION_FAILED - inequivalent arg for exchange '${exchange}': expected ${existing}, got ${signature}`,
      );
    }
    this.declaredExchanges.set(exchange, signature);
    this.calls.push({ op: 'assertExchange', args: [exchange, type, options] });
    this.assertedExchanges.push({ exchange, type, options });
    return { exchange };
  }

  async assertQueue(queue: string, options?: AmqpAssertQueueOptions): Promise<unknown> {
    const signature = stableStringify({
      durable: options?.durable ?? false,
      exclusive: options?.exclusive ?? false,
      autoDelete: options?.autoDelete ?? false,
      arguments: options?.arguments ?? {},
    });
    const existing = this.declaredQueues.get(queue);
    if (existing !== undefined && existing !== signature) {
      throw new Error(
        `406 PRECONDITION_FAILED - inequivalent arg for queue '${queue}': expected ${existing}, got ${signature}`,
      );
    }
    this.declaredQueues.set(queue, signature);
    this.calls.push({ op: 'assertQueue', args: [queue, options] });
    this.assertedQueues.push({ queue, options });
    return { queue };
  }

  async bindQueue(
    queue: string,
    source: string,
    pattern: string,
    args?: Record<string, unknown>,
  ): Promise<unknown> {
    this.calls.push({ op: 'bindQueue', args: [queue, source, pattern, args] });
    this.boundQueues.push({ queue, source, pattern, args });
    return {};
  }

  async prefetch(count: number, global?: boolean): Promise<unknown> {
    this.calls.push({ op: 'prefetch', args: [count, global] });
    this.prefetches.push({ count, global });
    if (this.prefetchImpl) {
      await this.prefetchImpl(count, global);
    }
    return {};
  }

  publish(
    exchange: string,
    routingKey: string,
    content: Buffer,
    options?: AmqpPublishOptions,
  ): boolean {
    this.calls.push({ op: 'publish', args: [exchange, routingKey, content, options] });
    this.published.push({ kind: 'publish', exchange, routingKey, content, options });
    if (this.nextWriteReturnsFalse) {
      this.nextWriteReturnsFalse = false;
      return false;
    }
    return true;
  }

  sendToQueue(queue: string, content: Buffer, options?: AmqpPublishOptions): boolean {
    this.calls.push({ op: 'sendToQueue', args: [queue, content, options] });
    this.published.push({ kind: 'sendToQueue', queue, content, options });
    if (this.nextWriteReturnsFalse) {
      this.nextWriteReturnsFalse = false;
      return false;
    }
    return true;
  }

  async waitForConfirms(): Promise<void> {
    this.calls.push({ op: 'waitForConfirms', args: [] });
    await this.waitForConfirmsImpl();
  }

  async consume(
    queue: string,
    onMessage: (msg: AmqpConsumeMessageLike | null) => void,
    options?: AmqpConsumeOptions,
  ): Promise<{ consumerTag: string }> {
    this.consumerSeq += 1;
    const consumerTag = options?.consumerTag ?? `ctag-${this.consumerSeq}`;
    this.calls.push({ op: 'consume', args: [queue, consumerTag, options] });
    this.consumers.set(consumerTag, { queue, onMessage });
    return { consumerTag };
  }

  async cancel(consumerTag: string): Promise<unknown> {
    this.calls.push({ op: 'cancel', args: [consumerTag] });
    this.cancelledTags.push(consumerTag);
    if (this.cancelImpl) {
      try {
        await this.cancelImpl(consumerTag);
      } finally {
        this.consumers.delete(consumerTag);
      }
      return {};
    }
    this.consumers.delete(consumerTag);
    return {};
  }

  ack(message: AmqpConsumeMessageLike, allUpTo?: boolean): void {
    this.calls.push({ op: 'ack', args: [message.fields.deliveryTag, allUpTo] });
    if (this.ackImpl) {
      this.ackImpl(message, allUpTo);
    }
    this.acks.push({ msg: message, allUpTo });
  }

  nack(message: AmqpConsumeMessageLike, allUpTo?: boolean, requeue?: boolean): void {
    this.calls.push({ op: 'nack', args: [message.fields.deliveryTag, allUpTo, requeue] });
    this.nacks.push({ msg: message, allUpTo, requeue });
  }

  async close(): Promise<void> {
    this.calls.push({ op: 'close', args: [] });
    this.closed = true;
    this.emit('close');
  }

  deliver(queue: string, msg: AmqpConsumeMessageLike | null): void {
    for (const entry of this.consumers.values()) {
      if (entry.queue === queue) {
        entry.onMessage(msg);
      }
    }
  }
}

function makeOutboxMessage(overrides: Partial<OutboxMessage> = {}): OutboxMessage {
  return {
    id: 'msg-1',
    destination: 'orders.created',
    payload: { orderId: 'ord-123', amountCents: 5000 },
    headers: { 'x-tenant': 'il' },
    idempotencyKey: 'idem-1',
    correlationId: 'corr-1',
    attempts: 0,
    createdAt: new Date('2026-01-01T00:00:00.000Z'),
    ...overrides,
  };
}

function makeConsumeMessage(
  payload: unknown,
  overrides: {
    deliveryTag?: number;
    redelivered?: boolean;
    exchange?: string;
    routingKey?: string;
    messageId?: string;
    correlationId?: string;
    priority?: number;
    contentType?: string;
    timestamp?: number;
    headers?: Record<string, unknown>;
    rawContent?: Buffer;
  } = {},
): AmqpConsumeMessageLike {
  return {
    content: overrides.rawContent ?? Buffer.from(JSON.stringify(payload), 'utf8'),
    fields: {
      deliveryTag: overrides.deliveryTag ?? 1,
      redelivered: overrides.redelivered ?? false,
      exchange: overrides.exchange ?? 'txbus.events',
      routingKey: overrides.routingKey ?? 'orders.created',
    },
    properties: {
      messageId: overrides.messageId ?? 'msg-1',
      correlationId: overrides.correlationId ?? 'corr-1',
      priority: overrides.priority,
      contentType: overrides.contentType ?? 'application/json',
      timestamp: overrides.timestamp ?? 1767225600,
      headers: overrides.headers ?? { 'x-txbus-idempotency-key': 'idem-1' },
    },
  };
}

async function flushMicrotasks(rounds = 8): Promise<void> {
  for (let i = 0; i < rounds; i += 1) {
    await Promise.resolve();
  }
}

describe('RabbitMqBrokerAdapter & topology', () => {
  it('publish() sends persistent: true, full AMQP properties/headers, and awaits waitForConfirms()', async () => {
    const channel = new MockConfirmChannel();
    const executionOrder: string[] = [];
    let resolveConfirm!: () => void;
    channel.waitForConfirmsImpl = () => {
      executionOrder.push('waitForConfirms:start');
      return new Promise<void>((resolve) => {
        resolveConfirm = () => {
          executionOrder.push('waitForConfirms:done');
          resolve();
        };
      });
    };

    const broker = rabbitmqBroker({ channel });
    expect(broker.name).toBe('rabbitmq');
    expect(broker.capabilities).toEqual({
      nativeRetries: true,
      nativeDlq: true,
      priorityQueues: true,
      orderedPartitions: false,
      visibilityExtension: false,
      delayedDelivery: true,
      replayable: false,
    });

    let publishResolved = false;
    const publishPromise = broker
      .publish(
        makeOutboxMessage({
          priority: 8,
          partitionKey: 'acct-9',
          causationId: 'cause-1',
        }),
      )
      .then(() => {
        publishResolved = true;
        executionOrder.push('publish:resolved');
      });

    await flushMicrotasks();
    expect(publishResolved).toBe(false);
    expect(channel.published).toHaveLength(1);

    const record = channel.published[0]!;
    expect(record.kind).toBe('publish');
    expect(record.exchange).toBe('txbus.events');
    expect(record.routingKey).toBe('orders.created');
    expect(JSON.parse(record.content.toString('utf8'))).toEqual({
      orderId: 'ord-123',
      amountCents: 5000,
    });
    expect(record.options).toMatchObject({
      persistent: true,
      contentType: 'application/json',
      messageId: 'msg-1',
      correlationId: 'corr-1',
      priority: 8,
      headers: {
        'x-tenant': 'il',
        'x-txbus-idempotency-key': 'idem-1',
        'x-txbus-message-id': 'msg-1',
        'x-txbus-original-destination': 'orders.created',
        'x-txbus-original-occurred-at': '2026-01-01T00:00:00.000Z',
        'x-correlation-id': 'corr-1',
        'x-causation-id': 'cause-1',
        'x-txbus-partition-key': 'acct-9',
      },
    });

    resolveConfirm();
    await publishPromise;
    expect(publishResolved).toBe(true);
    expect(executionOrder).toEqual([
      'waitForConfirms:start',
      'waitForConfirms:done',
      'publish:resolved',
    ]);
  });

  it('publish() propagates broker confirm failures and supports queue mode & publishBatch()', async () => {
    const channel = new MockConfirmChannel();
    channel.waitForConfirmsImpl = async () => {
      throw new Error('nack from broker');
    };

    const broker = new RabbitMqBrokerAdapter({ channel, publishMode: 'queue' });
    await expect(broker.publish(makeOutboxMessage())).rejects.toThrow('nack from broker');
    expect(channel.published[0]?.kind).toBe('sendToQueue');
    expect(channel.published[0]?.queue).toBe('orders.created');

    channel.waitForConfirmsImpl = async () => {};
    await broker.publishBatch([
      makeOutboxMessage({ id: 'b-1', idempotencyKey: 'k-1' }),
      makeOutboxMessage({ id: 'b-2', idempotencyKey: 'k-2' }),
    ]);
    expect(channel.published).toHaveLength(3);
  });

  it('subscribe() asserts Quorum Queue defaults (x-queue-type: quorum, x-delivery-limit: 3, DLX/DLQ) and low prefetch (5 standard, 1 priority)', async () => {
    const channel = new MockConfirmChannel();
    const broker = rabbitmqBroker({ channel });

    const standardSub = await broker.subscribe('orders.process', async () => {});
    expect(channel.prefetches[0]).toEqual({ count: 5, global: undefined });

    const dlx = channel.assertedExchanges.find((e) => e.exchange === 'orders.process.dlx');
    expect(dlx).toEqual({
      exchange: 'orders.process.dlx',
      type: 'direct',
      options: { durable: true },
    });

    const dlq = channel.assertedQueues.find((q) => q.queue === 'orders.process.dlq');
    expect(dlq).toEqual({
      queue: 'orders.process.dlq',
      options: { durable: true },
    });

    const mainQueue = channel.assertedQueues.find((q) => q.queue === 'orders.process');
    expect(mainQueue).toEqual({
      queue: 'orders.process',
      options: {
        durable: true,
        arguments: {
          'x-queue-type': 'quorum',
          'x-delivery-limit': 3,
          'x-dead-letter-exchange': 'orders.process.dlx',
          'x-dead-letter-routing-key': 'orders.process',
        },
      },
    });

    const prioritySub = await broker.subscribe('auth.otp', async () => {}, {
      priority: { maxPriority: 10 },
    });
    expect(channel.prefetches[1]).toEqual({ count: 1, global: undefined });

    const priorityQueue = channel.assertedQueues.find((q) => q.queue === 'auth.otp');
    expect(priorityQueue).toEqual({
      queue: 'auth.otp',
      options: {
        durable: true,
        arguments: {
          'x-max-priority': 10,
          'x-dead-letter-exchange': 'auth.otp.dlx',
          'x-dead-letter-routing-key': 'auth.otp',
        },
      },
    });

    await standardSub.stop();
    await prioritySub.stop();
  });

  it('P0-1: classic priority queues auto-enable bounded TTL bounce-back retries and terminate into DLX instead of infinite requeue loop', async () => {
    const channel = new MockConfirmChannel();
    const broker = rabbitmqBroker({ channel });

    const sub = await broker.subscribe('auth.otp.retry', async () => {
      throw new RetryableError('sms provider unavailable');
    }, {
      priority: { maxPriority: 10 },
      maxRetries: 2,
    });

    // Should auto-assert bounded retry queues [1000, 5000]
    expect(channel.assertedQueues.some((q) => q.queue === 'auth.otp.retry.retry.1000')).toBe(true);
    expect(channel.assertedQueues.some((q) => q.queue === 'auth.otp.retry.retry.5000')).toBe(true);
    expect(channel.assertedQueues.some((q) => q.queue === 'auth.otp.retry.retry.30000')).toBe(false);

    // Retry 0 -> bounce to .retry.1000 and ack original
    channel.deliver('auth.otp.retry', makeConsumeMessage({ code: '1234' }, { deliveryTag: 1 }));
    await flushMicrotasks();
    expect(channel.published[0]?.queue).toBe('auth.otp.retry.retry.1000');
    expect(channel.acks).toHaveLength(1);
    expect(channel.nacks).toHaveLength(0);

    // Retry 1 -> bounce to .retry.5000 and ack original
    channel.deliver(
      'auth.otp.retry',
      makeConsumeMessage(
        { code: '1234' },
        { deliveryTag: 2, headers: { 'x-txbus-retry-count': 1 } },
      ),
    );
    await flushMicrotasks();
    expect(channel.published[1]?.queue).toBe('auth.otp.retry.retry.5000');
    expect(channel.acks).toHaveLength(2);

    // Retry 2 (exhausted) -> nack(false, false) straight to DLX, never nack(false, true)
    channel.deliver(
      'auth.otp.retry',
      makeConsumeMessage(
        { code: '1234' },
        { deliveryTag: 3, headers: { 'x-txbus-retry-count': 2 } },
      ),
    );
    await flushMicrotasks();
    expect(channel.nacks).toHaveLength(1);
    expect(channel.nacks[0]?.requeue).toBe(false);

    await sub.stop();

    // maxRetries: 0 on priority queue -> immediate DLX on first failure
    const channelZero = new MockConfirmChannel();
    const brokerZero = rabbitmqBroker({ channel: channelZero });
    const subZero = await brokerZero.subscribe('auth.otp.noretry', async () => {
      throw new RetryableError('fail');
    }, {
      priority: { maxPriority: 5 },
      maxRetries: 0,
    });
    channelZero.deliver('auth.otp.noretry', makeConsumeMessage({ code: '9999' }, { deliveryTag: 1 }));
    await flushMicrotasks();
    expect(channelZero.nacks).toHaveLength(1);
    expect(channelZero.nacks[0]?.requeue).toBe(false);
    await subZero.stop();
  });

  it('assertPriorityQueueTopology validates x-max-priority (1-10) and createPriorityResolver resolves enterprise/OTP/standard/marketing priorities', async () => {
    const channel = new MockConfirmChannel();

    await expect(
      assertPriorityQueueTopology(channel, { queue: 'bad.low', maxPriority: 0 }),
    ).rejects.toThrow(RangeError);
    await expect(
      assertPriorityQueueTopology(channel, { queue: 'bad.high', maxPriority: 11 }),
    ).rejects.toThrow(RangeError);
    await expect(
      assertPriorityQueueTopology(channel, { queue: 'bad.huge', maxPriority: 255 }),
    ).rejects.toThrow(RangeError);
    await expect(
      assertPriorityQueueTopology(channel, { queue: 'bad.float', maxPriority: 4.5 }),
    ).rejects.toThrow(RangeError);

    const topo = await assertPriorityQueueTopology(channel, {
      queue: 'notifications.priority',
      maxPriority: 10,
    });
    expect(topo.maxPriority).toBe(10);

    const mapResolver = createPriorityResolver({
      'auth.otp': 10,
      enterprise: 9,
      'order.standard': 5,
      'marketing.digest': 1,
    });

    expect(mapResolver({ destination: 'auth.otp' })).toBe(10);
    expect(
      mapResolver({
        destination: 'order.standard',
        payload: { tier: 'enterprise' },
      }),
    ).toBe(9);
    expect(
      mapResolver({
        destination: 'order.standard',
        headers: { 'x-account-tier': 'free' },
      }),
    ).toBe(5);
    expect(mapResolver({ destination: 'marketing.digest' })).toBe(1);
    expect(mapResolver({ destination: 'unmatched.topic' })).toBeUndefined();

    const orderedResolver = createPriorityResolver(
      [
        { headers: { vip: true }, priority: 9 },
        { destination: 'auth.*', priority: 10 },
        { destination: 'marketing.#', priority: 1 },
      ],
      { defaultPriority: 5 },
    );

    expect(orderedResolver({ destination: 'orders.vip', headers: { vip: true } })).toBe(9);
    expect(orderedResolver({ destination: 'auth.login' })).toBe(10);
    expect(orderedResolver({ destination: 'marketing.weekly.digest' })).toBe(1);
    expect(orderedResolver({ destination: 'other.event' })).toBe(5);

    const broker = rabbitmqBroker({ channel, priorityResolver: mapResolver });
    await broker.publish(
      makeOutboxMessage({
        destination: 'order.standard',
        payload: { tier: 'enterprise', orderId: 'e-1' },
      }),
    );
    expect(channel.published[0]?.options?.priority).toBe(9);
  });

  it('P0-4: Topic & Headers bindings never trigger 406 PRECONDITION_FAILED when sharing broker', async () => {
    const channel = new MockConfirmChannel();

    await expect(
      assertTopicOrHeadersBindings(channel, {
        queue: 'bad-headers',
        exchange: 'txbus.events',
        exchangeType: 'topic',
        headersMatch: { match: 'all', headers: { tier: 'vip' } },
      }),
    ).rejects.toThrow(RangeError);

    await assertTopicOrHeadersBindings(channel, {
      queue: 'sms-vip-worker',
      exchange: 'txbus.events',
      routingKeys: ['notify.*.sms', 'notify.vip.#', 'payment.il.bit', 'order.eu.#', '#.deleted'],
    });

    expect(channel.boundQueues.map((b) => b.pattern)).toEqual([
      'notify.*.sms',
      'notify.vip.#',
      'payment.il.bit',
      'order.eu.#',
      '#.deleted',
    ]);

    const broker = rabbitmqBroker({ channel });
    // Publish on topic exchange 'txbus.events', then subscribe with headersMatch on the SAME broker!
    await broker.publish(makeOutboxMessage());
    const sub = await broker.subscribe('audit.vip', async () => {}, {
      headersMatch: {
        match: 'all',
        headers: { region: 'il', tier: 'enterprise' },
      },
    });

    const headersBinding = channel.boundQueues.find((b) => b.queue === 'audit.vip');
    expect(headersBinding).toEqual({
      queue: 'audit.vip',
      source: 'txbus.events.headers',
      pattern: '',
      args: {
        'x-match': 'all',
        region: 'il',
        tier: 'enterprise',
      },
    });
    const headersExchange = channel.assertedExchanges.find(
      (e) => e.exchange === 'txbus.events.headers' && e.type === 'headers',
    );
    expect(headersExchange).toBeDefined();

    await sub.stop();
  });

  it('P0-2 & P0-3: publishToDlq asserts DLQ & sets x-txbus-death-count; existing/classic topologyMode avoids 406 on DLQ subscription', async () => {
    const channel = new MockConfirmChannel();
    const broker = rabbitmqBroker({ channel });

    // 1) Main quorum queue creates durable classic DLQ `orders.process.dlq`
    const mainSub = await broker.subscribe('orders.process', async () => {});

    // 2) Subscribing to `orders.process.dlq` with default quorum would throw 406 PRECONDITION_FAILED,
    //    whereas topologyMode: 'existing' or 'classic' succeeds cleanly with zero 406 and zero .dlq.dlq!
    const dlqRecords: IncomingMessage[] = [];
    const dlqSubExisting = await broker.subscribe(
      'orders.process.dlq',
      async (msg) => {
        dlqRecords.push(msg);
      },
      { topologyMode: 'existing' },
    );
    expect(
      channel.assertedQueues.some((q) => q.queue === 'orders.process.dlq.dlq'),
    ).toBe(false);

    const dlqSubClassic = await broker.subscribe(
      'orders.process.dlq',
      async () => {},
      { topologyMode: 'classic' },
    );

    // 3) publishToDlq asserts queue (once, cached) and populates x-txbus-death-count
    const incoming: IncomingMessage = {
      id: 'm-99',
      destination: 'ledger.post',
      payload: { debit: 100 },
      rawPayload: '{"debit":100}',
      headers: { 'x-trace': 'abc' },
      idempotencyKey: 'idem-99',
      correlationId: 'corr-99',
      priority: 7,
      attempt: 2,
      timestamp: new Date(),
      brokerName: 'rabbitmq',
    };

    const poison = new PoisonMessageError('max retries exceeded', 5);
    await broker.publishToDlq('ledger.post.dlq', incoming, 'poison', poison);
    await broker.publishToDlq('ledger.post.dlq', incoming, 'poison', poison);

    const dlqAsserts = channel.assertedQueues.filter((q) => q.queue === 'ledger.post.dlq');
    expect(dlqAsserts).toHaveLength(1);
    expect(dlqAsserts[0]?.options).toEqual({ durable: true });
    expect(channel.published[0]?.options?.headers).toMatchObject({
      'x-trace': 'abc',
      'x-txbus-dlq-reason': 'poison',
      'x-txbus-dlq-error': 'max retries exceeded',
      'x-txbus-original-destination': 'ledger.post',
      'x-txbus-idempotency-key': 'idem-99',
      'x-txbus-attempts': 2,
      'x-txbus-death-count': 5,
    });

    await mainSub.stop();
    await dlqSubExisting.stop();
    await dlqSubClassic.stop();
  });

  it('P0-5: writeWithBackpressure pauses on false return until drain and rejects if channel closes/errors', async () => {
    const channel = new MockConfirmChannel();
    const broker = rabbitmqBroker({ channel });

    const initialCloseListeners = channel.listenerCount('close');
    const initialErrorListeners = channel.listenerCount('error');
    channel.nextWriteReturnsFalse = true;
    let resolved = false;
    const publishPromise = broker.publish(makeOutboxMessage()).then(() => {
      resolved = true;
    });

    await flushMicrotasks();
    expect(resolved).toBe(false);
    expect(channel.listenerCount('drain')).toBe(1);

    channel.emit('drain');
    await publishPromise;
    expect(resolved).toBe(true);
    expect(channel.listenerCount('drain')).toBe(0);
    expect(channel.listenerCount('close')).toBe(initialCloseListeners);
    expect(channel.listenerCount('error')).toBe(initialErrorListeners);

    // Channel close while waiting for drain rejects cleanly and removes listeners
    channel.nextWriteReturnsFalse = true;
    const failPromise = broker.publish(makeOutboxMessage({ id: 'msg-bp-fail' }));
    await flushMicrotasks();
    channel.emit('close');
    await expect(failPromise).rejects.toThrow('backpressure drain');
    expect(channel.listenerCount('drain')).toBe(0);
  });

  it('P1-6: concurrent subscribe() calls serialize prefetch() -> consume() critical section', async () => {
    const channel = new MockConfirmChannel();
    let releaseFirstPrefetch!: () => void;
    let first = true;
    channel.prefetchImpl = async () => {
      if (first) {
        first = false;
        await new Promise<void>((resolve) => {
          releaseFirstPrefetch = resolve;
        });
      }
    };

    const broker = rabbitmqBroker({ channel });
    const p1 = broker.subscribe('q.standard', async () => {});
    const p2 = broker.subscribe('q.priority', async () => {}, {
      priority: { maxPriority: 10 },
    });

    await flushMicrotasks();
    // Second subscribe must wait on mutex until first completes consume()
    expect(channel.prefetches).toHaveLength(1);

    releaseFirstPrefetch();
    const [s1, s2] = await Promise.all([p1, p2]);

    const ops = channel.calls
      .filter((c) => c.op === 'prefetch' || c.op === 'consume')
      .map((c) => `${c.op}:${String(c.args[0])}`);
    expect(ops).toEqual([
      'prefetch:5',
      'consume:q.standard',
      'prefetch:1',
      'consume:q.priority',
    ]);

    await s1.stop();
    await s2.stop();
  });

  it('P1-7: strict JSON parse mode immediately nacks malformed JSON to DLX; lenient mode passes rawPayload', async () => {
    const channel = new MockConfirmChannel();
    const broker = rabbitmqBroker({ channel });

    let strictCalls = 0;
    const strictSub = await broker.subscribe('json.strict', async () => {
      strictCalls += 1;
    });

    channel.deliver(
      'json.strict',
      makeConsumeMessage(null, {
        deliveryTag: 1,
        rawContent: Buffer.from('{bad-json', 'utf8'),
      }),
    );
    await flushMicrotasks();
    expect(strictCalls).toBe(0);
    expect(channel.nacks).toHaveLength(1);
    expect(channel.nacks[0]?.requeue).toBe(false);

    const lenientMessages: IncomingMessage[] = [];
    const lenientSub = await broker.subscribe(
      'json.lenient',
      async (msg) => {
        lenientMessages.push(msg);
      },
      { topologyMode: 'classic' },
    );

    channel.deliver(
      'json.lenient',
      makeConsumeMessage(null, {
        deliveryTag: 2,
        rawContent: Buffer.from('raw-text-dlq-body', 'utf8'),
      }),
    );
    await flushMicrotasks();
    expect(lenientMessages).toHaveLength(1);
    expect(lenientMessages[0]?.payload).toBe('raw-text-dlq-body');
    expect(channel.acks).toHaveLength(1);

    await strictSub.stop();
    await lenientSub.stop();
  });

  it('enforces strict ack-last ordering and acks outside handler try/catch (P1-10)', async () => {
    const channel = new MockConfirmChannel();
    const errors: string[] = [];
    const logger: Logger = {
      debug() {},
      info() {},
      warn() {},
      error(message) {
        errors.push(message);
      },
    };
    const broker = rabbitmqBroker({ channel, logger });
    const timeline: string[] = [];

    let releaseHandler!: () => void;
    const sub = await broker.subscribe('payments.capture', async (msg) => {
      timeline.push(`handler:start:${msg.id}`);
      await new Promise<void>((resolve) => {
        releaseHandler = resolve;
      });
      timeline.push(`handler:end:${msg.id}`);
    });

    const originalAck = channel.ack.bind(channel);
    channel.ack = (msg, allUpTo) => {
      timeline.push(`ack:${msg.properties.messageId}`);
      originalAck(msg, allUpTo);
    };

    channel.deliver('payments.capture', makeConsumeMessage({ amount: 100 }, { deliveryTag: 10 }));
    await flushMicrotasks();

    expect(timeline).toEqual(['handler:start:msg-1']);
    expect(channel.acks).toHaveLength(0);

    releaseHandler();
    await flushMicrotasks();

    expect(timeline).toEqual(['handler:start:msg-1', 'handler:end:msg-1', 'ack:msg-1']);
    expect(channel.acks).toHaveLength(1);

    // If ack() throws AFTER handler succeeds, do NOT nack or retry succeeded work
    channel.ackImpl = () => {
      throw new Error('channel closed during ack');
    };
    channel.deliver('payments.capture', makeConsumeMessage({ amount: 200 }, { deliveryTag: 11 }));
    await flushMicrotasks();
    releaseHandler();
    await flushMicrotasks();
    expect(channel.nacks).toHaveLength(0);
    expect(errors).toHaveLength(1);
    await sub.stop();

    // Handler throws -> ack is never called
    const channel2 = new MockConfirmChannel();
    const broker2 = rabbitmqBroker({ channel: channel2 });
    const sub2 = await broker2.subscribe('payments.capture', async () => {
      throw new RetryableError('gateway timeout');
    });

    channel2.deliver('payments.capture', makeConsumeMessage({ amount: 100 }, { deliveryTag: 12 }));
    await flushMicrotasks();

    expect(channel2.acks).toHaveLength(0);
    expect(channel2.nacks).toHaveLength(1);
    expect(channel2.nacks[0]?.requeue).toBe(true);
    await sub2.stop();
  });

  it('NonRetryableError calls nack(msg, false, false) immediately without requeue or retry queue', async () => {
    const channel = new MockConfirmChannel();
    const broker = rabbitmqBroker({
      channel,
      retryDelaysMs: [1000, 5000],
    });

    const sub = await broker.subscribe('invoices.issue', async () => {
      throw new NonRetryableError('invalid tax id');
    });

    channel.deliver('invoices.issue', makeConsumeMessage({ id: 'inv-1' }, { deliveryTag: 21 }));
    await flushMicrotasks();

    expect(channel.acks).toHaveLength(0);
    expect(channel.published).toHaveLength(0);
    expect(channel.nacks).toHaveLength(1);
    expect(channel.nacks[0]?.allUpTo).toBe(false);
    expect(channel.nacks[0]?.requeue).toBe(false);
    await sub.stop();
  });

  it('P1-8: TTL bounce-back preserves metadata, strips x-delivery-count, truncates errors, clamps priority, and avoids double-delay', async () => {
    const channel = new MockConfirmChannel();
    const broker = rabbitmqBroker({
      channel,
      retryDelaysMs: [1000, 5000],
    });

    // Priority clamp 0..255 and dynamic delay queue with x-expires
    await broker.publish(
      makeOutboxMessage({
        id: 'delayed-1',
        priority: 999,
        delayMs: 5000,
        createdAt: new Date(),
      }),
    );
    expect(channel.published[0]?.options?.priority).toBe(255);
    const dynamicDelayQueue = channel.assertedQueues.find((q) =>
      q.queue.startsWith('orders.created.delay.'),
    );
    expect(dynamicDelayQueue).toBeDefined();
    expect(dynamicDelayQueue?.options?.arguments?.['x-expires']).toBeGreaterThanOrEqual(60_000);

    // Already-elapsed delay publishes directly without delay queue
    await broker.publish(
      makeOutboxMessage({
        id: 'elapsed-1',
        delayMs: 5000,
        createdAt: new Date(Date.now() - 20_000),
      }),
    );
    expect(channel.published[1]?.kind).toBe('publish');

    const longErr = 'X'.repeat(2000);
    const seenMessages: IncomingMessage[] = [];
    const sub = await broker.subscribe('webhooks.deliver', async (msg) => {
      seenMessages.push(msg);
      throw new Error(longErr);
    });

    channel.calls.length = 0;
    channel.deliver(
      'webhooks.deliver',
      makeConsumeMessage(
        { url: 'https://example.com' },
        {
          deliveryTag: 101,
          routingKey: 'webhooks.deliver',
          timestamp: 1767225600,
          headers: {
            'x-txbus-idempotency-key': 'idem-1',
            'x-txbus-original-destination': 'webhooks.customer.updated',
            'x-delivery-count': 2,
          },
        },
      ),
    );
    await flushMicrotasks();

    expect(seenMessages[0]?.destination).toBe('webhooks.customer.updated');
    const retryPublish = channel.published[2];
    expect(retryPublish?.queue).toBe('webhooks.deliver.retry.1000');
    expect(retryPublish?.options?.timestamp).toBe(1767225600);
    expect(retryPublish?.options?.headers?.['x-delivery-count']).toBeUndefined();
    expect(retryPublish?.options?.headers?.['x-txbus-original-destination']).toBe(
      'webhooks.customer.updated',
    );
    expect(retryPublish?.options?.headers?.['x-txbus-original-occurred-at']).toBe(
      new Date(1767225600 * 1000).toISOString(),
    );
    expect(
      String(retryPublish?.options?.headers?.['x-txbus-last-error']).length,
    ).toBe(1024);
    expect(channel.acks).toHaveLength(1);

    // Exhausted retries -> nack(false, false)
    channel.deliver(
      'webhooks.deliver',
      makeConsumeMessage(
        { url: 'https://example.com' },
        {
          deliveryTag: 103,
          headers: { 'x-txbus-idempotency-key': 'idem-1', 'x-txbus-retry-count': 2 },
        },
      ),
    );
    await flushMicrotasks();
    expect(channel.nacks[0]?.requeue).toBe(false);

    // Crash safety: confirm failure on retry does NOT ack original
    channel.waitForConfirmsImpl = async () => {
      throw new Error('confirm channel lost');
    };
    channel.deliver(
      'webhooks.deliver',
      makeConsumeMessage({ url: 'https://example.com' }, { deliveryTag: 104 }),
    );
    await flushMicrotasks();
    expect(channel.acks).toHaveLength(1);
    expect(channel.nacks).toHaveLength(2);
    expect(channel.nacks[1]?.requeue).toBe(true);

    await sub.stop();
  });

  it('P1-9: extractRabbitMqDeathInfo & normalizeIncomingHeaders decode Buffers/bigints, sum totalCount, and attribute DLQ headers', async () => {
    expect(extractRabbitMqDeathInfo(undefined)).toBeNull();
    expect(extractRabbitMqDeathInfo({})).toBeNull();
    expect(extractRabbitMqDeathInfo({ 'x-death': [] })).toBeNull();
    expect(extractRabbitMqDeathInfo({ 'x-death': 'invalid' })).toBeNull();

    const parsed = extractRabbitMqDeathInfo({
      'x-death': [
        {
          reason: Buffer.from('delivery_limit', 'utf8'),
          queue: Buffer.from('orders.process', 'utf8'),
          exchange: 'txbus.events',
          count: 3n,
          'routing-keys': [Buffer.from('orders.created', 'utf8')],
        },
        {
          reason: 'expired',
          queue: 'orders.process.retry.1000',
          exchange: '',
          count: 2,
        },
      ],
    });

    expect(parsed).toEqual({
      reason: 'delivery_limit',
      queue: 'orders.process',
      exchange: 'txbus.events',
      count: 3,
      totalCount: 5,
      routingKeys: ['orders.created'],
    });

    const channel = new MockConfirmChannel();
    const broker = rabbitmqBroker({ channel });
    let captured: IncomingMessage | undefined;
    const sub = await broker.subscribe(
      'orders.dlq.inspect',
      async (msg) => {
        captured = msg;
      },
      { topologyMode: 'classic' },
    );

    channel.deliver(
      'orders.dlq.inspect',
      makeConsumeMessage(
        { id: 'x' },
        {
          routingKey: 'orders.dlq.inspect',
          headers: {
            'x-txbus-idempotency-key': Buffer.from('idem-buf', 'utf8'),
            'x-custom-bigint': 42n,
            'x-death': [
              {
                reason: 'rejected',
                queue: 'orders.process',
                exchange: 'txbus.events',
                count: 2,
                'routing-keys': ['orders.created'],
              },
              {
                reason: 'expired',
                queue: 'orders.process.retry.1000',
                exchange: '',
                count: 1,
              },
            ],
          },
        },
      ),
    );
    await flushMicrotasks();

    expect(captured?.idempotencyKey).toBe('idem-buf');
    expect(captured?.destination).toBe('orders.created');
    expect(captured?.headers['x-custom-bigint']).toBe(42);
    expect(captured?.headers['x-txbus-death-count']).toBe(3);
    expect(captured?.headers['x-txbus-dlq-reason']).toBe('rejected');
    expect(captured?.headers['x-txbus-original-destination']).toBe('orders.created');
    expect(captured?.metadata?.['deathInfo']).toEqual({
      reason: 'rejected',
      queue: 'orders.process',
      exchange: 'txbus.events',
      count: 2,
      totalCount: 3,
      routingKeys: ['orders.created'],
    });

    await sub.stop();
  });

  it('P1-10: shutdown races, cancel failures, broker-initiated cancel, channel health, and assertDelayedRetryQueue defaults', async () => {
    const channel = new MockConfirmChannel();
    const broker = rabbitmqBroker({ channel });

    await expect(
      assertQuorumQueueTopology(channel, { queue: 'q.bad', deliveryLimit: 0 }),
    ).rejects.toThrow(RangeError);
    await expect(
      assertDelayedRetryQueue(channel, { queue: 'q.bad', delayMs: -1 }),
    ).rejects.toThrow(RangeError);

    const retryDefaultRes = await assertDelayedRetryQueue(channel, {
      queue: 'q.direct',
      delayMs: 2500,
    });
    expect(retryDefaultRes.mainExchange).toBe('');

    // Graceful stop drains in-flight even if channel.cancel() rejects, and nacks late deliveries
    let abortedObserved = false;
    let release!: () => void;
    let handledCount = 0;
    const sub = await broker.subscribe('graceful.q', async (_msg, ctx) => {
      handledCount += 1;
      ctx.signal.addEventListener('abort', () => {
        abortedObserved = true;
      });
      await new Promise<void>((r) => {
        release = r;
      });
    });

    channel.cancelImpl = async () => {
      throw new Error('cancel RPC failed');
    };

    channel.deliver('graceful.q', makeConsumeMessage({ ok: true }, { deliveryTag: 50 }));
    await flushMicrotasks();

    let stopFinished = false;
    const rawStopPromise = sub.stop();
    // Memoized stop returns same promise
    expect(sub.stop()).toBe(rawStopPromise);
    const stopPromise = rawStopPromise.then(() => {
      stopFinished = true;
    });

    // Late message delivered while stop is in flight -> nack(false, true), handler NOT called
    channel.deliver('graceful.q', makeConsumeMessage({ late: true }, { deliveryTag: 51 }));
    await flushMicrotasks();

    expect(abortedObserved).toBe(true);
    expect(handledCount).toBe(1);
    expect(channel.nacks).toHaveLength(1);
    expect(channel.nacks[0]?.requeue).toBe(true);
    expect(stopFinished).toBe(false);

    release();
    await stopPromise;
    expect(stopFinished).toBe(true);

    // Broker-initiated consumer cancel (rawMsg === null) aborts signal safely
    let brokerCancelledAborted = false;
    let releaseBrokerCancelMsg!: () => void;
    await broker.subscribe(
      'broker.cancel.q',
      async (_msg, ctx) => {
        ctx.signal.addEventListener('abort', () => {
          brokerCancelledAborted = true;
        });
        await new Promise<void>((r) => {
          releaseBrokerCancelMsg = r;
        });
      },
      { topologyMode: 'classic' },
    );
    channel.deliver('broker.cancel.q', makeConsumeMessage({ x: 0 }, { deliveryTag: 59 }));
    await flushMicrotasks();
    channel.deliver('broker.cancel.q', null);
    await flushMicrotasks();
    expect(brokerCancelledAborted).toBe(true);
    releaseBrokerCancelMsg();
    await flushMicrotasks();
    // Subsequent delivery after broker cancel is nacked with requeue
    channel.deliver('broker.cancel.q', makeConsumeMessage({ x: 1 }, { deliveryTag: 60 }));
    await flushMicrotasks();
    expect(channel.nacks).toHaveLength(2);

    // Channel error makes healthCheck() false
    expect(await broker.healthCheck()).toBe(true);
    channel.emit('error', new Error('AMQP heartbeat timeout'));
    expect(await broker.healthCheck()).toBe(false);

    const spyClose = vi.spyOn(channel, 'close');
    const c1 = broker.close();
    const c2 = broker.close();
    expect(c1).toBe(c2);
    await c1;
    expect(spyClose).toHaveBeenCalledTimes(1);
  });

  it("Round 2 P0: topologyMode 'classic' requeues redelivered messages on transient errors instead of dropping them", async () => {
    const channel = new MockConfirmChannel();
    const broker = rabbitmqBroker({ channel });

    const sub = await broker.subscribe(
      'orders.dlq',
      async () => {
        throw new RetryableError('transient postgres blip');
      },
      { topologyMode: 'classic' },
    );

    channel.deliver(
      'orders.dlq',
      makeConsumeMessage({ orderId: 'ord-1' }, { deliveryTag: 71, redelivered: true }),
    );
    await flushMicrotasks();

    expect(channel.acks).toHaveLength(0);
    expect(channel.nacks).toHaveLength(1);
    expect(channel.nacks[0]?.allUpTo).toBe(false);
    expect(channel.nacks[0]?.requeue).toBe(true);

    await sub.stop();
  });

  it('Round 2 P1: quantizes remainingDelayMs into coarse buckets so OutboxRelay jitter reuses the same delay queue', async () => {
    const channel = new MockConfirmChannel();
    const broker = rabbitmqBroker({ channel });

    const now = Date.now();
    await broker.publish(
      makeOutboxMessage({
        id: 'delay-a',
        destination: 'reminders.send',
        delayMs: 5000,
        createdAt: new Date(now - 10),
      }),
    );
    await broker.publish(
      makeOutboxMessage({
        id: 'delay-b',
        destination: 'reminders.send',
        delayMs: 5000,
        createdAt: new Date(now - 60),
      }),
    );

    const delayQueueAsserts = channel.assertedQueues.filter((q) =>
      q.queue.startsWith('reminders.send.delay.'),
    );
    expect(delayQueueAsserts).toHaveLength(2);
    expect(delayQueueAsserts[0]?.queue).toBe('reminders.send.delay.5000');
    expect(delayQueueAsserts[1]?.queue).toBe('reminders.send.delay.5000');
    expect(channel.published[0]?.queue).toBe('reminders.send.delay.5000');
    expect(channel.published[1]?.queue).toBe('reminders.send.delay.5000');
  });

  it('Round 2 P1: keeps handle in activeSubscriptions until inFlight drains on concurrent sub.stop() + broker.close()', async () => {
    const channel = new MockConfirmChannel();
    const broker = rabbitmqBroker({ channel });

    let releaseHandler!: () => void;
    const sub = await broker.subscribe('slow.drain.q', async () => {
      await new Promise<void>((resolve) => {
        releaseHandler = resolve;
      });
    });

    channel.deliver('slow.drain.q', makeConsumeMessage({ id: 'slow-1' }, { deliveryTag: 81 }));
    await flushMicrotasks();

    // Call sub.stop() and broker.close() back-to-back while handler is still in flight
    const stopPromise = sub.stop();
    let closeResolved = false;
    const closePromise = broker.close().then(() => {
      closeResolved = true;
    });
    await flushMicrotasks();

    expect(channel.closed).toBe(false);
    expect(channel.acks).toHaveLength(0);
    expect(closeResolved).toBe(false);

    releaseHandler();
    await Promise.all([stopPromise, closePromise]);

    expect(channel.acks).toHaveLength(1);
    expect(channel.closed).toBe(true);
    expect(closeResolved).toBe(true);
  });
});
