import { describe, expect, it, vi } from 'vitest';
import {
  createRetryAndDlqMiddleware,
  NonRetryableError,
  type IdempotencyAcquireResult,
  type IdempotencyStore,
  type IncomingMessage,
  type OutboxMessage,
} from '@txbus/core';
import { ManualClock, MemoryBrokerAdapter, MemoryIdempotencyStore } from '@txbus/adapter-memory';
import type { SqlExecutor, SqlPoolClientLike, SqlPoolLike, SqlQueryResult } from '@txbus/adapter-postgres';
import type { RedisLikeClient } from '@txbus/adapter-redis';
import type { KafkaClientLike } from '@txbus/adapter-kafka';
import type { AwsSdkCommandLike, AwsSnsClientLike, AwsSqsClientLike } from '@txbus/adapter-sqs';
import type {
  AmqpAssertExchangeOptions,
  AmqpAssertQueueOptions,
  AmqpConfirmChannelLike,
  AmqpConsumeMessageLike,
  AmqpPublishOptions,
} from '@txbus/adapter-rabbitmq';
import {
  createAwsHybridBus,
  startAwsHybridWorkers,
  type AwsHybridDependencies,
} from '../aws-pragmatic-hybrid.js';
import {
  createRabbitMqBus,
  provisionRabbitMqTopologies,
  startRabbitMqWorkers,
  type RabbitMqDependencies,
} from '../rabbitmq-priority-and-dlq.js';
import {
  createMoneyService,
  type PaymentChargeCommand,
  type PaymentProviderClient,
  type StripeChargeResult,
} from '../postgres-outbox-money-service.js';
import {
  CustomBrokerAdapter,
  type CustomBrokerClient,
  type CustomRawMessage,
} from '../custom-adapter-template.js';

interface FakeOrderRow {
  id: string;
  customer_id: string;
  amount_cents: number;
  currency: string;
  status: 'PENDING' | 'PAID';
  idempotency_key: string;
  created_at: Date;
}

interface FakePaymentRow {
  id: string;
  order_id: string;
  provider_charge_id: string;
  external_idempotency_key: string;
  amount_cents: number;
  currency: string;
}

interface FakeOutboxRow {
  id: string;
  destination: string;
  payload: unknown;
  headers: Record<string, unknown>;
  partition_key: string | null;
  priority: number | null;
  idempotency_key: string;
  correlation_id: string | null;
  causation_id: string | null;
  delay_ms: number | null;
  attempts: number;
  created_at: Date;
  next_attempt_at: Date | null;
  published_at: Date | null;
  dead_lettered_at: Date | null;
  locked_by: string | null;
  locked_until: Date | null;
  last_error: string | null;
}

/**
 * Lightweight transactional PostgreSQL mock supporting `orders`, `payments`,
 * and `public.txbus_outbox` for testing `postgres-outbox-money-service`.
 */
class FakeMoneyPostgresPool implements SqlPoolLike {
  orders: FakeOrderRow[] = [];
  payments: FakePaymentRow[] = [];
  outbox: FakeOutboxRow[] = [];

  private txSnapshot: {
    orders: FakeOrderRow[];
    payments: FakePaymentRow[];
    outbox: FakeOutboxRow[];
  } | null = null;

  async connect(): Promise<SqlPoolClientLike> {
    const self = this;
    return {
      query<TRow = Record<string, unknown>>(
        text: string,
        params?: readonly unknown[],
      ): Promise<SqlQueryResult<TRow>> {
        return self.query<TRow>(text, params);
      },
      release(): void {},
    };
  }

  async query<TRow = Record<string, unknown>>(
    text: string,
    params: readonly unknown[] = [],
  ): Promise<SqlQueryResult<TRow>> {
    const sql = text.replace(/\s+/g, ' ').trim();

    if (sql === 'BEGIN') {
      this.txSnapshot = {
        orders: this.orders.map((r) => ({ ...r })),
        payments: this.payments.map((r) => ({ ...r })),
        outbox: this.outbox.map((r) => ({ ...r, headers: { ...r.headers } })),
      };
      return { rows: [], rowCount: 0 };
    }
    if (sql === 'COMMIT') {
      this.txSnapshot = null;
      return { rows: [], rowCount: 0 };
    }
    if (sql === 'ROLLBACK') {
      if (this.txSnapshot) {
        this.orders = this.txSnapshot.orders;
        this.payments = this.txSnapshot.payments;
        this.outbox = this.txSnapshot.outbox;
        this.txSnapshot = null;
      }
      return { rows: [], rowCount: 0 };
    }

    if (sql.startsWith('INSERT INTO orders')) {
      const [id, customerId, amountCents, currency, idemKey, createdAt] = params as [
        string,
        string,
        number,
        string,
        string,
        Date,
      ];
      if (this.orders.some((o) => o.idempotency_key === idemKey)) {
        return { rows: [], rowCount: 0 };
      }
      const row: FakeOrderRow = {
        id,
        customer_id: customerId,
        amount_cents: amountCents,
        currency,
        status: 'PENDING',
        idempotency_key: idemKey,
        created_at: createdAt instanceof Date ? createdAt : new Date(createdAt),
      };
      this.orders.push(row);
      return { rows: [row as unknown as TRow], rowCount: 1 };
    }

    if (sql.startsWith('SELECT id, customer_id, amount_cents, currency, status, created_at FROM orders')) {
      const [idemKey] = params as [string];
      const found = this.orders.find((o) => o.idempotency_key === idemKey);
      return { rows: found ? [found as unknown as TRow] : [], rowCount: found ? 1 : 0 };
    }

    if (sql.startsWith("UPDATE orders SET status = 'PAID'")) {
      const [orderId] = params as [string];
      let updated = 0;
      for (const order of this.orders) {
        if (order.id === orderId && order.status !== 'PAID') {
          order.status = 'PAID';
          updated += 1;
        }
      }
      return { rows: [], rowCount: updated };
    }

    if (sql.startsWith('SELECT id, order_id, provider_charge_id, external_idempotency_key, amount_cents, currency FROM payments')) {
      const [extKey] = params as [string];
      const found = this.payments.find((p) => p.external_idempotency_key === extKey);
      return { rows: found ? [found as unknown as TRow] : [], rowCount: found ? 1 : 0 };
    }

    if (sql.startsWith('INSERT INTO payments')) {
      const [id, orderId, chargeId, extKey, amountCents, currency] = params as [
        string,
        string,
        string,
        string,
        number,
        string,
      ];
      if (this.payments.some((p) => p.external_idempotency_key === extKey)) {
        return { rows: [], rowCount: 0 };
      }
      const row: FakePaymentRow = {
        id,
        order_id: orderId,
        provider_charge_id: chargeId,
        external_idempotency_key: extKey,
        amount_cents: amountCents,
        currency,
      };
      this.payments.push(row);
      return { rows: [{ id } as unknown as TRow], rowCount: 1 };
    }

    if (sql.includes('txbus_outbox') && sql.startsWith('INSERT INTO')) {
      const [
        id,
        destination,
        payloadJson,
        headersJson,
        partitionKey,
        priority,
        idempotencyKey,
        correlationId,
        causationId,
        delayMs,
        attempts,
        createdAt,
        nextAttemptAt,
      ] = params as [
        string,
        string,
        string,
        string,
        string | null,
        number | null,
        string,
        string | null,
        string | null,
        number | null,
        number,
        Date,
        Date | null,
      ];
      const row: FakeOutboxRow = {
        id,
        destination,
        payload: JSON.parse(payloadJson) as unknown,
        headers: JSON.parse(headersJson) as Record<string, unknown>,
        partition_key: partitionKey,
        priority,
        idempotency_key: idempotencyKey,
        correlation_id: correlationId,
        causation_id: causationId,
        delay_ms: delayMs,
        attempts,
        created_at: createdAt instanceof Date ? createdAt : new Date(createdAt),
        next_attempt_at: nextAttemptAt,
        published_at: null,
        dead_lettered_at: null,
        locked_by: null,
        locked_until: null,
        last_error: null,
      };
      this.outbox.push(row);
      return { rows: [], rowCount: 1 };
    }

    if (sql.includes('txbus_outbox') && sql.includes('SET locked_by')) {
      const [workerId, leaseDurationMs, limit] = params as [string, number, number];
      const nowMs = Date.now();
      const claimed: FakeOutboxRow[] = [];
      for (const row of this.outbox) {
        if (claimed.length >= limit) {
          break;
        }
        const due = row.next_attempt_at === null || row.next_attempt_at.getTime() <= nowMs;
        const unlocked = row.locked_until === null || row.locked_until.getTime() < nowMs;
        if (row.published_at === null && row.dead_lettered_at === null && due && unlocked) {
          row.locked_by = workerId;
          row.locked_until = new Date(nowMs + leaseDurationMs);
          claimed.push(row);
        }
      }
      return { rows: claimed as unknown as TRow[], rowCount: claimed.length };
    }

    if (sql.includes('txbus_outbox') && sql.includes('SET published_at = NOW()')) {
      const [id, workerId] = params as [string, string];
      for (const row of this.outbox) {
        if (row.id === id && row.locked_by === workerId && row.published_at === null) {
          row.published_at = new Date();
          row.locked_by = null;
          row.locked_until = null;
        }
      }
      return { rows: [], rowCount: 1 };
    }

    return { rows: [], rowCount: 0 };
  }
}

function createNoopRedis(): RedisLikeClient {
  const store = new Map<string, string>();
  return {
    async get(key: string): Promise<string | null> {
      return store.get(key) ?? null;
    },
    async set(key: string, value: string): Promise<string | null> {
      store.set(key, value);
      return 'OK';
    },
    async eval(script: string, _numKeys: number, ...args: Array<string | number>): Promise<unknown> {
      const key = String(args[0] ?? '');
      if (script.includes("'NX'")) {
        const existing = store.get(key);
        if (existing !== undefined) {
          return ['EXISTING', existing];
        }
        store.set(key, String(args[1] ?? ''));
        return ['ACQUIRED'];
      }
      if (script.includes("'DEL'")) {
        store.delete(key);
        return 1;
      }
      if (script.includes("'COMPLETED'")) {
        store.set(key, String(args[3] ?? args[1] ?? ''));
        return 1;
      }
      return 1;
    },
  };
}

function createNoopKafka(): KafkaClientLike {
  return {
    producer() {
      return {
        async connect() {},
        async disconnect() {},
        async send() {
          return [];
        },
      };
    },
    consumer() {
      return {
        async connect() {},
        async disconnect() {},
        async subscribe() {},
        async run() {},
      };
    },
  };
}

/**
 * Strict AMQP mock that enforces RabbitMQ's `406 PRECONDITION_FAILED` invariants
 * when queues or exchanges are re-declared with mismatched durability/arguments.
 */
class StrictAmqpChannelMock implements AmqpConfirmChannelLike {
  readonly exchanges = new Map<string, { type: string; options?: AmqpAssertExchangeOptions }>();
  readonly queues = new Map<string, AmqpAssertQueueOptions>();
  readonly bindings: Array<{
    queue: string;
    source: string;
    pattern: string;
    args?: Record<string, unknown>;
  }> = [];
  readonly published: Array<{
    exchange: string;
    routingKey: string;
    content: Buffer;
    options?: AmqpPublishOptions;
  }> = [];
  readonly sentToQueue: Array<{
    queue: string;
    content: Buffer;
    options?: AmqpPublishOptions;
  }> = [];
  readonly prefetches: number[] = [];
  readonly consumers = new Map<string, (msg: AmqpConsumeMessageLike | null) => void>();

  private tagSeq = 0;

  constructor(
    private readonly sharedState: {
      exchanges: Map<string, { type: string; options?: AmqpAssertExchangeOptions }>;
      queues: Map<string, AmqpAssertQueueOptions>;
      bindings: Array<{
        queue: string;
        source: string;
        pattern: string;
        args?: Record<string, unknown>;
      }>;
    } = {
      exchanges: new Map(),
      queues: new Map(),
      bindings: [],
    },
  ) {
    this.exchanges = sharedState.exchanges;
    this.queues = sharedState.queues;
    this.bindings = sharedState.bindings;
  }

  async assertExchange(
    exchange: string,
    type: string,
    options?: AmqpAssertExchangeOptions,
  ): Promise<unknown> {
    const existing = this.exchanges.get(exchange);
    if (existing) {
      if (existing.type !== type || Boolean(existing.options?.durable) !== Boolean(options?.durable)) {
        throw new Error(
          `406 PRECONDITION_FAILED - inequivalent arg 'type' for exchange '${exchange}'`,
        );
      }
      return { exchange };
    }
    this.exchanges.set(exchange, { type, options });
    return { exchange };
  }

  async assertQueue(queue: string, options?: AmqpAssertQueueOptions): Promise<unknown> {
    const existing = this.queues.get(queue);
    if (existing) {
      const prevDurable = Boolean(existing.durable);
      const nextDurable = Boolean(options?.durable);
      const prevArgs = JSON.stringify(existing.arguments ?? {});
      const nextArgs = JSON.stringify(options?.arguments ?? {});
      if (prevDurable !== nextDurable || prevArgs !== nextArgs) {
        throw new Error(
          `406 PRECONDITION_FAILED - inequivalent arg for queue '${queue}': existing=${prevArgs} vs new=${nextArgs}`,
        );
      }
      return { queue };
    }
    this.queues.set(queue, options ?? {});
    return { queue };
  }

  async bindQueue(
    queue: string,
    source: string,
    pattern: string,
    args?: Record<string, unknown>,
  ): Promise<unknown> {
    this.bindings.push({ queue, source, pattern, args });
    return {};
  }

  prefetch(count: number): void {
    this.prefetches.push(count);
  }

  publish(
    exchange: string,
    routingKey: string,
    content: Buffer,
    options?: AmqpPublishOptions,
  ): boolean {
    this.published.push({ exchange, routingKey, content, options });
    return true;
  }

  sendToQueue(queue: string, content: Buffer, options?: AmqpPublishOptions): boolean {
    this.sentToQueue.push({ queue, content, options });
    return true;
  }

  async waitForConfirms(): Promise<void> {}

  async consume(
    queue: string,
    onMessage: (msg: AmqpConsumeMessageLike | null) => void,
  ): Promise<{ consumerTag: string }> {
    this.tagSeq += 1;
    const consumerTag = `ctag-${this.tagSeq}`;
    this.consumers.set(`${queue}:${consumerTag}`, onMessage);
    return { consumerTag };
  }

  async cancel(): Promise<unknown> {
    return {};
  }
  ack(): void {}
  nack(): void {}
  async close(): Promise<void> {}
}

describe('txbus recipes', () => {
  describe('postgres-outbox-money-service', () => {
    it('prevents duplicate orders & outbox events when httpGuard.complete() fails after DB commit', async () => {
      const pool = new FakeMoneyPostgresPool();
      const clock = new ManualClock(1_000_000);
      const baseIdem = new MemoryIdempotencyStore({ clock });
      let failCompleteOnce = true;

      const flakyIdemStore: IdempotencyStore = {
        acquire: (k, ttl, owner) => baseIdem.acquire(k, ttl, owner),
        async complete(k, token, ttl, result) {
          if (failCompleteOnce) {
            failCompleteOnce = false;
            throw new Error('Redis transient write timeout');
          }
          return baseIdem.complete(k, token, ttl, result);
        },
        release: (k, token) => baseIdem.release(k, token),
        get: (k) => baseIdem.get(k),
      };

      const service = createMoneyService({
        pool,
        broker: new MemoryBrokerAdapter(),
        idempotencyStore: flakyIdemStore,
        provider: {
          async createCharge(input) {
            return {
              providerChargeId: `ch_${input.orderId}`,
              status: 'succeeded',
              amountCents: input.amountCents,
              currency: input.currency,
            };
          },
          async findChargeByIdempotencyKey() {
            return null;
          },
        },
      });

      const req = {
        idempotencyKey: 'req-order-123',
        customerId: 'cust-1',
        amountCents: 4999,
        currency: 'USD',
      };

      // First request commits to Postgres, then fails transiently during `complete()`.
      await expect(service.handleCreateOrderHttp(req)).rejects.toThrow('Redis transient write timeout');
      expect(pool.orders).toHaveLength(1);
      expect(pool.outbox).toHaveLength(1);

      // Immediate retry while 30s in-flight lease is active returns 409 Conflict (no duplicate DB writes).
      const conflictResp = await service.handleCreateOrderHttp(req);
      expect(conflictResp.statusCode).toBe(409);

      // Once the 30s lease expires, retry acquires, hits ON CONFLICT DO NOTHING on orders,
      // and returns 200 (replayed: true) with zero duplicate orders or outbox events!
      clock.advance(31_000);
      const retryResp = await service.handleCreateOrderHttp(req);
      expect(retryResp.statusCode).toBe(200);
      expect(retryResp.body).toMatchObject({
        replayed: true,
        order: { orderId: pool.orders[0]!.id, amountCents: 4999 },
      });
      expect(pool.orders).toHaveLength(1);
      expect(pool.outbox).toHaveLength(1);
    });

    it('emits only 1 payment.ok with the real persisted paymentId on payments ON CONFLICT', async () => {
      const pool = new FakeMoneyPostgresPool();
      const broker = new MemoryBrokerAdapter();
      const nowDate = new Date('2026-12-19T00:00:00.000Z');

      const orderId = 'ord-conflict-1';
      pool.orders.push({
        id: orderId,
        customer_id: 'cust-1',
        amount_cents: 2500,
        currency: 'USD',
        status: 'PENDING',
        idempotency_key: 'http-key-conflict-1',
        created_at: nowDate,
      });

      // Pre-seed a committed payment right before `INSERT INTO payments` executes (simulating a race
      // after `findExistingLocalRecord` returned null on a duplicate delivery).
      const realPaymentId = 'pay-real-persisted-999';
      let seededOnFirstFind = false;
      const baseQuery = pool.query.bind(pool);
      pool.query = async <TRow = Record<string, unknown>>(
        text: string,
        params?: readonly unknown[],
      ): Promise<SqlQueryResult<TRow>> => {
        if (
          !seededOnFirstFind &&
          text.includes('INSERT INTO payments')
        ) {
          seededOnFirstFind = true;
          pool.payments.push({
            id: realPaymentId,
            order_id: orderId,
            provider_charge_id: 'ch_real_999',
            external_idempotency_key: `charge-order-${orderId}`,
            amount_cents: 2500,
            currency: 'USD',
          });
        }
        return baseQuery<TRow>(text, params);
      };

      const provider: PaymentProviderClient = {
        createCharge: vi.fn(async () => ({
          providerChargeId: 'ch_real_999',
          status: 'succeeded' as const,
          amountCents: 2500,
          currency: 'USD',
        })),
        findChargeByIdempotencyKey: vi.fn(async () => null),
      };

      const service = createMoneyService({
        pool,
        broker,
        idempotencyStore: new MemoryIdempotencyStore(),
        provider,
        now: () => nowDate,
      });

      const workers = await service.startWorkers();
      try {
        const msg: OutboxMessage<PaymentChargeCommand> = {
          id: 'msg-charge-1',
          destination: 'payment.charge',
          idempotencyKey: `charge-order-${orderId}`,
          headers: {},
          attempts: 0,
          createdAt: nowDate,
          payload: {
            orderId,
            customerId: 'cust-1',
            amountCents: 2500,
            currency: 'USD',
            orderCreatedAt: nowDate.toISOString(),
          },
        };
        await broker.publish(msg);
        await broker.deliverPending();

        // ON CONFLICT prevented duplicate payment, skipped UPDATE orders and skipped duplicate payment.ok!
        expect(pool.payments).toHaveLength(1);
        expect(pool.payments[0]!.id).toBe(realPaymentId);
        const paymentOkEvents = pool.outbox.filter((o) => o.destination === 'payment.ok');
        expect(paymentOkEvents).toHaveLength(0);
      } finally {
        await workers.stop();
      }
    });

    it('reconciles with Stripe on >24h or DLQ-replayed payment.charge without double-charging', async () => {
      const pool = new FakeMoneyPostgresPool();
      const broker = new MemoryBrokerAdapter();
      const orderCreatedAt = new Date('2026-12-17T00:00:00.000Z');
      const nowAfter25Hours = new Date('2026-12-18T01:00:00.000Z');
      const orderId = 'ord-stale-25h';

      pool.orders.push({
        id: orderId,
        customer_id: 'cust-9',
        amount_cents: 8000,
        currency: 'USD',
        status: 'PENDING',
        idempotency_key: 'http-stale-1',
        created_at: orderCreatedAt,
      });

      const existingCharge: StripeChargeResult = {
        providerChargeId: 'ch_already_settled',
        status: 'succeeded',
        amountCents: 8000,
        currency: 'USD',
      };

      const createCharge = vi.fn(async () => existingCharge);
      const findChargeByIdempotencyKey = vi.fn(async () => existingCharge);

      const service = createMoneyService({
        pool,
        broker,
        idempotencyStore: new MemoryIdempotencyStore(),
        provider: { createCharge, findChargeByIdempotencyKey },
        now: () => nowAfter25Hours,
      });

      const workers = await service.startWorkers();
      try {
        await broker.publish({
          id: 'msg-stale-1',
          destination: 'payment.charge',
          idempotencyKey: `charge-order-${orderId}`,
          headers: { 'x-txbus-replayed-from': 'dlq-1' },
          attempts: 0,
          createdAt: nowAfter25Hours,
          payload: {
            orderId,
            customerId: 'cust-9',
            amountCents: 8000,
            currency: 'USD',
            orderCreatedAt: orderCreatedAt.toISOString(),
          },
        });

        await broker.deliverPending();

        expect(findChargeByIdempotencyKey).toHaveBeenCalledWith(`charge-order-${orderId}`);
        expect(createCharge).not.toHaveBeenCalled();
        expect(pool.payments).toHaveLength(1);
        expect(pool.orders[0]!.status).toBe('PAID');
        const paymentOk = pool.outbox.find((o) => o.destination === 'payment.ok');
        expect(paymentOk).toBeDefined();
        expect((paymentOk!.payload as { paymentId: string }).paymentId).toBe(pool.payments[0]!.id);
      } finally {
        await workers.stop();
      }
    });

    it('rejects NaN, float, non-positive amounts, and empty currency with 400', async () => {
      const service = createMoneyService({
        pool: new FakeMoneyPostgresPool(),
        broker: new MemoryBrokerAdapter(),
        provider: {
          async createCharge() {
            throw new Error('should not run');
          },
          async findChargeByIdempotencyKey() {
            return null;
          },
        },
      });

      for (const badReq of [
        { idempotencyKey: 'k1', customerId: 'c1', amountCents: Number.NaN, currency: 'USD' },
        { idempotencyKey: 'k2', customerId: 'c1', amountCents: 19.99, currency: 'USD' },
        { idempotencyKey: 'k3', customerId: 'c1', amountCents: 0, currency: 'USD' },
        { idempotencyKey: 'k4', customerId: 'c1', amountCents: 100, currency: '' },
      ]) {
        const res = await service.handleCreateOrderHttp(badReq);
        expect(res.statusCode).toBe(400);
      }
    });
  });

  describe('aws-pragmatic-hybrid', () => {
    it('routes notify.vip.us.sms to sqs, polls VIP with WaitTimeSeconds=0, and preserves NonRetryableError', async () => {
      const sentCommands: AwsSdkCommandLike[] = [];
      const sqsReceiveQueue: Array<{
        QueueUrl: string;
        Messages: Array<{ MessageId: string; ReceiptHandle: string; Body: string }>;
      }> = [
        {
          QueueUrl: 'https://sqs.us-east-1.amazonaws.com/123/shipping',
          Messages: [
            {
              MessageId: 'ship-1',
              ReceiptHandle: 'rh-ship-1',
              Body: JSON.stringify({ orderId: 'o1', carrier: 'ups', postalCode: '90210' }),
            },
          ],
        },
      ];

      const sqsClient: AwsSqsClientLike = {
        async send(cmd: AwsSdkCommandLike): Promise<unknown> {
          sentCommands.push(cmd);
          const input = cmd.input as { QueueUrl?: string; WaitTimeSeconds?: number };
          if ('MaxNumberOfMessages' in input) {
            const next = sqsReceiveQueue.find((q) => q.QueueUrl === input.QueueUrl);
            if (next && next.Messages.length > 0) {
              const msgs = [...next.Messages];
              next.Messages.length = 0;
              return { Messages: msgs };
            }
            return { Messages: [] };
          }
          return { MessageId: 'sqs-msg-1' };
        },
      };

      const snsClient: AwsSnsClientLike = {
        async send(): Promise<unknown> {
          return { MessageId: 'sns-msg-1' };
        },
      };

      const deps: AwsHybridDependencies = {
        pool: new FakeMoneyPostgresPool(),
        redis: createNoopRedis(),
        kafkaClient: createNoopKafka(),
        sqsClient,
        snsClient,
        queues: {
          shippingLabelUrl: 'https://sqs.us-east-1.amazonaws.com/123/shipping',
          shippingLabelDlqUrl: 'https://sqs.us-east-1.amazonaws.com/123/shipping-dlq',
          vipNotificationsUrl: 'https://sqs.us-east-1.amazonaws.com/123/notify-vip',
          standardNotificationsUrl: 'https://sqs.us-east-1.amazonaws.com/123/notify-standard',
          notificationsDlqUrl: 'https://sqs.us-east-1.amazonaws.com/123/notify-dlq',
        },
        topics: {
          paymentOkTopicArn: 'arn:aws:sns:us-east-1:123:payment-ok',
        },
      };

      const bus = createAwsHybridBus(deps);

      expect(bus.resolveBroker('notify.vip.us.sms')).toBe(bus.brokers.sqs);
      expect(bus.resolveBroker('notify.standard.eu.email')).toBe(bus.brokers.sqs);
      expect(bus.resolveBroker('order.created')).toBe(bus.brokers.kafka);
      expect(bus.resolveBroker('payment.ok')).toBe(bus.brokers.sns);

      const workers = await startAwsHybridWorkers(bus, deps, {
        async recordOrderAnalytics() {},
        async purchaseShippingLabel() {
          throw new NonRetryableError('Invalid recipient address');
        },
        async sendNotification() {},
      });

      try {
        await vi.waitFor(() => {
          const vipReceiveCmds = sentCommands.filter((c) => {
            const inp = c.input as { QueueUrl?: string; MaxNumberOfMessages?: number };
            return (
              inp.QueueUrl === deps.queues.vipNotificationsUrl &&
              inp.MaxNumberOfMessages !== undefined
            );
          });
          expect(vipReceiveCmds.length).toBeGreaterThan(0);
          expect((vipReceiveCmds[0]!.input as { WaitTimeSeconds?: number }).WaitTimeSeconds).toBe(0);

          // NonRetryableError routed directly to shippingLabelDlqUrl (SendMessageCommand)
          // and did NOT call ChangeMessageVisibilityCommand for retry backoff (VisibilityTimeout: 5)!
          const dlqSendCmds = sentCommands.filter((c) => {
            const inp = c.input as { QueueUrl?: string; MessageBody?: string };
            return inp.QueueUrl === deps.queues.shippingLabelDlqUrl && inp.MessageBody !== undefined;
          });
          expect(dlqSendCmds).toHaveLength(1);
        });

        const retryBackoffCmds = sentCommands.filter((c) => {
          const inp = c.input as { VisibilityTimeout?: number; ReceiptHandle?: string };
          return inp.VisibilityTimeout === 5 && inp.ReceiptHandle === 'rh-ship-1';
        });
        expect(retryBackoffCmds).toHaveLength(0);
      } finally {
        await workers.stop();
      }
    });
  });

  describe('rabbitmq-priority-and-dlq', () => {
    it('passes strict 406 topology checks, assigns priority 10 to auth.otp, and routes all replay targets', async () => {
      const sharedBrokerTopology = {
        exchanges: new Map(),
        queues: new Map(),
        bindings: [],
      };
      const publisherChannel = new StrictAmqpChannelMock(sharedBrokerTopology);
      const priorityChannel = new StrictAmqpChannelMock(sharedBrokerTopology);
      const quorumChannel = new StrictAmqpChannelMock(sharedBrokerTopology);
      const dlqChannel = new StrictAmqpChannelMock(sharedBrokerTopology);
      const headersChannel = new StrictAmqpChannelMock(sharedBrokerTopology);

      await expect(
        provisionRabbitMqTopologies(publisherChannel, headersChannel),
      ).resolves.toBeUndefined();

      const deps: RabbitMqDependencies = {
        pool: new FakeMoneyPostgresPool(),
        redis: createNoopRedis(),
        publisherChannel,
        headersChannel,
        priorityChannel,
        quorumChannel,
        dlqChannel,
        notifySlack: vi.fn(async () => {}),
      };

      const bus = createRabbitMqBus(deps);

      const workers = await startRabbitMqWorkers(bus, deps, {
        async sendSmsOrVipNotification() {},
        async processRegionalPayment() {},
        async recordComplianceAudit() {},
      });

      try {
        // Isolated prefetch per consumer channel
        expect(priorityChannel.prefetches).toEqual([1]);
        expect(quorumChannel.prefetches).toEqual([5]);
        expect(dlqChannel.prefetches).toEqual([5]);

        // auth.otp publishes with priority 10 via PriorityResolver
        await bus.brokers.rabbitmq.publish({
          id: 'otp-1',
          destination: 'auth.otp',
          payload: { userId: 'u1', tier: 'standard', channel: 'sms', body: '123456' },
          headers: {},
          idempotencyKey: 'otp-1',
          attempts: 0,
          createdAt: new Date(),
        });
        expect(publisherChannel.published).toHaveLength(1);
        expect(publisherChannel.published[0]!.options?.priority).toBe(10);

        // Verify all DLQ replay & routing destinations resolve cleanly
        expect(bus.resolveBroker('auth.otp')).toBe(bus.brokers.rabbitmq);
        expect(bus.resolveBroker('marketing.digest')).toBe(bus.brokers.rabbitmq);
        expect(bus.resolveBroker('notifications.priority')).toBe(bus.brokers.rabbitmqPriority);
        expect(bus.resolveBroker('payments.processor')).toBe(bus.brokers.rabbitmqQuorum);
        expect(bus.resolveBroker('compliance.eu.card')).toBe(bus.brokers.rabbitmqHeaders);
        expect(bus.resolveBroker('payment.us.card')).toBe(bus.brokers.rabbitmq);
      } finally {
        await workers.stop();
      }
    });
  });

  describe('custom-adapter-template', () => {
    it('routes corrupt JSON safely to DLQ, round-trips headers/timestamp, and drains in-flight on stop()', async () => {
      const published: Array<{ subject: string; data: string; headers: Record<string, string> }> = [];
      let deliveredCallback: ((raw: CustomRawMessage) => Promise<void>) | null = null;
      let unsubscribed = false;

      const client: CustomBrokerClient = {
        async publish(subject, data, headers) {
          published.push({ subject, data, headers });
        },
        async subscribe(_subject, onMessage) {
          deliveredCallback = onMessage;
          return {
            async unsubscribe() {
              unsubscribed = true;
            },
          };
        },
      };

      const adapter = new CustomBrokerAdapter(client);
      const occurredAt = new Date('2026-12-18T12:00:00.000Z');

      // 1. Header & timestamp propagation on publish()
      await adapter.publish({
        id: 'evt-1',
        destination: 'orders.events',
        payload: { ok: true },
        headers: { 'x-custom-trace': 'trace-abc' },
        idempotencyKey: 'idem-evt-1',
        correlationId: 'corr-1',
        causationId: 'cause-1',
        attempts: 0,
        createdAt: occurredAt,
      });

      expect(published[0]!.headers).toMatchObject({
        'x-custom-trace': 'trace-abc',
        'x-txbus-id': 'evt-1',
        'x-txbus-idempotency-key': 'idem-evt-1',
        'x-txbus-timestamp': occurredAt.toISOString(),
        'x-txbus-original-occurred-at': occurredAt.toISOString(),
        'x-correlation-id': 'corr-1',
        'x-causation-id': 'cause-1',
      });

      // 2. Corrupt JSON reaches handler + DLQ without crashing before middleware, and stop() drains in-flight!
      const dlqMiddleware = createRetryAndDlqMiddleware({
        broker: adapter,
        maxRetries: 1,
        retryBackoffMs: 1,
        maxRetryBackoffMs: 10,
        dlqDestination: 'orders.events.dlq',
      });

      let handlerFinished = false;
      let releaseSlowHandler!: () => void;
      const slowGate = new Promise<void>((resolve) => {
        releaseSlowHandler = resolve;
      });
      const seenMessages: IncomingMessage[] = [];

      const wrappedHandler = dlqMiddleware(async (msg) => {
        seenMessages.push(msg);
        if (typeof msg.payload === 'string') {
          throw new NonRetryableError('Malformed JSON payload');
        }
        await slowGate;
        handlerFinished = true;
      });

      const sub = await adapter.subscribe('orders.events', wrappedHandler);

      const corruptAck = vi.fn(async () => {});
      const corruptNak = vi.fn(async () => {});
      await deliveredCallback!({
        id: 'raw-bad-1',
        data: '{corrupt-json',
        headers: {
          'x-txbus-id': 'bad-msg-1',
          'x-txbus-idempotency-key': 'idem-bad-1',
          'x-txbus-original-occurred-at': occurredAt.toISOString(),
          'x-custom-trace': 'trace-bad',
        },
        deliveryCount: 2,
        ack: corruptAck,
        nak: corruptNak,
      });

      // Handler saw raw string payload, NonRetryableError routed to DLQ, raw message was acked!
      expect(seenMessages[0]!.payload).toBe('{corrupt-json');
      expect(seenMessages[0]!.attempt).toBe(2);
      expect(seenMessages[0]!.timestamp.toISOString()).toBe(occurredAt.toISOString());
      expect(corruptAck).toHaveBeenCalledTimes(1);
      expect(corruptNak).not.toHaveBeenCalled();

      const dlqMsg = published.find((p) => p.subject === 'orders.events.dlq');
      expect(dlqMsg).toBeDefined();
      expect(dlqMsg!.headers['x-txbus-dlq-reason']).toBe('Malformed JSON payload');
      expect(dlqMsg!.headers['x-txbus-death-count']).toBe('2');
      expect(dlqMsg!.headers['x-custom-trace']).toBe('trace-bad');

      // 3. Graceful stop() waits for in-flight handler completion
      const slowAck = vi.fn(async () => {});
      const slowPromise = deliveredCallback!({
        id: 'raw-slow-1',
        data: JSON.stringify({ ok: true }),
        headers: {},
        ack: slowAck,
        nak: vi.fn(async () => {}),
      });

      const stopPromise = sub.stop();
      expect(handlerFinished).toBe(false);
      releaseSlowHandler();
      await stopPromise;
      await slowPromise;

      expect(unsubscribed).toBe(true);
      expect(handlerFinished).toBe(true);
      expect(slowAck).toHaveBeenCalledTimes(1);
    });
  });
});
