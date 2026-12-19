import { createHmac, randomUUID, timingSafeEqual } from 'node:crypto';
import {
  composeMiddleware,
  createCorrelationMiddleware,
  createHttpIdempotencyGuard,
  createIdempotencyMiddleware,
  createRetryAndDlqMiddleware,
  createTxBus,
  DlqRemediationWorker,
  formatErrorMessage,
  NonRetryableError,
  ReplayController,
  RetryableError,
  executeMoneyMovement,
  type ConsumerHandler,
  type ConsumerMiddleware,
  type DeadLetterRecord,
  type IdempotencyAcquireResult,
  type IdempotencyStore,
  type IncomingMessage,
  type Logger,
  type MessageBrokerAdapter,
  type OutboxMessage,
  type OutboxRelay,
  type SubscribeOptions,
  type SubscriptionHandle,
  type TxBus,
} from '@txbus/core';
import { KafkaBrokerAdapter } from '@txbus/adapter-kafka';
import {
  PostgresDeadLetterStore,
  PostgresIdempotencyStore,
  PostgresOutboxStore,
  withPostgresTransaction,
  type SqlExecutor,
} from '@txbus/adapter-postgres';
import { RabbitMqBrokerAdapter } from '@txbus/adapter-rabbitmq';
import { RedisIdempotencyStore } from '@txbus/adapter-redis';
import { SnsFanoutPublisher, SqsBrokerAdapter, type SqsSubscribeOptions } from '@txbus/adapter-sqs';
import type { EventBus } from './event-bus.js';
import type { LiveInfra } from './infra.js';
import { StripeLedgerSimulator, type StripeChargeResult } from './stripe-ledger.js';
import {
  normalizeCrashPoint,
  VALID_MODES,
  type ConfigUpdateInput,
  type CrashPoint,
  type DemoMode,
  type DemoState,
  type DlqItem,
  type OrderPayload,
  type ReadyStatus,
  type TransactionResult,
} from './types.js';

/**
 * Live-toggleable IdempotencyStore switching between RedisIdempotencyStore (OPT fast-path)
 * and PostgresIdempotencyStore (MUST fallback), while pinning any in-flight `fenceToken`
 * to the store instance that acquired it.
 */
export class SwitchableIdempotencyStore implements IdempotencyStore {
  private readonly inFlightStore = new Map<string, IdempotencyStore>();

  constructor(
    private readonly redisStore: IdempotencyStore,
    private readonly postgresStore: IdempotencyStore,
    private readonly isRedisEnabled: () => boolean,
  ) {}

  private activeStore(): IdempotencyStore {
    return this.isRedisEnabled() ? this.redisStore : this.postgresStore;
  }

  async acquire<TResult = unknown>(
    key: string,
    ttlSeconds: number,
    ownerId?: string,
  ): Promise<IdempotencyAcquireResult<TResult>> {
    const store = this.activeStore();
    const res = await store.acquire<TResult>(key, ttlSeconds, ownerId);
    if (res.status === 'ACQUIRED') {
      this.inFlightStore.set(`${key}:${res.fenceToken}`, store);
    }
    return res;
  }

  async complete<TResult = unknown>(
    key: string,
    fenceToken: string,
    ttlSeconds: number,
    result?: TResult,
  ): Promise<void> {
    const tokenKey = `${key}:${fenceToken}`;
    const store = this.inFlightStore.get(tokenKey) ?? this.activeStore();
    this.inFlightStore.delete(tokenKey);
    await store.complete(key, fenceToken, ttlSeconds, result);
  }

  async release(key: string, fenceToken: string): Promise<void> {
    const tokenKey = `${key}:${fenceToken}`;
    const store = this.inFlightStore.get(tokenKey) ?? this.activeStore();
    this.inFlightStore.delete(tokenKey);
    await store.release(key, fenceToken);
  }

  async extendLease(key: string, fenceToken: string, ttlSeconds: number): Promise<boolean> {
    const store = this.inFlightStore.get(`${key}:${fenceToken}`) ?? this.activeStore();
    return store.extendLease ? store.extendLease(key, fenceToken, ttlSeconds) : true;
  }

  async get<TResult = unknown>(
    key: string,
  ): Promise<{
    status: 'IN_PROGRESS' | 'COMPLETED';
    result?: TResult;
    completedAt?: Date;
  } | null> {
    return this.activeStore().get ? this.activeStore().get!<TResult>(key) : null;
  }
}

function parseOrderPayload(raw: unknown): OrderPayload {
  if (raw !== null && typeof raw === 'object') {
    const obj = raw as Record<string, unknown>;
    return {
      orderId: typeof obj['orderId'] === 'string' ? obj['orderId'] : randomUUID(),
      idempotencyKey:
        typeof obj['idempotencyKey'] === 'string' ? obj['idempotencyKey'] : randomUUID(),
      amountCents: typeof obj['amountCents'] === 'number' ? obj['amountCents'] : 14999,
      tier: obj['tier'] === 'standard' ? 'standard' : 'vip',
      createdAt:
        typeof obj['createdAt'] === 'string' ? obj['createdAt'] : new Date().toISOString(),
    };
  }
  return {
    orderId: randomUUID(),
    idempotencyKey: randomUUID(),
    amountCents: 14999,
    tier: 'vip',
    createdAt: new Date().toISOString(),
  };
}

function sleep(ms: number): Promise<void> {
  return new Promise((resolve) => setTimeout(resolve, ms));
}

export function signHmacSha256(payload: string, secret: string): string {
  return createHmac('sha256', secret).update(payload, 'utf8').digest('hex');
}

export function verifyHmacSha256(payload: string, signatureHex: string, secret: string): boolean {
  const expectedHex = signHmacSha256(payload, secret);
  const actualBuf = Buffer.from(signatureHex, 'hex');
  const expectedBuf = Buffer.from(expectedHex, 'hex');
  if (actualBuf.length === 0 || actualBuf.length !== expectedBuf.length) {
    return false;
  }
  return timingSafeEqual(actualBuf, expectedBuf);
}

export interface RateLimitRedisLike {
  zremrangebyscore(key: string, min: number | string, max: number | string): Promise<number>;
  zadd(key: string, score: number, member: string): Promise<number | string>;
  zcard(key: string): Promise<number>;
  pexpire(key: string, milliseconds: number): Promise<number>;
}

export class SlidingWindowRateLimiter {
  private readonly memoryBuckets = new Map<string, number[]>();

  constructor(
    private readonly windowMs: number,
    private readonly maxRequests: number,
  ) {}

  async check(
    bucketKey: string,
    redis: RateLimitRedisLike | null,
    nowMs = Date.now(),
  ): Promise<{ allowed: boolean; count: number; limit: number }> {
    const windowStart = nowMs - this.windowMs;
    if (redis) {
      try {
        const redisKey = `txbus:rl:${bucketKey}`;
        await redis.zremrangebyscore(redisKey, 0, windowStart);
        await redis.zadd(redisKey, nowMs, `${nowMs}:${randomUUID().slice(0, 8)}`);
        const count = await redis.zcard(redisKey);
        await redis.pexpire(redisKey, this.windowMs);
        return {
          allowed: count <= this.maxRequests,
          count,
          limit: this.maxRequests,
        };
      } catch {
        // Fallback to in-memory sliding window when Redis is unavailable
      }
    }

    const existing = this.memoryBuckets.get(bucketKey) ?? [];
    const active = existing.filter((ts) => ts > windowStart);
    active.push(nowMs);
    this.memoryBuckets.set(bucketKey, active);
    return {
      allowed: active.length <= this.maxRequests,
      count: active.length,
      limit: this.maxRequests,
    };
  }

  reset(): void {
    this.memoryBuckets.clear();
  }
}

function computeRiskScore(orderId: string, tier: 'vip' | 'standard'): number {
  let hash = 0;
  for (let i = 0; i < orderId.length; i += 1) {
    hash = (hash * 31 + orderId.charCodeAt(i)) % 1000;
  }
  const base = tier === 'vip' ? 8 : 14;
  return base + (hash % 15);
}

export class DemoEngine {
  private mode: DemoMode = 'optimal';
  private redisEnabled = true;
  private armedCrashes = new Set<CrashPoint>();

  private ordersCount = 0;
  private dedupedCount = 0;
  private notificationsCount = 0;
  private analyticsCount = 0;
  private fraudChecksCount = 0;
  private fulfilledCount = 0;
  private securityBlockedCount = 0;
  private dlqItems: DlqItem[] = [];
  private readonly hmacSecret = process.env['TXBUS_HMAC_SECRET'] ?? 'txbus-demo-hmac-secret-v1';
  private readonly rateLimiter = new SlidingWindowRateLimiter(60_000, 120);
  private readyStatus: ReadyStatus = {
    postgres: true,
    redis: true,
    kafka: true,
    sqs: true,
    rabbitmq: true,
  };
  private inFlightCount = 0;

  private readonly stripeLedger = new StripeLedgerSimulator();
  private readonly outboxStore: PostgresOutboxStore;
  private readonly deadLetterStore: PostgresDeadLetterStore;
  private readonly redisIdempotency: RedisIdempotencyStore;
  private readonly pgIdempotency: PostgresIdempotencyStore;
  private readonly switchableIdempotency: SwitchableIdempotencyStore;

  private readonly kafkaBroker: KafkaBrokerAdapter;
  private readonly sqsBroker: SqsBrokerAdapter;
  private readonly snsPublisher: SnsFanoutPublisher;
  private readonly rmqPubBroker: RabbitMqBrokerAdapter;
  private readonly rmqPaymentBroker: RabbitMqBrokerAdapter;
  private readonly rmqShippingBroker: RabbitMqBrokerAdapter;
  private readonly rmqAnalyticsBroker: RabbitMqBrokerAdapter;
  private readonly rmqNotifyBroker: RabbitMqBrokerAdapter;

  private readonly bus: TxBus<
    SqlExecutor,
    {
      kafka: KafkaBrokerAdapter;
      sqs: SqsBrokerAdapter;
      sns: SnsFanoutPublisher;
      rabbitmq: RabbitMqBrokerAdapter;
    }
  >;
  private readonly relay: OutboxRelay;
  private readonly replayController: ReplayController<SqlExecutor>;
  private readonly dlqWorkers: DlqRemediationWorker[] = [];
  private readonly subscriptions: SubscriptionHandle[] = [];
  private readyTimer: ReturnType<typeof setInterval> | null = null;

  constructor(
    private readonly infra: LiveInfra,
    private readonly eventBus: EventBus,
    private readonly logger: Logger,
  ) {
    this.outboxStore = new PostgresOutboxStore(infra.pool);
    this.deadLetterStore = new PostgresDeadLetterStore(infra.pool);
    this.redisIdempotency = new RedisIdempotencyStore(infra.redis, {
      keyPrefix: 'txbus:idem:',
    });
    this.pgIdempotency = new PostgresIdempotencyStore(infra.pool);
    this.switchableIdempotency = new SwitchableIdempotencyStore(
      this.redisIdempotency,
      this.pgIdempotency,
      () => this.redisEnabled,
    );

    this.kafkaBroker = new KafkaBrokerAdapter({
      client: infra.kafka,
      name: 'kafka',
      fromBeginning: true,
      mode: 'batch',
      defaultConcurrency: 4,
      heartbeatIntervalMs: 1500,
      logger,
    });

    this.sqsBroker = new SqsBrokerAdapter({
      transport: infra.sqsTransport,
      name: 'sqs',
      queueUrls: {
        'payment-q': infra.sqsUrls.paymentQueueUrl,
        'shipping-q': infra.sqsUrls.shippingQueueUrl,
        'shipping.label': infra.sqsUrls.shippingQueueUrl,
        'notify-vip-q': infra.sqsUrls.notifyQueueUrl,
        'analytics-q': infra.sqsUrls.analyticsQueueUrl,
        'shipping-dlq': infra.sqsUrls.shippingDlqUrl,
      },
      dlqUrls: {
        'shipping-dlq': infra.sqsUrls.shippingDlqUrl,
      },
      defaultWaitTimeSeconds: 2,
      defaultMaxNumberOfMessages: 10,
      defaultVisibilityTimeoutSeconds: 2,
      defaultBaseBackoffSeconds: 1,
      defaultMaxBackoffSeconds: 2,
      emptyPollDelayMs: 50,
      logger,
    });

    this.snsPublisher = new SnsFanoutPublisher({
      transport: infra.snsTransport,
      name: 'sns',
      topicArns: {
        'order.created.sqs': infra.sqsUrls.orderEventsTopicArn,
        'payment.ok.sqs': infra.sqsUrls.orderEventsTopicArn,
      },
    });

    const rmqOpts = {
      name: 'rabbitmq',
      exchange: 'txbus.events',
      exchangeType: 'topic' as const,
      dlxExchange: 'txbus.dlx',
      defaultDeliveryLimit: 3,
      defaultPrefetch: 5,
      defaultPriorityPrefetch: 1,
      logger,
    };

    this.rmqPubBroker = new RabbitMqBrokerAdapter({ ...rmqOpts, channel: infra.rmqPubChannel });
    this.rmqPaymentBroker = new RabbitMqBrokerAdapter({
      ...rmqOpts,
      channel: infra.rmqPaymentChannel,
    });
    this.rmqShippingBroker = new RabbitMqBrokerAdapter({
      ...rmqOpts,
      channel: infra.rmqShippingChannel,
    });
    this.rmqAnalyticsBroker = new RabbitMqBrokerAdapter({
      ...rmqOpts,
      channel: infra.rmqAnalyticsChannel,
    });
    this.rmqNotifyBroker = new RabbitMqBrokerAdapter({
      ...rmqOpts,
      channel: infra.rmqNotifyChannel,
    });

    this.bus = createTxBus({
      outbox: this.outboxStore,
      deadLetters: this.deadLetterStore,
      idempotency: this.switchableIdempotency,
      brokers: {
        kafka: this.kafkaBroker,
        sqs: this.sqsBroker,
        sns: this.snsPublisher,
        rabbitmq: this.rmqPubBroker,
      },
      routes: {
        'order.created': 'kafka',
        'payment-q': 'sqs',
        'shipping.label': 'sqs',
        'shipping-q': 'sqs',
        'notify.*': 'rabbitmq',
        'order.created.sqs': 'sns',
        'payment.ok.sqs': 'sns',
        'orders.created': 'kafka',
        'order.created.rmq': 'rabbitmq',
        'shipping.label.rmq': 'rabbitmq',
        'shipping.q': 'rabbitmq',
      },
      defaultBroker: 'kafka',
      logger,
    });

    this.relay = this.bus.createRelay({
      workerId: 'demo-relay-1',
      batchSize: 25,
      pollIntervalMs: 120,
      leaseDurationMs: 1200,
      maxPublishAttempts: 5,
      baseBackoffMs: 500,
      maxBackoffMs: 1000,
      publishConcurrency: 4,
      hooks: {
        onBeforePublish: async (msg) => {
          if (this.consumeCrash('relay:after_claim')) {
            this.eventBus.emitFlow('db', 'relay', 'Crash pre-publish', 'crash');
            this.eventBus.emitNode('relay', 'crash', 'Crashed after claimBatch() lease');
            this.eventBus.emitState(this.getState());
            throw new RetryableError(
              `Simulated relay crash after claimBatch for ${msg.id} (before publish)`,
            );
          }
        },
        onAfterPublishBeforeMark: async (msg) => {
          if (this.consumeCrash('relay:after_publish')) {
            this.eventBus.emitNode('relay', 'crash', 'Crashed before markPublished! Duplicate will be deduped');
            this.eventBus.emitFlow('db', 'relay', 'Crash pre-mark', 'crash');
            this.eventBus.emitState(this.getState());
            throw new RetryableError(
              `Simulated relay crash after publish for ${msg.id} (before markPublished)`,
            );
          }
        },
        onPublished: (msg) => {
          this.emitRelayPublishedFlows(msg);
        },
        onPublishError: (msg, err) => {
          this.logger.warn('OutboxRelay publish/mark error', {
            messageId: msg.id,
            destination: msg.destination,
            error: formatErrorMessage(err),
          });
        },
      },
    });

    this.replayController = this.bus.createReplayController((fn) =>
      withPostgresTransaction(this.infra.pool, fn),
    );
  }

  async start(): Promise<void> {
    await this.syncCountsFromDb();
    this.readyStatus = await this.infra.checkReady();

    await this.startConsumers();
    this.relay.start();

    this.readyTimer = setInterval(() => {
      void this.infra.checkReady().then((status) => {
        this.readyStatus = status;
      });
    }, 10_000);
    this.readyTimer.unref?.();
  }

  async stop(): Promise<void> {
    if (this.readyTimer) {
      clearInterval(this.readyTimer);
      this.readyTimer = null;
    }
    await this.relay.stop();
    await Promise.allSettled(this.dlqWorkers.map((w) => w.stop()));
    await Promise.allSettled(this.subscriptions.map((s) => s.stop()));
    await Promise.allSettled([
      this.bus.close(),
      this.rmqPaymentBroker.close(),
      this.rmqShippingBroker.close(),
      this.rmqAnalyticsBroker.close(),
      this.rmqNotifyBroker.close(),
      this.infra.rmqDlqAdapter.close?.(),
    ]);
  }

  getState(): DemoState {
    const stripe = this.stripeLedger.getMetrics();
    return {
      mode: this.mode,
      redisEnabled: this.redisEnabled,
      armedCrashes: Array.from(this.armedCrashes),
      metrics: {
        orders: this.ordersCount,
        stripeCents: stripe.totalChargedCents,
        stripeApiCalls: stripe.apiCalls,
        stripeCharges: stripe.charges,
        deduped: this.dedupedCount,
        dlq: this.dlqItems.length,
        lost: 0,
        notifications: this.notificationsCount,
        analyticsEvents: this.analyticsCount,
        fraudChecks: this.fraudChecksCount,
        fulfilled: this.fulfilledCount,
        securityBlocked: this.securityBlockedCount,
        stripe: stripe.totalChargedCents / 100,
        dedup: this.dedupedCount,
        notify: this.notificationsCount,
        analytics: this.analyticsCount,
      },
      dlqItems: this.dlqItems,
      ready: this.readyStatus,
      infra: {
        pg: this.readyStatus.postgres,
        redis: this.readyStatus.redis,
        kafka: this.readyStatus.kafka,
        sqs: this.readyStatus.sqs,
        rmq: this.readyStatus.rabbitmq,
      },
      inFlight: this.inFlightCount > 0,
    };
  }

  updateConfig(input: ConfigUpdateInput): DemoState {
    if (input.mode !== undefined) {
      if (!VALID_MODES.has(input.mode)) {
        throw new Error(`Invalid mode "${String(input.mode)}"`);
      }
      this.mode = input.mode;
    }
    if (input.redisEnabled !== undefined) {
      if (typeof input.redisEnabled !== 'boolean') {
        throw new Error('redisEnabled must be a boolean');
      }
      this.redisEnabled = input.redisEnabled;
    }
    if (input.armedCrashes !== undefined) {
      if (!Array.isArray(input.armedCrashes)) {
        throw new Error('armedCrashes must be an array');
      }
      const next = new Set<CrashPoint>();
      for (const item of input.armedCrashes) {
        const normalized = normalizeCrashPoint(String(item));
        if (!normalized) {
          throw new Error(`Invalid crash point "${String(item)}"`);
        }
        next.add(normalized);
      }
      this.armedCrashes = next;
    }
    const state = this.getState();
    this.eventBus.emitState(state);
    return state;
  }

  async triggerTransaction(input?: {
    amountCents?: number;
    tier?: 'vip' | 'standard';
  }): Promise<TransactionResult> {
    const amountCents =
      typeof input?.amountCents === 'number' &&
      Number.isFinite(input.amountCents) &&
      input.amountCents > 0
        ? Math.round(input.amountCents)
        : 14999;
    const tier: 'vip' | 'standard' = input?.tier === 'standard' ? 'standard' : 'vip';

    const activeMode = this.mode;
    const orderId = `ord-${randomUUID().slice(0, 8)}`;
    const httpIdemKey = `order-${orderId}`;
    const httpGuard = createHttpIdempotencyGuard(this.switchableIdempotency, {
      ttlSeconds: 86_400,
      leaseTtlSeconds: 15,
      keyPrefix: 'http:',
      logger: this.logger,
    });

    this.inFlightCount += 1;
    this.eventBus.emitState(this.getState());

    const executeOrder = async (): Promise<{
      orderId: string;
      outboxEventId: string;
    }> => {
      return withPostgresTransaction(this.infra.pool, async (tx) => {
        await tx.query(
          `INSERT INTO public.demo_orders (id, idempotency_key, amount_cents, tier, status)
           VALUES ($1, $2, $3, $4, 'CREATED')`,
          [orderId, httpIdemKey, amountCents, tier],
        );

        const payload: OrderPayload = {
          orderId,
          idempotencyKey: httpIdemKey,
          amountCents,
          tier,
          createdAt: new Date().toISOString(),
        };

        const destination =
          activeMode === 'sqs'
            ? 'order.created.sqs'
            : activeMode === 'kafka'
              ? 'orders.created'
              : activeMode === 'rabbitmq'
                ? 'order.created.rmq'
                : 'order.created';

        const outboxMsg = await this.bus.enqueueInTx(tx, {
          destination,
          payload,
          partitionKey: orderId,
          correlationId: orderId,
          idempotencyKey: `${orderId}:order.created`,
          headers: {
            'x-txbus-demo-mode': activeMode,
            ...(activeMode === 'sqs' ? { event_type: 'order.created' } : {}),
          },
        });

        if (this.consumeCrash('api:before_commit')) {
          this.eventBus.emitFlow('client', 'api', 'Crash pre-commit', 'crash');
          this.eventBus.emitNode('api', 'crash', 'Crashed before DB COMMIT (rolled back)');
          this.eventBus.emitState(this.getState());
          throw new RetryableError('Simulated Order API pre-commit crash');
        }

        return { orderId, outboxEventId: outboxMsg.id };
      });
    };

    try {
      // 1. Security & API Gateway stage: HMAC-SHA256 verification + sliding-window rate check
      const signingPayload = `${httpIdemKey}:${orderId}:${amountCents}:${tier}`;
      this.eventBus.emitFlow('client', 'security', 'HTTPS + HMAC', 'ok');

      if (this.consumeCrash('security:invalid_sig')) {
        const staleSig = signHmacSha256(signingPayload, 'txbus-stale-rotated-key');
        const verified = verifyHmacSha256(signingPayload, staleSig, this.hmacSecret);
        if (!verified) {
          this.securityBlockedCount += 1;
          this.eventBus.emitNode('security', 'crash', 'HMAC-SHA256 mismatch (401)');
          this.eventBus.emitFlow('security', 'client', '401 Invalid Sig', 'crash');
          this.eventBus.emitState(this.getState());
          await sleep(250);
          this.eventBus.emitFlow('client', 'security', 'Retry (rotated key)', 'warn');
          this.eventBus.emitNode('client', 'warn', 'Rotated HMAC key');
        }
      }

      const validSig = signHmacSha256(signingPayload, this.hmacSecret);
      if (!verifyHmacSha256(signingPayload, validSig, this.hmacSecret)) {
        this.securityBlockedCount += 1;
        throw new Error('HMAC-SHA256 signature verification failed');
      }

      if (this.consumeCrash('security:rate_limit')) {
        this.eventBus.emitNode('security', 'warn', 'Rate limit 429 (sliding window)');
        this.eventBus.emitFlow('security', 'client', '429 Backoff', 'warn');
        this.eventBus.emitState(this.getState());
        await sleep(250);
        this.eventBus.emitFlow('client', 'security', 'Retry (same Idem-Key)', 'warn');
        this.eventBus.emitNode('client', 'warn', `Backoff retry ${httpIdemKey}`);
      }

      await this.rateLimiter.check(
        'client-orders',
        this.redisEnabled ? this.infra.redis : null,
      );

      this.eventBus.emitFlow('security', 'api', 'Auth OK', 'ok');
      this.eventBus.emitNode('security', 'ok', 'HMAC + Rate OK');

      let apiRetried = false;
      let guardResult: { replayed: boolean; result: { orderId: string; outboxEventId: string } };

      try {
        guardResult = await httpGuard.execute(httpIdemKey, executeOrder);
        if (this.consumeCrash('api:after_commit')) {
          apiRetried = true;
          this.eventBus.emitFlow('api', 'db', 'Order + Outbox COMMIT', 'ok');
          this.eventBus.emitNode('api', 'crash', 'Crashed after COMMIT (before HTTP 201)');
          this.eventBus.emitFlow('api', 'client', 'HTTP 502 (timeout)', 'crash');
          this.eventBus.emitState(this.getState());
          await sleep(250);
          this.eventBus.emitFlow('security', 'api', 'Retry (same Idem-Key)', 'warn');
          this.eventBus.emitNode('client', 'warn', `Retrying ${httpIdemKey}`);
          guardResult = await httpGuard.execute(httpIdemKey, executeOrder);
          if (guardResult.replayed) {
            this.dedupedCount += 1;
            this.ordersCount += 1;
          }
        }
      } catch (err) {
        apiRetried = true;
        this.logger.warn('Order API crashed pre-commit; auto-retrying with same Idempotency-Key', {
          orderId,
          idempotencyKey: httpIdemKey,
          error: formatErrorMessage(err),
        });
        await sleep(300);
        this.eventBus.emitFlow('security', 'api', 'Retry (same Idem-Key)', 'warn');
        this.eventBus.emitNode('client', 'warn', `Retrying ${httpIdemKey}`);
        guardResult = await httpGuard.execute(httpIdemKey, executeOrder);
      }

      if (!guardResult.replayed) {
        this.ordersCount += 1;
      }

      this.eventBus.emitFlow(
        'security',
        'api',
        guardResult.replayed
          ? 'HTTP 201 cached (0 dupes)'
          : apiRetried
            ? 'Retry OK (0 dupes)'
            : tier === 'vip'
              ? 'VIP Order'
              : 'Standard Order',
        guardResult.replayed ? 'opt' : 'ok',
      );
      if (this.redisEnabled) {
        this.eventBus.emitFlow('api', 'redis', 'SET NX EX', 'opt');
        this.eventBus.emitNode('redis', 'opt', 'Idem key cached');
      }
      this.eventBus.emitFlow('api', 'db', 'Order + Outbox tx', 'ok');
      this.eventBus.emitNode('api', 'ok', `Order ${orderId} persisted`);
      this.eventBus.emitNode('db', 'ok', 'Committed atomically');

      const state = this.getState();
      this.eventBus.emitState(state);

      return {
        orderId,
        idempotencyKey: httpIdemKey,
        amountCents,
        tier,
        outboxEventId: guardResult.result.outboxEventId,
        replayedHttp: guardResult.replayed,
        apiRetried,
        state,
      };
    } finally {
      this.inFlightCount = Math.max(0, this.inFlightCount - 1);
      this.eventBus.emitState(this.getState());
    }
  }

  async replayDlq(): Promise<{ replayedCount: number; state: DemoState }> {
    this.armedCrashes.delete('down:exhaust_dlq');
    this.armedCrashes.delete('down:transient_once');
    this.armedCrashes.delete('fraud:high_risk');
    this.armedCrashes.delete('fraud:timeout');
    this.eventBus.emitState(this.getState());

    const pending = await this.deadLetterStore.list({ status: 'PENDING_REVIEW', limit: 100 });
    let replayedCount = 0;

    for (const record of pending) {
      const isFraudOrPayment =
        record.failureReason.toLowerCase().includes('fraud') ||
        record.originalDestination === 'payment-q' ||
        record.originalDestination === 'order.created' ||
        record.originalDestination === 'order.created.rmq';
      try {
        await this.replayController.replayOne(record.id, {
          extraHeaders: {
            'x-txbus-replay-target': isFraudOrPayment ? 'payment' : 'shipping',
          },
        });
        replayedCount += 1;
      } catch (err) {
        this.logger.warn('Failed to replay dead-letter record', {
          deadLetterId: record.id,
          error: formatErrorMessage(err),
        });
      }
    }

    if (replayedCount > 0) {
      this.eventBus.emitFlow('dlq', 'db', `Replay x${replayedCount}`, 'opt');
      this.eventBus.emitNode('dlq', 'ok', `Replayed ${replayedCount} to outbox`);
      this.eventBus.emitNode('db', 'ok', 'Outbox replay enqueued');
    }

    await this.refreshDlqItems();
    const state = this.getState();
    this.eventBus.emitState(state);
    return { replayedCount, state };
  }

  async reset(): Promise<DemoState> {
    this.armedCrashes.clear();
    this.stripeLedger.reset();
    this.rateLimiter.reset();
    this.ordersCount = 0;
    this.dedupedCount = 0;
    this.notificationsCount = 0;
    this.analyticsCount = 0;
    this.fraudChecksCount = 0;
    this.fulfilledCount = 0;
    this.securityBlockedCount = 0;
    this.dlqItems = [];
    this.inFlightCount = 0;

    await this.infra.pool.query(
      `TRUNCATE TABLE
        public.demo_orders,
        public.demo_payments,
        public.demo_shipments,
        public.demo_notifications,
        public.demo_analytics,
        public.demo_fraud_checks,
        public.demo_inventory,
        public.demo_audit_log,
        public.txbus_outbox,
        public.txbus_dead_letters,
        public.txbus_idempotency`,
    );

    const redisKeys = await this.infra.redis.keys('txbus:*');
    if (redisKeys.length > 0) {
      await this.infra.redis.del(...redisKeys);
    }

    const state = this.getState();
    this.eventBus.emitState(state);
    return state;
  }

  private consumeCrash(point: CrashPoint): boolean {
    if (!this.armedCrashes.has(point)) {
      return false;
    }
    this.armedCrashes.delete(point);
    return true;
  }

  private getModeFromMsg(msg: IncomingMessage | OutboxMessage): DemoMode {
    const raw = msg.headers['x-txbus-demo-mode'];
    if (typeof raw === 'string' && VALID_MODES.has(raw)) {
      return raw as DemoMode;
    }
    return this.mode;
  }

  private emitRelayPublishedFlows(msg: OutboxMessage): void {
    const msgMode = this.getModeFromMsg(msg);
    this.eventBus.emitFlow('db', 'relay', 'SKIP LOCKED', 'ok');
    this.eventBus.emitNode('relay', 'ok', `Published ${msg.destination}`);

    if (msgMode === 'sqs') {
      if (
        msg.destination === 'shipping.label' ||
        msg.destination === 'shipping-q' ||
        msg.destination === 'payment-q'
      ) {
        const queueLabel = msg.destination === 'payment-q' ? 'payment-q' : 'shipping-q';
        this.eventBus.emitFlow('relay', 'broker1', 'Replay -> SQS', 'opt');
        this.eventBus.emitFlow('broker1', 'broker2', queueLabel, 'opt');
        this.eventBus.emitNode('broker2', 'ok', `SQS ${queueLabel}`);
      } else {
        this.eventBus.emitFlow('relay', 'broker1', `SNS ${msg.destination}`, 'ok');
        this.eventBus.emitFlow('broker1', 'broker2', 'SNS -> SQS fan-out', 'ok');
        this.eventBus.emitNode('broker1', 'ok', 'SNS fan-out');
        this.eventBus.emitNode('broker2', 'ok', 'SQS queued');
      }
      return;
    }

    if (msgMode === 'kafka') {
      this.eventBus.emitFlow('relay', 'broker1', 'Kafka orders.created', 'ok');
      this.eventBus.emitNode('broker1', 'ok', 'Kafka committed');
      return;
    }

    if (msgMode === 'rabbitmq') {
      if (msg.destination.startsWith('notify.')) {
        this.eventBus.emitFlow(
          'relay',
          'broker2',
          `Priority ${msg.priority ?? 0}`,
          'opt',
        );
        this.eventBus.emitNode('broker2', 'ok', 'Priority Queue');
      } else {
        this.eventBus.emitFlow('relay', 'broker1', 'txbus.events -> Quorum', 'ok');
        this.eventBus.emitNode('broker1', 'ok', 'ConfirmChannel ack');
      }
      return;
    }

    // Optimal hybrid mode
    if (msg.destination === 'order.created') {
      this.eventBus.emitFlow('relay', 'broker1', 'Kafka order.created', 'ok');
      this.eventBus.emitNode('broker1', 'ok', 'Kafka');
    } else if (msg.destination === 'shipping.label' || msg.destination === 'shipping-q') {
      this.eventBus.emitFlow('relay', 'broker2', 'SQS shipping.label', 'ok');
      this.eventBus.emitNode('broker2', 'ok', 'AWS SQS');
    } else if (msg.destination.startsWith('notify.')) {
      this.eventBus.emitFlow('relay', 'broker3', `RMQ prio:${msg.priority ?? 0}`, 'opt');
      this.eventBus.emitNode('broker3', 'opt', 'RabbitMQ');
    }
  }

  private createConsumerMiddlewares(
    scope: 'payment' | 'shipping' | 'notify' | 'analytics',
    brokerNodeId: string,
    targetNodeId: string,
  ): ConsumerMiddleware[] {
    const replayFilter: ConsumerMiddleware = (next) => async (msg, ctx) => {
      const replayTarget = msg.headers['x-txbus-replay-target'];
      if (typeof replayTarget === 'string' && replayTarget !== scope) {
        return;
      }
      await next(msg, ctx);
    };

    const idempotency = createIdempotencyMiddleware(this.switchableIdempotency, {
      ttlSeconds: 86_400,
      leaseTtlSeconds: 15,
      keyExtractor: (msg) => `${scope}:${msg.idempotencyKey || msg.id}`,
      onDuplicate: (dupMsg) => {
        this.dedupedCount += 1;
        const msgMode = this.getModeFromMsg(dupMsg);
        const resolvedBrokerNode =
          scope === 'notify' && msgMode === 'optimal' ? 'broker3' : brokerNodeId;
        this.eventBus.emitFlow(resolvedBrokerNode, targetNodeId, 'Deduped (0x)', 'opt');
        this.eventBus.emitNode(targetNodeId, 'opt', 'Idempotent dedupe hit');
        this.eventBus.emitState(this.getState());
      },
      logger: this.logger,
    });

    return [replayFilter, idempotency];
  }

  private async handlePayment(msg: IncomingMessage): Promise<void> {
    const payload = parseOrderPayload(msg.payload);
    const msgMode = this.getModeFromMsg(msg);
    const externalKey = `charge-order-${payload.orderId}`;

    // Pre-payment Fraud & Risk Check stage (`fraud` node)
    if (this.consumeCrash('fraud:timeout')) {
      this.eventBus.emitFlow('broker1', 'fraud', 'Risk timeout (retry)', 'warn');
      this.eventBus.emitNode('fraud', 'crash', 'Fraud engine timeout (retrying)');
      this.eventBus.emitState(this.getState());
      throw new RetryableError(
        `Simulated fraud risk engine timeout for ${payload.orderId} (attempt ${msg.attempt})`,
        { retryAfterMs: 350 },
      );
    }

    if (this.consumeCrash('fraud:high_risk')) {
      this.eventBus.emitFlow('broker1', 'fraud', 'Score 94 (BLOCK)', 'crash');
      this.eventBus.emitNode('fraud', 'crash', 'High risk blocked -> DLQ');
      this.eventBus.emitState(this.getState());
      throw new NonRetryableError(
        `Fraud risk score 94/100 exceeded threshold for ${payload.orderId}`,
        { code: 'FRAUD_HIGH_RISK' },
      );
    }

    const riskScore = computeRiskScore(payload.orderId, payload.tier);
    const fraudId = `frd-${randomUUID().slice(0, 8)}`;
    const fraudRes = await this.infra.pool.query<{ id: string }>(
      `INSERT INTO public.demo_fraud_checks (id, order_id, risk_score, decision)
       VALUES ($1, $2, $3, 'APPROVE')
       ON CONFLICT (order_id) DO NOTHING
       RETURNING id`,
      [fraudId, payload.orderId, riskScore],
    );
    if (fraudRes.rows.length > 0) {
      this.fraudChecksCount += 1;
    }
    this.eventBus.emitFlow('broker1', 'fraud', `Risk ${riskScore}/100`, 'ok');
    this.eventBus.emitNode('fraud', 'ok', `Approved (score ${riskScore})`);
    this.eventBus.emitFlow('fraud', 'worker', 'Risk OK -> Charge', 'ok');

    const movement = await executeMoneyMovement<StripeChargeResult, { id: string }>({
      externalIdempotencyKey: externalKey,
      headers: msg.headers,
      messageTimestamp: new Date(payload.createdAt),
      findExistingLocalRecord: async () => {
        const res = await this.infra.pool.query<{ id: string }>(
          `SELECT id FROM public.demo_payments WHERE external_idempotency_key = $1`,
          [externalKey],
        );
        return res.rows[0] ?? null;
      },
      executeExternalEffect: async (key) => {
        if (this.consumeCrash('worker:before_stripe')) {
          this.eventBus.emitFlow('fraud', 'worker', 'Crash pre-Stripe!', 'crash');
          this.eventBus.emitNode('worker', 'crash', 'Crashed before Stripe call (unacked -> redelivery)');
          this.eventBus.emitState(this.getState());
          throw new RetryableError(
            `Simulated Payment Worker crash before Stripe charge for ${payload.orderId}`,
          );
        }
        return this.stripeLedger.charge({
          orderId: payload.orderId,
          amountCents: payload.amountCents,
          idempotencyKey: key,
        });
      },
      reconcileExternalProvider: async (key) => {
        return this.stripeLedger.lookupByIdempotencyKey(key);
      },
      hooks: {
        onAfterExternalBeforeCommit: async () => {
          if (this.consumeCrash('worker:after_stripe')) {
            this.eventBus.emitFlow('fraud', 'worker', 'Crash pre-commit!', 'crash');
            this.eventBus.emitNode('worker', 'crash', 'Crashed after Stripe charge (before DB commit)');
            this.eventBus.emitState(this.getState());
            throw new RetryableError(
              `Simulated Payment Worker crash after Stripe charge for ${payload.orderId}`,
            );
          }
        },
      },
      commitInTransaction: async (charge) => {
        return withPostgresTransaction(this.infra.pool, async (tx) => {
          const paymentId = `pay-${randomUUID().slice(0, 8)}`;
          const inserted = await tx.query<{ id: string }>(
            `INSERT INTO public.demo_payments (id, order_id, external_idempotency_key, stripe_charge_id, amount_cents, status)
             VALUES ($1, $2, $3, $4, $5, 'CHARGED')
             ON CONFLICT (external_idempotency_key) DO NOTHING
             RETURNING id`,
            [paymentId, payload.orderId, externalKey, charge.chargeId, payload.amountCents],
          );
          if (inserted.rows.length === 0) {
            const existing = await tx.query<{ id: string }>(
              `SELECT id FROM public.demo_payments WHERE external_idempotency_key = $1`,
              [externalKey],
            );
            return { id: existing.rows[0]?.id ?? paymentId };
          }

          if (msgMode === 'sqs') {
            await this.bus.enqueueInTx(tx, {
              destination: 'payment.ok.sqs',
              payload,
              partitionKey: payload.orderId,
              correlationId: payload.orderId,
              idempotencyKey: `${payload.orderId}:payment.ok.sqs`,
              headers: {
                event_type: 'payment.ok',
                'x-txbus-demo-mode': 'sqs',
              },
            });
          } else if (msgMode === 'rabbitmq') {
            await this.bus.enqueueBatchInTx(tx, [
              {
                destination: 'shipping.label.rmq',
                payload,
                partitionKey: payload.orderId,
                correlationId: payload.orderId,
                idempotencyKey: `${payload.orderId}:shipping.label.rmq`,
                headers: {
                  'x-txbus-demo-mode': 'rabbitmq',
                  'x-txbus-original-destination': 'shipping.label.rmq',
                },
              },
              {
                destination: `notify.${payload.tier}`,
                payload,
                priority: payload.tier === 'vip' ? 9 : 2,
                partitionKey: payload.orderId,
                correlationId: payload.orderId,
                idempotencyKey: `${payload.orderId}:notify.${payload.tier}.rmq`,
                headers: {
                  'x-txbus-demo-mode': 'rabbitmq',
                },
              },
            ]);
          } else if (msgMode === 'optimal') {
            await this.bus.enqueueBatchInTx(tx, [
              {
                destination: 'shipping.label',
                payload,
                partitionKey: payload.orderId,
                correlationId: payload.orderId,
                idempotencyKey: `${payload.orderId}:shipping.label`,
                headers: {
                  'x-txbus-demo-mode': 'optimal',
                },
              },
              {
                destination: `notify.${payload.tier}`,
                payload,
                priority: payload.tier === 'vip' ? 9 : 2,
                partitionKey: payload.orderId,
                correlationId: payload.orderId,
                idempotencyKey: `${payload.orderId}:notify.${payload.tier}`,
                headers: {
                  'x-txbus-demo-mode': 'optimal',
                },
              },
            ]);
          }

          return { id: paymentId };
        });
      },
    });

    if (this.consumeCrash('worker:after_commit')) {
      this.eventBus.emitFlow('fraud', 'worker', 'Crash pre-ack!', 'crash');
      this.eventBus.emitNode('worker', 'crash', 'Crashed after DB commit (before broker ack)');
      this.eventBus.emitState(this.getState());
      throw new RetryableError(
        `Simulated Payment Worker crash after DB commit (before ack) for ${payload.orderId}`,
      );
    }

    if (movement.status === 'ALREADY_COMMITTED') {
      this.dedupedCount += 1;
      this.eventBus.emitFlow('fraud', 'worker', 'Local ledger hit (0 Stripe)', 'opt');
      this.eventBus.emitNode('worker', 'opt', 'Already committed in DB');
      this.eventBus.emitState(this.getState());
      return;
    }

    const dollars = (payload.amountCents / 100).toFixed(2);
    const label =
      movement.status === 'EXECUTED' && movement.external.deduped
        ? `Stripe $${dollars} (0 double-charge)`
        : `Stripe $${dollars}`;
    this.eventBus.emitFlow('fraud', 'worker', label, 'ok');
    this.eventBus.emitNode('worker', 'ok', `${label} committed`);
    this.eventBus.emitState(this.getState());
  }

  private async handleShipping(msg: IncomingMessage): Promise<void> {
    const payload = parseOrderPayload(msg.payload);
    const msgMode = this.getModeFromMsg(msg);
    const brokerNode = msgMode === 'sqs' || msgMode === 'optimal' ? 'broker2' : 'broker1';

    if (this.consumeCrash('down:transient_once')) {
      this.eventBus.emitFlow(brokerNode, 'down', '503 (will retry)', 'warn');
      this.eventBus.emitNode('down', 'crash', 'Fulfillment 503 (retrying)');
      this.eventBus.emitState(this.getState());
      throw new RetryableError(
        `Simulated transient fulfillment 503 for ${payload.orderId} (attempt ${msg.attempt})`,
        { retryAfterMs: 350 },
      );
    }

    if (this.armedCrashes.has('down:exhaust_dlq')) {
      this.eventBus.emitFlow(brokerNode, 'down', `Fail #${msg.attempt}`, 'crash');
      this.eventBus.emitNode('down', 'crash', `Fulfillment failed (attempt ${msg.attempt})`);
      throw new RetryableError(
        `Fulfillment warehouse service unavailable for ${payload.orderId} (attempt ${msg.attempt})`,
        { retryAfterMs: 350 },
      );
    }

    const shipmentId = `shp-${randomUUID().slice(0, 8)}`;
    const trackingCode = `TRK-${payload.orderId.toUpperCase()}`;
    const sku = payload.tier === 'vip' ? 'SKU-VIP-EXPRESS' : 'SKU-STD-PARCEL';

    const insertedShipment = await withPostgresTransaction(this.infra.pool, async (tx) => {
      const shpRes = await tx.query<{ id: string }>(
        `INSERT INTO public.demo_shipments (id, order_id, tracking_code)
         VALUES ($1, $2, $3)
         ON CONFLICT (order_id) DO NOTHING
         RETURNING id`,
        [shipmentId, payload.orderId, trackingCode],
      );
      if (shpRes.rows.length > 0) {
        await tx.query(
          `INSERT INTO public.demo_inventory (sku, reserved, updated_at)
           VALUES ($1, 1, NOW())
           ON CONFLICT (sku) DO UPDATE
             SET reserved = public.demo_inventory.reserved + 1,
                 updated_at = NOW()`,
          [sku],
        );
        return true;
      }
      return false;
    });

    if (insertedShipment) {
      this.fulfilledCount += 1;
    }

    this.eventBus.emitFlow(brokerNode, 'down', 'Fulfillment + Stock', 'ok');
    this.eventBus.emitNode('down', 'ok', `Fulfilled ${trackingCode} (${sku})`);
    this.eventBus.emitState(this.getState());
  }

  private async handleNotify(msg: IncomingMessage): Promise<void> {
    const payload = parseOrderPayload(msg.payload);
    const msgMode = this.getModeFromMsg(msg);
    const brokerNode =
      msgMode === 'optimal' ? 'broker3' : msgMode === 'kafka' ? 'broker1' : 'broker2';
    const priority = msg.priority ?? (payload.tier === 'vip' ? 9 : 2);

    await this.infra.pool.query(
      `INSERT INTO public.demo_notifications (id, order_id, tier, priority, channel)
       VALUES ($1, $2, $3, $4, $5)
       ON CONFLICT (id) DO NOTHING`,
      [msg.id, payload.orderId, payload.tier, priority, msgMode],
    );

    this.notificationsCount += 1;
    const label = payload.tier === 'vip' ? `VIP prio:${priority}` : `Std prio:${priority}`;
    this.eventBus.emitFlow(brokerNode, 'notify', label, 'opt');
    this.eventBus.emitNode('notify', 'ok', `${label} sent`);
    this.eventBus.emitState(this.getState());
  }

  private async handleAnalytics(msg: IncomingMessage): Promise<void> {
    const payload = parseOrderPayload(msg.payload);
    const auditId = `aud-${msg.id}`;
    await withPostgresTransaction(this.infra.pool, async (tx) => {
      await tx.query(
        `INSERT INTO public.demo_analytics (id, order_id, event_type, amount_cents)
         VALUES ($1, $2, $3, $4)
         ON CONFLICT (id) DO NOTHING`,
        [msg.id, payload.orderId, msg.destination, payload.amountCents],
      );
      await tx.query(
        `INSERT INTO public.demo_audit_log (id, order_id, actor, action)
         VALUES ($1, $2, $3, $4)
         ON CONFLICT (id) DO NOTHING`,
        [auditId, payload.orderId, 'txbus-analytics-worker', `RECORDED:${msg.destination}`],
      );
    });

    this.analyticsCount += 1;
    this.eventBus.emitFlow('broker1', 'analytics', 'Warehouse + Audit', 'purple');
    this.eventBus.emitNode('analytics', 'ok', `Audited ${payload.orderId}`);
    this.eventBus.emitState(this.getState());
  }

  private async startConsumers(): Promise<void> {
    const subscribeDirect = async (
      broker: MessageBrokerAdapter,
      topic: string,
      scope: 'payment' | 'shipping' | 'notify' | 'analytics',
      brokerNode: string,
      targetNode: string,
      fn: ConsumerHandler,
      opts?: SubscribeOptions & Record<string, unknown>,
    ): Promise<SubscriptionHandle> => {
      const middlewares: ConsumerMiddleware[] = [
        createCorrelationMiddleware(),
        createRetryAndDlqMiddleware({
          broker,
          maxRetries: opts?.maxRetries ?? 3,
          retryBackoffMs: opts?.retryBackoffMs ?? 200,
          maxRetryBackoffMs: opts?.maxRetryBackoffMs ?? 2000,
          dlqDestination: opts?.dlqDestination ?? `${topic}.dlq`,
          logger: this.logger,
        }),
        ...this.createConsumerMiddlewares(scope, brokerNode, targetNode),
      ];
      const wrapped = composeMiddleware(middlewares, fn);
      return broker.subscribe(topic, wrapped, opts);
    };

    // 1. SQS Direct Consumers (payment-q, notify-vip-q, analytics-q, shipping-q)
    this.subscriptions.push(
      await subscribeDirect(
        this.sqsBroker,
        'payment-q',
        'payment',
        'broker1',
        'worker',
        (msg) => this.handlePayment(msg),
        { waitTimeSeconds: 2, dlqDestination: 'shipping-dlq' },
      ),
      await subscribeDirect(
        this.sqsBroker,
        'notify-vip-q',
        'notify',
        'broker2',
        'notify',
        (msg) => this.handleNotify(msg),
        { waitTimeSeconds: 2 },
      ),
      await subscribeDirect(
        this.sqsBroker,
        'analytics-q',
        'analytics',
        'broker1',
        'analytics',
        (msg) => this.handleAnalytics(msg),
        { waitTimeSeconds: 2 },
      ),
      // `shipping.label` routes to `sqs` (`shipping-q`) with NO explicit dlqDestination
      // so LocalStack SQS RedrivePolicy (maxReceiveCount=3) moves failed msgs to `shipping-dlq`.
      await this.bus.subscribe('shipping.label', (msg) => this.handleShipping(msg), {
        disableIdempotency: true,
        middlewares: this.createConsumerMiddlewares('shipping', 'broker2', 'down'),
      }),
    );

    // 2. Kafka Consumers:
    //    - `orders.created` (4 independent groups for `kafka` mode)
    //    - `order.created` (2 independent groups for `optimal` mode)
    this.subscriptions.push(
      await this.bus.subscribe('orders.created', (msg) => this.handlePayment(msg), {
        consumerGroup: 'payment-group',
        dlqDestination: 'orders.dlq',
        disableIdempotency: true,
        middlewares: this.createConsumerMiddlewares('payment', 'broker1', 'worker'),
      }),
      await this.bus.subscribe('orders.created', (msg) => this.handleShipping(msg), {
        consumerGroup: 'shipping-group',
        maxRetries: 2,
        retryBackoffMs: 150,
        maxRetryBackoffMs: 400,
        dlqDestination: 'orders.dlq',
        disableIdempotency: true,
        middlewares: this.createConsumerMiddlewares('shipping', 'broker1', 'down'),
      }),
      await this.bus.subscribe('orders.created', (msg) => this.handleNotify(msg), {
        consumerGroup: 'notify-group',
        disableIdempotency: true,
        middlewares: this.createConsumerMiddlewares('notify', 'broker1', 'notify'),
      }),
      await this.bus.subscribe('orders.created', (msg) => this.handleAnalytics(msg), {
        consumerGroup: 'analytics-group',
        disableIdempotency: true,
        middlewares: this.createConsumerMiddlewares('analytics', 'broker1', 'analytics'),
      }),
      await this.bus.subscribe('order.created', (msg) => this.handlePayment(msg), {
        consumerGroup: 'optimal-payment-group',
        dlqDestination: 'orders.dlq',
        disableIdempotency: true,
        middlewares: this.createConsumerMiddlewares('payment', 'broker1', 'worker'),
      }),
      await this.bus.subscribe('order.created', (msg) => this.handleAnalytics(msg), {
        consumerGroup: 'optimal-analytics-group',
        disableIdempotency: true,
        middlewares: this.createConsumerMiddlewares('analytics', 'broker1', 'analytics'),
      }),
    );

    // 3. RabbitMQ Consumers (Quorum Queues + Priority Queue on `txbus.events`)
    this.subscriptions.push(
      await subscribeDirect(
        this.rmqPaymentBroker,
        'payments.q',
        'payment',
        'broker1',
        'worker',
        (msg) => this.handlePayment(msg),
        {
          routingKeys: ['order.created.rmq'],
          dlxExchange: 'txbus.dlx',
          dlqDestination: 'shipping.dlq',
          prefetch: 5,
        },
      ),
      await subscribeDirect(
        this.rmqShippingBroker,
        'shipping.q',
        'shipping',
        'broker1',
        'down',
        (msg) => this.handleShipping(msg),
        {
          routingKeys: ['shipping.label.rmq', 'shipping.q'],
          deliveryLimit: 3,
          dlxExchange: 'txbus.dlx',
          dlqDestination: 'shipping.dlq',
          prefetch: 1,
        },
      ),
      await subscribeDirect(
        this.rmqAnalyticsBroker,
        'analytics.q',
        'analytics',
        'broker1',
        'analytics',
        (msg) => this.handleAnalytics(msg),
        {
          routingKeys: ['order.created.rmq'],
          dlxExchange: 'txbus.dlx',
          dlqDestination: 'analytics.dlq',
          prefetch: 5,
        },
      ),
      await subscribeDirect(
        this.rmqNotifyBroker,
        'notify.priority.q',
        'notify',
        'broker2',
        'notify',
        (msg) => this.handleNotify(msg),
        {
          routingKeys: ['notify.*'],
          priority: { maxPriority: 10 },
          prefetch: 1,
          dlxExchange: 'txbus.dlx',
          dlqDestination: 'notify.dlq',
        },
      ),
    );

    // 4. DLQ Remediation Workers across SQS, Kafka, and RabbitMQ
    const onDlqAlert = async (record: DeadLetterRecord): Promise<void> => {
      await this.refreshDlqItems();
      const isFraud = record.failureReason.toLowerCase().includes('fraud');
      this.eventBus.emitFlow(
        isFraud ? 'fraud' : 'down',
        'dlq',
        isFraud ? 'High risk -> DLQ' : 'Dead-lettered',
        isFraud ? 'crash' : 'warn',
      );
      this.eventBus.emitNode('dlq', 'warn', `DLQ: ${record.originalDestination}`);
      this.eventBus.emitState(this.getState());
    };

    const sqsDlqWorker = new DlqRemediationWorker({
      broker: this.sqsBroker,
      dlqTopic: 'shipping-dlq',
      deadLetters: this.deadLetterStore,
      defaultOriginalDestination: 'shipping.label',
      subscribeOptions: { waitTimeSeconds: 2 } as SqsSubscribeOptions,
      onAlert: onDlqAlert,
      logger: this.logger,
    });

    const kafkaDlqWorker = new DlqRemediationWorker({
      broker: this.kafkaBroker,
      dlqTopic: 'orders.dlq',
      deadLetters: this.deadLetterStore,
      defaultOriginalDestination: 'orders.created',
      subscribeOptions: { consumerGroup: 'dlq-remediation-group' },
      onAlert: onDlqAlert,
      logger: this.logger,
    });

    const rmqDlqWorker = new DlqRemediationWorker({
      broker: this.infra.rmqDlqAdapter,
      dlqTopic: 'shipping.dlq',
      deadLetters: this.deadLetterStore,
      defaultOriginalDestination: 'shipping.q',
      onAlert: onDlqAlert,
      logger: this.logger,
    });

    this.dlqWorkers.push(sqsDlqWorker, kafkaDlqWorker, rmqDlqWorker);
    await Promise.all(this.dlqWorkers.map((w) => w.start()));
  }

  private async syncCountsFromDb(): Promise<void> {
    const [ordersRes, notifyRes, analyticsRes, fraudRes, shippedRes] = await Promise.all([
      this.infra.pool.query<{ count: string }>('SELECT COUNT(*)::text AS count FROM public.demo_orders'),
      this.infra.pool.query<{ count: string }>(
        'SELECT COUNT(*)::text AS count FROM public.demo_notifications',
      ),
      this.infra.pool.query<{ count: string }>(
        'SELECT COUNT(*)::text AS count FROM public.demo_analytics',
      ),
      this.infra.pool.query<{ count: string }>(
        'SELECT COUNT(*)::text AS count FROM public.demo_fraud_checks',
      ),
      this.infra.pool.query<{ count: string }>(
        'SELECT COUNT(*)::text AS count FROM public.demo_shipments',
      ),
    ]);
    this.ordersCount = Number(ordersRes.rows[0]?.count ?? 0);
    this.notificationsCount = Number(notifyRes.rows[0]?.count ?? 0);
    this.analyticsCount = Number(analyticsRes.rows[0]?.count ?? 0);
    this.fraudChecksCount = Number(fraudRes.rows[0]?.count ?? 0);
    this.fulfilledCount = Number(shippedRes.rows[0]?.count ?? 0);
    await this.refreshDlqItems();
  }

  private async refreshDlqItems(): Promise<void> {
    const pending = await this.deadLetterStore.list({ status: 'PENDING_REVIEW', limit: 50 });
    this.dlqItems = pending.map((r) => ({
      id: r.id,
      destination: r.originalDestination,
      reason: r.failureReason,
      deathCount: r.deathCount,
    }));
  }
}
