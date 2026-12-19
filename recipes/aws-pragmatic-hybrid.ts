/**
 * Recipe: Pragmatic AWS Hybrid Architecture (Kafka + SQS + SNS)
 *
 * Copy this file into your service and wire your real Postgres `Pool`,
 * Redis (`ioredis` or `adaptNodeRedis`), KafkaJS, and AWS SDK v3 `SQSClient`/`SNSClient`.
 *
 * Routing strategy:
 * - `order.created`      -> Kafka (`partitionKey: orderId` for strict per-order ordering + high-throughput analytics)
 * - `shipping.label`     -> SQS (enqueued post-payment; slow/flaky 3rd-party carrier APIs with auto visibility extension)
 * - `notify.vip.#`       -> SQS VIP queue (drained first by `createPrioritySqsConsumer`)
 * - `notify.standard.#`  -> SQS Standard queue (protected by `maxConsecutiveVipPolls` anti-starvation)
 * - `payment.ok`         -> SNS Fan-out (`SnsFanoutPublisher` with filter attributes to downstream SQS queues)
 *
 * AWS SNS -> SQS Note:
 * Enable `RawMessageDelivery: true` on SNS-to-SQS subscriptions so `txbus` message attributes
 * and JSON payloads arrive directly; if `RawMessageDelivery` is `false`, pass `unwrapSnsEnvelope: true`
 * to `sqsBroker` / `createPrioritySqsConsumer`.
 */

import {
  composeMiddleware,
  consoleLogger,
  createCorrelationMiddleware,
  createIdempotencyMiddleware,
  createTxBus,
  NonRetryableError,
  RetryableError,
  type ConsumerHandler,
  type Logger,
  type OutboxRelay,
  type SubscriptionHandle,
  type TxBus,
} from '@txbus/core';
import { kafkaBroker, type KafkaBrokerAdapter, type KafkaClientLike } from '@txbus/adapter-kafka';
import {
  postgresDeadLetters,
  postgresOutbox,
  withPostgresTransaction,
  type SqlExecutor,
  type SqlPoolLike,
} from '@txbus/adapter-postgres';
import { redisIdempotency, type RedisLikeClient } from '@txbus/adapter-redis';
import {
  createPrioritySqsConsumer,
  fromAwsSnsClient,
  fromAwsSqsClient,
  SnsFanoutPublisher,
  sqsBroker,
  type AwsSnsClientLike,
  type AwsSqsClientLike,
  type PrioritySqsConsumer,
  type SqsBrokerAdapter,
  type SqsSubscribeOptions,
} from '@txbus/adapter-sqs';

export interface AwsHybridQueueConfig {
  shippingLabelUrl: string;
  shippingLabelDlqUrl: string;
  vipNotificationsUrl: string;
  standardNotificationsUrl: string;
  notificationsDlqUrl: string;
}

export interface AwsHybridTopicConfig {
  paymentOkTopicArn: string;
}

export interface AwsHybridDependencies {
  pool: SqlPoolLike;
  redis: RedisLikeClient;
  kafkaClient: KafkaClientLike;
  sqsClient: AwsSqsClientLike;
  snsClient: AwsSnsClientLike;
  queues: AwsHybridQueueConfig;
  topics: AwsHybridTopicConfig;
  logger?: Logger;
}

export type AwsHybridBrokers = {
  kafka: KafkaBrokerAdapter;
  sqs: SqsBrokerAdapter;
  sns: SnsFanoutPublisher;
};

export type AwsHybridBus = TxBus<SqlExecutor, AwsHybridBrokers>;

export interface OrderCreatedPayload {
  orderId: string;
  customerId: string;
  amountCents: number;
  currency: string;
}

export interface ShippingLabelPayload {
  orderId: string;
  carrier: 'ups' | 'fedex' | 'dhl';
  postalCode: string;
}

export interface NotificationPayload {
  userId: string;
  template: string;
  variables: Record<string, string>;
}

export interface PaymentOkPayload {
  orderId: string;
  paymentId: string;
  amountCents: number;
  currency: string;
}

export interface AwsHybridWorkerHandlers {
  recordOrderAnalytics: (event: OrderCreatedPayload) => Promise<void>;
  purchaseShippingLabel: (event: ShippingLabelPayload) => Promise<{ trackingNumber: string }>;
  sendNotification: (tier: 'vip' | 'standard', event: NotificationPayload) => Promise<void>;
}

export interface AwsHybridWorkersHandle {
  relay: OutboxRelay;
  subscriptions: SubscriptionHandle[];
  priorityNotifications: PrioritySqsConsumer;
  stop(): Promise<void>;
}

/**
 * Composition root: creates a single unified `TxBus` backed by PostgreSQL outbox/DLQ,
 * Redis owner-fenced idempotency, Kafka, SQS, and SNS fan-out.
 */
export function createAwsHybridBus(deps: AwsHybridDependencies): AwsHybridBus {
  const logger = deps.logger ?? consoleLogger('aws-hybrid');
  const sqsTransport = fromAwsSqsClient(deps.sqsClient);
  const snsTransport = fromAwsSnsClient(deps.snsClient);

  const kafka = kafkaBroker({
    client: deps.kafkaClient,
    defaultGroupId: 'txbus-analytics',
    mode: 'batch', // Never calls resolveOffset() inside concurrent per-message callbacks
    defaultConcurrency: 10,
    heartbeatIntervalMs: 3_000,
    logger,
  });

  const sqs = sqsBroker({
    transport: sqsTransport,
    queueUrls: {
      'shipping.label': deps.queues.shippingLabelUrl,
      'shipping.label.dlq': deps.queues.shippingLabelDlqUrl,
    },
    dlqUrls: {
      'shipping.label': deps.queues.shippingLabelDlqUrl,
    },
    resolveQueueUrl(destination: string): string {
      if (destination.startsWith('notify.vip.')) {
        return deps.queues.vipNotificationsUrl;
      }
      if (destination.startsWith('notify.standard.')) {
        return deps.queues.standardNotificationsUrl;
      }
      throw new NonRetryableError(`No SQS queue mapping for destination "${destination}"`);
    },
    defaultVisibilityTimeoutSeconds: 30,
    defaultWaitTimeSeconds: 20,
    logger,
  });

  const sns = new SnsFanoutPublisher({
    transport: snsTransport,
    topicArns: {
      'payment.ok': deps.topics.paymentOkTopicArn,
    },
    defaultFilterAttributes: {
      service: 'checkout',
    },
  });

  return createTxBus({
    outbox: postgresOutbox(deps.pool),
    deadLetters: postgresDeadLetters(deps.pool),
    idempotency: redisIdempotency(deps.redis, { keyPrefix: 'aws-hybrid:idem:' }),
    brokers: { kafka, sqs, sns },
    routes: {
      'order.created': 'kafka',
      'shipping.label': 'sqs',
      'notify.vip.#': 'sqs',
      'notify.standard.#': 'sqs',
      'payment.ok': 'sns',
    },
    defaultBroker: 'sqs',
    defaultSubscribeOptions: {
      idempotencyTtlSeconds: 86_400,
      idempotencyLeaseTtlSeconds: 60, // Short 60s lease avoids 24h lockouts on worker crash
    },
    relayDefaults: {
      batchSize: 50,
      pollIntervalMs: 250,
      leaseDurationMs: 30_000,
      maxPublishAttempts: 5,
    },
    logger,
  });
}

/**
 * Step 1 producer helper: inserts a `PENDING` order and atomically enqueues
 * `order.created` to Kafka (strict per-`orderId` partition ordering) — zero dual-write crash window.
 */
export async function createOrderAndEnqueueEvents(
  bus: AwsHybridBus,
  pool: SqlPoolLike,
  order: OrderCreatedPayload,
): Promise<void> {
  await withPostgresTransaction(pool, async (tx) => {
    await tx.query(
      `INSERT INTO orders (id, customer_id, amount_cents, currency, status)
       VALUES ($1, $2, $3, $4, 'PENDING')`,
      [order.orderId, order.customerId, order.amountCents, order.currency],
    );

    await bus.enqueueInTx<OrderCreatedPayload>(tx, {
      destination: 'order.created',
      partitionKey: order.orderId, // Strict ordering per orderId in Kafka
      idempotencyKey: `order.created:${order.orderId}`,
      correlationId: order.orderId,
      payload: order,
    });
  });
}

/**
 * Step 2 post-payment producer helper: ONLY after payment succeeds, atomically
 * marks the order `PAID` and enqueues both `payment.ok` (SNS fan-out) and
 * `shipping.label` (SQS carrier job) in the same Postgres transaction.
 */
export async function enqueuePostPaymentJobsInTx(
  bus: AwsHybridBus,
  tx: SqlExecutor,
  input: {
    payment: PaymentOkPayload;
    shipping: ShippingLabelPayload;
  },
): Promise<void> {
  await tx.query(`UPDATE orders SET status = 'PAID' WHERE id = $1`, [input.payment.orderId]);

  await bus.enqueueBatchInTx<PaymentOkPayload | ShippingLabelPayload>(tx, [
    {
      destination: 'payment.ok',
      idempotencyKey: `payment.ok:${input.payment.orderId}`,
      correlationId: input.payment.orderId,
      headers: { event_type: 'payment.ok' }, // SNS subscription filter attribute
      payload: input.payment satisfies PaymentOkPayload,
    },
    {
      destination: 'shipping.label',
      idempotencyKey: `shipping.label:${input.shipping.orderId}`,
      correlationId: input.shipping.orderId,
      payload: input.shipping satisfies ShippingLabelPayload,
    },
  ]);
}

/**
 * Starts the OutboxRelay, Kafka analytics consumer, SQS shipping-label worker
 * (with auto-extending visibility timeout), and dual-queue Priority SQS consumer.
 */
export async function startAwsHybridWorkers(
  bus: AwsHybridBus,
  deps: AwsHybridDependencies,
  handlers: AwsHybridWorkerHandlers,
): Promise<AwsHybridWorkersHandle> {
  const logger = deps.logger ?? consoleLogger('aws-hybrid-workers');
  const sqsTransport = fromAwsSqsClient(deps.sqsClient);

  // 1. Outbox relay drains Postgres `txbus_outbox` -> Kafka / SQS / SNS.
  const relay = bus.createRelay({ publishConcurrency: 4 });
  relay.start();

  // 2. Kafka high-throughput analytics consumer (`order.created`).
  //    @txbus/core polyfills retries + DLQ (`order.created.dlq`) because Kafka has no native DLQ.
  const orderSub = await bus.subscribe<OrderCreatedPayload>(
    'order.created',
    async (msg) => {
      await handlers.recordOrderAnalytics(msg.payload);
    },
    {
      consumerGroup: 'order-analytics-v1',
      concurrency: 10,
      maxRetries: 3,
      retryBackoffMs: 500,
      idempotencyTtlSeconds: 86_400,
      idempotencyLeaseTtlSeconds: 60,
      dlqDestination: 'order.created.dlq',
    },
  );

  // 3. SQS slow/flaky 3rd-party shipping API consumer (`shipping.label`).
  //    Visibility timeout auto-extends in the background while `purchaseShippingLabel` runs.
  const shippingOpts: SqsSubscribeOptions = {
    concurrency: 5,
    visibilityTimeoutSeconds: 60,
    autoExtendVisibility: true,
    baseBackoffSeconds: 5,
    maxBackoffSeconds: 300,
    idempotencyTtlSeconds: 86_400,
    idempotencyLeaseTtlSeconds: 60,
    dlqDestination: deps.queues.shippingLabelDlqUrl,
  };

  const shippingSub = await bus.subscribe<ShippingLabelPayload>(
    'shipping.label',
    async (msg, ctx) => {
      if (!msg.payload.postalCode) {
        // Permanent input error: skip retries and move immediately to DLQ.
        throw new NonRetryableError('Missing shipping postalCode');
      }

      // Optional manual bump right before an extra-slow carrier batch call.
      await ctx.extendVisibility?.(60);

      try {
        await handlers.purchaseShippingLabel(msg.payload);
      } catch (err) {
        // Always rethrow permanent errors so they go straight to DLQ instead of retrying!
        if (err instanceof NonRetryableError) {
          throw err;
        }
        // Let SqsBrokerAdapter compute exponential backoff (5s, 10s, 20s, ... up to 300s).
        throw new RetryableError('Shipping carrier temporarily unavailable', { cause: err });
      }
    },
    shippingOpts,
  );

  // 4. Dual-queue SQS Priority Consumer for VIP vs. Standard notifications.
  //    Short-poll VIP (`vipWaitTimeSeconds: 0`) so empty VIP polls never throttle standard traffic,
  //    and enforce `maxConsecutiveVipPolls: 4` anti-starvation.
  const rawNotifyHandler: ConsumerHandler = async (msg) => {
    const tier = msg.metadata?.['queueTier'] === 'vip' ? 'vip' : 'standard';
    await handlers.sendNotification(tier, msg.payload as NotificationPayload);
  };

  const idempotentNotifyHandler = bus.idempotency
    ? composeMiddleware(
        [
          createCorrelationMiddleware(),
          createIdempotencyMiddleware(bus.idempotency, {
            ttlSeconds: 86_400,
            leaseTtlSeconds: 60,
          }),
        ],
        rawNotifyHandler,
      )
    : rawNotifyHandler;

  const priorityNotifications = createPrioritySqsConsumer({
    transport: sqsTransport,
    vipQueueUrl: deps.queues.vipNotificationsUrl,
    standardQueueUrl: deps.queues.standardNotificationsUrl,
    dlqQueueUrl: deps.queues.notificationsDlqUrl,
    maxConsecutiveVipPolls: 4,
    vipWaitTimeSeconds: 0, // Short-poll VIP so standard queue isn't starved/throttled
    standardWaitTimeSeconds: 5,
    visibilityTimeoutSeconds: 30,
    autoExtendVisibility: true,
    concurrency: 8,
    handler: idempotentNotifyHandler,
    logger,
  });

  await priorityNotifications.start();

  const subscriptions: SubscriptionHandle[] = [orderSub, shippingSub];

  return {
    relay,
    subscriptions,
    priorityNotifications,
    async stop(): Promise<void> {
      await priorityNotifications.stop();
      await Promise.all(subscriptions.map((sub) => sub.stop()));
      await relay.stop();
      await bus.close();
    },
  };
}
