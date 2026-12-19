/**
 * Recipe: RabbitMQ Quorum Queues, Priority Queues, Topic/Headers Routing,
 * TTL Bounce-Back Retries, DLQ Remediation & Transactional Outbox Replay
 *
 * Copy this file into your service and supply `amqplib` `ConfirmChannel` instances
 * (using separate channels for publishing vs. priority/quorum/DLQ consumption so
 * `prefetch(1)` never throttles other consumers), a Postgres `Pool`, Redis, and Slack notifier.
 */

import {
  consoleLogger,
  createTxBus,
  NonRetryableError,
  RetryableError,
  type DeadLetterRecord,
  type DlqRemediationWorker,
  type Logger,
  type OutboxMessage,
  type OutboxRelay,
  type ReplayBatchResult,
  type ReplayController,
  type SubscriptionHandle,
  type TxBus,
} from '@txbus/core';
import {
  postgresDeadLetters,
  postgresOutbox,
  withPostgresTransaction,
  type SqlExecutor,
  type SqlPoolLike,
} from '@txbus/adapter-postgres';
import { redisIdempotency, type RedisLikeClient } from '@txbus/adapter-redis';
import {
  assertDelayedRetryQueue,
  assertPriorityQueueTopology,
  assertQuorumQueueTopology,
  assertTopicOrHeadersBindings,
  createPriorityResolver,
  rabbitmqBroker,
  type AmqpConfirmChannelLike,
  type PriorityResolver,
  type RabbitMqBrokerAdapter,
  type RabbitMqSubscribeOptions,
} from '@txbus/adapter-rabbitmq';

export interface RabbitMqDependencies {
  pool: SqlPoolLike;
  redis: RedisLikeClient;
  /** Dedicated ConfirmChannel for publishing to topic exchange (`txbus.events`). */
  publisherChannel: AmqpConfirmChannelLike;
  /** Dedicated ConfirmChannel for headers exchange (`txbus.headers`). */
  headersChannel: AmqpConfirmChannelLike;
  /** Isolated consumer channel for priority queues (`prefetch: 1`). Defaults to `publisherChannel`. */
  priorityChannel?: AmqpConfirmChannelLike;
  /** Isolated consumer channel for quorum queues (`prefetch: 5`). Defaults to `publisherChannel`. */
  quorumChannel?: AmqpConfirmChannelLike;
  /** Isolated consumer channel for DLQ remediation. Defaults to `publisherChannel`. */
  dlqChannel?: AmqpConfirmChannelLike;
  /** Slack alert callback fired when `DlqRemediationWorker` records a new poison message. */
  notifySlack: (record: DeadLetterRecord) => Promise<void>;
  logger?: Logger;
}

export type RabbitMqBrokers = {
  rabbitmq: RabbitMqBrokerAdapter;
  rabbitmqPriority: RabbitMqBrokerAdapter;
  rabbitmqQuorum: RabbitMqBrokerAdapter;
  rabbitmqDlq: RabbitMqBrokerAdapter;
  rabbitmqHeaders: RabbitMqBrokerAdapter;
};

export type RabbitMqBus = TxBus<SqlExecutor, RabbitMqBrokers>;

export interface NotificationEvent {
  userId: string;
  tier: 'vip' | 'standard';
  channel: 'sms' | 'email';
  body: string;
}

export interface RegionalPaymentEvent {
  orderId: string;
  country: string;
  method: string;
  amountCents: number;
}

export interface RabbitMqWorkerHandlers {
  sendSmsOrVipNotification: (event: NotificationEvent, priority?: number) => Promise<void>;
  processRegionalPayment: (event: RegionalPaymentEvent) => Promise<void>;
  recordComplianceAudit: (event: RegionalPaymentEvent) => Promise<void>;
}

export interface RabbitMqWorkersHandle {
  relay: OutboxRelay;
  subscriptions: SubscriptionHandle[];
  dlqWorker: DlqRemediationWorker;
  replay: ReplayController<SqlExecutor>;
  stop(): Promise<void>;
}

/**
 * Builds the `PriorityResolver` that maps AMQP destinations, headers, and account tiers
 * to RabbitMQ `1..10` message priorities before publishing.
 */
export function createNotificationPriorityResolver(): PriorityResolver {
  return createPriorityResolver(
    [
      { destination: 'auth.otp', priority: 10 },
      { destination: 'notify.vip.#', priority: 9 },
      { headers: { tier: 'vip' }, priority: 9 },
      { destination: 'payment.*.*', priority: 7 },
      { destination: 'notify.*.sms', priority: 5 },
      { destination: 'marketing.digest', priority: 1 },
    ],
    {
      defaultPriority: 3,
      minPriority: 1,
      maxPriority: 10,
      respectExplicitPriority: true,
    },
  );
}

/**
 * Explicit topology bootstrapper (helpful in migrations or startup hooks).
 *
 * Invariants enforced to prevent RabbitMQ `406 PRECONDITION_FAILED`:
 * - Every queue's `dlqRoutingKey` matches its own queue name (matching `subscribe()` defaults).
 * - `payments.dlq` is bound on `txbus.dlx` for all three queue routing keys.
 * - Both `notifications.priority` and `payments.processor` bind their own queue name as a
 *   routing key so replayed DLQ messages always route back cleanly.
 */
export async function provisionRabbitMqTopologies(
  topicChannel: AmqpConfirmChannelLike,
  headersChannel: AmqpConfirmChannelLike,
): Promise<void> {
  // 1. Priority queue (x-max-priority: 10) for VIP, SMS, OTP, and digest notifications
  await assertPriorityQueueTopology(topicChannel, {
    queue: 'notifications.priority',
    maxPriority: 10,
    dlxExchange: 'txbus.dlx',
    dlqQueue: 'payments.dlq',
    dlqRoutingKey: 'notifications.priority',
  });
  await assertTopicOrHeadersBindings(topicChannel, {
    queue: 'notifications.priority',
    exchange: 'txbus.events',
    exchangeType: 'topic',
    routingKeys: [
      'notify.*.sms',
      'notify.vip.#',
      'auth.otp',
      'marketing.digest',
      'notifications.priority',
    ],
  });

  // 2. Quorum queue (x-delivery-limit: 3) for regional payments (`payment.<country>.<method>`)
  await assertQuorumQueueTopology(topicChannel, {
    queue: 'payments.processor',
    deliveryLimit: 3,
    dlxExchange: 'txbus.dlx',
    dlqQueue: 'payments.dlq',
    dlqRoutingKey: 'payments.processor',
  });
  await assertTopicOrHeadersBindings(topicChannel, {
    queue: 'payments.processor',
    exchange: 'txbus.events',
    exchangeType: 'topic',
    routingKeys: ['payment.*.*', 'payments.processor'],
  });

  // 3. TTL bounce-back delayed retry queues (1s -> 5s -> 30s)
  for (const delayMs of [1_000, 5_000, 30_000]) {
    await assertDelayedRetryQueue(topicChannel, {
      queue: 'payments.processor',
      delayMs,
      mainExchange: '',
      returnRoutingKey: 'payments.processor',
    });
  }

  // 4. Headers exchange routing (`x-match: 'all'`) for EU card compliance auditing
  await assertQuorumQueueTopology(headersChannel, {
    queue: 'compliance.eu.card',
    deliveryLimit: 3,
    dlxExchange: 'txbus.dlx',
    dlqQueue: 'payments.dlq',
    dlqRoutingKey: 'compliance.eu.card',
  });
  await assertTopicOrHeadersBindings(headersChannel, {
    queue: 'compliance.eu.card',
    exchange: 'txbus.headers',
    exchangeType: 'headers',
    headersMatch: {
      match: 'all',
      headers: {
        region: 'eu',
        method: 'card',
      },
    },
  });
}

/**
 * Creates a `TxBus` wired with isolated publisher/consumer RabbitMQ channels,
 * Topic + Headers routing, Quorum Queues, Priority Queues, Postgres Outbox/DeadLetters,
 * and Redis Idempotency.
 */
export function createRabbitMqBus(deps: RabbitMqDependencies): RabbitMqBus {
  const logger = deps.logger ?? consoleLogger('rabbitmq-bus');
  const priorityResolver = createNotificationPriorityResolver();

  const sharedTopicOpts = {
    exchange: 'txbus.events',
    exchangeType: 'topic' as const,
    dlxExchange: 'txbus.dlx',
    defaultDeliveryLimit: 3, // Quorum Queue x-delivery-limit: 3
    defaultPrefetch: 5,
    defaultPriorityPrefetch: 1, // Keep prefetch=1 on Priority Queues so high-priority jumps queue
    retryDelaysMs: [1_000, 5_000, 30_000],
    priorityResolver,
    logger,
  };

  const rabbitmq = rabbitmqBroker({
    ...sharedTopicOpts,
    channel: deps.publisherChannel,
    name: 'rabbitmq',
  });

  const rabbitmqPriority = rabbitmqBroker({
    ...sharedTopicOpts,
    channel: deps.priorityChannel ?? deps.publisherChannel,
    name: 'rabbitmq-priority',
  });

  const rabbitmqQuorum = rabbitmqBroker({
    ...sharedTopicOpts,
    channel: deps.quorumChannel ?? deps.publisherChannel,
    name: 'rabbitmq-quorum',
  });

  const rabbitmqDlq = rabbitmqBroker({
    ...sharedTopicOpts,
    channel: deps.dlqChannel ?? deps.publisherChannel,
    name: 'rabbitmq-dlq',
  });

  const rabbitmqHeaders = rabbitmqBroker({
    channel: deps.headersChannel,
    name: 'rabbitmq-headers',
    exchange: 'txbus.headers',
    exchangeType: 'headers',
    headersExchange: 'txbus.headers',
    dlxExchange: 'txbus.dlx',
    defaultDeliveryLimit: 3,
    defaultPrefetch: 5,
    logger,
  });

  return createTxBus({
    outbox: postgresOutbox(deps.pool),
    deadLetters: postgresDeadLetters(deps.pool),
    idempotency: redisIdempotency(deps.redis, { keyPrefix: 'rmq:idem:' }),
    brokers: {
      rabbitmq,
      rabbitmqPriority,
      rabbitmqQuorum,
      rabbitmqDlq,
      rabbitmqHeaders,
    },
    routes: {
      'notify.*.sms': 'rabbitmq',
      'notify.vip.#': 'rabbitmq',
      'auth.otp': 'rabbitmq',
      'marketing.digest': 'rabbitmq',
      'payment.*.*': 'rabbitmq',
      'notifications.priority': 'rabbitmqPriority',
      'payments.processor': 'rabbitmqQuorum',
      'payments.dlq': 'rabbitmqDlq',
      'compliance.audit': 'rabbitmqHeaders',
      'compliance.eu.card': 'rabbitmqHeaders',
    },
    defaultBroker: 'rabbitmq',
    defaultSubscribeOptions: {
      idempotencyTtlSeconds: 86_400,
      idempotencyLeaseTtlSeconds: 60, // Short 60s lease avoids 24h lockouts on worker crash
    },
    strictCapabilities: true,
    logger,
  });
}

/**
 * Starts the OutboxRelay, Priority & Quorum consumers, Headers consumer,
 * `DlqRemediationWorker` (persisting to `txbus_dead_letters` + alerting Slack),
 * and returns a `ReplayController` for safe transactional dead-letter replay.
 */
export async function startRabbitMqWorkers(
  bus: RabbitMqBus,
  deps: RabbitMqDependencies,
  handlers: RabbitMqWorkerHandlers,
): Promise<RabbitMqWorkersHandle> {
  const relay = bus.createRelay({ batchSize: 50, pollIntervalMs: 250 });
  relay.start();

  // 1. Priority Queue consumer (`x-max-priority: 10`, `prefetch: 1` on isolated priorityChannel)
  const priorityOpts: RabbitMqSubscribeOptions = {
    queueName: 'notifications.priority',
    priority: { maxPriority: 10 },
    prefetch: 1,
    routingKeys: [
      'notify.*.sms',
      'notify.vip.#',
      'auth.otp',
      'marketing.digest',
      'notifications.priority',
    ],
    dlxExchange: 'txbus.dlx',
    dlqDestination: 'payments.dlq',
    dlqRoutingKey: 'notifications.priority',
    idempotencyTtlSeconds: 86_400,
    idempotencyLeaseTtlSeconds: 60,
  };
  const prioritySub = await bus.subscribe<NotificationEvent>(
    'notifications.priority',
    async (msg) => {
      await handlers.sendSmsOrVipNotification(msg.payload, msg.priority);
    },
    priorityOpts,
  );

  // 2. Quorum Queue consumer (`x-delivery-limit: 3`) with TTL bounce-back retries
  const paymentOpts: RabbitMqSubscribeOptions = {
    queueName: 'payments.processor',
    deliveryLimit: 3,
    prefetch: 5,
    routingKeys: ['payment.*.*', 'payments.processor'],
    retryDelaysMs: [1_000, 5_000, 30_000],
    dlxExchange: 'txbus.dlx',
    dlqDestination: 'payments.dlq',
    dlqRoutingKey: 'payments.processor',
    idempotencyTtlSeconds: 86_400,
    idempotencyLeaseTtlSeconds: 60,
  };
  const paymentSub = await bus.subscribe<RegionalPaymentEvent>(
    'payments.processor',
    async (msg) => {
      if (msg.payload.amountCents <= 0) {
        // Under `bus.subscribe()`, `createRetryAndDlqMiddleware` intercepts `NonRetryableError`
        // and calls `broker.publishToDlq('payments.dlq', ...)` (skipping retries) before acking.
        throw new NonRetryableError('Payment amountCents must be positive');
      }
      try {
        await handlers.processRegionalPayment(msg.payload);
      } catch (err) {
        // Always rethrow NonRetryableError so domain rejections never get wrapped as retryable!
        if (err instanceof NonRetryableError) {
          throw err;
        }
        // Transient error -> bounced through .retry.1000 -> .retry.5000 -> .retry.30000 -> DLX
        throw new RetryableError('Payment processor transient failure', { cause: err });
      }
    },
    paymentOpts,
  );

  // 3. Headers exchange consumer (`x-match: 'all'`)
  const headersOpts: RabbitMqSubscribeOptions = {
    queueName: 'compliance.eu.card',
    deliveryLimit: 3,
    prefetch: 5,
    headersExchange: 'txbus.headers',
    headersMatch: {
      match: 'all',
      headers: {
        region: 'eu',
        method: 'card',
      },
    },
    dlxExchange: 'txbus.dlx',
    dlqDestination: 'payments.dlq',
    dlqRoutingKey: 'compliance.eu.card',
    idempotencyTtlSeconds: 86_400,
    idempotencyLeaseTtlSeconds: 60,
  };
  const complianceSub = await bus.subscribe<RegionalPaymentEvent>(
    'compliance.eu.card',
    async (msg) => {
      await handlers.recordComplianceAudit(msg.payload);
    },
    headersOpts,
  );

  // 4. DLQ Remediation Worker:
  //    Uses `topologyMode: 'classic'` (matching `payments.dlq`'s `{ durable: true }` declaration
  //    to avoid `406 PRECONDITION_FAILED`!) and `defaultOriginalDestination` for safe fallback.
  const dlqSubscribeOptions: RabbitMqSubscribeOptions = {
    topologyMode: 'classic',
    prefetch: 5,
    idempotencyTtlSeconds: 86_400,
    idempotencyLeaseTtlSeconds: 60,
  };
  const dlqWorker = bus.createDlqRemediationWorker({
    broker: bus.brokers.rabbitmqDlq,
    dlqTopic: 'payments.dlq',
    defaultOriginalDestination: 'payments.processor',
    subscribeOptions: dlqSubscribeOptions,
    onAlert: async (record) => {
      await deps.notifySlack(record);
    },
  });
  await dlqWorker.start();

  // 5. Transactional Replay Controller: zero dual-write crash window!
  //    Marks `txbus_dead_letters.status = 'REPLAYED'` and inserts cleaned payload
  //    (stale `x-death` headers stripped, `x-txbus-replayed-from` attached) into `txbus_outbox`.
  const replay = bus.createReplayController((fn) => withPostgresTransaction(deps.pool, fn));

  const subscriptions: SubscriptionHandle[] = [prioritySub, paymentSub, complianceSub];

  return {
    relay,
    subscriptions,
    dlqWorker,
    replay,
    async stop(): Promise<void> {
      await dlqWorker.stop();
      await Promise.all(subscriptions.map((sub) => sub.stop()));
      await relay.stop();
      await bus.close();
    },
  };
}

/**
 * Operational helper showing safe DLQ replay after a bug fix or downstream outage.
 */
export async function replayDeadLettersSafely(
  replay: ReplayController<SqlExecutor>,
  opts: { deadLetterId?: string; originalDestination?: string; limit?: number },
): Promise<OutboxMessage | ReplayBatchResult> {
  if (opts.deadLetterId) {
    return replay.replayOne(opts.deadLetterId, {
      extraHeaders: { 'x-replayed-by': 'oncall-runbook' },
    });
  }
  return replay.replayBatch({
    originalDestination: opts.originalDestination,
    limit: opts.limit ?? 100,
    extraHeaders: { 'x-replayed-by': 'oncall-batch' },
  });
}
