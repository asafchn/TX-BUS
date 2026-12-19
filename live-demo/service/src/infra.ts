import {
  CreateTopicCommand,
  ListSubscriptionsByTopicCommand,
  PublishCommand,
  SNSClient,
  SubscribeCommand,
} from '@aws-sdk/client-sns';
import {
  ChangeMessageVisibilityCommand,
  CreateQueueCommand,
  DeleteMessageCommand,
  GetQueueAttributesCommand,
  ReceiveMessageCommand,
  SendMessageCommand,
  SQSClient,
} from '@aws-sdk/client-sqs';
import {
  formatErrorMessage,
  isRetryableError,
  type BrokerCapabilities,
  type ConsumerHandler,
  type IncomingMessage,
  type Logger,
  type MessageBrokerAdapter,
  type MessageHeaders,
  type OutboxMessage,
  type SubscribeOptions,
  type SubscriptionHandle,
} from '@txbus/core';
import { TXBUS_POSTGRES_MIGRATION_SQL } from '@txbus/adapter-postgres';
import {
  extractRabbitMqDeathInfo,
  type AmqpConfirmChannelLike,
  type AmqpConsumeMessageLike,
} from '@txbus/adapter-rabbitmq';
import { fromAwsSnsClient, fromAwsSqsClient, type SnsTransport, type SqsTransport } from '@txbus/adapter-sqs';
import amqplib from 'amqplib';
import { Redis } from 'ioredis';
import { Kafka, logLevel } from 'kafkajs';
import pg from 'pg';
import type { ReadyStatus } from './types.js';

const { Pool } = pg;

export interface InfraConfig {
  databaseUrl: string;
  redisUrl: string;
  kafkaBrokers: string[];
  rabbitmqUrl: string;
  awsEndpointUrl: string;
  awsRegion: string;
}

export interface SqsTopologyUrls {
  paymentQueueUrl: string;
  shippingQueueUrl: string;
  shippingDlqUrl: string;
  notifyQueueUrl: string;
  analyticsQueueUrl: string;
  orderEventsTopicArn: string;
}

export interface LiveInfra {
  pool: pg.Pool;
  redis: Redis;
  kafka: Kafka;
  sqsClient: SQSClient;
  snsClient: SNSClient;
  sqsTransport: SqsTransport;
  snsTransport: SnsTransport;
  sqsUrls: SqsTopologyUrls;
  rmqConnection: amqplib.ChannelModel;
  rmqPubChannel: AmqpConfirmChannelLike;
  rmqPaymentChannel: AmqpConfirmChannelLike;
  rmqShippingChannel: AmqpConfirmChannelLike;
  rmqAnalyticsChannel: AmqpConfirmChannelLike;
  rmqNotifyChannel: AmqpConfirmChannelLike;
  rmqDlqAdapter: MessageBrokerAdapter;
  checkReady(): Promise<ReadyStatus>;
  close(): Promise<void>;
}

const SCHEMA_SQL = `${TXBUS_POSTGRES_MIGRATION_SQL}
CREATE TABLE IF NOT EXISTS public.demo_orders (
  id TEXT PRIMARY KEY,
  idempotency_key TEXT UNIQUE NOT NULL,
  amount_cents INTEGER NOT NULL,
  tier TEXT NOT NULL,
  status TEXT NOT NULL DEFAULT 'CREATED',
  created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);
CREATE TABLE IF NOT EXISTS public.demo_payments (
  id TEXT PRIMARY KEY,
  order_id TEXT NOT NULL,
  external_idempotency_key TEXT UNIQUE NOT NULL,
  stripe_charge_id TEXT NOT NULL,
  amount_cents INTEGER NOT NULL,
  status TEXT NOT NULL DEFAULT 'CHARGED',
  created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);
CREATE TABLE IF NOT EXISTS public.demo_shipments (
  id TEXT PRIMARY KEY,
  order_id TEXT UNIQUE NOT NULL,
  tracking_code TEXT NOT NULL,
  created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);
CREATE TABLE IF NOT EXISTS public.demo_notifications (
  id TEXT PRIMARY KEY,
  order_id TEXT NOT NULL,
  tier TEXT NOT NULL,
  priority INTEGER NOT NULL DEFAULT 0,
  channel TEXT NOT NULL,
  created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);
CREATE TABLE IF NOT EXISTS public.demo_analytics (
  id TEXT PRIMARY KEY,
  order_id TEXT NOT NULL,
  event_type TEXT NOT NULL,
  amount_cents INTEGER NOT NULL,
  created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);
CREATE TABLE IF NOT EXISTS public.demo_fraud_checks (
  id TEXT PRIMARY KEY,
  order_id TEXT UNIQUE NOT NULL,
  risk_score INTEGER NOT NULL,
  decision TEXT NOT NULL,
  created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);
CREATE TABLE IF NOT EXISTS public.demo_inventory (
  sku TEXT PRIMARY KEY,
  reserved INTEGER NOT NULL DEFAULT 0,
  updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);
CREATE TABLE IF NOT EXISTS public.demo_audit_log (
  id TEXT PRIMARY KEY,
  order_id TEXT NOT NULL,
  actor TEXT NOT NULL,
  action TEXT NOT NULL,
  created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);
`;

async function sleep(ms: number): Promise<void> {
  await new Promise((resolve) => setTimeout(resolve, ms));
}

async function retry<T>(
  label: string,
  fn: () => Promise<T>,
  logger: Logger,
  maxAttempts = 25,
  delayMs = 1000,
): Promise<T> {
  let lastErr: unknown;
  for (let attempt = 1; attempt <= maxAttempts; attempt += 1) {
    try {
      return await fn();
    } catch (err) {
      lastErr = err;
      logger.warn(`Waiting for ${label} (attempt ${attempt}/${maxAttempts})`, {
        error: formatErrorMessage(err),
      });
      if (attempt < maxAttempts) {
        await sleep(delayMs);
      }
    }
  }
  throw lastErr;
}

export function loadInfraConfig(): InfraConfig {
  const kafkaRaw = process.env['KAFKA_BROKERS'] ?? 'redpanda:9092';
  return {
    databaseUrl: process.env['DATABASE_URL'] ?? 'postgres://txbus:txbus@postgres:5432/txbus',
    redisUrl: process.env['REDIS_URL'] ?? 'redis://redis:6379',
    kafkaBrokers: kafkaRaw
      .split(',')
      .map((s) => s.trim())
      .filter((s) => s.length > 0),
    rabbitmqUrl: process.env['RABBITMQ_URL'] ?? 'amqp://txbus:txbus@rabbitmq:5672',
    awsEndpointUrl: process.env['AWS_ENDPOINT_URL'] ?? 'http://localstack:4566',
    awsRegion: process.env['AWS_REGION'] ?? 'us-east-1',
  };
}

async function ensureSqsAndSnsTopology(
  sqs: SQSClient,
  sns: SNSClient,
): Promise<SqsTopologyUrls> {
  const dlqRes = await sqs.send(new CreateQueueCommand({ QueueName: 'shipping-dlq' }));
  const shippingDlqUrl = dlqRes.QueueUrl;
  if (!shippingDlqUrl) {
    throw new Error('Failed to create/resolve shipping-dlq URL');
  }

  const dlqAttrRes = await sqs.send(
    new GetQueueAttributesCommand({
      QueueUrl: shippingDlqUrl,
      AttributeNames: ['QueueArn'],
    }),
  );
  const shippingDlqArn = dlqAttrRes.Attributes?.['QueueArn'];
  if (!shippingDlqArn) {
    throw new Error('Failed to resolve shipping-dlq QueueArn');
  }

  const redrivePolicy = JSON.stringify({
    deadLetterTargetArn: shippingDlqArn,
    maxReceiveCount: '3',
  });

  const createQueue = async (
    name: string,
    attributes: Record<string, string>,
  ): Promise<{ url: string; arn: string }> => {
    const res = await sqs.send(
      new CreateQueueCommand({
        QueueName: name,
        Attributes: attributes,
      }),
    );
    const url = res.QueueUrl;
    if (!url) {
      throw new Error(`Failed to create/resolve queue URL for ${name}`);
    }
    const attrRes = await sqs.send(
      new GetQueueAttributesCommand({
        QueueUrl: url,
        AttributeNames: ['QueueArn'],
      }),
    );
    const arn = attrRes.Attributes?.['QueueArn'];
    if (!arn) {
      throw new Error(`Failed to resolve QueueArn for ${name}`);
    }
    return { url, arn };
  };

  const shipping = await createQueue('shipping-q', {
    VisibilityTimeout: '2',
    RedrivePolicy: redrivePolicy,
  });
  const payment = await createQueue('payment-q', { VisibilityTimeout: '2' });
  const notify = await createQueue('notify-vip-q', { VisibilityTimeout: '2' });
  const analytics = await createQueue('analytics-q', { VisibilityTimeout: '2' });

  const topicRes = await sns.send(new CreateTopicCommand({ Name: 'order-events' }));
  const topicArn = topicRes.TopicArn;
  if (!topicArn) {
    throw new Error('Failed to create/resolve SNS topic order-events');
  }

  const existingSubs = await sns.send(
    new ListSubscriptionsByTopicCommand({ TopicArn: topicArn }),
  );
  const existingEndpoints = new Set(
    (existingSubs.Subscriptions ?? [])
      .map((s) => s.Endpoint)
      .filter((e): e is string => typeof e === 'string'),
  );

  const ensureSub = async (endpointArn: string, eventType: string): Promise<void> => {
    if (existingEndpoints.has(endpointArn)) {
      return;
    }
    await sns.send(
      new SubscribeCommand({
        TopicArn: topicArn,
        Protocol: 'sqs',
        Endpoint: endpointArn,
        Attributes: {
          RawMessageDelivery: 'true',
          FilterPolicy: JSON.stringify({ event_type: [eventType] }),
        },
      }),
    );
  };

  await ensureSub(payment.arn, 'order.created');
  await ensureSub(analytics.arn, 'order.created');
  await ensureSub(shipping.arn, 'payment.ok');
  await ensureSub(notify.arn, 'payment.ok');

  return {
    paymentQueueUrl: payment.url,
    shippingQueueUrl: shipping.url,
    shippingDlqUrl,
    notifyQueueUrl: notify.url,
    analyticsQueueUrl: analytics.url,
    orderEventsTopicArn: topicArn,
  };
}

/**
 * Classic durable queue consumer adapter for RabbitMQ DLQ (`shipping.dlq`).
 * Avoids calling `RabbitMqBrokerAdapter.subscribe()` on a DLQ because
 * `RabbitMqBrokerAdapter` asserts Quorum Queues, whereas `assertQuorumQueueTopology`
 * declares the DLQ as a classic durable queue.
 */
function createRabbitMqClassicDlqAdapter(
  channel: AmqpConfirmChannelLike,
  logger: Logger,
): MessageBrokerAdapter {
  const capabilities: BrokerCapabilities = {
    nativeRetries: false,
    nativeDlq: false,
    priorityQueues: false,
    orderedPartitions: false,
    visibilityExtension: false,
    delayedDelivery: false,
    replayable: false,
  };

  return {
    name: 'rabbitmq-dlq',
    capabilities,
    async publish(_msg: OutboxMessage): Promise<void> {
      throw new Error('rabbitmq-dlq adapter is read-only');
    },
    async subscribe(
      queue: string,
      handler: ConsumerHandler,
      _opts?: SubscribeOptions,
    ): Promise<SubscriptionHandle> {
      await Promise.resolve(channel.prefetch(5));
      await channel.assertQueue(queue, { durable: true });

      const abortController = new AbortController();
      const inFlight = new Set<Promise<void>>();

      const handleRaw = async (rawMsg: AmqpConsumeMessageLike): Promise<void> => {
        const rawHeaders = rawMsg.properties.headers ?? {};
        const headers: MessageHeaders = {};
        for (const [k, v] of Object.entries(rawHeaders)) {
          if (typeof v === 'string' || typeof v === 'number' || typeof v === 'boolean') {
            headers[k] = v;
          }
        }
        const buf = Buffer.isBuffer(rawMsg.content)
          ? rawMsg.content
          : Buffer.from(rawMsg.content);
        const rawPayload = buf.toString('utf8');
        let payload: unknown = rawPayload;
        try {
          payload = JSON.parse(rawPayload) as unknown;
        } catch {
          // Keep raw string
        }

        const deathInfo = extractRabbitMqDeathInfo(rawHeaders);
        const msgId =
          rawMsg.properties.messageId ??
          (typeof headers['x-txbus-message-id'] === 'string'
            ? headers['x-txbus-message-id']
            : String(rawMsg.fields.deliveryTag));
        const idempotencyKey =
          typeof headers['x-txbus-idempotency-key'] === 'string'
            ? headers['x-txbus-idempotency-key']
            : msgId;

        const incoming: IncomingMessage = {
          id: msgId,
          destination: rawMsg.fields.routingKey || queue,
          payload,
          rawPayload,
          headers,
          idempotencyKey,
          correlationId: rawMsg.properties.correlationId,
          attempt: deathInfo?.count ?? 1,
          timestamp: new Date(),
          brokerName: 'rabbitmq',
          metadata: {
            deliveryTag: rawMsg.fields.deliveryTag,
            deathInfo,
            ...(rawHeaders['x-death'] !== undefined ? { 'x-death': rawHeaders['x-death'] } : {}),
          },
        };

        try {
          await handler(incoming, {
            signal: abortController.signal,
            brokerName: 'rabbitmq',
          });
          channel.ack(rawMsg);
        } catch (err) {
          logger.warn('RabbitMQ DLQ remediation handler failed', {
            queue,
            error: formatErrorMessage(err),
          });
          channel.nack(rawMsg, false, isRetryableError(err));
        }
      };

      const { consumerTag } = await channel.consume(queue, (rawMsg) => {
        if (rawMsg === null) {
          return;
        }
        const task = handleRaw(rawMsg).catch(() => {});
        inFlight.add(task);
        void task.finally(() => {
          inFlight.delete(task);
        });
      });

      let stopped = false;
      return {
        async stop(): Promise<void> {
          if (stopped) {
            return;
          }
          stopped = true;
          abortController.abort();
          await channel.cancel(consumerTag);
          if (inFlight.size > 0) {
            await Promise.allSettled(Array.from(inFlight));
          }
        },
      };
    },
    async close(): Promise<void> {
      await channel.close();
    },
  };
}

export async function connectLiveInfra(
  config: InfraConfig,
  logger: Logger,
): Promise<LiveInfra> {
  // 1. PostgreSQL
  const pool = new Pool({ connectionString: config.databaseUrl, max: 20 });
  await retry(
    'postgres',
    async () => {
      await pool.query('SELECT 1');
      await pool.query(SCHEMA_SQL);
    },
    logger,
  );

  // 2. Redis
  const redis = new Redis(config.redisUrl, {
    maxRetriesPerRequest: 3,
    lazyConnect: true,
  });
  await retry(
    'redis',
    async () => {
      if (redis.status === 'wait') {
        await redis.connect();
      }
      await redis.ping();
    },
    logger,
  );

  // 3. Redpanda / Kafka
  const kafka = new Kafka({
    clientId: 'txbus-live-demo',
    brokers: config.kafkaBrokers,
    logLevel: logLevel.WARN,
    retry: {
      initialRetryTime: 300,
      retries: 10,
    },
  });
  await retry(
    'kafka/redpanda',
    async () => {
      const admin = kafka.admin();
      await admin.connect();
      try {
        await admin.createTopics({
          waitForLeaders: true,
          topics: [
            { topic: 'orders.created', numPartitions: 1, replicationFactor: 1 },
            { topic: 'orders.dlq', numPartitions: 1, replicationFactor: 1 },
            { topic: 'order.created', numPartitions: 1, replicationFactor: 1 },
            { topic: 'order.created.dlq', numPartitions: 1, replicationFactor: 1 },
          ],
        });
      } finally {
        await admin.disconnect();
      }
    },
    logger,
  );

  // 4. LocalStack SQS + SNS
  const awsConfig = {
    endpoint: config.awsEndpointUrl,
    region: config.awsRegion,
    credentials: {
      accessKeyId: process.env['AWS_ACCESS_KEY_ID'] ?? 'test',
      secretAccessKey: process.env['AWS_SECRET_ACCESS_KEY'] ?? 'test',
    },
  };
  const sqsClient = new SQSClient(awsConfig);
  const snsClient = new SNSClient(awsConfig);
  const sqsUrls = await retry(
    'localstack sqs+sns',
    () => ensureSqsAndSnsTopology(sqsClient, snsClient),
    logger,
  );

  const sqsTransport = fromAwsSqsClient(sqsClient, {
    SendMessageCommand,
    ReceiveMessageCommand,
    DeleteMessageCommand,
    ChangeMessageVisibilityCommand,
  });
  const snsTransport = fromAwsSnsClient(snsClient, {
    PublishCommand,
  });

  // 5. RabbitMQ
  const rmqConnection = await retry(
    'rabbitmq',
    () => amqplib.connect(config.rabbitmqUrl),
    logger,
  );
  const createChannel = async (): Promise<AmqpConfirmChannelLike> => {
    const ch = await rmqConnection.createConfirmChannel();
    return ch as unknown as AmqpConfirmChannelLike;
  };
  const rmqPubChannel = await createChannel();
  const rmqPaymentChannel = await createChannel();
  const rmqShippingChannel = await createChannel();
  const rmqAnalyticsChannel = await createChannel();
  const rmqNotifyChannel = await createChannel();
  const rmqDlqChannel = await createChannel();
  const rmqDlqAdapter = createRabbitMqClassicDlqAdapter(rmqDlqChannel, logger);

  const checkReady = async (): Promise<ReadyStatus> => {
    const withTimeout = async (fn: () => Promise<boolean>): Promise<boolean> => {
      try {
        return await Promise.race([
          fn(),
          new Promise<boolean>((resolve) => setTimeout(() => resolve(false), 1500)),
        ]);
      } catch {
        return false;
      }
    };

    const [postgresOk, redisOk, kafkaOk, sqsOk, rabbitmqOk] = await Promise.all([
      withTimeout(async () => {
        await pool.query('SELECT 1');
        return true;
      }),
      withTimeout(async () => (await redis.ping()) === 'PONG'),
      withTimeout(async () => {
        const admin = kafka.admin();
        await admin.connect();
        try {
          await admin.fetchTopicMetadata({ topics: ['orders.created'] });
          return true;
        } finally {
          await admin.disconnect();
        }
      }),
      withTimeout(async () => {
        await sqsClient.send(
          new GetQueueAttributesCommand({
            QueueUrl: sqsUrls.shippingQueueUrl,
            AttributeNames: ['QueueArn'],
          }),
        );
        return true;
      }),
      withTimeout(async () => {
        await rmqPubChannel.assertExchange('txbus.events', 'topic', { durable: true });
        return true;
      }),
    ]);

    return {
      postgres: postgresOk,
      redis: redisOk,
      kafka: kafkaOk,
      sqs: sqsOk,
      rabbitmq: rabbitmqOk,
    };
  };

  const close = async (): Promise<void> => {
    await Promise.allSettled([
      rmqPubChannel.close(),
      rmqPaymentChannel.close(),
      rmqShippingChannel.close(),
      rmqAnalyticsChannel.close(),
      rmqNotifyChannel.close(),
      rmqDlqChannel.close(),
      rmqConnection.close(),
      redis.quit(),
      pool.end(),
    ]);
    sqsClient.destroy();
    snsClient.destroy();
  };

  return {
    pool,
    redis,
    kafka,
    sqsClient,
    snsClient,
    sqsTransport,
    snsTransport,
    sqsUrls,
    rmqConnection,
    rmqPubChannel,
    rmqPaymentChannel,
    rmqShippingChannel,
    rmqAnalyticsChannel,
    rmqNotifyChannel,
    rmqDlqAdapter,
    checkReady,
    close,
  };
}
