import { randomUUID } from 'node:crypto';
import {
  BrokerCapabilityError,
  RoutingError,
  type BrokerCapabilities,
  type ConsumerHandler,
  type MessageBrokerAdapter,
  type MessageHeaders,
  type OutboxMessage,
  type SubscribeOptions,
  type SubscriptionHandle,
} from '@txbus/core';
import {
  assertFiniteInt,
  createConcurrencyLimiter,
  encodeMessageAttributes,
  serializePayload,
} from './internal.js';
import type { SnsPublishResult, SnsTransport } from './sqs-types.js';

export interface SnsFanoutPublisherOptions {
  transport: SnsTransport;
  name?: string;
  topicArns?: Record<string, string>;
  resolveTopicArn?: (destination: string) => string;
  defaultFilterAttributes?: MessageHeaders;
  publishBatchConcurrency?: number;
}

export interface PublishToSnsTopicOptions {
  destination: string;
  payload: unknown;
  attributes?: MessageHeaders;
  subject?: string;
  partitionKey?: string;
  idempotencyKey?: string;
  correlationId?: string;
}

/**
 * Publishes domain events (e.g., `payment.ok`) to AWS SNS topics with
 * `MessageAttributes` suitable for SNS subscription filter policies, enabling
 * fan-out to multiple independent downstream SQS queues.
 */
export class SnsFanoutPublisher implements MessageBrokerAdapter {
  readonly name: string;
  readonly capabilities: BrokerCapabilities = {
    nativeRetries: false,
    nativeDlq: false,
    priorityQueues: false,
    orderedPartitions: false,
    visibilityExtension: false,
    delayedDelivery: false,
    replayable: false,
  };

  private readonly transport: SnsTransport;
  private readonly topicArns?: Record<string, string>;
  private readonly resolveTopicArnFn?: (destination: string) => string;
  private readonly defaultFilterAttributes: MessageHeaders;
  private readonly publishBatchConcurrency: number;

  constructor(options: SnsFanoutPublisherOptions) {
    this.transport = options.transport;
    this.name = options.name ?? 'sns';
    this.topicArns = options.topicArns;
    this.resolveTopicArnFn = options.resolveTopicArn;
    this.defaultFilterAttributes = options.defaultFilterAttributes ?? {};
    this.publishBatchConcurrency = assertFiniteInt(
      'publishBatchConcurrency',
      options.publishBatchConcurrency,
      10,
      1,
    );
  }

  private resolveArn(destination: string): string {
    if (destination.startsWith('arn:aws:sns:')) {
      return destination;
    }
    const mapped = this.topicArns?.[destination];
    if (mapped) {
      return mapped;
    }
    if (this.resolveTopicArnFn) {
      return this.resolveTopicArnFn(destination);
    }
    throw new RoutingError(
      destination,
      `No SNS topic ARN configured for destination "${destination}"`,
    );
  }

  async publishWithResult(msg: OutboxMessage): Promise<SnsPublishResult> {
    const topicArn = this.resolveArn(msg.destination);
    const isFifo = topicArn.endsWith('.fifo');

    const mergedHeaders: MessageHeaders = {
      ...this.defaultFilterAttributes,
      ...msg.headers,
    };

    const messageAttributes = encodeMessageAttributes(mergedHeaders, {
      event_type: mergedHeaders['event_type'] ?? msg.destination,
      txbus_id: msg.id,
      txbus_idempotency_key: msg.idempotencyKey,
      txbus_correlation_id: msg.correlationId,
    });

    return this.transport.publish({
      TopicArn: topicArn,
      Message: serializePayload(msg.payload),
      MessageAttributes: messageAttributes,
      ...(isFifo
        ? {
            MessageGroupId: msg.partitionKey ?? 'default',
            MessageDeduplicationId: msg.idempotencyKey || msg.id,
          }
        : {}),
    });
  }

  async publishEvent(opts: PublishToSnsTopicOptions): Promise<SnsPublishResult> {
    const topicArn = this.resolveArn(opts.destination);
    const isFifo = topicArn.endsWith('.fifo');
    const mergedHeaders: MessageHeaders = {
      ...this.defaultFilterAttributes,
      ...opts.attributes,
    };

    const messageAttributes = encodeMessageAttributes(mergedHeaders, {
      event_type: mergedHeaders['event_type'] ?? opts.destination,
      txbus_idempotency_key: opts.idempotencyKey,
      txbus_correlation_id: opts.correlationId,
    });

    const dedupId = opts.idempotencyKey ?? opts.correlationId;

    return this.transport.publish({
      TopicArn: topicArn,
      Message: serializePayload(opts.payload),
      ...(opts.subject !== undefined ? { Subject: opts.subject } : {}),
      MessageAttributes: messageAttributes,
      ...(isFifo
        ? {
            MessageGroupId: opts.partitionKey ?? 'default',
            MessageDeduplicationId: dedupId ?? randomUUID(),
          }
        : {}),
    });
  }

  async publish(msg: OutboxMessage): Promise<void> {
    await this.publishWithResult(msg);
  }

  async publishBatch(msgs: OutboxMessage[]): Promise<void> {
    if (msgs.length === 0) {
      return;
    }

    const limit = createConcurrencyLimiter(this.publishBatchConcurrency);
    const fifoChains = new Map<string, Promise<void>>();
    const tasks: Array<Promise<void>> = [];

    for (const msg of msgs) {
      const topicArn = this.resolveArn(msg.destination);
      if (topicArn.endsWith('.fifo')) {
        const groupId = msg.partitionKey ?? 'default';
        const chainKey = `${topicArn}\0${groupId}`;
        const prev = fifoChains.get(chainKey);
        const nextChain = prev
          ? prev.then(() => limit(() => this.publish(msg)))
          : limit(() => this.publish(msg));
        fifoChains.set(chainKey, nextChain);
        tasks.push(nextChain);
      } else {
        tasks.push(limit(() => this.publish(msg)));
      }
    }

    await Promise.all(tasks);
  }

  async subscribe(
    _topic: string,
    _handler: ConsumerHandler,
    _opts?: SubscribeOptions,
  ): Promise<SubscriptionHandle> {
    throw new BrokerCapabilityError(
      this.name,
      'subscribe',
      'SNS is a publish-only fan-out topic; subscribe via SQS queues attached to the SNS topic',
    );
  }
}
