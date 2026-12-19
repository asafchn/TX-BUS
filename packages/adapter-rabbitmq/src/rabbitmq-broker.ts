import {
  formatErrorMessage,
  isRetryableError,
  noopLogger,
  PoisonMessageError,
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
import {
  extractRabbitMqDeathInfo,
  type AmqpConfirmChannelLike,
  type AmqpConsumeMessageLike,
  type AmqpPublishOptions,
} from './amqp-types.js';
import type { PriorityResolver } from './priority.js';
import {
  assertDelayedRetryQueue,
  assertPriorityQueueTopology,
  assertQuorumQueueTopology,
  assertTopicOrHeadersBindings,
  DEFAULT_DELIVERY_LIMIT,
} from './topology.js';

export const DEFAULT_RABBITMQ_EXCHANGE = 'txbus.events';
export const DEFAULT_RABBITMQ_PREFETCH = 5;
export const DEFAULT_RABBITMQ_PRIORITY_PREFETCH = 1;
const DEFAULT_PRIORITY_RETRY_DELAYS_MS = [1000, 5000, 30_000] as const;
const DEFAULT_DELAY_GRANULARITY_MS = 1000;
const MAX_LAST_ERROR_LENGTH = 1024;
const MAX_AMQP_PRIORITY = 255;

export type RabbitMqTopologyMode = 'quorum' | 'priority' | 'classic' | 'existing';
export type RabbitMqJsonParseMode = 'strict' | 'lenient';

export interface RabbitMqBrokerOptions {
  /** Pre-created AMQP confirm channel compatible with `amqplib`'s `ConfirmChannel`. */
  channel: AmqpConfirmChannelLike;
  /** Broker identifier placed on delivered `IncomingMessage.brokerName` (default: `'rabbitmq'`). */
  name?: string;
  /** Exchange used when `publishMode` is `'exchange'` (default: `'txbus.events'`). */
  exchange?: string;
  /** Exchange type for `exchange` (default: `'topic'`). */
  exchangeType?: 'topic' | 'direct' | 'headers' | 'fanout';
  /** Dedicated exchange used for `headersMatch` bindings when `exchangeType !== 'headers'`. */
  headersExchange?: string;
  /** Publish to an exchange (default) or directly to a queue via `sendToQueue`. */
  publishMode?: 'exchange' | 'queue';
  /** Automatically assert the main exchange before publishing (default: `true`). */
  autoAssertExchange?: boolean;
  /** Optional explicit dead-letter exchange name (defaults to `<queue>.dlx`). */
  dlxExchange?: string;
  /** Default Quorum Queue `x-delivery-limit` (default: `3`). */
  defaultDeliveryLimit?: number;
  /** Default consumer prefetch for standard queues (default: `5`). */
  defaultPrefetch?: number;
  /** Default consumer prefetch for priority queues (default: `1`). */
  defaultPriorityPrefetch?: number;
  /**
   * Optional TTL bounce-back retry delays in milliseconds (e.g. `[1000, 5000, 30000]`).
   * When configured, transient failures are published to `<queue>.retry.<delayMs>`
   * with `x-txbus-retry-count` and only acked after `waitForConfirms()`.
   */
  retryDelaysMs?: number[];
  /** Optional priority resolver invoked during `publish()` when assigning message priority. */
  priorityResolver?: PriorityResolver;
  /** Default JSON parsing behavior for incoming messages (defaults to `'strict'`, or `'lenient'` for `'classic'`/`'existing'` topologies). */
  jsonParseMode?: RabbitMqJsonParseMode;
  /** Coarse bucket size in ms for quantizing dynamic `delayMs` queues (default: `1000`). */
  delayGranularityMs?: number;
  /** Structured logger (default: `noopLogger`). */
  logger?: Logger;
}

export interface RabbitMqSubscribeOptions extends SubscribeOptions {
  /** Override Quorum Queue `x-delivery-limit` for this subscription. */
  deliveryLimit?: number;
  /** Override dead-letter exchange for this subscription. */
  dlxExchange?: string;
  /** Override dead-letter routing key for this subscription (defaults to queue name). */
  dlqRoutingKey?: string;
  /** Override TTL bounce-back retry delays for this subscription. */
  retryDelaysMs?: number[];
  /** Override queue name (defaults to `topic` or `<topic>.<consumerGroup>`). */
  queueName?: string;
  /** Override queue topology setup (`'existing'` skips queue/DLX assertions; `'classic'` asserts `{ durable: true }`). */
  topologyMode?: RabbitMqTopologyMode;
  /** Override exchange used for topic bindings. */
  exchange?: string;
  /** Override headers exchange used for `headersMatch` bindings. */
  headersExchange?: string;
  /** Override JSON parse behavior for this subscription. */
  jsonParseMode?: RabbitMqJsonParseMode;
}

function sanitizeHeaders(headers: MessageHeaders): Record<string, unknown> {
  const clean: Record<string, unknown> = {};
  for (const [key, value] of Object.entries(headers)) {
    if (value !== undefined) {
      clean[key] = value;
    }
  }
  return clean;
}

function normalizeIncomingHeaders(
  rawHeaders: Record<string, unknown> | undefined,
): MessageHeaders {
  const normalized: MessageHeaders = {};
  if (!rawHeaders) {
    return normalized;
  }
  for (const [key, value] of Object.entries(rawHeaders)) {
    if (
      typeof value === 'string' ||
      typeof value === 'number' ||
      typeof value === 'boolean'
    ) {
      normalized[key] = value;
    } else if (typeof value === 'bigint') {
      normalized[key] = Number(value);
    } else if (Buffer.isBuffer(value)) {
      normalized[key] = value.toString('utf8');
    } else if (value instanceof Uint8Array) {
      normalized[key] = Buffer.from(value).toString('utf8');
    }
  }
  return normalized;
}

function isJsonContentType(contentType: string | undefined): boolean {
  if (!contentType) {
    return true;
  }
  return contentType.toLowerCase().includes('json');
}

function decodePayload(
  content: Buffer | Uint8Array,
  contentType: string | undefined,
  parseMode: RabbitMqJsonParseMode,
): { rawPayload: string; payload: unknown } {
  const buf = Buffer.isBuffer(content) ? content : Buffer.from(content);
  const rawPayload = buf.toString('utf8');
  const expectJson = isJsonContentType(contentType);

  if (rawPayload.length === 0) {
    if (parseMode === 'strict' && expectJson) {
      throw new SyntaxError('Empty payload is not valid JSON');
    }
    return { rawPayload, payload: undefined };
  }

  try {
    return { rawPayload, payload: JSON.parse(rawPayload) as unknown };
  } catch (err) {
    if (parseMode === 'strict' && expectJson) {
      throw err;
    }
    return { rawPayload, payload: rawPayload };
  }
}

function serializeBody(payload: unknown, rawPayload?: string | Uint8Array): Buffer {
  if (rawPayload !== undefined) {
    if (typeof rawPayload === 'string') {
      return Buffer.from(rawPayload, 'utf8');
    }
    return Buffer.isBuffer(rawPayload) ? rawPayload : Buffer.from(rawPayload);
  }
  return Buffer.from(JSON.stringify(payload ?? null), 'utf8');
}

function parseTimestamp(rawTimestamp: number | undefined): Date {
  if (typeof rawTimestamp !== 'number' || !Number.isFinite(rawTimestamp)) {
    return new Date();
  }
  // AMQP timestamps are typically Unix seconds; support ms if already >= 1e12.
  const ms = rawTimestamp >= 1_000_000_000_000 ? rawTimestamp : rawTimestamp * 1000;
  return new Date(ms);
}

function getHeaderNumber(headers: Record<string, unknown> | undefined, key: string): number {
  const value = headers?.[key];
  if (typeof value === 'number' && Number.isFinite(value)) {
    return value;
  }
  if (typeof value === 'bigint') {
    return Number(value);
  }
  return 0;
}

function clampAmqpPriority(priority: number | undefined): number | undefined {
  if (priority === undefined) {
    return undefined;
  }
  if (!Number.isFinite(priority)) {
    throw new RangeError(`AMQP message priority must be finite (received ${String(priority)})`);
  }
  return Math.min(MAX_AMQP_PRIORITY, Math.max(0, Math.trunc(priority)));
}

function truncateError(err: unknown): string {
  const msg = formatErrorMessage(err);
  return msg.length > MAX_LAST_ERROR_LENGTH ? msg.slice(0, MAX_LAST_ERROR_LENGTH) : msg;
}

function buildBoundedPriorityRetryDelays(maxRetries: number): number[] | undefined {
  if (maxRetries <= 0) {
    return undefined;
  }
  return Array.from(
    { length: maxRetries },
    (_, index) => DEFAULT_PRIORITY_RETRY_DELAYS_MS[index] ?? 30_000,
  );
}

/**
 * RabbitMQ implementation of `MessageBrokerAdapter` with publisher confirms,
 * backpressure handling, Quorum Queue defaults, bounded Priority Queues,
 * Topic/Headers bindings, strict ack-last delivery semantics, and TTL bounce-back retries.
 */
export class RabbitMqBrokerAdapter implements MessageBrokerAdapter {
  readonly name: string;
  readonly capabilities: BrokerCapabilities = {
    nativeRetries: true,
    nativeDlq: true,
    priorityQueues: true,
    orderedPartitions: false,
    visibilityExtension: false,
    delayedDelivery: true,
    replayable: false,
  };

  private readonly channel: AmqpConfirmChannelLike;
  private readonly exchange: string;
  private readonly exchangeType: 'topic' | 'direct' | 'headers' | 'fanout';
  private readonly headersExchange?: string;
  private readonly publishMode: 'exchange' | 'queue';
  private readonly autoAssertExchange: boolean;
  private readonly dlxExchange?: string;
  private readonly defaultDeliveryLimit: number;
  private readonly defaultPrefetch: number;
  private readonly defaultPriorityPrefetch: number;
  private readonly retryDelaysMs?: number[];
  private readonly priorityResolver?: PriorityResolver;
  private readonly jsonParseMode?: RabbitMqJsonParseMode;
  private readonly delayGranularityMs: number;
  private readonly logger: Logger;

  private mainExchangeAsserted = false;
  private closed = false;
  private channelHealthy = true;
  private closePromise?: Promise<void>;
  private subscribeMutex: Promise<void> = Promise.resolve();
  private readonly assertedDlqQueues = new Set<string>();
  private readonly activeSubscriptions = new Set<SubscriptionHandle>();

  constructor(options: RabbitMqBrokerOptions) {
    this.channel = options.channel;
    this.name = options.name ?? 'rabbitmq';
    this.exchange = options.exchange ?? DEFAULT_RABBITMQ_EXCHANGE;
    this.exchangeType = options.exchangeType ?? 'topic';
    this.headersExchange = options.headersExchange;
    this.publishMode = options.publishMode ?? 'exchange';
    this.autoAssertExchange = options.autoAssertExchange ?? true;
    this.dlxExchange = options.dlxExchange;
    this.defaultDeliveryLimit = options.defaultDeliveryLimit ?? DEFAULT_DELIVERY_LIMIT;
    this.defaultPrefetch = options.defaultPrefetch ?? DEFAULT_RABBITMQ_PREFETCH;
    this.defaultPriorityPrefetch =
      options.defaultPriorityPrefetch ?? DEFAULT_RABBITMQ_PRIORITY_PREFETCH;
    this.retryDelaysMs = options.retryDelaysMs;
    this.priorityResolver = options.priorityResolver;
    this.jsonParseMode = options.jsonParseMode;
    this.delayGranularityMs = options.delayGranularityMs ?? DEFAULT_DELAY_GRANULARITY_MS;
    if (!Number.isInteger(this.delayGranularityMs) || this.delayGranularityMs < 1) {
      throw new RangeError(
        `delayGranularityMs must be a positive integer >= 1 (received ${String(this.delayGranularityMs)})`,
      );
    }
    this.logger = options.logger ?? noopLogger;

    if (this.channel.on) {
      this.channel.on('close', () => {
        this.channelHealthy = false;
        if (!this.closed) {
          this.logger.warn('RabbitMQ AMQP channel closed unexpectedly', {
            broker: this.name,
          });
        }
      });
      this.channel.on('error', (err) => {
        this.channelHealthy = false;
        this.logger.error('RabbitMQ AMQP channel emitted error', {
          broker: this.name,
          error: formatErrorMessage(err),
        });
      });
    }
  }

  private async runWithSubscribeLock<T>(fn: () => Promise<T>): Promise<T> {
    const previous = this.subscribeMutex;
    let release!: () => void;
    this.subscribeMutex = new Promise<void>((resolve) => {
      release = resolve;
    });

    await previous;
    try {
      return await fn();
    } finally {
      release();
    }
  }

  private async writeWithBackpressure(writeFn: () => boolean): Promise<void> {
    const ok = writeFn();
    if (ok) {
      return;
    }

    const ch = this.channel;
    if (!ch.once) {
      return;
    }

    await new Promise<void>((resolve, reject) => {
      const cleanup = (): void => {
        const remove = ch.off?.bind(ch) ?? ch.removeListener?.bind(ch);
        if (remove) {
          remove('drain', onDrain);
          remove('close', onClose);
          remove('error', onError);
        }
      };
      const onDrain = (): void => {
        cleanup();
        resolve();
      };
      const onClose = (): void => {
        cleanup();
        reject(new Error('RabbitMQ channel closed while waiting for backpressure drain'));
      };
      const onError = (err: unknown): void => {
        cleanup();
        reject(err instanceof Error ? err : new Error(formatErrorMessage(err)));
      };

      ch.once!('drain', onDrain);
      ch.once!('close', onClose);
      ch.once!('error', onError);
    });
  }

  private async ensureMainExchange(): Promise<void> {
    if (this.mainExchangeAsserted || !this.autoAssertExchange || this.publishMode === 'queue') {
      return;
    }
    await this.channel.assertExchange(this.exchange, this.exchangeType, { durable: true });
    this.mainExchangeAsserted = true;
  }

  private buildPublishOptions(msg: OutboxMessage): {
    body: Buffer;
    options: AmqpPublishOptions;
  } {
    const resolvedPriority = clampAmqpPriority(
      this.priorityResolver
        ? this.priorityResolver({
            destination: msg.destination,
            payload: msg.payload,
            headers: msg.headers,
            priority: msg.priority,
          })
        : msg.priority,
    );

    const headers = sanitizeHeaders(msg.headers);
    headers['x-txbus-idempotency-key'] = msg.idempotencyKey;
    headers['x-txbus-message-id'] = msg.id;

    if (headers['x-txbus-original-destination'] === undefined) {
      headers['x-txbus-original-destination'] = msg.destination;
    }
    if (headers['x-txbus-original-occurred-at'] === undefined) {
      headers['x-txbus-original-occurred-at'] = msg.createdAt.toISOString();
    }
    if (msg.correlationId !== undefined && headers['x-correlation-id'] === undefined) {
      headers['x-correlation-id'] = msg.correlationId;
    }
    if (msg.causationId !== undefined && headers['x-causation-id'] === undefined) {
      headers['x-causation-id'] = msg.causationId;
    }
    if (msg.partitionKey !== undefined && headers['x-txbus-partition-key'] === undefined) {
      headers['x-txbus-partition-key'] = msg.partitionKey;
    }

    const body = Buffer.from(JSON.stringify(msg.payload ?? null), 'utf8');
    const options: AmqpPublishOptions = {
      persistent: true,
      contentType: 'application/json',
      messageId: msg.id,
      ...(msg.correlationId !== undefined ? { correlationId: msg.correlationId } : {}),
      ...(resolvedPriority !== undefined ? { priority: resolvedPriority } : {}),
      timestamp: Math.floor(msg.createdAt.getTime() / 1000),
      headers,
    };

    return { body, options };
  }

  private async dispatchMessage(msg: OutboxMessage): Promise<void> {
    const { body, options } = this.buildPublishOptions(msg);

    if (msg.delayMs !== undefined && msg.delayMs > 0) {
      const targetAtMs = msg.createdAt.getTime() + msg.delayMs;
      const remainingDelayMs = Math.max(0, Math.trunc(targetAtMs - Date.now()));

      if (remainingDelayMs > 0) {
        const bucketMs =
          Math.ceil(remainingDelayMs / this.delayGranularityMs) * this.delayGranularityMs;
        const targetExchange = this.publishMode === 'queue' ? '' : this.exchange;
        if (this.publishMode === 'exchange') {
          await this.ensureMainExchange();
        }
        const delayTopology = await assertDelayedRetryQueue(this.channel, {
          queue: msg.destination,
          delayMs: bucketMs,
          mainExchange: targetExchange,
          returnRoutingKey: msg.destination,
          retryQueueName: `${msg.destination}.delay.${bucketMs}`,
          expiresMs: Math.max(bucketMs + 60_000, bucketMs * 2),
        });
        await this.writeWithBackpressure(() =>
          this.channel.sendToQueue(delayTopology.retryQueue, body, options),
        );
        return;
      }
    }

    if (this.publishMode === 'queue') {
      await this.writeWithBackpressure(() =>
        this.channel.sendToQueue(msg.destination, body, options),
      );
      return;
    }

    await this.ensureMainExchange();
    await this.writeWithBackpressure(() =>
      this.channel.publish(this.exchange, msg.destination, body, options),
    );
  }

  /**
   * Publishes a message with `persistent: true` and waits for RabbitMQ publisher
   * confirms before resolving so outbox relays never mark unconfirmed events published.
   */
  async publish(msg: OutboxMessage): Promise<void> {
    await this.dispatchMessage(msg);
    await this.channel.waitForConfirms();
  }

  /**
   * Publishes a batch of messages and awaits broker publisher confirms for the batch.
   */
  async publishBatch(msgs: OutboxMessage[]): Promise<void> {
    if (msgs.length === 0) {
      return;
    }
    for (const msg of msgs) {
      await this.dispatchMessage(msg);
    }
    await this.channel.waitForConfirms();
  }

  /**
   * Subscribes to a RabbitMQ queue (Quorum Queue by default, or Priority Queue when
   * `opts.priority` is provided), enforces low prefetch defaults, binds Topic/Headers
   * patterns, and acks strictly after the handler completes.
   */
  async subscribe(
    topic: string,
    handler: ConsumerHandler,
    opts?: RabbitMqSubscribeOptions,
  ): Promise<SubscriptionHandle> {
    const queue =
      opts?.queueName ??
      (opts?.consumerGroup && opts.consumerGroup !== topic
        ? `${topic}.${opts.consumerGroup}`
        : topic);

    const topologyMode: RabbitMqTopologyMode =
      opts?.topologyMode ?? (opts?.priority !== undefined ? 'priority' : 'quorum');
    const isPriority = topologyMode === 'priority' || opts?.priority !== undefined;
    const prefetch =
      opts?.prefetch ??
      (isPriority ? this.defaultPriorityPrefetch : this.defaultPrefetch);

    const defaultParseMode: RabbitMqJsonParseMode =
      topologyMode === 'existing' || topologyMode === 'classic' ? 'lenient' : 'strict';
    const parseMode = opts?.jsonParseMode ?? this.jsonParseMode ?? defaultParseMode;

    const dlxExchange = opts?.dlxExchange ?? this.dlxExchange ?? `${queue}.dlx`;
    const dlqQueue = opts?.dlqDestination ?? `${queue}.dlq`;
    const dlqRoutingKey = opts?.dlqRoutingKey ?? queue;

    const explicitRetryDelays = opts?.retryDelaysMs ?? this.retryDelaysMs;
    const retryDelaysMs =
      explicitRetryDelays ??
      (isPriority
        ? buildBoundedPriorityRetryDelays(opts?.maxRetries ?? 3)
        : undefined);

    const assertedRetryQueues = new Map<number, string>();
    const abortController = new AbortController();
    const inFlight = new Set<Promise<void>>();
    let stopped = false;
    let brokerCancelled = false;
    let stopPromise: Promise<void> | undefined;

    const processMessage = async (rawMsg: AmqpConsumeMessageLike): Promise<void> => {
      const rawHeaders = rawMsg.properties.headers;
      const headers = normalizeIncomingHeaders(rawHeaders);
      const deathInfo = extractRabbitMqDeathInfo(rawHeaders);

      if (deathInfo) {
        if (headers['x-txbus-death-count'] === undefined) {
          headers['x-txbus-death-count'] = deathInfo.totalCount;
        }
        if (headers['x-txbus-dlq-reason'] === undefined) {
          headers['x-txbus-dlq-reason'] = deathInfo.reason;
        }
        if (headers['x-txbus-original-destination'] === undefined) {
          const origDest = deathInfo.routingKeys?.[0] || deathInfo.queue;
          if (origDest) {
            headers['x-txbus-original-destination'] = origDest;
          }
        }
      }

      let rawPayload: string;
      let payload: unknown;
      try {
        ({ rawPayload, payload } = decodePayload(
          rawMsg.content,
          rawMsg.properties.contentType,
          parseMode,
        ));
      } catch (parseErr) {
        this.logger.warn('Dropping malformed JSON RabbitMQ message to DLX', {
          queue,
          deliveryTag: rawMsg.fields.deliveryTag,
          error: formatErrorMessage(parseErr),
        });
        this.channel.nack(rawMsg, false, false);
        return;
      }

      const retryCount = getHeaderNumber(rawHeaders, 'x-txbus-retry-count');
      const quorumDeliveryCount = getHeaderNumber(rawHeaders, 'x-delivery-count');
      const redeliveryBaseline =
        quorumDeliveryCount > 0 ? quorumDeliveryCount : rawMsg.fields.redelivered ? 1 : 0;
      const attempt = 1 + retryCount + (retryCount === 0 ? redeliveryBaseline : 0);

      const id =
        rawMsg.properties.messageId ??
        (typeof headers['x-txbus-message-id'] === 'string'
          ? headers['x-txbus-message-id']
          : String(rawMsg.fields.deliveryTag));
      const idempotencyKey =
        typeof headers['x-txbus-idempotency-key'] === 'string'
          ? headers['x-txbus-idempotency-key']
          : id;
      const correlationId =
        rawMsg.properties.correlationId ??
        (typeof headers['x-correlation-id'] === 'string'
          ? headers['x-correlation-id']
          : undefined);
      const originalDestination =
        typeof headers['x-txbus-original-destination'] === 'string' &&
        headers['x-txbus-original-destination'].length > 0
          ? headers['x-txbus-original-destination']
          : undefined;

      const timestamp =
        typeof headers['x-txbus-original-occurred-at'] === 'string'
          ? new Date(headers['x-txbus-original-occurred-at'])
          : parseTimestamp(rawMsg.properties.timestamp);

      const incoming: IncomingMessage = {
        id,
        destination: originalDestination ?? (rawMsg.fields.routingKey || topic),
        payload,
        rawPayload,
        headers,
        ...(typeof headers['x-txbus-partition-key'] === 'string'
          ? { partitionKey: headers['x-txbus-partition-key'] }
          : {}),
        ...(rawMsg.properties.priority !== undefined
          ? { priority: rawMsg.properties.priority }
          : {}),
        idempotencyKey,
        ...(correlationId !== undefined ? { correlationId } : {}),
        attempt,
        timestamp: Number.isNaN(timestamp.getTime()) ? new Date() : timestamp,
        brokerName: this.name,
        metadata: {
          deliveryTag: rawMsg.fields.deliveryTag,
          redelivered: rawMsg.fields.redelivered,
          exchange: rawMsg.fields.exchange,
          routingKey: rawMsg.fields.routingKey,
          deathInfo,
        },
      };

      let handlerSucceeded = false;
      try {
        await handler(incoming, {
          signal: abortController.signal,
          brokerName: this.name,
        });
        handlerSucceeded = true;
      } catch (err) {
        if (!isRetryableError(err)) {
          this.channel.nack(rawMsg, false, false);
          return;
        }

        if (retryDelaysMs && retryDelaysMs.length > 0) {
          const delayMs = retryDelaysMs[retryCount];
          if (delayMs !== undefined) {
            let retryQueue = assertedRetryQueues.get(delayMs);
            if (!retryQueue) {
              const res = await assertDelayedRetryQueue(this.channel, {
                queue,
                delayMs,
                mainExchange: '',
                returnRoutingKey: queue,
              });
              retryQueue = res.retryQueue;
              assertedRetryQueues.set(delayMs, retryQueue);
            }

            const nextHeaders: Record<string, unknown> = { ...(rawHeaders ?? {}) };
            delete nextHeaders['x-delivery-count'];
            if (nextHeaders['x-txbus-original-destination'] === undefined) {
              nextHeaders['x-txbus-original-destination'] = incoming.destination;
            }
            if (nextHeaders['x-txbus-original-occurred-at'] === undefined) {
              nextHeaders['x-txbus-original-occurred-at'] = incoming.timestamp.toISOString();
            }
            nextHeaders['x-txbus-retry-count'] = retryCount + 1;
            nextHeaders['x-txbus-last-error'] = truncateError(err);

            const body = Buffer.isBuffer(rawMsg.content)
              ? rawMsg.content
              : Buffer.from(rawMsg.content);

            await this.writeWithBackpressure(() =>
              this.channel.sendToQueue(retryQueue!, body, {
                persistent: true,
                contentType: rawMsg.properties.contentType ?? 'application/json',
                ...(rawMsg.properties.messageId !== undefined
                  ? { messageId: rawMsg.properties.messageId }
                  : {}),
                ...(rawMsg.properties.correlationId !== undefined
                  ? { correlationId: rawMsg.properties.correlationId }
                  : {}),
                ...(rawMsg.properties.priority !== undefined
                  ? { priority: rawMsg.properties.priority }
                  : {}),
                ...(rawMsg.properties.timestamp !== undefined
                  ? { timestamp: rawMsg.properties.timestamp }
                  : {}),
                headers: nextHeaders,
              }),
            );

            // Confirm retry queue durability before acking the original message.
            await this.channel.waitForConfirms();
            this.channel.ack(rawMsg);
            return;
          }

          // Retries via TTL bounce-back queues exhausted -> route to DLX.
          this.channel.nack(rawMsg, false, false);
          return;
        }

        if (opts?.maxRetries !== undefined && attempt - 1 >= opts.maxRetries) {
          this.channel.nack(rawMsg, false, false);
          return;
        }

        // Priority queues lack `x-delivery-limit` (but have a DLX); avoid infinite redelivery loops.
        // Classic/existing queues requeue on transient errors unless retryDelaysMs or maxRetries is set.
        if (isPriority && rawMsg.fields.redelivered) {
          this.channel.nack(rawMsg, false, false);
          return;
        }

        // Requeue to let RabbitMQ Quorum Queue enforce `x-delivery-limit` -> DLX.
        this.channel.nack(rawMsg, false, true);
        return;
      }

      // Strict ack-last invariant outside handler try/catch so ack failures never retry succeeded work.
      if (handlerSucceeded) {
        try {
          this.channel.ack(rawMsg);
        } catch (ackErr) {
          this.logger.error('Failed to ack RabbitMQ message after handler succeeded', {
            queue,
            deliveryTag: rawMsg.fields.deliveryTag,
            error: formatErrorMessage(ackErr),
          });
        }
      }
    };

    const { consumerTag } = await this.runWithSubscribeLock(async () => {
      await Promise.resolve(this.channel.prefetch(prefetch));

      if (topologyMode === 'priority') {
        await assertPriorityQueueTopology(this.channel, {
          queue,
          maxPriority: opts?.priority?.maxPriority,
          dlxExchange,
          dlqQueue,
          dlqRoutingKey,
        });
      } else if (topologyMode === 'quorum') {
        await assertQuorumQueueTopology(this.channel, {
          queue,
          deliveryLimit: opts?.deliveryLimit ?? this.defaultDeliveryLimit,
          dlxExchange,
          dlqQueue,
          dlqRoutingKey,
        });
      } else if (topologyMode === 'classic') {
        await this.channel.assertQueue(queue, { durable: true });
      }

      if (this.publishMode === 'exchange') {
        const hasRoutingKeys = Boolean(opts?.routingKeys && opts.routingKeys.length > 0);
        const targetExchange = opts?.exchange ?? this.exchange;

        if (opts?.headersMatch) {
          const targetHeadersExchange =
            opts.headersExchange ??
            opts.exchange ??
            (this.exchangeType === 'headers'
              ? this.exchange
              : this.headersExchange ?? `${this.exchange}.headers`);

          await assertTopicOrHeadersBindings(this.channel, {
            queue,
            exchange: targetHeadersExchange,
            exchangeType: 'headers',
            headersMatch: opts.headersMatch,
          });
        }

        if (hasRoutingKeys) {
          await assertTopicOrHeadersBindings(this.channel, {
            queue,
            exchange: targetExchange,
            exchangeType: this.exchangeType,
            routingKeys: opts?.routingKeys,
          });
          if (targetExchange === this.exchange) {
            this.mainExchangeAsserted = true;
          }
        } else if (!opts?.headersMatch && topologyMode !== 'existing') {
          await assertTopicOrHeadersBindings(this.channel, {
            queue,
            exchange: targetExchange,
            exchangeType: this.exchangeType,
            routingKeys: [topic],
          });
          if (targetExchange === this.exchange) {
            this.mainExchangeAsserted = true;
          }
        }
      }

      if (retryDelaysMs && retryDelaysMs.length > 0) {
        for (const delayMs of retryDelaysMs) {
          if (!assertedRetryQueues.has(delayMs)) {
            const result = await assertDelayedRetryQueue(this.channel, {
              queue,
              delayMs,
              mainExchange: '',
              returnRoutingKey: queue,
            });
            assertedRetryQueues.set(delayMs, result.retryQueue);
          }
        }
      }

      return this.channel.consume(queue, (rawMsg) => {
        if (rawMsg === null) {
          this.logger.warn('RabbitMQ consumer cancelled by broker', { queue });
          stopped = true;
          brokerCancelled = true;
          abortController.abort();
          return;
        }

        if (stopped) {
          try {
            this.channel.nack(rawMsg, false, true);
          } catch {
            // Channel may already be closed during shutdown.
          }
          return;
        }

        const task = processMessage(rawMsg).catch((err) => {
          this.logger.error('Failed during RabbitMQ message settlement', {
            queue,
            deliveryTag: rawMsg.fields.deliveryTag,
            error: formatErrorMessage(err),
          });
          try {
            this.channel.nack(rawMsg, false, true);
          } catch {
            // Channel may already be closed; message remains unacked for broker redelivery.
          }
        });

        inFlight.add(task);
        void task.finally(() => {
          inFlight.delete(task);
        });
      });
    });

    const handle: SubscriptionHandle = {
      stop: (): Promise<void> => {
        if (!stopPromise) {
          stopPromise = (async () => {
            stopped = true;
            abortController.abort();
            try {
              if (!brokerCancelled) {
                try {
                  await this.channel.cancel(consumerTag);
                } catch (err) {
                  this.logger.warn('Failed to cancel RabbitMQ consumer during stop', {
                    queue,
                    consumerTag,
                    error: formatErrorMessage(err),
                  });
                }
              }
              if (inFlight.size > 0) {
                await Promise.allSettled(Array.from(inFlight));
              }
            } finally {
              this.activeSubscriptions.delete(handle);
            }
          })();
        }
        return stopPromise;
      },
    };

    this.activeSubscriptions.add(handle);
    return handle;
  }

  /**
   * Publishes a failed message directly to a Dead-Letter Queue with diagnostic headers
   * and waits for RabbitMQ publisher confirms before resolving.
   */
  async publishToDlq(
    dlqDestination: string,
    msg: IncomingMessage,
    reason: string,
    error?: unknown,
  ): Promise<void> {
    if (!this.assertedDlqQueues.has(dlqDestination)) {
      await this.channel.assertQueue(dlqDestination, { durable: true });
      this.assertedDlqQueues.add(dlqDestination);
    }

    const deathCount =
      error instanceof PoisonMessageError
        ? Math.max(msg.attempt, error.attempts)
        : Math.max(1, msg.attempt);

    const body = serializeBody(msg.payload, msg.rawPayload);
    const headers: Record<string, unknown> = {
      ...sanitizeHeaders(msg.headers),
      'x-txbus-dlq-reason': reason,
      'x-txbus-dlq-error': error !== undefined ? formatErrorMessage(error) : reason,
      'x-txbus-original-destination': msg.destination,
      'x-txbus-dlq-timestamp': new Date().toISOString(),
      'x-txbus-idempotency-key': msg.idempotencyKey,
      'x-txbus-attempts': msg.attempt,
      'x-txbus-death-count': deathCount,
    };

    await this.writeWithBackpressure(() =>
      this.channel.sendToQueue(dlqDestination, body, {
        persistent: true,
        contentType: 'application/json',
        messageId: msg.id,
        ...(msg.correlationId !== undefined ? { correlationId: msg.correlationId } : {}),
        ...(msg.priority !== undefined ? { priority: clampAmqpPriority(msg.priority) } : {}),
        headers,
      }),
    );

    await this.channel.waitForConfirms();
  }

  async healthCheck(): Promise<boolean> {
    return !this.closed && this.channelHealthy;
  }

  close(): Promise<void> {
    if (!this.closePromise) {
      this.closePromise = (async () => {
        this.closed = true;
        this.channelHealthy = false;
        const subs = Array.from(this.activeSubscriptions);
        await Promise.allSettled(subs.map((sub) => sub.stop()));
        await this.channel.close();
      })();
    }
    return this.closePromise;
  }
}

/**
 * Factory helper creating a `RabbitMqBrokerAdapter`.
 */
export function rabbitmqBroker(options: RabbitMqBrokerOptions): RabbitMqBrokerAdapter {
  return new RabbitMqBrokerAdapter(options);
}
