import {
  formatErrorMessage,
  NonRetryableError,
  noopLogger,
  PoisonMessageError,
  RetryableError,
  TxBusError,
  type BrokerCapabilities,
  type ConsumerContext,
  type ConsumerHandler,
  type IncomingMessage,
  type Logger,
  type MessageBrokerAdapter,
  type MessageHeaders,
  type OutboxMessage,
  type SubscribeOptions,
  type SubscriptionHandle,
} from '@txbus/core';
import { createConcurrencyLimiter } from './concurrency.js';
import type {
  EachBatchPayloadLike,
  EachMessagePayloadLike,
  KafkaClientLike,
  KafkaConsumerLike,
  KafkaHeaders,
  KafkaMessageLike,
  KafkaProducerLike,
  KafkaProducerRecordMessage,
} from './kafka-types.js';

export type KafkaSubscribeMode = 'batch' | 'eachMessageManualCommit';
export type KafkaPayloadMode = 'json-or-raw' | 'strict-json';

export interface KafkaSubscribeOptions extends SubscribeOptions {
  mode?: KafkaSubscribeMode;
  fromBeginning?: boolean;
  heartbeatIntervalMs?: number;
  partitionsConsumedConcurrently?: number;
  preserveKeyOrder?: boolean;
  payloadMode?: KafkaPayloadMode;
}

export interface KafkaBrokerOptions {
  client: KafkaClientLike;
  name?: string;
  defaultGroupId?: string;
  producerConfig?: Record<string, unknown>;
  consumerConfig?: Record<string, unknown>;
  fromBeginning?: boolean;
  mode?: KafkaSubscribeMode;
  defaultConcurrency?: number;
  heartbeatIntervalMs?: number;
  preserveKeyOrder?: boolean;
  payloadMode?: KafkaPayloadMode;
  acks?: number;
  logger?: Logger;
}

function assertFiniteInt(
  name: string,
  value: number | undefined,
  fallback: number,
  min: number,
): number {
  if (value === undefined) {
    return fallback;
  }
  if (typeof value !== 'number' || !Number.isFinite(value)) {
    throw new RangeError(`${name} must be a finite number, received ${value}`);
  }
  const floored = Math.floor(value);
  if (floored < min) {
    throw new RangeError(`${name} must be >= ${min}, received ${value}`);
  }
  return floored;
}

function serializePayload(payload: unknown): string {
  if (typeof payload === 'string') {
    return payload;
  }
  if (payload instanceof Uint8Array) {
    return Buffer.from(payload).toString('utf8');
  }
  return JSON.stringify(payload ?? null);
}

function parsePayload(raw: string, payloadMode: KafkaPayloadMode): unknown {
  if (payloadMode === 'strict-json') {
    if (raw.length === 0) {
      throw new NonRetryableError('Empty message payload is not valid JSON in strict-json mode');
    }
    try {
      return JSON.parse(raw);
    } catch (err) {
      throw new NonRetryableError('Corrupt JSON payload in strict-json mode', { cause: err });
    }
  }

  if (raw.length === 0) {
    return null;
  }
  try {
    return JSON.parse(raw);
  } catch {
    return raw;
  }
}

function encodeKafkaHeaders(headers: MessageHeaders): Record<string, string> {
  const encoded: Record<string, string> = {};
  for (const [key, value] of Object.entries(headers)) {
    if (value !== undefined) {
      encoded[key] = String(value);
    }
  }
  return encoded;
}

function decodeKafkaHeaderValue(value: KafkaHeaders[string]): string | undefined {
  if (value === undefined) {
    return undefined;
  }
  if (typeof value === 'string') {
    return value;
  }
  if (Array.isArray(value)) {
    if (value.length === 0) {
      return undefined;
    }
    return decodeKafkaHeaderValue(value[value.length - 1]);
  }
  return Buffer.from(value).toString('utf8');
}

function decodeKafkaHeaders(rawHeaders?: KafkaHeaders): MessageHeaders {
  const decoded: MessageHeaders = {};
  if (!rawHeaders) {
    return decoded;
  }
  for (const [key, value] of Object.entries(rawHeaders)) {
    const str = decodeKafkaHeaderValue(value);
    if (str !== undefined) {
      decoded[key] = str;
    }
  }
  return decoded;
}

function decodeKey(key: Buffer | string | null | undefined): string | undefined {
  if (key === null || key === undefined) {
    return undefined;
  }
  if (typeof key === 'string') {
    return key;
  }
  return Buffer.from(key).toString('utf8');
}

function parseTimestamp(rawTimestamp?: string): Date {
  if (!rawTimestamp) {
    return new Date();
  }
  const ms = Number(rawTimestamp);
  if (Number.isFinite(ms) && ms > 0) {
    return new Date(ms);
  }
  const parsed = Date.parse(rawTimestamp);
  return Number.isFinite(parsed) ? new Date(parsed) : new Date();
}

function parseAttemptCount(headers: MessageHeaders): number {
  const raw = headers['x-txbus-death-count'];
  if (typeof raw === 'string') {
    const parsed = Number.parseInt(raw, 10);
    if (Number.isFinite(parsed) && parsed > 0) {
      return parsed;
    }
  }
  return 1;
}

/**
 * Kafka `MessageBrokerAdapter` encoding production reliability invariants:
 * - Partition ordering via `key: msg.partitionKey ?? msg.id`
 * - Concurrent `eachBatch` execution that NEVER calls `resolveOffset` inside per-message callbacks
 * - Per-key strict ordering within concurrent batches (`preserveKeyOrder: true` default)
 * - Explicit offset commit via `consumer.commitOffsets` (avoiding KafkaJS's `autoCommit: false` no-op)
 * - Periodic heartbeats during slow batches and manual-commit messages to prevent rebalance storms
 */
export class KafkaBrokerAdapter implements MessageBrokerAdapter {
  readonly name: string;
  readonly capabilities: BrokerCapabilities = {
    nativeRetries: false,
    nativeDlq: false,
    priorityQueues: false,
    orderedPartitions: true,
    visibilityExtension: false,
    delayedDelivery: false,
    replayable: true,
  };

  private readonly client: KafkaClientLike;
  private readonly defaultGroupId: string;
  private readonly producerConfig?: Record<string, unknown>;
  private readonly consumerConfig?: Record<string, unknown>;
  private readonly fromBeginning: boolean;
  private readonly defaultMode: KafkaSubscribeMode;
  private readonly defaultConcurrency: number;
  private readonly heartbeatIntervalMs: number;
  private readonly defaultPreserveKeyOrder: boolean;
  private readonly defaultPayloadMode: KafkaPayloadMode;
  private readonly acks?: number;
  private readonly logger: Logger;

  private producer: KafkaProducerLike | null = null;
  private producerConnected = false;
  private producerConnectPromise: Promise<KafkaProducerLike> | null = null;
  private readonly activeSubscriptions = new Set<SubscriptionHandle>();

  constructor(options: KafkaBrokerOptions) {
    this.client = options.client;
    this.name = options.name ?? 'kafka';
    this.defaultGroupId = options.defaultGroupId ?? 'txbus-consumer';
    this.producerConfig = options.producerConfig;
    this.consumerConfig = options.consumerConfig;
    this.fromBeginning = options.fromBeginning ?? false;
    this.defaultMode = options.mode ?? 'batch';
    this.defaultConcurrency = assertFiniteInt(
      'defaultConcurrency',
      options.defaultConcurrency,
      10,
      1,
    );
    this.heartbeatIntervalMs = assertFiniteInt(
      'heartbeatIntervalMs',
      options.heartbeatIntervalMs,
      3000,
      0,
    );
    this.defaultPreserveKeyOrder = options.preserveKeyOrder ?? true;
    this.defaultPayloadMode = options.payloadMode ?? 'json-or-raw';
    this.acks = options.acks;
    this.logger = options.logger ?? noopLogger;
  }

  private async ensureProducer(): Promise<KafkaProducerLike> {
    if (this.producer && this.producerConnected) {
      return this.producer;
    }
    if (this.producerConnectPromise) {
      return this.producerConnectPromise;
    }

    this.producerConnectPromise = (async () => {
      const producer = this.producer ?? this.client.producer(this.producerConfig);
      this.producer = producer;
      await producer.connect();
      this.producerConnected = true;
      return producer;
    })();

    try {
      return await this.producerConnectPromise;
    } finally {
      this.producerConnectPromise = null;
    }
  }

  private toProducerRecordMessage(msg: OutboxMessage): KafkaProducerRecordMessage {
    const headers = encodeKafkaHeaders(msg.headers);
    headers['x-txbus-id'] = msg.id;
    headers['x-txbus-idempotency-key'] = msg.idempotencyKey;
    if (msg.correlationId !== undefined) {
      headers['x-txbus-correlation-id'] = msg.correlationId;
    }
    if (msg.causationId !== undefined) {
      headers['x-txbus-causation-id'] = msg.causationId;
    }

    return {
      key: msg.partitionKey ?? msg.id,
      value: serializePayload(msg.payload),
      headers,
    };
  }

  async publish(msg: OutboxMessage): Promise<void> {
    const producer = await this.ensureProducer();
    await producer.send({
      topic: msg.destination,
      messages: [this.toProducerRecordMessage(msg)],
      ...(this.acks !== undefined ? { acks: this.acks } : {}),
    });
  }

  async publishBatch(msgs: OutboxMessage[]): Promise<void> {
    if (msgs.length === 0) {
      return;
    }

    const producer = await this.ensureProducer();
    const byTopic = new Map<string, KafkaProducerRecordMessage[]>();
    for (const msg of msgs) {
      let list = byTopic.get(msg.destination);
      if (!list) {
        list = [];
        byTopic.set(msg.destination, list);
      }
      list.push(this.toProducerRecordMessage(msg));
    }

    if (byTopic.size > 1 && producer.sendBatch) {
      const topicMessages = Array.from(byTopic.entries()).map(([topic, messages]) => ({
        topic,
        messages,
      }));
      await producer.sendBatch({
        topicMessages,
        ...(this.acks !== undefined ? { acks: this.acks } : {}),
      });
      return;
    }

    await Promise.all(
      Array.from(byTopic.entries()).map(([topic, messages]) =>
        producer.send({
          topic,
          messages,
          ...(this.acks !== undefined ? { acks: this.acks } : {}),
        }),
      ),
    );
  }

  private startSafeHeartbeatTimer(
    intervalMs: number,
    shouldPulse: () => boolean,
    heartbeatFn: () => Promise<void>,
    meta: Record<string, unknown>,
  ): ReturnType<typeof setInterval> | undefined {
    if (intervalMs <= 0) {
      return undefined;
    }
    let heartbeatInFlight = false;
    const timer = setInterval(() => {
      if (heartbeatInFlight || !shouldPulse()) {
        return;
      }
      heartbeatInFlight = true;
      void Promise.resolve()
        .then(() => heartbeatFn())
        .catch((err) => {
          this.logger.warn('Kafka heartbeat failed', {
            ...meta,
            error: formatErrorMessage(err),
          });
        })
        .finally(() => {
          heartbeatInFlight = false;
        });
    }, intervalMs);
    timer.unref?.();
    return timer;
  }

  async subscribe(
    topic: string,
    handler: ConsumerHandler,
    opts?: KafkaSubscribeOptions,
  ): Promise<SubscriptionHandle> {
    const groupId = opts?.consumerGroup ?? this.defaultGroupId;
    const mode = opts?.mode ?? this.defaultMode;
    const fromBeginning = opts?.fromBeginning ?? this.fromBeginning;
    const concurrency = assertFiniteInt(
      'concurrency',
      opts?.concurrency,
      this.defaultConcurrency,
      1,
    );
    const heartbeatIntervalMs = assertFiniteInt(
      'heartbeatIntervalMs',
      opts?.heartbeatIntervalMs,
      this.heartbeatIntervalMs,
      0,
    );
    const partitionsConsumedConcurrently =
      opts?.partitionsConsumedConcurrently !== undefined
        ? assertFiniteInt(
            'partitionsConsumedConcurrently',
            opts.partitionsConsumedConcurrently,
            1,
            1,
          )
        : undefined;
    const preserveKeyOrder = opts?.preserveKeyOrder ?? this.defaultPreserveKeyOrder;
    const payloadMode = opts?.payloadMode ?? this.defaultPayloadMode;

    const consumer: KafkaConsumerLike = this.client.consumer({
      ...this.consumerConfig,
      groupId,
    });

    if (mode === 'eachMessageManualCommit' && typeof consumer.commitOffsets !== 'function') {
      throw new TxBusError(
        'Kafka consumer does not implement commitOffsets() for eachMessageManualCommit mode',
        'KAFKA_COMMIT_OFFSETS_UNSUPPORTED',
      );
    }

    const controller = new AbortController();
    let stopped = false;

    await consumer.connect();

    try {
      await consumer.subscribe({ topic, fromBeginning });

      if (mode === 'eachMessageManualCommit') {
        await consumer.run({
          autoCommit: false,
          eachMessage: async (payload: EachMessagePayloadLike): Promise<void> => {
            if (stopped || controller.signal.aborted) {
              throw new RetryableError('Kafka consumer is shutting down');
            }

            const heartbeatTimer = this.startSafeHeartbeatTimer(
              heartbeatIntervalMs,
              () => !stopped && !controller.signal.aborted,
              () => payload.heartbeat(),
              { topic: payload.topic, partition: payload.partition },
            );

            try {
              const incoming = await this.decodeIncomingOrRouteDlq(
                payload.topic,
                payload.partition,
                payload.message,
                payloadMode,
                opts?.dlqDestination,
              );
              if (incoming !== null) {
                const ctx: ConsumerContext = {
                  signal: controller.signal,
                  brokerName: this.name,
                  heartbeat: () => payload.heartbeat(),
                };

                await handler(incoming, ctx);
              }
            } finally {
              if (heartbeatTimer !== undefined) {
                clearInterval(heartbeatTimer);
              }
            }

            const nextOffset = (BigInt(payload.message.offset) + 1n).toString();
            await consumer.commitOffsets!([
              {
                topic: payload.topic,
                partition: payload.partition,
                offset: nextOffset,
              },
            ]);
          },
        });
      } else {
        await consumer.run({
          autoCommit: false,
          eachBatchAutoResolve: false,
          ...(partitionsConsumedConcurrently !== undefined
            ? { partitionsConsumedConcurrently }
            : {}),
          eachBatch: async (payload: EachBatchPayloadLike): Promise<void> => {
            if (
              payload.batch.messages.length === 0 ||
              !payload.isRunning() ||
              payload.isStale() ||
              stopped ||
              controller.signal.aborted
            ) {
              return;
            }

            const limit = createConcurrencyLimiter(concurrency);
            const batchController = new AbortController();
            const onSubAbort = (): void => {
              batchController.abort(controller.signal.reason);
            };
            if (controller.signal.aborted) {
              batchController.abort(controller.signal.reason);
            } else {
              controller.signal.addEventListener('abort', onSubAbort, { once: true });
            }

            let firstError: unknown;
            let hasFirstError = false;
            const recordFirstError = (err: unknown): void => {
              if (!hasFirstError) {
                hasFirstError = true;
                firstError = err;
              }
              if (!batchController.signal.aborted) {
                batchController.abort(err);
              }
            };

            const heartbeatTimer = this.startSafeHeartbeatTimer(
              heartbeatIntervalMs,
              () => {
                if (payload.isStale()) {
                  if (!batchController.signal.aborted) {
                    batchController.abort(new RetryableError('Kafka partition became stale'));
                  }
                  return false;
                }
                return !stopped && !controller.signal.aborted && payload.isRunning();
              },
              () => payload.heartbeat(),
              { topic: payload.batch.topic, partition: payload.batch.partition },
            );

            const runMsg = async (kafkaMsg: KafkaMessageLike): Promise<void> => {
              if (payload.isStale()) {
                const staleErr = new RetryableError('Kafka partition became stale');
                recordFirstError(staleErr);
                throw staleErr;
              }
              if (!payload.isRunning() || batchController.signal.aborted) {
                throw new RetryableError('Kafka batch aborted before message execution');
              }

              try {
                const incoming = await this.decodeIncomingOrRouteDlq(
                  payload.batch.topic,
                  payload.batch.partition,
                  kafkaMsg,
                  payloadMode,
                  opts?.dlqDestination,
                );
                if (incoming === null) {
                  return;
                }
                const ctx: ConsumerContext = {
                  signal: batchController.signal,
                  brokerName: this.name,
                  heartbeat: () => payload.heartbeat(),
                };

                await handler(incoming, ctx);
              } catch (err) {
                recordFirstError(err);
                throw err;
              }
            };

            const keyChains = new Map<string, Promise<void>>();
            const tasks: Array<Promise<void>> = [];

            for (const kafkaMsg of payload.batch.messages) {
              const decodedKey = preserveKeyOrder ? decodeKey(kafkaMsg.key) : undefined;
              if (decodedKey !== undefined) {
                const prev = keyChains.get(decodedKey);
                // Await prev BEFORE acquiring a limit slot so same-key messages never deadlock the pool.
                const nextChain = prev
                  ? prev.then(() => limit(() => runMsg(kafkaMsg)))
                  : limit(() => runMsg(kafkaMsg));
                keyChains.set(decodedKey, nextChain);
                tasks.push(nextChain);
              } else {
                tasks.push(limit(() => runMsg(kafkaMsg)));
              }
            }

            try {
              // CRITICAL INVARIANT: Never call resolveOffset() inside per-message callbacks.
              // Await allSettled BEFORE clearing heartbeatTimer so in-flight handlers keep heartbeating.
              const results = await Promise.allSettled(tasks);
              if (hasFirstError) {
                throw firstError;
              }
              for (const res of results) {
                if (res.status === 'rejected') {
                  throw res.reason;
                }
              }
            } finally {
              controller.signal.removeEventListener('abort', onSubAbort);
              if (heartbeatTimer !== undefined) {
                clearInterval(heartbeatTimer);
              }
            }

            // Only gate post-batch commit on !isRunning() || isStale() so a batch that already
            // succeeded during graceful stop() still commits its offset safely.
            if (!payload.isRunning() || payload.isStale()) {
              return;
            }

            const lastOffset = payload.batch.lastOffset();
            if (lastOffset !== null) {
              payload.resolveOffset(lastOffset);
              if (typeof consumer.commitOffsets === 'function') {
                await consumer.commitOffsets([
                  {
                    topic: payload.batch.topic,
                    partition: payload.batch.partition,
                    offset: (BigInt(lastOffset) + 1n).toString(),
                  },
                ]);
              } else {
                await payload.commitOffsetsIfNecessary(payload.uncommittedOffsets?.());
              }
              await payload.heartbeat();
            }
          },
        });
      }
    } catch (err) {
      try {
        await consumer.disconnect();
      } catch {
        // Preserve the original subscribe/run failure.
      }
      throw err;
    }

    let stopPromise: Promise<void> | null = null;
    const handle: SubscriptionHandle = {
      stop: (): Promise<void> => {
        if (stopPromise) {
          return stopPromise;
        }
        stopPromise = (async () => {
          stopped = true;
          this.activeSubscriptions.delete(handle);
          controller.abort(new Error('Kafka subscription stopped'));
          await consumer.stop?.();
          await consumer.disconnect();
        })();
        return stopPromise;
      },
    };

    this.activeSubscriptions.add(handle);
    return handle;
  }

  async publishToDlq(
    dlqDestination: string,
    msg: IncomingMessage,
    reason: string,
    error?: unknown,
  ): Promise<void> {
    const producer = await this.ensureProducer();
    const headers = encodeKafkaHeaders(msg.headers);
    const deathCount =
      error instanceof PoisonMessageError
        ? Math.max(msg.attempt, error.attempts)
        : Math.max(1, msg.attempt);

    headers['x-txbus-id'] = msg.id;
    headers['x-txbus-idempotency-key'] = msg.idempotencyKey;
    if (msg.correlationId !== undefined) {
      headers['x-txbus-correlation-id'] = msg.correlationId;
    }
    headers['x-txbus-dlq-reason'] = reason;
    headers['x-txbus-original-destination'] = msg.destination;
    headers['x-txbus-death-count'] = String(deathCount);
    headers['x-txbus-error'] = error !== undefined ? formatErrorMessage(error) : reason;

    const rawValue: string | Buffer =
      typeof msg.rawPayload === 'string'
        ? msg.rawPayload
        : msg.rawPayload instanceof Uint8Array
          ? Buffer.from(msg.rawPayload)
          : serializePayload(msg.payload);

    await producer.send({
      topic: dlqDestination,
      messages: [
        {
          key: msg.partitionKey ?? msg.id,
          value: rawValue,
          headers,
        },
      ],
      ...(this.acks !== undefined ? { acks: this.acks } : {}),
    });
  }

  async healthCheck(): Promise<boolean> {
    try {
      await this.ensureProducer();
      return true;
    } catch {
      return false;
    }
  }

  async close(): Promise<void> {
    const subscriptions = Array.from(this.activeSubscriptions);
    await Promise.all(subscriptions.map((sub) => sub.stop()));

    if (this.producerConnectPromise) {
      try {
        await this.producerConnectPromise;
      } catch {
        // Producer connection failed; nothing left to disconnect.
      }
    }

    if (this.producer && this.producerConnected) {
      const producer = this.producer;
      this.producerConnected = false;
      this.producer = null;
      await producer.disconnect();
    }
  }

  private async decodeIncomingOrRouteDlq(
    topic: string,
    partition: number,
    kafkaMsg: KafkaMessageLike,
    payloadMode: KafkaPayloadMode,
    dlqDestination?: string,
  ): Promise<IncomingMessage | null> {
    try {
      return this.toIncomingMessage(topic, partition, kafkaMsg, payloadMode);
    } catch (err) {
      if (err instanceof NonRetryableError && dlqDestination) {
        const fallback = this.toIncomingMessage(topic, partition, kafkaMsg, 'json-or-raw');
        await this.publishToDlq(dlqDestination, fallback, formatErrorMessage(err), err);
        return null;
      }
      throw err;
    }
  }

  private toIncomingMessage(
    topic: string,
    partition: number,
    kafkaMsg: KafkaMessageLike,
    payloadMode: KafkaPayloadMode,
  ): IncomingMessage {
    const headers = decodeKafkaHeaders(kafkaMsg.headers);
    const headerId = headers['x-txbus-id'];
    const id =
      typeof headerId === 'string' && headerId.length > 0
        ? headerId
        : `${topic}:${partition}:${kafkaMsg.offset}`;

    const headerIdempotency = headers['x-txbus-idempotency-key'];
    const idempotencyKey =
      typeof headerIdempotency === 'string' && headerIdempotency.length > 0
        ? headerIdempotency
        : id;

    const headerCorrelation =
      headers['x-txbus-correlation-id'] ?? headers['x-correlation-id'];
    const correlationId =
      typeof headerCorrelation === 'string' && headerCorrelation.length > 0
        ? headerCorrelation
        : undefined;

    const partitionKey = decodeKey(kafkaMsg.key);

    let rawPayload: string | Uint8Array;
    let payloadStr: string;
    if (kafkaMsg.value === null || kafkaMsg.value === undefined) {
      rawPayload = '';
      payloadStr = '';
    } else if (typeof kafkaMsg.value === 'string') {
      rawPayload = kafkaMsg.value;
      payloadStr = kafkaMsg.value;
    } else {
      rawPayload = kafkaMsg.value;
      payloadStr = Buffer.from(kafkaMsg.value).toString('utf8');
    }

    return {
      id,
      destination: topic,
      payload: parsePayload(payloadStr, payloadMode),
      rawPayload,
      headers,
      partitionKey,
      idempotencyKey,
      correlationId,
      attempt: parseAttemptCount(headers),
      timestamp: parseTimestamp(kafkaMsg.timestamp),
      brokerName: this.name,
      metadata: {
        partition,
        offset: kafkaMsg.offset,
      },
    };
  }
}

export function kafkaBroker(options: KafkaBrokerOptions): KafkaBrokerAdapter {
  return new KafkaBrokerAdapter(options);
}
