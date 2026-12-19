import {
  BrokerCapabilityError,
  formatErrorMessage,
  noopLogger,
  RoutingError,
  type BrokerCapabilities,
  type ConsumerHandler,
  type IncomingMessage,
  type Logger,
  type MessageBrokerAdapter,
  type OutboxMessage,
  type SubscribeOptions,
  type SubscriptionHandle,
} from '@txbus/core';
import {
  abortableSleep,
  assertFiniteInt,
  computeErrorBackoffDelayMs,
  createConcurrencyLimiter,
  encodeMessageAttributes,
  processSqsMessage,
  resetAbandonedBatchVisibility,
  sendRawMessageToDlq,
  serializePayload,
  SQS_MAX_DELAY_SECONDS,
  SQS_MAX_VISIBILITY_SECONDS,
  type SqsPayloadMode,
} from './internal.js';
import type { SqsSendMessageRequest, SqsTransport } from './sqs-types.js';

export interface SqsSubscribeOptions extends SubscribeOptions {
  waitTimeSeconds?: number;
  maxNumberOfMessages?: number;
  emptyPollDelayMs?: number;
  errorPollDelayMs?: number;
  maxErrorPollDelayMs?: number;
  baseBackoffSeconds?: number;
  maxBackoffSeconds?: number;
  payloadMode?: SqsPayloadMode;
  unwrapSnsEnvelope?: boolean;
}

export interface SqsBrokerOptions {
  transport: SqsTransport;
  name?: string;
  queueUrls?: Record<string, string>;
  dlqUrls?: Record<string, string>;
  resolveQueueUrl?: (destination: string) => string;
  defaultWaitTimeSeconds?: number;
  defaultMaxNumberOfMessages?: number;
  defaultVisibilityTimeoutSeconds?: number;
  defaultConcurrency?: number;
  defaultBaseBackoffSeconds?: number;
  defaultMaxBackoffSeconds?: number;
  publishBatchConcurrency?: number;
  emptyPollDelayMs?: number;
  errorPollDelayMs?: number;
  maxErrorPollDelayMs?: number;
  payloadMode?: SqsPayloadMode;
  unwrapSnsEnvelope?: boolean;
  logger?: Logger;
}

/**
 * AWS SQS `MessageBrokerAdapter` encoding production reliability invariants:
 * - Long polling (`WaitTimeSeconds` up to 20s) with prefetch clamped to concurrency slots
 * - Auto visibility extension at `floor(visibilityTimeoutSeconds * 500)ms` (capped at 12h = 43,200s)
 * - Strict delete-last invariant: `deleteMessage` executes ONLY AFTER `handler` succeeds
 * - `NonRetryableError` routes immediately to configured DLQ (and deletes) or leaves for RedrivePolicy
 * - `RetryableError` applies exponential backoff via `changeMessageVisibility` and NEVER deletes
 * - `.fifo` queues attach `MessageGroupId`/`MessageDeduplicationId`, preserve group ordering in `publishBatch`,
 *   and reject per-message `delayMs` via `BrokerCapabilityError`
 */
export class SqsBrokerAdapter implements MessageBrokerAdapter {
  readonly name: string;
  readonly capabilities: BrokerCapabilities = {
    nativeRetries: true,
    nativeDlq: true,
    priorityQueues: false,
    orderedPartitions: false,
    visibilityExtension: true,
    delayedDelivery: true,
    replayable: false,
  };

  private readonly transport: SqsTransport;
  private readonly queueUrls?: Record<string, string>;
  private readonly dlqUrls?: Record<string, string>;
  private readonly resolveQueueUrlFn?: (destination: string) => string;
  private readonly defaultWaitTimeSeconds: number;
  private readonly defaultMaxNumberOfMessages: number;
  private readonly defaultVisibilityTimeoutSeconds: number;
  private readonly defaultConcurrency: number;
  private readonly defaultBaseBackoffSeconds: number;
  private readonly defaultMaxBackoffSeconds: number;
  private readonly publishBatchConcurrency: number;
  private readonly defaultEmptyPollDelayMs: number;
  private readonly defaultErrorPollDelayMs: number;
  private readonly defaultMaxErrorPollDelayMs: number;
  private readonly defaultPayloadMode: SqsPayloadMode;
  private readonly defaultUnwrapSnsEnvelope: boolean;
  private readonly logger: Logger;

  private readonly activeSubscriptions = new Set<SubscriptionHandle>();

  constructor(options: SqsBrokerOptions) {
    this.transport = options.transport;
    this.name = options.name ?? 'sqs';
    this.queueUrls = options.queueUrls;
    this.dlqUrls = options.dlqUrls;
    this.resolveQueueUrlFn = options.resolveQueueUrl;
    this.defaultWaitTimeSeconds = assertFiniteInt(
      'defaultWaitTimeSeconds',
      options.defaultWaitTimeSeconds,
      20,
      0,
      20,
    );
    this.defaultMaxNumberOfMessages = assertFiniteInt(
      'defaultMaxNumberOfMessages',
      options.defaultMaxNumberOfMessages,
      10,
      1,
      10,
    );
    this.defaultVisibilityTimeoutSeconds = assertFiniteInt(
      'defaultVisibilityTimeoutSeconds',
      options.defaultVisibilityTimeoutSeconds,
      30,
      1,
      SQS_MAX_VISIBILITY_SECONDS,
    );
    this.defaultConcurrency = assertFiniteInt(
      'defaultConcurrency',
      options.defaultConcurrency,
      10,
      1,
    );
    this.defaultBaseBackoffSeconds = assertFiniteInt(
      'defaultBaseBackoffSeconds',
      options.defaultBaseBackoffSeconds,
      2,
      1,
      SQS_MAX_VISIBILITY_SECONDS,
    );
    this.defaultMaxBackoffSeconds = assertFiniteInt(
      'defaultMaxBackoffSeconds',
      options.defaultMaxBackoffSeconds,
      Math.max(this.defaultBaseBackoffSeconds, 900),
      this.defaultBaseBackoffSeconds,
      SQS_MAX_VISIBILITY_SECONDS,
    );
    this.publishBatchConcurrency = assertFiniteInt(
      'publishBatchConcurrency',
      options.publishBatchConcurrency,
      10,
      1,
    );
    this.defaultEmptyPollDelayMs = assertFiniteInt(
      'emptyPollDelayMs',
      options.emptyPollDelayMs,
      10,
      0,
    );
    this.defaultErrorPollDelayMs = assertFiniteInt(
      'errorPollDelayMs',
      options.errorPollDelayMs,
      200,
      10,
    );
    this.defaultMaxErrorPollDelayMs = assertFiniteInt(
      'maxErrorPollDelayMs',
      options.maxErrorPollDelayMs,
      Math.max(this.defaultErrorPollDelayMs, 30_000),
      this.defaultErrorPollDelayMs,
    );
    this.defaultPayloadMode = options.payloadMode ?? 'json-or-raw';
    this.defaultUnwrapSnsEnvelope = options.unwrapSnsEnvelope ?? false;
    this.logger = options.logger ?? noopLogger;
  }

  private resolveUrl(destination: string): string {
    if (destination.startsWith('https://') || destination.startsWith('http://')) {
      return destination;
    }
    const mapped = this.queueUrls?.[destination] ?? this.dlqUrls?.[destination];
    if (mapped) {
      return mapped;
    }
    if (this.resolveQueueUrlFn) {
      return this.resolveQueueUrlFn(destination);
    }
    throw new RoutingError(
      destination,
      `No SQS queue URL configured for destination "${destination}"`,
    );
  }

  private resolveConfiguredDlqUrl(topic: string, dlqDestination?: string): string | undefined {
    if (dlqDestination) {
      if (dlqDestination.startsWith('https://') || dlqDestination.startsWith('http://')) {
        return dlqDestination;
      }
      const mapped =
        this.dlqUrls?.[dlqDestination] ??
        this.dlqUrls?.[dlqDestination.replace(/\.dlq$/, '')] ??
        this.queueUrls?.[dlqDestination];
      if (mapped) {
        return mapped;
      }
      if (this.resolveQueueUrlFn) {
        return this.resolveQueueUrlFn(dlqDestination);
      }
      return undefined;
    }

    return this.dlqUrls?.[topic] ?? this.dlqUrls?.[`${topic}.dlq`];
  }

  async publish(msg: OutboxMessage): Promise<void> {
    const queueUrl = this.resolveUrl(msg.destination);
    const isFifo = queueUrl.endsWith('.fifo');

    const remainingDelayMs =
      msg.delayMs !== undefined && msg.delayMs > 0
        ? Math.max(0, Math.trunc(msg.createdAt.getTime() + msg.delayMs - Date.now()))
        : 0;

    if (isFifo && remainingDelayMs > 0) {
      throw new BrokerCapabilityError(
        this.name,
        'delayedDelivery',
        `SQS FIFO queue "${msg.destination}" does not support per-message DelaySeconds`,
      );
    }

    const messageAttributes = encodeMessageAttributes(msg.headers, {
      txbus_id: msg.id,
      txbus_idempotency_key: msg.idempotencyKey,
      txbus_correlation_id: msg.correlationId,
      txbus_causation_id: msg.causationId,
    });

    const req: SqsSendMessageRequest = {
      QueueUrl: queueUrl,
      MessageBody: serializePayload(msg.payload),
      MessageAttributes: messageAttributes,
    };

    if (remainingDelayMs > 0) {
      const delaySec = Math.min(SQS_MAX_DELAY_SECONDS, Math.ceil(remainingDelayMs / 1000));
      if (delaySec > 0) {
        req.DelaySeconds = delaySec;
      }
    }

    if (isFifo) {
      req.MessageGroupId = msg.partitionKey ?? 'default';
      req.MessageDeduplicationId = msg.idempotencyKey || msg.id;
    }

    await this.transport.sendMessage(req);
  }

  async publishBatch(msgs: OutboxMessage[]): Promise<void> {
    if (msgs.length === 0) {
      return;
    }

    const limit = createConcurrencyLimiter(this.publishBatchConcurrency);
    const fifoChains = new Map<string, Promise<void>>();
    const tasks: Array<Promise<void>> = [];

    for (const msg of msgs) {
      const queueUrl = this.resolveUrl(msg.destination);
      if (queueUrl.endsWith('.fifo')) {
        const groupId = msg.partitionKey ?? 'default';
        const chainKey = `${queueUrl}\0${groupId}`;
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
    topic: string,
    handler: ConsumerHandler,
    opts?: SqsSubscribeOptions,
  ): Promise<SubscriptionHandle> {
    const queueUrl = this.resolveUrl(topic);
    const dlqQueueUrl = this.resolveConfiguredDlqUrl(topic, opts?.dlqDestination);
    const waitTimeSeconds = assertFiniteInt(
      'waitTimeSeconds',
      opts?.waitTimeSeconds,
      this.defaultWaitTimeSeconds,
      0,
      20,
    );
    const concurrency = assertFiniteInt(
      'concurrency',
      opts?.concurrency,
      this.defaultConcurrency,
      1,
    );
    const requestedMaxMessages = assertFiniteInt(
      'maxNumberOfMessages',
      opts?.maxNumberOfMessages,
      this.defaultMaxNumberOfMessages,
      1,
      10,
    );
    // Clamp prefetch to free concurrency slots so messages don't age in local memory
    const maxNumberOfMessages = Math.min(requestedMaxMessages, concurrency);

    const visibilityTimeoutSeconds = assertFiniteInt(
      'visibilityTimeoutSeconds',
      opts?.visibilityTimeoutSeconds,
      this.defaultVisibilityTimeoutSeconds,
      1,
      SQS_MAX_VISIBILITY_SECONDS,
    );
    const autoExtendVisibility = opts?.autoExtendVisibility !== false;

    const retryBackoffSecFallback =
      opts?.retryBackoffMs !== undefined
        ? Math.max(
            1,
            Math.ceil(assertFiniteInt('retryBackoffMs', opts.retryBackoffMs, 2000, 0) / 1000),
          )
        : this.defaultBaseBackoffSeconds;
    const baseBackoffSeconds = assertFiniteInt(
      'baseBackoffSeconds',
      opts?.baseBackoffSeconds,
      retryBackoffSecFallback,
      1,
      SQS_MAX_VISIBILITY_SECONDS,
    );

    const maxRetryBackoffSecFallback =
      opts?.maxRetryBackoffMs !== undefined
        ? Math.max(
            baseBackoffSeconds,
            Math.ceil(assertFiniteInt('maxRetryBackoffMs', opts.maxRetryBackoffMs, 900_000, 0) / 1000),
          )
        : Math.max(baseBackoffSeconds, this.defaultMaxBackoffSeconds);
    const maxBackoffSeconds = assertFiniteInt(
      'maxBackoffSeconds',
      opts?.maxBackoffSeconds,
      maxRetryBackoffSecFallback,
      baseBackoffSeconds,
      SQS_MAX_VISIBILITY_SECONDS,
    );

    const emptyPollDelayMs = assertFiniteInt(
      'emptyPollDelayMs',
      opts?.emptyPollDelayMs,
      this.defaultEmptyPollDelayMs,
      0,
    );
    const errorPollDelayMs = assertFiniteInt(
      'errorPollDelayMs',
      opts?.errorPollDelayMs,
      this.defaultErrorPollDelayMs,
      10,
    );
    const maxErrorPollDelayMs = assertFiniteInt(
      'maxErrorPollDelayMs',
      opts?.maxErrorPollDelayMs,
      Math.max(errorPollDelayMs, this.defaultMaxErrorPollDelayMs),
      errorPollDelayMs,
    );
    const payloadMode = opts?.payloadMode ?? this.defaultPayloadMode;
    const unwrapSnsEnvelope = opts?.unwrapSnsEnvelope ?? this.defaultUnwrapSnsEnvelope;

    const controller = new AbortController();
    const limit = createConcurrencyLimiter(concurrency);
    let stopped = false;
    let consecutiveReceiveErrors = 0;

    const pollLoop = async (): Promise<void> => {
      while (!stopped && !controller.signal.aborted) {
        try {
          const messages = await this.transport.receiveMessages({
            QueueUrl: queueUrl,
            MaxNumberOfMessages: maxNumberOfMessages,
            WaitTimeSeconds: waitTimeSeconds,
            VisibilityTimeout: visibilityTimeoutSeconds,
            MessageSystemAttributeNames: [
              'ApproximateReceiveCount',
              'SentTimestamp',
              'MessageGroupId',
            ],
            MessageAttributeNames: ['All'],
            signal: controller.signal,
          });
          const receivedAt = Date.now();
          consecutiveReceiveErrors = 0;

          if (stopped || controller.signal.aborted) {
            await resetAbandonedBatchVisibility(this.transport, queueUrl, messages, this.logger);
            break;
          }

          if (messages.length === 0) {
            await abortableSleep(emptyPollDelayMs, controller.signal);
            continue;
          }

          await Promise.allSettled(
            messages.map((rawMsg) =>
              limit(() =>
                processSqsMessage({
                  transport: this.transport,
                  queueUrl,
                  destination: topic,
                  brokerName: this.name,
                  rawMsg,
                  handler,
                  signal: controller.signal,
                  receivedAt,
                  visibilityTimeoutSeconds,
                  autoExtendVisibility,
                  baseBackoffSeconds,
                  maxBackoffSeconds,
                  dlqQueueUrl,
                  payloadMode,
                  unwrapSnsEnvelope,
                  logger: this.logger,
                }),
              ),
            ),
          );
        } catch (err) {
          if (stopped || controller.signal.aborted) {
            break;
          }
          consecutiveReceiveErrors += 1;
          const backoffMs = computeErrorBackoffDelayMs(
            consecutiveReceiveErrors,
            errorPollDelayMs,
            maxErrorPollDelayMs,
          );
          this.logger.error('SQS polling error', {
            topic,
            queueUrl,
            consecutiveReceiveErrors,
            backoffMs,
            error: formatErrorMessage(err),
          });
          await abortableSleep(backoffMs, controller.signal);
        }
      }
    };

    const loopPromise = pollLoop();
    let stopPromise: Promise<void> | null = null;

    const handle: SubscriptionHandle = {
      stop: (): Promise<void> => {
        if (stopPromise) {
          return stopPromise;
        }
        stopPromise = (async () => {
          stopped = true;
          this.activeSubscriptions.delete(handle);
          controller.abort(new Error('SQS subscription stopped'));
          await loopPromise;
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
    const dlqUrl =
      this.dlqUrls?.[dlqDestination] ??
      this.dlqUrls?.[dlqDestination.replace(/\.dlq$/, '')] ??
      this.resolveUrl(dlqDestination);
    await sendRawMessageToDlq(this.transport, dlqUrl, msg, reason, error);
  }

  async close(): Promise<void> {
    const subs = Array.from(this.activeSubscriptions);
    await Promise.all(subs.map((sub) => sub.stop()));
  }
}

export function sqsBroker(options: SqsBrokerOptions): SqsBrokerAdapter {
  return new SqsBrokerAdapter(options);
}
