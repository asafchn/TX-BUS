import {
  formatErrorMessage,
  noopLogger,
  type ConsumerHandler,
  type Logger,
  type SubscriptionHandle,
} from '@txbus/core';
import {
  abortableSleep,
  assertFiniteInt,
  computeErrorBackoffDelayMs,
  createConcurrencyLimiter,
  processSqsMessage,
  resetAbandonedBatchVisibility,
  SQS_MAX_VISIBILITY_SECONDS,
  type SqsPayloadMode,
} from './internal.js';
import type { SqsRawMessage, SqsTransport } from './sqs-types.js';

export interface PrioritySqsConsumerOptions {
  transport: SqsTransport;
  vipQueueUrl: string;
  standardQueueUrl: string;
  handler: ConsumerHandler;
  maxConsecutiveVipPolls?: number;
  vipWaitTimeSeconds?: number;
  standardWaitTimeSeconds?: number;
  maxNumberOfMessages?: number;
  visibilityTimeoutSeconds?: number;
  concurrency?: number;
  autoExtendVisibility?: boolean;
  baseBackoffSeconds?: number;
  maxBackoffSeconds?: number;
  dlqQueueUrl?: string;
  brokerName?: string;
  emptyPollDelayMs?: number;
  errorPollDelayMs?: number;
  maxErrorPollDelayMs?: number;
  payloadMode?: SqsPayloadMode;
  unwrapSnsEnvelope?: boolean;
  logger?: Logger;
}

export interface PrioritySqsConsumer extends SubscriptionHandle {
  start(): Promise<void>;
  stop(): Promise<void>;
  isRunning(): boolean;
  pollOnce(): Promise<void>;
}

/**
 * Pragmatic AWS SQS priority consumer: always drains the VIP queue first, while
 * enforcing `maxConsecutiveVipPolls` anti-starvation so standard-tier traffic is
 * guaranteed periodic service even during nonstop VIP traffic bursts.
 */
export function createPrioritySqsConsumer(
  options: PrioritySqsConsumerOptions,
): PrioritySqsConsumer {
  const maxConsecutiveVipPolls = assertFiniteInt(
    'maxConsecutiveVipPolls',
    options.maxConsecutiveVipPolls,
    4,
    1,
  );
  const vipWaitTimeSeconds = assertFiniteInt(
    'vipWaitTimeSeconds',
    options.vipWaitTimeSeconds,
    0,
    0,
    20,
  );
  const standardWaitTimeSeconds = assertFiniteInt(
    'standardWaitTimeSeconds',
    options.standardWaitTimeSeconds,
    2,
    0,
    20,
  );
  const concurrency = assertFiniteInt('concurrency', options.concurrency, 10, 1);
  const requestedMaxMessages = assertFiniteInt(
    'maxNumberOfMessages',
    options.maxNumberOfMessages,
    10,
    1,
    10,
  );
  const maxNumberOfMessages = Math.min(requestedMaxMessages, concurrency);
  const visibilityTimeoutSeconds = assertFiniteInt(
    'visibilityTimeoutSeconds',
    options.visibilityTimeoutSeconds,
    30,
    1,
    SQS_MAX_VISIBILITY_SECONDS,
  );
  const autoExtendVisibility = options.autoExtendVisibility !== false;
  const baseBackoffSeconds = assertFiniteInt(
    'baseBackoffSeconds',
    options.baseBackoffSeconds,
    2,
    1,
    SQS_MAX_VISIBILITY_SECONDS,
  );
  const maxBackoffSeconds = assertFiniteInt(
    'maxBackoffSeconds',
    options.maxBackoffSeconds,
    Math.max(baseBackoffSeconds, 900),
    baseBackoffSeconds,
    SQS_MAX_VISIBILITY_SECONDS,
  );
  const brokerName = options.brokerName ?? 'sqs-priority';
  const emptyPollDelayMs = assertFiniteInt('emptyPollDelayMs', options.emptyPollDelayMs, 100, 0);
  const errorPollDelayMs = assertFiniteInt('errorPollDelayMs', options.errorPollDelayMs, 200, 10);
  const maxErrorPollDelayMs = assertFiniteInt(
    'maxErrorPollDelayMs',
    options.maxErrorPollDelayMs,
    Math.max(errorPollDelayMs, 30_000),
    errorPollDelayMs,
  );
  const payloadMode = options.payloadMode ?? 'json-or-raw';
  const unwrapSnsEnvelope = options.unwrapSnsEnvelope ?? false;
  const logger = options.logger ?? noopLogger;

  const limit = createConcurrencyLimiter(concurrency);
  let consecutiveVipPolls = 0;
  let consecutiveReceiveErrors = 0;
  let running = false;
  let controller: AbortController | null = null;
  let loopPromise: Promise<void> | null = null;
  let stopPromise: Promise<void> | null = null;

  const receiveFromQueue = async (
    queueUrl: string,
    waitTimeSeconds: number,
    signal: AbortSignal,
  ): Promise<{ messages: SqsRawMessage[]; receivedAt: number }> => {
    const messages = await options.transport.receiveMessages({
      QueueUrl: queueUrl,
      MaxNumberOfMessages: maxNumberOfMessages,
      WaitTimeSeconds: waitTimeSeconds,
      VisibilityTimeout: visibilityTimeoutSeconds,
      MessageSystemAttributeNames: ['ApproximateReceiveCount', 'SentTimestamp', 'MessageGroupId'],
      MessageAttributeNames: ['All'],
      signal,
    });
    const receivedAt = Date.now();
    consecutiveReceiveErrors = 0;
    return { messages, receivedAt };
  };

  const processBatch = async (
    queueUrl: string,
    tier: 'vip' | 'standard',
    messages: SqsRawMessage[],
    receivedAt: number,
    signal: AbortSignal,
  ): Promise<void> => {
    await Promise.allSettled(
      messages.map((rawMsg) =>
        limit(() =>
          processSqsMessage({
            transport: options.transport,
            queueUrl,
            destination: queueUrl,
            brokerName,
            rawMsg,
            handler: options.handler,
            signal,
            receivedAt,
            visibilityTimeoutSeconds,
            autoExtendVisibility,
            baseBackoffSeconds,
            maxBackoffSeconds,
            dlqQueueUrl: options.dlqQueueUrl,
            priority: tier === 'vip' ? 10 : 0,
            metadataExtras: { queueTier: tier },
            payloadMode,
            unwrapSnsEnvelope,
            logger,
          }),
        ),
      ),
    );
  };

  const executeCycle = async (signal: AbortSignal): Promise<boolean> => {
    if (consecutiveVipPolls >= maxConsecutiveVipPolls) {
      consecutiveVipPolls = 0;
      const { messages: standardMessages, receivedAt } = await receiveFromQueue(
        options.standardQueueUrl,
        standardWaitTimeSeconds,
        signal,
      );
      if (signal.aborted) {
        await resetAbandonedBatchVisibility(
          options.transport,
          options.standardQueueUrl,
          standardMessages,
          logger,
        );
        return false;
      }
      if (standardMessages.length > 0) {
        await processBatch(options.standardQueueUrl, 'standard', standardMessages, receivedAt, signal);
        return true;
      }
      // Standard was empty on anti-starvation turn: immediately fall through to poll VIP!
    }

    const { messages: vipMessages, receivedAt: vipReceivedAt } = await receiveFromQueue(
      options.vipQueueUrl,
      vipWaitTimeSeconds,
      signal,
    );
    if (signal.aborted) {
      await resetAbandonedBatchVisibility(options.transport, options.vipQueueUrl, vipMessages, logger);
      return false;
    }
    if (vipMessages.length > 0) {
      consecutiveVipPolls += 1;
      await processBatch(options.vipQueueUrl, 'vip', vipMessages, vipReceivedAt, signal);
      return true;
    }

    consecutiveVipPolls = 0;
    const { messages: standardMessages, receivedAt: stdReceivedAt } = await receiveFromQueue(
      options.standardQueueUrl,
      standardWaitTimeSeconds,
      signal,
    );
    if (signal.aborted) {
      await resetAbandonedBatchVisibility(
        options.transport,
        options.standardQueueUrl,
        standardMessages,
        logger,
      );
      return false;
    }
    if (standardMessages.length > 0) {
      await processBatch(
        options.standardQueueUrl,
        'standard',
        standardMessages,
        stdReceivedAt,
        signal,
      );
      return true;
    }

    return false;
  };

  const pollOnce = async (): Promise<void> => {
    const activeSignal = controller?.signal ?? new AbortController().signal;
    await executeCycle(activeSignal);
  };

  const start = async (): Promise<void> => {
    if (running) {
      return;
    }
    stopPromise = null;
    running = true;
    const activeController = new AbortController();
    controller = activeController;

    loopPromise = (async () => {
      while (running && !activeController.signal.aborted) {
        try {
          const processedAny = await executeCycle(activeController.signal);
          if (!processedAny && running && !activeController.signal.aborted) {
            await abortableSleep(emptyPollDelayMs, activeController.signal);
          }
        } catch (err) {
          if (!running || activeController.signal.aborted) {
            break;
          }
          consecutiveReceiveErrors += 1;
          const backoffMs = computeErrorBackoffDelayMs(
            consecutiveReceiveErrors,
            errorPollDelayMs,
            maxErrorPollDelayMs,
          );
          logger.error('Priority SQS consumer poll error', {
            consecutiveReceiveErrors,
            backoffMs,
            error: formatErrorMessage(err),
          });
          await abortableSleep(backoffMs, activeController.signal);
        }
      }
    })();
  };

  const stop = (): Promise<void> => {
    if (stopPromise) {
      return stopPromise;
    }
    if (!running && !loopPromise) {
      return Promise.resolve();
    }
    stopPromise = (async () => {
      running = false;
      controller?.abort(new Error('Priority SQS consumer stopped'));
      const activeLoop = loopPromise;
      loopPromise = null;
      controller = null;
      if (activeLoop) {
        await activeLoop;
      }
    })();
    return stopPromise;
  };

  return {
    start,
    stop,
    isRunning: () => running,
    pollOnce,
  };
}
