import { randomUUID } from 'node:crypto';
import {
  formatErrorMessage,
  isRetryableError,
  NonRetryableError,
  PoisonMessageError,
  RetryableError,
  type ConsumerContext,
  type ConsumerHandler,
  type IncomingMessage,
  type Logger,
  type MessageHeaders,
} from '@txbus/core';
import type {
  SqsMessageAttributeValue,
  SqsRawMessage,
  SqsTransport,
} from './sqs-types.js';

export const SQS_MAX_VISIBILITY_SECONDS = 43_200; // 12 hours
export const SQS_MAX_DELAY_SECONDS = 900; // 15 minutes
export const SQS_MAX_MESSAGE_ATTRIBUTES = 10;

export type SqsPayloadMode = 'json-or-raw' | 'strict-json';

export type ConcurrencyLimiter = <T>(fn: () => Promise<T> | T) => Promise<T>;

export function assertFiniteInt(
  name: string,
  value: number | undefined,
  fallback: number,
  min: number,
  max?: number,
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
  if (max !== undefined && floored > max) {
    return max;
  }
  return floored;
}

export function createConcurrencyLimiter(concurrency: number): ConcurrencyLimiter {
  const maxActive = assertFiniteInt('concurrency', concurrency, 1, 1);
  let activeCount = 0;
  const queue: Array<() => void> = [];

  const next = (): void => {
    if (activeCount >= maxActive) {
      return;
    }
    const runNext = queue.shift();
    if (runNext) {
      runNext();
    }
  };

  return <T>(fn: () => Promise<T> | T): Promise<T> => {
    return new Promise<T>((resolve, reject) => {
      const execute = (): void => {
        activeCount += 1;
        Promise.resolve()
          .then(fn)
          .then(resolve, reject)
          .finally(() => {
            activeCount -= 1;
            next();
          });
      };

      if (activeCount < maxActive) {
        execute();
      } else {
        queue.push(execute);
      }
    });
  };
}

export function serializePayload(payload: unknown): string {
  if (typeof payload === 'string') {
    return payload;
  }
  if (payload instanceof Uint8Array) {
    return Buffer.from(payload).toString('utf8');
  }
  return JSON.stringify(payload ?? null);
}

export function parsePayload(raw: string, payloadMode: SqsPayloadMode = 'json-or-raw'): unknown {
  if (payloadMode === 'strict-json') {
    if (raw.length === 0) {
      throw new NonRetryableError('Empty SQS message body is not valid JSON in strict-json mode');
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

function sanitizeAttributeKey(rawKey: string): string {
  let sanitized = rawKey
    .replace(/[^a-zA-Z0-9_.-]/g, '_')
    .replace(/\.{2,}/g, '_')
    .replace(/^\.+|\.+$/g, '');
  if (sanitized.length > 256) {
    sanitized = sanitized.slice(0, 256).replace(/\.+$/g, '');
  }
  return sanitized;
}

function toAttributeValue(value: string | number | boolean): SqsMessageAttributeValue | null {
  if (typeof value === 'number') {
    if (!Number.isFinite(value)) {
      return null;
    }
    return { DataType: 'Number', StringValue: String(value) };
  }
  const str = String(value);
  if (str.length === 0) {
    return null;
  }
  return { DataType: 'String', StringValue: str };
}

/**
 * Encodes SQS/SNS `MessageAttributes` while obeying AWS hard constraints:
 * - Skips `undefined` and empty-string values (`""`)
 * - Sanitizes invalid key characters
 * - Enforces AWS's hard `<= 10` attributes cap, reserving slots for `txbus_*` system
 *   attributes first and packing overflow user headers into a single `txbus_headers` JSON attribute
 */
export function encodeMessageAttributes(
  headers: MessageHeaders,
  systemExtras?: Record<string, string | number | boolean | undefined>,
): Record<string, SqsMessageAttributeValue> {
  const attrs: Record<string, SqsMessageAttributeValue> = {};
  const systemKeys = new Set<string>();

  if (systemExtras) {
    for (const [rawKey, value] of Object.entries(systemExtras)) {
      if (value === undefined) {
        continue;
      }
      const attrVal = toAttributeValue(value);
      if (!attrVal) {
        continue;
      }
      const key = sanitizeAttributeKey(rawKey);
      if (key.length === 0 || Object.keys(attrs).length >= SQS_MAX_MESSAGE_ATTRIBUTES) {
        continue;
      }
      attrs[key] = attrVal;
      systemKeys.add(key);
    }
  }

  const userEntries: Array<{
    originalKey: string;
    sanitizedKey: string;
    rawValue: string | number | boolean;
    attrVal: SqsMessageAttributeValue;
  }> = [];

  for (const [originalKey, value] of Object.entries(headers)) {
    if (value === undefined) {
      continue;
    }
    const attrVal = toAttributeValue(value);
    if (!attrVal) {
      continue;
    }
    const sanitizedKey = sanitizeAttributeKey(originalKey);
    if (sanitizedKey.length === 0 || systemKeys.has(sanitizedKey) || sanitizedKey === 'txbus_headers') {
      continue;
    }
    userEntries.push({ originalKey, sanitizedKey, rawValue: value, attrVal });
  }

  const remainingSlots = Math.max(0, SQS_MAX_MESSAGE_ATTRIBUTES - Object.keys(attrs).length);
  if (userEntries.length <= remainingSlots) {
    for (const entry of userEntries) {
      attrs[entry.sanitizedKey] = entry.attrVal;
    }
    return attrs;
  }

  if (remainingSlots === 0) {
    return attrs;
  }

  const directCount = remainingSlots - 1;
  for (let i = 0; i < directCount; i += 1) {
    const entry = userEntries[i]!;
    attrs[entry.sanitizedKey] = entry.attrVal;
  }

  const overflow: Record<string, string | number | boolean> = {};
  for (let i = directCount; i < userEntries.length; i += 1) {
    const entry = userEntries[i]!;
    overflow[entry.originalKey] = entry.rawValue;
  }

  attrs['txbus_headers'] = {
    DataType: 'String',
    StringValue: JSON.stringify(overflow),
  };

  return attrs;
}

const RESERVED_TXBUS_ATTRS = new Set<string>([
  'txbus_id',
  'txbus_idempotency_key',
  'txbus_correlation_id',
  'txbus_headers',
]);

const FORBIDDEN_HEADER_KEYS = new Set<string>(['__proto__', 'constructor', 'prototype']);

function unpackPackedHeaders(rawJson: string | undefined, target: MessageHeaders): void {
  if (!rawJson) {
    return;
  }
  try {
    const parsed: unknown = JSON.parse(rawJson);
    if (typeof parsed !== 'object' || parsed === null || Array.isArray(parsed)) {
      return;
    }
    for (const [key, val] of Object.entries(parsed)) {
      if (FORBIDDEN_HEADER_KEYS.has(key) || target[key] !== undefined) {
        continue;
      }
      if (typeof val === 'string' || typeof val === 'number' || typeof val === 'boolean') {
        target[key] = val;
      }
    }
  } catch {
    // Ignore malformed packed headers rather than failing message decoding.
  }
}

interface SnsEnvelopeAttr {
  Type?: string;
  Value?: string;
}

function isSnsEnvelope(value: unknown): value is {
  Type: 'Notification';
  Message: string;
  TopicArn: string;
  MessageId?: string;
  MessageAttributes?: Record<string, SnsEnvelopeAttr>;
} {
  if (typeof value !== 'object' || value === null || Array.isArray(value)) {
    return false;
  }
  const rec = value as Record<string, unknown>;
  return (
    rec['Type'] === 'Notification' &&
    typeof rec['Message'] === 'string' &&
    typeof rec['TopicArn'] === 'string'
  );
}

export interface DecodeSqsMessageOptions {
  payloadMode?: SqsPayloadMode;
  unwrapSnsEnvelope?: boolean;
}

export function decodeSqsMessage(
  rawMsg: SqsRawMessage,
  brokerName: string,
  destination: string,
  metadataExtras?: Record<string, unknown>,
  priority?: number,
  decodeOpts: DecodeSqsMessageOptions = {},
): IncomingMessage {
  const payloadMode = decodeOpts.payloadMode ?? 'json-or-raw';
  const msgAttrs = rawMsg.MessageAttributes ?? {};
  const headers: MessageHeaders = {};

  for (const [key, attr] of Object.entries(msgAttrs)) {
    if (RESERVED_TXBUS_ATTRS.has(key) || FORBIDDEN_HEADER_KEYS.has(key)) {
      continue;
    }
    if (attr.StringValue !== undefined) {
      if (attr.DataType === 'Number') {
        const num = Number(attr.StringValue);
        headers[key] = Number.isFinite(num) ? num : attr.StringValue;
      } else {
        headers[key] = attr.StringValue;
      }
    } else if (attr.BinaryValue !== undefined) {
      headers[key] = Buffer.from(attr.BinaryValue).toString('utf8');
    }
  }

  unpackPackedHeaders(msgAttrs['txbus_headers']?.StringValue, headers);

  let rawPayload = rawMsg.Body ?? '';
  let parsedPayload: unknown;
  let snsIdAttr: string | undefined;
  let snsIdemAttr: string | undefined;
  let snsCorrAttr: string | undefined;
  const snsMetadata: Record<string, unknown> = {};

  if (decodeOpts.unwrapSnsEnvelope) {
    let envelopeCandidate: unknown;
    try {
      envelopeCandidate = rawPayload.length > 0 ? JSON.parse(rawPayload) : null;
    } catch {
      envelopeCandidate = undefined;
    }

    if (isSnsEnvelope(envelopeCandidate)) {
      rawPayload = envelopeCandidate.Message;
      snsMetadata['snsTopicArn'] = envelopeCandidate.TopicArn;
      if (envelopeCandidate.MessageId) {
        snsMetadata['snsMessageId'] = envelopeCandidate.MessageId;
      }
      if (envelopeCandidate.MessageAttributes) {
        for (const [key, attr] of Object.entries(envelopeCandidate.MessageAttributes)) {
          if (attr.Value === undefined || FORBIDDEN_HEADER_KEYS.has(key)) {
            continue;
          }
          if (key === 'txbus_id') {
            snsIdAttr = attr.Value;
          } else if (key === 'txbus_idempotency_key') {
            snsIdemAttr = attr.Value;
          } else if (key === 'txbus_correlation_id') {
            snsCorrAttr = attr.Value;
          } else if (key === 'txbus_headers') {
            unpackPackedHeaders(attr.Value, headers);
          } else if (headers[key] === undefined) {
            if (attr.Type === 'Number') {
              const num = Number(attr.Value);
              headers[key] = Number.isFinite(num) ? num : attr.Value;
            } else {
              headers[key] = attr.Value;
            }
          }
        }
      }
      parsedPayload = parsePayload(rawPayload, payloadMode);
    } else {
      parsedPayload = parsePayload(rawPayload, payloadMode);
    }
  } else {
    parsedPayload = parsePayload(rawPayload, payloadMode);
  }

  const idAttr = msgAttrs['txbus_id']?.StringValue ?? snsIdAttr;
  const id = idAttr && idAttr.length > 0 ? idAttr : (rawMsg.MessageId ?? randomUUID());

  const idemAttr = msgAttrs['txbus_idempotency_key']?.StringValue ?? snsIdemAttr;
  const idempotencyKey = idemAttr && idemAttr.length > 0 ? idemAttr : id;

  const corrAttr = msgAttrs['txbus_correlation_id']?.StringValue ?? snsCorrAttr;
  const headerCorr = headers['x-correlation-id'];
  const correlationId =
    corrAttr && corrAttr.length > 0
      ? corrAttr
      : typeof headerCorr === 'string' && headerCorr.length > 0
        ? headerCorr
        : undefined;

  const rawAttempt = Number.parseInt(rawMsg.Attributes?.['ApproximateReceiveCount'] ?? '1', 10);
  const attempt = Number.isFinite(rawAttempt) && rawAttempt > 0 ? rawAttempt : 1;

  const sentTimestampMs = Number(rawMsg.Attributes?.['SentTimestamp']);
  const timestamp =
    Number.isFinite(sentTimestampMs) && sentTimestampMs > 0
      ? new Date(sentTimestampMs)
      : new Date();

  const partitionKey = rawMsg.Attributes?.['MessageGroupId'];

  return {
    id,
    destination,
    payload: parsedPayload,
    rawPayload,
    headers,
    partitionKey,
    priority,
    idempotencyKey,
    correlationId,
    attempt,
    timestamp,
    brokerName,
    metadata: {
      messageId: rawMsg.MessageId,
      receiptHandle: rawMsg.ReceiptHandle,
      approximateReceiveCount: attempt,
      ...snsMetadata,
      ...metadataExtras,
    },
  };
}

export function buildDlqMessageAttributes(
  msg: IncomingMessage,
  reason: string,
  error?: unknown,
): Record<string, SqsMessageAttributeValue> {
  const deathCount =
    error instanceof PoisonMessageError
      ? Math.max(msg.attempt, error.attempts)
      : Math.max(1, msg.attempt);

  return encodeMessageAttributes(msg.headers, {
    txbus_id: msg.id,
    txbus_idempotency_key: msg.idempotencyKey,
    txbus_correlation_id: msg.correlationId,
    txbus_dlq_reason: reason,
    txbus_original_destination: msg.destination,
    txbus_death_count: deathCount,
    txbus_error: error !== undefined ? formatErrorMessage(error) : reason,
  });
}

export async function sendRawMessageToDlq(
  transport: SqsTransport,
  dlqQueueUrl: string,
  msg: IncomingMessage,
  reason: string,
  error?: unknown,
): Promise<void> {
  const messageBody =
    typeof msg.rawPayload === 'string'
      ? msg.rawPayload
      : msg.rawPayload instanceof Uint8Array
        ? Buffer.from(msg.rawPayload).toString('utf8')
        : serializePayload(msg.payload);

  const isFifo = dlqQueueUrl.endsWith('.fifo');

  await transport.sendMessage({
    QueueUrl: dlqQueueUrl,
    MessageBody: messageBody,
    MessageAttributes: buildDlqMessageAttributes(msg, reason, error),
    ...(isFifo
      ? {
          MessageGroupId: msg.partitionKey ?? 'default',
          MessageDeduplicationId: `${msg.idempotencyKey || msg.id}-dlq-${Math.max(1, msg.attempt)}`,
        }
      : {}),
  });
}

export function computeRetryVisibilitySeconds(
  attempt: number,
  baseBackoffSeconds: number,
  maxBackoffSeconds: number,
  err: unknown,
): number {
  const clampedMax = Math.min(SQS_MAX_VISIBILITY_SECONDS, Math.max(1, Math.floor(maxBackoffSeconds)));
  const clampedBase = Math.min(clampedMax, Math.max(1, Math.floor(baseBackoffSeconds)));

  if (
    err instanceof RetryableError &&
    err.retryAfterMs !== undefined &&
    Number.isFinite(err.retryAfterMs) &&
    err.retryAfterMs >= 0
  ) {
    return Math.min(clampedMax, Math.max(0, Math.ceil(err.retryAfterMs / 1000)));
  }

  const exp = clampedBase * Math.pow(2, Math.max(0, attempt - 1));
  return Math.min(clampedMax, Math.floor(exp));
}

export function computeErrorBackoffDelayMs(
  consecutiveErrors: number,
  baseDelayMs: number,
  maxDelayMs: number,
): number {
  const exp = baseDelayMs * Math.pow(2, Math.min(10, Math.max(0, consecutiveErrors - 1)));
  const capped = Math.min(maxDelayMs, exp);
  const jitter = 0.5 + Math.random() * 0.5;
  return Math.max(1, Math.floor(capped * jitter));
}

export async function resetAbandonedBatchVisibility(
  transport: SqsTransport,
  queueUrl: string,
  messages: SqsRawMessage[],
  logger: Logger,
): Promise<void> {
  const handles = messages
    .map((m) => m.ReceiptHandle)
    .filter((rh): rh is string => typeof rh === 'string' && rh.length > 0);
  if (handles.length === 0) {
    return;
  }

  await Promise.allSettled(
    handles.map(async (ReceiptHandle) => {
      try {
        await transport.changeMessageVisibility({
          QueueUrl: queueUrl,
          ReceiptHandle,
          VisibilityTimeout: 0,
        });
      } catch (err) {
        logger.warn('Failed to reset SQS visibility for abandoned message during shutdown', {
          queueUrl,
          error: formatErrorMessage(err),
        });
      }
    }),
  );
}

export interface ProcessSqsMessageOptions {
  transport: SqsTransport;
  queueUrl: string;
  destination: string;
  brokerName: string;
  rawMsg: SqsRawMessage;
  handler: ConsumerHandler;
  signal: AbortSignal;
  receivedAt?: number;
  visibilityTimeoutSeconds: number;
  autoExtendVisibility: boolean;
  baseBackoffSeconds: number;
  maxBackoffSeconds: number;
  dlqQueueUrl?: string;
  priority?: number;
  metadataExtras?: Record<string, unknown>;
  payloadMode?: SqsPayloadMode;
  unwrapSnsEnvelope?: boolean;
  logger: Logger;
}

export async function processSqsMessage(opts: ProcessSqsMessageOptions): Promise<void> {
  const receiptHandle = opts.rawMsg.ReceiptHandle;
  if (!receiptHandle) {
    opts.logger.warn('Received SQS message without ReceiptHandle; skipping', {
      messageId: opts.rawMsg.MessageId,
      queueUrl: opts.queueUrl,
    });
    return;
  }

  const visibilitySec = Math.min(
    SQS_MAX_VISIBILITY_SECONDS,
    Math.max(1, Math.floor(opts.visibilityTimeoutSeconds)),
  );
  const startedAt = opts.receivedAt ?? Date.now();
  const msgController = new AbortController();

  const onOuterAbort = (): void => {
    msgController.abort(opts.signal.reason);
  };
  if (opts.signal.aborted) {
    msgController.abort(opts.signal.reason);
  } else {
    opts.signal.addEventListener('abort', onOuterAbort, { once: true });
  }

  let finished = false;
  let inFlightExtend: Promise<void> | null = null;
  let extendTimer: ReturnType<typeof setInterval> | undefined;

  const stopExtender = async (): Promise<void> => {
    finished = true;
    if (extendTimer !== undefined) {
      clearInterval(extendTimer);
      extendTimer = undefined;
    }
    if (inFlightExtend) {
      await inFlightExtend;
      inFlightExtend = null;
    }
  };

  if (opts.autoExtendVisibility) {
    const extendIntervalMs = Math.max(10, Math.floor(visibilitySec * 500));
    extendTimer = setInterval(() => {
      if (finished || inFlightExtend !== null || msgController.signal.aborted) {
        return;
      }
      const elapsedSec = Math.floor((Date.now() - startedAt) / 1000);
      const remainingMax = SQS_MAX_VISIBILITY_SECONDS - elapsedSec;
      if (remainingMax <= 0) {
        opts.logger.error('SQS 12-hour maximum visibility timeout exhausted; aborting handler', {
          messageId: opts.rawMsg.MessageId,
          queueUrl: opts.queueUrl,
        });
        msgController.abort(new Error('SQS 12-hour maximum visibility timeout exhausted'));
        finished = true;
        if (extendTimer !== undefined) {
          clearInterval(extendTimer);
          extendTimer = undefined;
        }
        return;
      }

      const nextVisibility = Math.min(visibilitySec, remainingMax);
      inFlightExtend = Promise.resolve()
        .then(() =>
          opts.transport.changeMessageVisibility({
            QueueUrl: opts.queueUrl,
            ReceiptHandle: receiptHandle,
            VisibilityTimeout: nextVisibility,
          }),
        )
        .catch((err) => {
          opts.logger.warn('Failed to auto-extend SQS visibility timeout', {
            messageId: opts.rawMsg.MessageId,
            error: formatErrorMessage(err),
          });
        })
        .finally(() => {
          inFlightExtend = null;
        });
    }, extendIntervalMs);
    extendTimer.unref?.();
  }

  const ctx: ConsumerContext = {
    signal: msgController.signal,
    brokerName: opts.brokerName,
    extendVisibility: async (extraSeconds: number): Promise<void> => {
      const elapsedSec = Math.floor((Date.now() - startedAt) / 1000);
      const remainingMax = Math.max(0, SQS_MAX_VISIBILITY_SECONDS - elapsedSec);
      const clamped = Math.min(remainingMax, Math.max(0, Math.floor(extraSeconds)));
      await opts.transport.changeMessageVisibility({
        QueueUrl: opts.queueUrl,
        ReceiptHandle: receiptHandle,
        VisibilityTimeout: clamped,
      });
    },
  };

  let incoming: IncomingMessage | undefined;

  try {
    incoming = decodeSqsMessage(
      opts.rawMsg,
      opts.brokerName,
      opts.destination,
      opts.metadataExtras,
      opts.priority,
      {
        payloadMode: opts.payloadMode,
        unwrapSnsEnvelope: opts.unwrapSnsEnvelope,
      },
    );

    await opts.handler(incoming, ctx);
    await stopExtender();

    // Strict delete-last invariant: delete ONLY AFTER handler succeeds and extender settles.
    try {
      await opts.transport.deleteMessage({
        QueueUrl: opts.queueUrl,
        ReceiptHandle: receiptHandle,
      });
    } catch (delErr) {
      opts.logger.error('Failed to delete SQS message after successful handler execution', {
        messageId: incoming.id,
        queueUrl: opts.queueUrl,
        error: formatErrorMessage(delErr),
      });
    }
  } catch (err) {
    await stopExtender();

    const fallbackMsg: IncomingMessage =
      incoming ??
      decodeSqsMessage(
        opts.rawMsg,
        opts.brokerName,
        opts.destination,
        opts.metadataExtras,
        opts.priority,
        { payloadMode: 'json-or-raw', unwrapSnsEnvelope: false },
      );

    if (!isRetryableError(err)) {
      if (opts.dlqQueueUrl) {
        try {
          await sendRawMessageToDlq(
            opts.transport,
            opts.dlqQueueUrl,
            fallbackMsg,
            formatErrorMessage(err),
            err,
          );
          await opts.transport.deleteMessage({
            QueueUrl: opts.queueUrl,
            ReceiptHandle: receiptHandle,
          });
        } catch (dlqErr) {
          opts.logger.error('Failed to route NonRetryableError message to SQS DLQ', {
            messageId: fallbackMsg.id,
            dlqQueueUrl: opts.dlqQueueUrl,
            error: formatErrorMessage(dlqErr),
          });
        }
      }
      // If no DLQ URL is explicitly configured, leave un-deleted for SQS RedrivePolicy.
      return;
    }

    // RetryableError or unknown error: NEVER delete! Apply exponential backoff via ChangeMessageVisibility.
    const backoffSeconds = computeRetryVisibilitySeconds(
      fallbackMsg.attempt,
      opts.baseBackoffSeconds,
      opts.maxBackoffSeconds,
      err,
    );

    try {
      await opts.transport.changeMessageVisibility({
        QueueUrl: opts.queueUrl,
        ReceiptHandle: receiptHandle,
        VisibilityTimeout: backoffSeconds,
      });
    } catch (visErr) {
      opts.logger.warn('Failed to update SQS visibility backoff on retryable error', {
        messageId: fallbackMsg.id,
        error: formatErrorMessage(visErr),
      });
    }
  } finally {
    opts.signal.removeEventListener('abort', onOuterAbort);
  }
}

export function abortableSleep(ms: number, signal: AbortSignal): Promise<void> {
  if (ms <= 0 || signal.aborted) {
    return Promise.resolve();
  }
  return new Promise<void>((resolve) => {
    const onAbort = (): void => {
      clearTimeout(timer);
      resolve();
    };
    const timer = setTimeout(() => {
      signal.removeEventListener('abort', onAbort);
      resolve();
    }, ms);
    timer.unref?.();
    signal.addEventListener('abort', onAbort, { once: true });
  });
}
