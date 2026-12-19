/**
 * Minimal structural AMQP message properties compatible with `amqplib`.
 */
export interface AmqpMessagePropertiesLike {
  messageId?: string;
  correlationId?: string;
  priority?: number;
  timestamp?: number;
  headers?: Record<string, unknown>;
  persistent?: boolean;
  contentType?: string;
  deliveryMode?: number | boolean;
}

/**
 * Minimal structural delivery metadata fields attached to consumed AMQP messages.
 */
export interface AmqpConsumeMessageFieldsLike {
  deliveryTag: number;
  redelivered: boolean;
  exchange: string;
  routingKey: string;
}

/**
 * Minimal structural consumed message compatible with `amqplib`'s `ConsumeMessage`.
 */
export interface AmqpConsumeMessageLike {
  content: Buffer | Uint8Array;
  fields: AmqpConsumeMessageFieldsLike;
  properties: AmqpMessagePropertiesLike;
}

export interface AmqpAssertExchangeOptions {
  durable?: boolean;
  autoDelete?: boolean;
  internal?: boolean;
  alternateExchange?: string;
  arguments?: Record<string, unknown>;
}

export interface AmqpAssertQueueOptions {
  durable?: boolean;
  exclusive?: boolean;
  autoDelete?: boolean;
  arguments?: Record<string, unknown>;
}

export interface AmqpPublishOptions {
  persistent?: boolean;
  deliveryMode?: boolean | number;
  contentType?: string;
  messageId?: string;
  correlationId?: string;
  priority?: number;
  timestamp?: number;
  expiration?: string | number;
  headers?: Record<string, unknown>;
}

export interface AmqpConsumeOptions {
  consumerTag?: string;
  noLocal?: boolean;
  noAck?: boolean;
  exclusive?: boolean;
  priority?: number;
  arguments?: Record<string, unknown>;
}

/**
 * Minimal structural interface matching `amqplib`'s `ConfirmChannel`.
 *
 * Allows callers to pass a real `amqplib` `ConfirmChannel` or a lightweight
 * in-memory mock without introducing hard runtime or version lock-in.
 */
export interface AmqpConfirmChannelLike {
  assertExchange(
    exchange: string,
    type: string,
    options?: AmqpAssertExchangeOptions,
  ): Promise<unknown>;
  assertQueue(queue: string, options?: AmqpAssertQueueOptions): Promise<unknown>;
  bindQueue(
    queue: string,
    source: string,
    pattern: string,
    args?: Record<string, unknown>,
  ): Promise<unknown>;
  prefetch(count: number, global?: boolean): Promise<unknown> | void;
  publish(
    exchange: string,
    routingKey: string,
    content: Buffer,
    options?: AmqpPublishOptions,
  ): boolean;
  sendToQueue(
    queue: string,
    content: Buffer,
    options?: AmqpPublishOptions,
  ): boolean;
  waitForConfirms(): Promise<void>;
  consume(
    queue: string,
    onMessage: (msg: AmqpConsumeMessageLike | null) => void,
    options?: AmqpConsumeOptions,
  ): Promise<{ consumerTag: string }>;
  cancel(consumerTag: string): Promise<unknown>;
  ack(message: AmqpConsumeMessageLike, allUpTo?: boolean): void;
  nack(message: AmqpConsumeMessageLike, allUpTo?: boolean, requeue?: boolean): void;
  close(): Promise<void>;
  on?(event: string, listener: (...args: unknown[]) => void): unknown;
  once?(event: string, listener: (...args: unknown[]) => void): unknown;
  off?(event: string, listener: (...args: unknown[]) => void): unknown;
  removeListener?(event: string, listener: (...args: unknown[]) => void): unknown;
}

/**
 * Parsed RabbitMQ `x-death` entry describing why and where a message was dead-lettered.
 */
export interface RabbitMqDeathInfo {
  reason: string;
  queue: string;
  exchange: string;
  count: number;
  totalCount: number;
  routingKeys?: string[];
}

function decodeAmqpString(value: unknown): string | undefined {
  if (typeof value === 'string') {
    return value;
  }
  if (Buffer.isBuffer(value)) {
    return value.toString('utf8');
  }
  if (value instanceof Uint8Array) {
    return Buffer.from(value).toString('utf8');
  }
  return undefined;
}

function toPositiveCount(value: unknown): number {
  if (typeof value === 'number' && Number.isFinite(value)) {
    return Math.max(1, Math.trunc(value));
  }
  if (typeof value === 'bigint') {
    return Math.max(1, Number(value));
  }
  return 1;
}

/**
 * Extracts RabbitMQ dead-letter metadata from AMQP `x-death` headers.
 *
 * RabbitMQ prepends the most recent dead-letter event at `x-death[0]`;
 * `count` reflects the latest entry and `totalCount` aggregates across all
 * valid entries in `x-death` (clamped `>= 1`).
 */
export function extractRabbitMqDeathInfo(
  headers?: Record<string, unknown>,
): RabbitMqDeathInfo | null {
  if (!headers) {
    return null;
  }

  const rawXDeath = headers['x-death'];
  if (!Array.isArray(rawXDeath) || rawXDeath.length === 0) {
    return null;
  }

  let firstValid: {
    reason: string;
    queue: string;
    exchange: string;
    count: number;
    routingKeys?: string[];
  } | null = null;
  let totalCount = 0;

  for (const entry of rawXDeath) {
    if (typeof entry !== 'object' || entry === null) {
      continue;
    }

    const record = entry as Record<string, unknown>;
    const count = toPositiveCount(record['count']);
    totalCount += count;

    if (firstValid === null) {
      const reason = decodeAmqpString(record['reason']) ?? 'unknown';
      const queue = decodeAmqpString(record['queue']) ?? '';
      const exchange = decodeAmqpString(record['exchange']) ?? '';

      const rawRoutingKeys = record['routing-keys'];
      const routingKeys = Array.isArray(rawRoutingKeys)
        ? rawRoutingKeys
            .map((item) => decodeAmqpString(item))
            .filter((item): item is string => item !== undefined)
        : undefined;

      firstValid = {
        reason,
        queue,
        exchange,
        count,
        ...(routingKeys !== undefined ? { routingKeys } : {}),
      };
    }
  }

  if (firstValid === null) {
    return null;
  }

  return {
    ...firstValid,
    totalCount: Math.max(1, totalCount),
  };
}
