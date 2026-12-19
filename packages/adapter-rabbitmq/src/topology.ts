import type { AmqpConfirmChannelLike } from './amqp-types.js';

export const MIN_PRIORITY_BUCKETS = 1;
export const MAX_PRIORITY_BUCKETS = 10;
export const DEFAULT_DELIVERY_LIMIT = 3;

export interface QuorumQueueTopologyOptions {
  queue: string;
  dlxExchange?: string;
  dlxExchangeType?: 'direct' | 'topic' | 'headers' | 'fanout';
  dlqQueue?: string;
  dlqRoutingKey?: string;
  deliveryLimit?: number;
  arguments?: Record<string, unknown>;
}

export interface QuorumQueueTopologyResult {
  queue: string;
  dlxExchange: string;
  dlqQueue: string;
  dlqRoutingKey: string;
  deliveryLimit: number;
}

export interface PriorityQueueTopologyOptions {
  queue: string;
  maxPriority?: number;
  dlxExchange?: string;
  dlxExchangeType?: 'direct' | 'topic' | 'headers' | 'fanout';
  dlqQueue?: string;
  dlqRoutingKey?: string;
  arguments?: Record<string, unknown>;
}

export interface PriorityQueueTopologyResult {
  queue: string;
  maxPriority: number;
  dlxExchange: string;
  dlqQueue: string;
  dlqRoutingKey: string;
}

export interface HeadersMatchBinding {
  match: 'all' | 'any';
  headers: Record<string, string | number | boolean>;
}

export interface TopicOrHeadersBindingsOptions {
  queue: string;
  exchange: string;
  exchangeType?: 'topic' | 'headers' | 'direct' | 'fanout';
  durableExchange?: boolean;
  routingKeys?: string[];
  headersMatch?: HeadersMatchBinding;
}

export interface DelayedRetryQueueOptions {
  queue: string;
  delayMs: number;
  /** Exchange to dead-letter expired messages into (defaults to `''`, the default direct exchange). */
  mainExchange?: string;
  returnRoutingKey?: string;
  retryQueueName?: string;
  durable?: boolean;
  /** Optional `x-expires` TTL in ms for auto-cleaning dynamic delay queues. */
  expiresMs?: number;
}

export interface DelayedRetryQueueResult {
  retryQueue: string;
  delayMs: number;
  mainExchange: string;
  returnRoutingKey: string;
}

interface DeadLetterSetup {
  dlxExchange: string;
  dlqQueue: string;
  dlqRoutingKey: string;
}

async function assertDeadLetterTopology(
  channel: AmqpConfirmChannelLike,
  opts: {
    queue: string;
    dlxExchange?: string;
    dlxExchangeType?: 'direct' | 'topic' | 'headers' | 'fanout';
    dlqQueue?: string;
    dlqRoutingKey?: string;
  },
): Promise<DeadLetterSetup> {
  const dlxExchange = opts.dlxExchange ?? `${opts.queue}.dlx`;
  const dlxExchangeType = opts.dlxExchangeType ?? 'direct';
  const dlqQueue = opts.dlqQueue ?? `${opts.queue}.dlq`;
  const dlqRoutingKey = opts.dlqRoutingKey ?? opts.queue;

  await channel.assertExchange(dlxExchange, dlxExchangeType, { durable: true });
  await channel.assertQueue(dlqQueue, { durable: true });
  await channel.bindQueue(dlqQueue, dlxExchange, dlqRoutingKey);

  return { dlxExchange, dlqQueue, dlqRoutingKey };
}

/**
 * Asserts a production-safe RabbitMQ Quorum Queue with bounded delivery retries
 * (`x-delivery-limit`, default 3) and a durable Dead-Letter Exchange & Queue.
 */
export async function assertQuorumQueueTopology(
  channel: AmqpConfirmChannelLike,
  opts: QuorumQueueTopologyOptions,
): Promise<QuorumQueueTopologyResult> {
  const deliveryLimit = opts.deliveryLimit ?? DEFAULT_DELIVERY_LIMIT;
  if (!Number.isInteger(deliveryLimit) || deliveryLimit < 1) {
    throw new RangeError(
      `Quorum queue deliveryLimit must be a positive integer >= 1 (received ${String(deliveryLimit)})`,
    );
  }

  const dl = await assertDeadLetterTopology(channel, opts);

  await channel.assertQueue(opts.queue, {
    durable: true,
    arguments: {
      ...opts.arguments,
      'x-queue-type': 'quorum',
      'x-delivery-limit': deliveryLimit,
      'x-dead-letter-exchange': dl.dlxExchange,
      'x-dead-letter-routing-key': dl.dlqRoutingKey,
    },
  });

  return {
    queue: opts.queue,
    dlxExchange: dl.dlxExchange,
    dlqQueue: dl.dlqQueue,
    dlqRoutingKey: dl.dlqRoutingKey,
    deliveryLimit,
  };
}

/**
 * Asserts a durable classic Priority Queue with bounded `x-max-priority` (1-10)
 * to prevent RAM/CPU overhead from excessive priority bucket counts, wired to a DLX/DLQ.
 */
export async function assertPriorityQueueTopology(
  channel: AmqpConfirmChannelLike,
  opts: PriorityQueueTopologyOptions,
): Promise<PriorityQueueTopologyResult> {
  const maxPriority = opts.maxPriority ?? MAX_PRIORITY_BUCKETS;
  if (
    !Number.isInteger(maxPriority) ||
    maxPriority < MIN_PRIORITY_BUCKETS ||
    maxPriority > MAX_PRIORITY_BUCKETS
  ) {
    throw new RangeError(
      `Priority queue maxPriority must be an integer between ${MIN_PRIORITY_BUCKETS} and ${MAX_PRIORITY_BUCKETS} (received ${String(maxPriority)})`,
    );
  }

  const dl = await assertDeadLetterTopology(channel, opts);

  await channel.assertQueue(opts.queue, {
    durable: true,
    arguments: {
      ...opts.arguments,
      'x-max-priority': maxPriority,
      'x-dead-letter-exchange': dl.dlxExchange,
      'x-dead-letter-routing-key': dl.dlqRoutingKey,
    },
  });

  return {
    queue: opts.queue,
    maxPriority,
    dlxExchange: dl.dlxExchange,
    dlqQueue: dl.dlqQueue,
    dlqRoutingKey: dl.dlqRoutingKey,
  };
}

/**
 * Asserts an exchange and binds a queue using Topic routing key patterns
 * (`*` / `#`), Headers matching (`x-match: 'all' | 'any'`), or both.
 */
export async function assertTopicOrHeadersBindings(
  channel: AmqpConfirmChannelLike,
  opts: TopicOrHeadersBindingsOptions,
): Promise<void> {
  const hasRoutingKeys = Boolean(opts.routingKeys && opts.routingKeys.length > 0);
  const exchangeType =
    opts.exchangeType ?? (opts.headersMatch && !hasRoutingKeys ? 'headers' : 'topic');

  if (opts.headersMatch && exchangeType !== 'headers') {
    throw new RangeError(
      `headersMatch requires exchangeType 'headers' (received '${exchangeType}')`,
    );
  }

  await channel.assertExchange(opts.exchange, exchangeType, {
    durable: opts.durableExchange ?? true,
  });

  if (opts.routingKeys && opts.routingKeys.length > 0) {
    for (const routingKey of opts.routingKeys) {
      await channel.bindQueue(opts.queue, opts.exchange, routingKey);
    }
  }

  if (opts.headersMatch) {
    if (opts.headersMatch.match !== 'all' && opts.headersMatch.match !== 'any') {
      throw new RangeError(
        `headersMatch.match must be 'all' or 'any' (received ${String(opts.headersMatch.match)})`,
      );
    }

    await channel.bindQueue(opts.queue, opts.exchange, '', {
      'x-match': opts.headersMatch.match,
      ...opts.headersMatch.headers,
    });
  }

  if (!hasRoutingKeys && !opts.headersMatch) {
    const fallbackPattern = exchangeType === 'fanout' ? '' : opts.queue;
    await channel.bindQueue(opts.queue, opts.exchange, fallbackPattern);
  }
}

/**
 * Asserts a TTL bounce-back queue (`<queue>.retry.<delayMs>`) that holds failed messages
 * for `delayMs` before dead-lettering them back to `mainExchange` with `returnRoutingKey`.
 */
export async function assertDelayedRetryQueue(
  channel: AmqpConfirmChannelLike,
  opts: DelayedRetryQueueOptions,
): Promise<DelayedRetryQueueResult> {
  if (!Number.isInteger(opts.delayMs) || opts.delayMs < 0) {
    throw new RangeError(
      `Delayed retry queue delayMs must be a non-negative integer (received ${String(opts.delayMs)})`,
    );
  }
  if (opts.expiresMs !== undefined && (!Number.isInteger(opts.expiresMs) || opts.expiresMs <= 0)) {
    throw new RangeError(
      `Delayed retry queue expiresMs must be a positive integer (received ${String(opts.expiresMs)})`,
    );
  }

  const retryQueue = opts.retryQueueName ?? `${opts.queue}.retry.${opts.delayMs}`;
  const mainExchange = opts.mainExchange ?? '';
  const returnRoutingKey = opts.returnRoutingKey ?? opts.queue;

  await channel.assertQueue(retryQueue, {
    durable: opts.durable ?? true,
    arguments: {
      'x-message-ttl': opts.delayMs,
      'x-dead-letter-exchange': mainExchange,
      'x-dead-letter-routing-key': returnRoutingKey,
      ...(opts.expiresMs !== undefined ? { 'x-expires': opts.expiresMs } : {}),
    },
  });

  return {
    retryQueue,
    delayMs: opts.delayMs,
    mainExchange,
    returnRoutingKey,
  };
}
