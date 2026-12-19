/**
 * Recipe: Custom Broker & Outbox Adapter Template
 *
 * Copy-paste skeleton for adding:
 * 1. A custom `MessageBrokerAdapter` (e.g., NATS JetStream, BullMQ, Google Pub/Sub).
 *    Declare accurate `BrokerCapabilities` — when `nativeRetries: false` or
 *    `nativeDlq: false`, `@txbus/core`'s `createRetryAndDlqMiddleware` automatically
 *    polyfills exponential-backoff retries and routes exhausted/permanent errors to `publishToDlq()`.
 * 2. A custom `OutboxStoreAdapter<TMyTx>` (e.g., MySQL, Prisma, Drizzle).
 *    Always enforce owner-fenced leases (`workerId`) on `markPublished`, `markFailed`,
 *    and `moveToDeadLetter` so crashed/zombie relay workers cannot overwrite newer leases.
 */

import {
  formatErrorMessage,
  type BrokerCapabilities,
  type ClaimBatchOptions,
  type ConsumerHandler,
  type IncomingMessage,
  type MessageBrokerAdapter,
  type MessageHeaders,
  type OutboxMessage,
  type OutboxStoreAdapter,
  type SubscribeOptions,
  type SubscriptionHandle,
} from '@txbus/core';

export interface CustomRawMessage {
  id: string;
  data: string;
  headers: Record<string, string>;
  deliveryCount?: number;
  ack: () => Promise<void>;
  nak: () => Promise<void>;
}

/** Replace with your real SDK client (e.g., NATS `JetStreamClient`, BullMQ, Pub/Sub). */
export interface CustomBrokerClient {
  publish(subject: string, data: string, headers: Record<string, string>): Promise<void>;
  subscribe(
    subject: string,
    onMessage: (raw: CustomRawMessage) => Promise<void>,
  ): Promise<{ unsubscribe: () => Promise<void> }>;
}

function encodeStringHeaders(headers: MessageHeaders): Record<string, string> {
  const encoded: Record<string, string> = {};
  for (const [key, value] of Object.entries(headers)) {
    if (value !== undefined) {
      encoded[key] = String(value);
    }
  }
  return encoded;
}

function safeParseJson(raw: string): unknown {
  if (raw.length === 0) {
    return undefined;
  }
  try {
    return JSON.parse(raw) as unknown;
  } catch {
    // Never throw before `handler` / `createRetryAndDlqMiddleware` can route poison payloads to DLQ!
    return raw;
  }
}

function parseOccurredTimestamp(headers: Record<string, string>): Date {
  const raw = headers['x-txbus-original-occurred-at'] ?? headers['x-txbus-timestamp'];
  if (raw) {
    const ms = Date.parse(raw);
    if (Number.isFinite(ms)) {
      return new Date(ms);
    }
  }
  return new Date();
}

export class CustomBrokerAdapter implements MessageBrokerAdapter {
  readonly name = 'custom-broker';

  // Declare honest capabilities so @txbus/core enables the right polyfills:
  // - nativeRetries: false -> @txbus/core retries transient errors with exponential backoff
  // - nativeDlq: false     -> @txbus/core calls `publishToDlq()` after maxRetries or NonRetryableError
  readonly capabilities: BrokerCapabilities = {
    nativeRetries: false,
    nativeDlq: false,
    priorityQueues: false,
    orderedPartitions: false,
    visibilityExtension: false,
    delayedDelivery: false,
    replayable: false,
  };

  constructor(private readonly client: CustomBrokerClient) {}

  async publish(msg: OutboxMessage): Promise<void> {
    const headers = encodeStringHeaders(msg.headers);
    headers['x-txbus-id'] = msg.id;
    headers['x-txbus-idempotency-key'] = msg.idempotencyKey;
    headers['x-txbus-timestamp'] = msg.createdAt.toISOString();
    headers['x-txbus-original-occurred-at'] ??= msg.createdAt.toISOString();
    if (msg.correlationId !== undefined) {
      headers['x-correlation-id'] ??= msg.correlationId;
    }
    if (msg.causationId !== undefined) {
      headers['x-causation-id'] ??= msg.causationId;
    }

    await this.client.publish(msg.destination, JSON.stringify(msg.payload ?? null), headers);
  }

  async subscribe(
    topic: string,
    handler: ConsumerHandler,
    _opts?: SubscribeOptions,
  ): Promise<SubscriptionHandle> {
    const controller = new AbortController();
    const inFlight = new Set<Promise<void>>();

    const sub = await this.client.subscribe(topic, (raw) => {
      const task = (async () => {
        const correlationId =
          raw.headers['x-correlation-id'] ?? raw.headers['x-txbus-correlation-id'];

        const incoming: IncomingMessage = {
          id: raw.headers['x-txbus-id'] ?? raw.id,
          destination: topic,
          payload: safeParseJson(raw.data),
          rawPayload: raw.data,
          headers: { ...raw.headers },
          idempotencyKey: raw.headers['x-txbus-idempotency-key'] ?? raw.id,
          ...(correlationId !== undefined ? { correlationId } : {}),
          attempt: Math.max(1, raw.deliveryCount ?? 1),
          timestamp: parseOccurredTimestamp(raw.headers),
          brokerName: this.name,
        };

        try {
          await handler(incoming, { signal: controller.signal, brokerName: this.name });
          await raw.ack(); // CRITICAL: ack ONLY AFTER handler succeeds!
        } catch (err) {
          await raw.nak(); // Never swallow errors before ack
          throw err;
        }
      })();

      inFlight.add(task);
      return task.finally(() => {
        inFlight.delete(task);
      });
    });

    return {
      async stop(): Promise<void> {
        await sub.unsubscribe();
        controller.abort();
        if (inFlight.size > 0) {
          await Promise.allSettled(Array.from(inFlight));
        }
      },
    };
  }

  async publishToDlq(
    dlqDestination: string,
    msg: IncomingMessage,
    reason: string,
    error?: unknown,
  ): Promise<void> {
    const headers = encodeStringHeaders(msg.headers);
    headers['x-txbus-id'] = msg.id;
    headers['x-txbus-idempotency-key'] = msg.idempotencyKey;
    headers['x-txbus-death-count'] = String(Math.max(1, msg.attempt));
    headers['x-txbus-dlq-reason'] = reason;
    headers['x-txbus-original-destination'] = msg.destination;
    headers['x-txbus-dlq-error'] = error !== undefined ? formatErrorMessage(error) : reason;

    const payload =
      typeof msg.rawPayload === 'string'
        ? msg.rawPayload
        : msg.rawPayload instanceof Uint8Array
          ? Buffer.from(msg.rawPayload).toString('utf8')
          : JSON.stringify(msg.payload ?? null);

    await this.client.publish(dlqDestination, payload, headers);
  }
}

/** Replace `TMyTx` with your ORM/DB transaction handle (e.g., Drizzle/Prisma/MySQL tx). */
export interface CustomSqlTx {
  execute(sql: string, params: readonly unknown[]): Promise<unknown>;
}

export class CustomOutboxStore implements OutboxStoreAdapter<CustomSqlTx> {
  async insertInTx(tx: CustomSqlTx, event: OutboxMessage): Promise<void> {
    await tx.execute('INSERT INTO txbus_outbox (...) VALUES (...)', [event.id, event.destination]);
  }

  async claimBatch(_opts: ClaimBatchOptions): Promise<OutboxMessage[]> {
    // Required claim predicate & expired-lease accounting:
    //   WHERE published_at IS NULL
    //     AND dead_lettered_at IS NULL
    //     AND (next_attempt_at IS NULL OR next_attempt_at <= NOW())
    //     AND (locked_until IS NULL OR locked_until < NOW())
    //   ORDER BY created_at ASC LIMIT ? FOR UPDATE SKIP LOCKED
    // When reclaiming an expired lease (`locked_until IS NOT NULL AND locked_until < NOW()`),
    // also increment `attempts = attempts + 1` so crash-looping poison messages eventually DLQ.
    //
    // MySQL note (`ER_UPDATE_TABLE_USED` / error 1093):
    // MySQL forbids `UPDATE txbus_outbox WHERE id IN (SELECT id FROM txbus_outbox ...)`.
    // Run `SELECT ... FOR UPDATE SKIP LOCKED` then `UPDATE ... WHERE id IN (...)` inside a transaction.
    return [];
  }

  async markPublished(_id: string, _workerId: string): Promise<void> {
    // WHERE id = ? AND locked_by = ? AND published_at IS NULL (owner-fenced against zombie workers)
  }

  async markFailed(_id: string, _workerId: string, _err: string, _nextAt?: Date): Promise<void> {
    // WHERE id = ? AND locked_by = ? — increment attempts, clear lock, set next_attempt_at
  }

  async moveToDeadLetter(_id: string, _workerId: string, _err: string): Promise<void> {
    // WHERE id = ? AND locked_by = ? — set dead_lettered_at = NOW(), clear lock
  }
}
