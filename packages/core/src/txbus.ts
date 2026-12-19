import { randomUUID } from 'node:crypto';
import { assertBrokerCapabilities } from './decision-advisor.js';
import { DlqRemediationWorker, ReplayController, type DlqRemediationWorkerOptions } from './dlq.js';
import { formatErrorMessage, RoutingError, TxBusError } from './errors.js';
import {
  composeMiddleware,
  createCorrelationMiddleware,
  createIdempotencyMiddleware,
  createRetryAndDlqMiddleware,
} from './middleware.js';
import { OutboxRelay, type OutboxRelayOptions } from './outbox-relay.js';
import { RouteResolver } from './routing.js';
import {
  noopLogger,
  type ConsumerHandler,
  type ConsumerMiddleware,
  type DeadLetterStore,
  type IdempotencyStore,
  type Logger,
  type MessageBrokerAdapter,
  type MessageHeaders,
  type NewOutboxEvent,
  type OutboxMessage,
  type OutboxStoreAdapter,
  type SubscribeOptions,
  type SubscriptionHandle,
} from './types.js';

export type BrokerKeyOf<TBrokers extends Record<string, MessageBrokerAdapter>> = Extract<
  keyof TBrokers,
  string
>;

export interface TxBusConfig<
  TTx = unknown,
  TBrokers extends Record<string, MessageBrokerAdapter> = Record<string, MessageBrokerAdapter>,
> {
  outbox?: OutboxStoreAdapter<TTx>;
  brokers: TBrokers;
  routes?: Record<string, BrokerKeyOf<TBrokers>>;
  defaultBroker?: BrokerKeyOf<TBrokers>;
  idempotency?: IdempotencyStore;
  deadLetters?: DeadLetterStore<TTx>;
  strictCapabilities?: boolean;
  defaultSubscribeOptions?: Partial<SubscribeOptions>;
  relayDefaults?: Partial<Omit<OutboxRelayOptions, 'outbox' | 'resolveBroker'>>;
  logger?: Logger;
}

export interface CreateDlqWorkerOptions<
  TBrokerKey extends string = string,
> extends Omit<DlqRemediationWorkerOptions, 'broker' | 'deadLetters'> {
  broker?: MessageBrokerAdapter;
  brokerKey?: TBrokerKey;
  deadLetters?: DlqRemediationWorkerOptions['deadLetters'];
}

export interface TxBus<
  TTx = unknown,
  TBrokers extends Record<string, MessageBrokerAdapter> = Record<string, MessageBrokerAdapter>,
> {
  readonly brokers: TBrokers;
  readonly outbox?: OutboxStoreAdapter<TTx>;
  readonly idempotency?: IdempotencyStore;
  readonly deadLetters?: DeadLetterStore<TTx>;
  buildOutboxMessage<TPayload = unknown>(event: NewOutboxEvent<TPayload>): OutboxMessage<TPayload>;
  enqueueInTx<TPayload = unknown>(
    tx: TTx,
    event: NewOutboxEvent<TPayload>,
  ): Promise<OutboxMessage<TPayload>>;
  enqueueBatchInTx<TPayload = unknown>(
    tx: TTx,
    events: NewOutboxEvent<TPayload>[],
  ): Promise<OutboxMessage<TPayload>[]>;
  resolveBroker(destination: string): MessageBrokerAdapter;
  createRelay(opts?: Partial<OutboxRelayOptions>): OutboxRelay;
  subscribe<TPayload = unknown>(
    topic: string,
    handler: ConsumerHandler<TPayload>,
    opts?: SubscribeOptions,
  ): Promise<SubscriptionHandle>;
  createDlqRemediationWorker(
    opts: CreateDlqWorkerOptions<BrokerKeyOf<TBrokers>>,
  ): DlqRemediationWorker;
  createReplayController(
    runInTx: <TResult>(fn: (tx: TTx) => Promise<TResult>) => Promise<TResult>,
  ): ReplayController<TTx>;
  close(): Promise<void>;
}

/**
 * Creates a configured `@txbus/core` instance unifying transactional outbox enqueuing,
 * destination-based multi-broker routing, idempotent/retry-safe subscriptions, relay
 * workers, and dead-letter remediation.
 */
export function createTxBus<
  TTx = unknown,
  TBrokers extends Record<string, MessageBrokerAdapter> = Record<string, MessageBrokerAdapter>,
>(config: TxBusConfig<TTx, TBrokers>): TxBus<TTx, TBrokers> {
  const logger = config.logger ?? noopLogger;
  const resolver = new RouteResolver<BrokerKeyOf<TBrokers>>({
    routes: config.routes ?? {},
    defaultBroker: config.defaultBroker,
  });

  const requireOutbox = (action: string): OutboxStoreAdapter<TTx> => {
    if (!config.outbox) {
      throw new TxBusError(
        `Cannot ${action} without an OutboxStoreAdapter configured on TxBus`,
        'MISSING_OUTBOX_STORE',
      );
    }
    return config.outbox;
  };

  const activeSubscriptions = new Set<SubscriptionHandle>();

  const lookupBrokerByKey = (destination: string, brokerKey: BrokerKeyOf<TBrokers>): MessageBrokerAdapter => {
    const broker = config.brokers[brokerKey];
    if (!broker) {
      throw new RoutingError(
        destination,
        `Route for "${destination}" resolved to unknown broker key "${brokerKey}"`,
      );
    }
    return broker;
  };

  const resolveBroker = (destination: string): MessageBrokerAdapter => {
    const brokerKey = resolver.resolve(destination);
    return lookupBrokerByKey(destination, brokerKey);
  };

  const buildOutboxMessage = <TPayload = unknown>(
    event: NewOutboxEvent<TPayload>,
  ): OutboxMessage<TPayload> => {
    const id = event.id ?? randomUUID();
    const idempotencyKey = event.idempotencyKey ?? id;
    const createdAt = event.occurredAt ?? new Date();
    const headers: MessageHeaders = { ...(event.headers ?? {}) };

    if (headers['x-txbus-original-occurred-at'] === undefined) {
      headers['x-txbus-original-occurred-at'] = createdAt.toISOString();
    }
    if (event.correlationId !== undefined && headers['x-correlation-id'] === undefined) {
      headers['x-correlation-id'] = event.correlationId;
    }
    if (event.causationId !== undefined && headers['x-causation-id'] === undefined) {
      headers['x-causation-id'] = event.causationId;
    }

    return {
      id,
      destination: event.destination,
      payload: event.payload,
      headers,
      partitionKey: event.partitionKey,
      priority: event.priority,
      idempotencyKey,
      correlationId: event.correlationId,
      causationId: event.causationId,
      delayMs: event.delayMs,
      attempts: 0,
      createdAt,
      publishedAt: null,
      lockedBy: null,
      lockedUntil: null,
      lastError: null,
    };
  };

  const validateOutgoingEvent = (event: NewOutboxEvent): void => {
    const broker = resolveBroker(event.destination);
    if (!config.strictCapabilities) {
      return;
    }
    if (event.priority !== undefined) {
      assertBrokerCapabilities(
        broker,
        { priorityQueues: true },
        `Enqueue "${event.destination}"`,
      );
    }
    if (event.delayMs !== undefined && event.delayMs > 0) {
      assertBrokerCapabilities(
        broker,
        { delayedDelivery: true },
        `Enqueue "${event.destination}"`,
      );
    }
  };

  const enqueueInTx = async <TPayload = unknown>(
    tx: TTx,
    event: NewOutboxEvent<TPayload>,
  ): Promise<OutboxMessage<TPayload>> => {
    const outbox = requireOutbox('enqueueInTx');
    validateOutgoingEvent(event);
    const msg = buildOutboxMessage(event);
    await outbox.insertInTx(tx, msg);
    return msg;
  };

  const enqueueBatchInTx = async <TPayload = unknown>(
    tx: TTx,
    events: NewOutboxEvent<TPayload>[],
  ): Promise<OutboxMessage<TPayload>[]> => {
    if (events.length === 0) {
      return [];
    }

    const outbox = requireOutbox('enqueueBatchInTx');
    const messages: OutboxMessage<TPayload>[] = [];
    for (const event of events) {
      validateOutgoingEvent(event);
      messages.push(buildOutboxMessage(event));
    }

    if (outbox.insertBatchInTx) {
      await outbox.insertBatchInTx(tx, messages);
    } else {
      for (const msg of messages) {
        await outbox.insertInTx(tx, msg);
      }
    }

    return messages;
  };

  const createRelay = (opts?: Partial<OutboxRelayOptions>): OutboxRelay => {
    const outbox = opts?.outbox ?? requireOutbox('createRelay');
    return new OutboxRelay({
      deadLetters: config.deadLetters,
      logger,
      ...config.relayDefaults,
      ...opts,
      outbox,
      resolveBroker: opts?.resolveBroker ?? resolveBroker,
    });
  };

  const subscribe = async <TPayload = unknown>(
    topic: string,
    handler: ConsumerHandler<TPayload>,
    opts?: SubscribeOptions,
  ): Promise<SubscriptionHandle> => {
    const broker = resolveBroker(topic);
    const mergedOpts: SubscribeOptions = {
      ...config.defaultSubscribeOptions,
      ...opts,
    };

    if (config.strictCapabilities && mergedOpts.priority !== undefined) {
      assertBrokerCapabilities(broker, { priorityQueues: true }, `Subscribe "${topic}"`);
    }

    const middlewares: ConsumerMiddleware[] = [
      createCorrelationMiddleware(),
      createRetryAndDlqMiddleware({
        broker,
        maxRetries: mergedOpts.maxRetries ?? 3,
        retryBackoffMs: mergedOpts.retryBackoffMs ?? 250,
        maxRetryBackoffMs: mergedOpts.maxRetryBackoffMs ?? 10_000,
        dlqDestination: mergedOpts.dlqDestination ?? `${topic}.dlq`,
        logger,
        onRetry: (msg, attempt, error, delayMs) => {
          logger.warn('Retrying consumer message after transient failure', {
            topic,
            messageId: msg.id,
            attempt,
            delayMs,
            error: formatErrorMessage(error),
          });
        },
        onDlq: (msg, dlqDestination, reason) => {
          logger.error('Consumer message routed to dead-letter destination', {
            topic,
            messageId: msg.id,
            dlqDestination,
            reason,
          });
        },
      }),
    ];

    if (config.idempotency && !mergedOpts.disableIdempotency) {
      middlewares.push(
        createIdempotencyMiddleware(config.idempotency, {
          ttlSeconds: mergedOpts.idempotencyTtlSeconds,
          leaseTtlSeconds: mergedOpts.idempotencyLeaseTtlSeconds,
          keyExtractor: mergedOpts.idempotencyKeyExtractor,
          logger,
        }),
      );
    }

    if (mergedOpts.middlewares && mergedOpts.middlewares.length > 0) {
      middlewares.push(...mergedOpts.middlewares);
    }

    const wrappedHandler = composeMiddleware(middlewares, handler as ConsumerHandler);
    const rawHandle = await broker.subscribe(topic, wrappedHandler, mergedOpts);

    const trackedHandle: SubscriptionHandle = {
      async stop(): Promise<void> {
        activeSubscriptions.delete(trackedHandle);
        await rawHandle.stop();
      },
    };
    activeSubscriptions.add(trackedHandle);

    return trackedHandle;
  };

  const resolveDlqWorkerBroker = (
    opts: CreateDlqWorkerOptions<BrokerKeyOf<TBrokers>>,
  ): MessageBrokerAdapter => {
    if (opts.broker) {
      return opts.broker;
    }
    if (opts.brokerKey !== undefined) {
      return lookupBrokerByKey(opts.dlqTopic, opts.brokerKey);
    }

    const directKey = resolver.tryResolve(opts.dlqTopic);
    if (directKey !== undefined) {
      return lookupBrokerByKey(opts.dlqTopic, directKey);
    }

    if (opts.dlqTopic.endsWith('.dlq') && opts.dlqTopic.length > 4) {
      const strippedTopic = opts.dlqTopic.slice(0, -4);
      const strippedKey = resolver.tryResolve(strippedTopic);
      if (strippedKey !== undefined) {
        return lookupBrokerByKey(opts.dlqTopic, strippedKey);
      }
    }

    throw new RoutingError(opts.dlqTopic);
  };

  const createDlqRemediationWorker = (
    opts: CreateDlqWorkerOptions<BrokerKeyOf<TBrokers>>,
  ): DlqRemediationWorker => {
    const deadLetters = opts.deadLetters ?? config.deadLetters;
    if (!deadLetters) {
      throw new TxBusError(
        'Cannot create DlqRemediationWorker without a DeadLetterStore configured on TxBus or passed in options',
        'MISSING_DEAD_LETTER_STORE',
      );
    }

    const broker = resolveDlqWorkerBroker(opts);
    return new DlqRemediationWorker({
      ...opts,
      broker,
      deadLetters,
      logger: opts.logger ?? logger,
    });
  };

  const createReplayController = (
    runInTx: <TResult>(fn: (tx: TTx) => Promise<TResult>) => Promise<TResult>,
  ): ReplayController<TTx> => {
    if (!config.deadLetters) {
      throw new TxBusError(
        'Cannot create ReplayController without a DeadLetterStore configured on TxBus',
        'MISSING_DEAD_LETTER_STORE',
      );
    }
    const outbox = requireOutbox('createReplayController');
    return new ReplayController<TTx>({
      runInTx,
      deadLetters: config.deadLetters,
      outbox,
      logger,
    });
  };

  const close = async (): Promise<void> => {
    const failures: unknown[] = [];

    const subscriptions = Array.from(activeSubscriptions);
    const subResults = await Promise.allSettled(subscriptions.map((sub) => sub.stop()));
    for (const res of subResults) {
      if (res.status === 'rejected') {
        failures.push(res.reason);
      }
    }

    const uniqueBrokers = new Set<MessageBrokerAdapter>(Object.values(config.brokers));
    const brokerResults = await Promise.allSettled(
      Array.from(uniqueBrokers).map(async (broker) => {
        if (broker.close) {
          await broker.close();
        }
      }),
    );
    for (const res of brokerResults) {
      if (res.status === 'rejected') {
        failures.push(res.reason);
      }
    }

    if (failures.length > 0) {
      throw new AggregateError(
        failures,
        `Failed to cleanly close TxBus (${failures.length} error(s))`,
      );
    }
  };

  return {
    brokers: config.brokers,
    outbox: config.outbox,
    idempotency: config.idempotency,
    deadLetters: config.deadLetters,
    buildOutboxMessage,
    enqueueInTx,
    enqueueBatchInTx,
    resolveBroker,
    createRelay,
    subscribe,
    createDlqRemediationWorker,
    createReplayController,
    close,
  };
}
