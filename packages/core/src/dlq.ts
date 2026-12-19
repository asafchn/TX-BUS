import { randomUUID } from 'node:crypto';
import { inspect } from 'node:util';
import { formatErrorMessage, NonRetryableError } from './errors.js';
import {
  noopLogger,
  type DeadLetterRecord,
  type DeadLetterRelayStore,
  type DeadLetterStore,
  type IncomingMessage,
  type Logger,
  type MessageBrokerAdapter,
  type MessageHeaders,
  type OutboxMessage,
  type OutboxStoreAdapter,
  type SubscribeOptions,
  type SubscriptionHandle,
} from './types.js';

const DEAD_LETTER_HEADERS = new Set<string>([
  'x-death',
  'x-delivery-count',
  'x-first-death-exchange',
  'x-first-death-queue',
  'x-first-death-reason',
  'x-last-death-exchange',
  'x-last-death-queue',
  'x-last-death-reason',
  'x-txbus-dlq-reason',
  'x-txbus-original-destination',
  'x-txbus-death-count',
]);

/**
 * Removes broker and txbus dead-letter metadata headers from a message header map
 * so replayed messages start clean without inheriting old `x-death` counters,
 * while preserving `x-txbus-original-occurred-at`, `x-txbus-idempotency-key`,
 * and `x-correlation-id`.
 */
export function stripDeadLetterHeaders(headers: MessageHeaders): MessageHeaders {
  const cleaned: MessageHeaders = {};
  for (const [key, value] of Object.entries(headers)) {
    if (!DEAD_LETTER_HEADERS.has(key.toLowerCase())) {
      cleaned[key] = value;
    }
  }
  return cleaned;
}

export interface DlqRemediationWorkerOptions {
  broker: MessageBrokerAdapter;
  dlqTopic: string;
  deadLetters: DeadLetterRelayStore;
  defaultOriginalDestination?: string;
  subscribeOptions?: SubscribeOptions;
  onAlert?: (record: DeadLetterRecord) => Promise<void> | void;
  logger?: Logger;
}

function safeJsonStringify(value: unknown): string {
  try {
    const serialized = JSON.stringify(value ?? null, (_k, v: unknown) =>
      typeof v === 'bigint' ? v.toString() : v,
    );
    return typeof serialized === 'string' ? serialized : String(value);
  } catch {
    return inspect(value, { depth: 4, breakLength: Infinity });
  }
}

function extractRawPayloadString(msg: IncomingMessage): string {
  if (typeof msg.rawPayload === 'string') {
    return msg.rawPayload;
  }
  if (msg.rawPayload instanceof Uint8Array) {
    return Buffer.from(msg.rawPayload).toString('utf8');
  }
  if (typeof msg.payload === 'string') {
    return msg.payload;
  }
  return safeJsonStringify(msg.payload);
}

interface ParsedDeathInfo {
  queue?: string;
  reason?: string;
  count?: number;
}

function toPositiveInt(value: unknown): number | undefined {
  if (typeof value === 'number' && Number.isFinite(value) && value > 0) {
    return Math.floor(value);
  }
  if (typeof value === 'string' && value.length > 0) {
    const parsed = Number.parseInt(value, 10);
    if (Number.isFinite(parsed) && parsed > 0) {
      return parsed;
    }
  }
  return undefined;
}

function parseXDeathEntry(raw: unknown): ParsedDeathInfo {
  let candidate: unknown = raw;
  if (typeof raw === 'string') {
    try {
      candidate = JSON.parse(raw) as unknown;
    } catch {
      return {};
    }
  }
  if (Array.isArray(candidate) && candidate.length > 0) {
    candidate = candidate[0];
  }
  if (candidate !== null && typeof candidate === 'object') {
    const obj = candidate as Record<string, unknown>;
    return {
      queue: typeof obj['queue'] === 'string' && obj['queue'].length > 0 ? obj['queue'] : undefined,
      reason:
        typeof obj['reason'] === 'string' && obj['reason'].length > 0 ? obj['reason'] : undefined,
      count: toPositiveInt(obj['count']),
    };
  }
  return {};
}

function parseMetadataDeathInfo(metadata?: Record<string, unknown>): ParsedDeathInfo & {
  originalDestination?: string;
  approximateReceiveCount?: number;
} {
  if (!metadata) {
    return {};
  }
  const deathInfo = metadata['deathInfo'];
  const parsedFromDeathInfo =
    deathInfo !== null && typeof deathInfo === 'object'
      ? parseXDeathEntry(deathInfo)
      : {};
  const deathObj =
    deathInfo !== null && typeof deathInfo === 'object'
      ? (deathInfo as Record<string, unknown>)
      : undefined;

  const originalDestination =
    typeof deathObj?.['originalDestination'] === 'string' &&
    deathObj['originalDestination'].length > 0
      ? deathObj['originalDestination']
      : parsedFromDeathInfo.queue;

  const reason =
    typeof deathObj?.['failureReason'] === 'string' && deathObj['failureReason'].length > 0
      ? deathObj['failureReason']
      : parsedFromDeathInfo.reason;

  const count =
    toPositiveInt(deathObj?.['deathCount']) ?? parsedFromDeathInfo.count;

  const approximateReceiveCount = toPositiveInt(
    metadata['ApproximateReceiveCount'] ??
      (metadata['attributes'] !== null && typeof metadata['attributes'] === 'object'
        ? (metadata['attributes'] as Record<string, unknown>)['ApproximateReceiveCount']
        : undefined),
  );

  return {
    originalDestination,
    queue: parsedFromDeathInfo.queue,
    reason,
    count,
    approximateReceiveCount,
  };
}

function nonEmptyString(val: unknown): string | undefined {
  return typeof val === 'string' && val.length > 0 ? val : undefined;
}

/**
 * Subscribes to a broker's DLQ topic, records poison messages into `DeadLetterStore`
 * idempotently (preserving raw headers for forensic inspection), fires operational alerts,
 * and only allows broker ack after persistence and alerting succeed.
 */
export class DlqRemediationWorker {
  private readonly broker: MessageBrokerAdapter;
  private readonly dlqTopic: string;
  private readonly deadLetters: DeadLetterRelayStore;
  private readonly defaultOriginalDestination?: string;
  private readonly subscribeOptions?: SubscribeOptions;
  private readonly onAlert?: (record: DeadLetterRecord) => Promise<void> | void;
  private readonly logger: Logger;

  private handle: SubscriptionHandle | null = null;
  private startingPromise: Promise<void> | null = null;

  constructor(options: DlqRemediationWorkerOptions) {
    this.broker = options.broker;
    this.dlqTopic = options.dlqTopic;
    this.deadLetters = options.deadLetters;
    this.defaultOriginalDestination = options.defaultOriginalDestination;
    this.subscribeOptions = options.subscribeOptions;
    this.onAlert = options.onAlert;
    this.logger = options.logger ?? noopLogger;
  }

  isRunning(): boolean {
    return this.handle !== null;
  }

  async start(): Promise<void> {
    if (this.handle) {
      return;
    }
    if (this.startingPromise) {
      await this.startingPromise;
      return;
    }

    this.startingPromise = (async () => {
      this.handle = await this.broker.subscribe(
        this.dlqTopic,
        async (msg: IncomingMessage): Promise<void> => {
          const xDeath = parseXDeathEntry(msg.headers['x-death'] ?? msg.metadata?.['x-death']);
          const metaDeath = parseMetadataDeathInfo(msg.metadata);

          const originalDestination =
            nonEmptyString(msg.headers['x-txbus-original-destination']) ??
            nonEmptyString(msg.headers['x-first-death-queue']) ??
            xDeath.queue ??
            metaDeath.originalDestination ??
            this.defaultOriginalDestination ??
            msg.destination;

          if (originalDestination === this.dlqTopic) {
            throw new NonRetryableError(
              `Refusing to record DLQ message whose originalDestination equals dlqTopic "${this.dlqTopic}"`,
              { code: 'DLQ_REPLAY_LOOP' },
            );
          }

          const failureReason =
            nonEmptyString(msg.headers['x-txbus-dlq-reason']) ??
            nonEmptyString(msg.headers['x-first-death-reason']) ??
            xDeath.reason ??
            metaDeath.reason ??
            'Dead-lettered message';

          const deathCount =
            toPositiveInt(msg.headers['x-txbus-death-count']) ??
            xDeath.count ??
            toPositiveInt(msg.headers['x-delivery-count']) ??
            toPositiveInt(msg.headers['ApproximateReceiveCount']) ??
            metaDeath.count ??
            metaDeath.approximateReceiveCount ??
            Math.max(1, msg.attempt);

          const payload = extractRawPayloadString(msg);
          const id = nonEmptyString(msg.id) ?? randomUUID();

          const entry = {
            id,
            originalDestination,
            brokerName: msg.brokerName || this.broker.name,
            payload,
            headers: { ...msg.headers },
            partitionKey: msg.partitionKey,
            priority: msg.priority,
            failureReason,
            deathCount,
          };

          const { inserted } = await this.deadLetters.record(entry);

          if (inserted) {
            if (this.onAlert) {
              const persisted = await this.deadLetters.getById(entry.id);
              const record: DeadLetterRecord = persisted ?? {
                ...entry,
                status: 'PENDING_REVIEW',
                createdAt: new Date(),
                replayedAt: null,
                discardedAt: null,
              };
              await this.onAlert(record);
            }
            return;
          }

          const persisted = await this.deadLetters.getById(entry.id);
          if (
            persisted?.status === 'REPLAYED' &&
            msg.headers['x-txbus-replayed-from'] !== undefined
          ) {
            const reDeathEntry = {
              ...entry,
              id: randomUUID(),
              headers: {
                ...entry.headers,
                'x-txbus-original-message-id': entry.id,
              },
            };
            const reDeathInsert = await this.deadLetters.record(reDeathEntry);
            if (reDeathInsert.inserted && this.onAlert) {
              const reDeathPersisted = await this.deadLetters.getById(reDeathEntry.id);
              const reDeathRecord: DeadLetterRecord = reDeathPersisted ?? {
                ...reDeathEntry,
                status: 'PENDING_REVIEW',
                createdAt: new Date(),
                replayedAt: null,
                discardedAt: null,
              };
              await this.onAlert(reDeathRecord);
            }
            return;
          }

          if (this.onAlert && persisted?.status === 'PENDING_REVIEW') {
            await this.onAlert(persisted);
            return;
          }

          this.logger.debug('Duplicate DLQ delivery ignored by idempotent store', {
            deadLetterId: entry.id,
            originalDestination,
          });
        },
        this.subscribeOptions,
      );
    })();

    try {
      await this.startingPromise;
    } finally {
      this.startingPromise = null;
    }
  }

  async stop(): Promise<void> {
    if (this.startingPromise) {
      try {
        await this.startingPromise;
      } catch {
        // Startup failed; nothing to stop.
      }
    }
    if (!this.handle) {
      return;
    }
    const active = this.handle;
    this.handle = null;
    await active.stop();
  }
}

export interface ReplayControllerOptions<TTx> {
  runInTx: <TResult>(fn: (tx: TTx) => Promise<TResult>) => Promise<TResult>;
  deadLetters: DeadLetterStore<TTx>;
  outbox: OutboxStoreAdapter<TTx>;
  logger?: Logger;
}

export interface ReplayOneOptions {
  overridePayload?: string;
  extraHeaders?: MessageHeaders;
}

export interface ReplayBatchFilter {
  originalDestination?: string;
  limit?: number;
  extraHeaders?: MessageHeaders;
}

export interface ReplayBatchResult {
  attempted: number;
  replayed: OutboxMessage[];
  failed: Array<{ id: string; error: unknown }>;
}

const DEFAULT_REPLAY_BATCH_LIMIT = 100;

/**
 * Coordinates atomic dead-letter replay inside database transactions so marking a
 * dead-letter record `REPLAYED` and re-enqueuing to the outbox occur with zero
 * dual-write crash window.
 */
export class ReplayController<TTx> {
  private readonly runInTx: <TResult>(fn: (tx: TTx) => Promise<TResult>) => Promise<TResult>;
  private readonly deadLetters: DeadLetterStore<TTx>;
  private readonly outbox: OutboxStoreAdapter<TTx>;
  private readonly logger: Logger;

  constructor(options: ReplayControllerOptions<TTx>) {
    this.runInTx = options.runInTx;
    this.deadLetters = options.deadLetters;
    this.outbox = options.outbox;
    this.logger = options.logger ?? noopLogger;
  }

  async replayOne(
    deadLetterId: string,
    opts?: ReplayOneOptions,
  ): Promise<OutboxMessage> {
    const cleanedExtraHeaders = opts?.extraHeaders
      ? stripDeadLetterHeaders(opts.extraHeaders)
      : {};
    const mergedOpts: ReplayOneOptions = {
      ...opts,
      extraHeaders: {
        ...cleanedExtraHeaders,
        'x-txbus-replayed-from': deadLetterId,
      },
    };
    return this.runInTx(async (tx) => {
      return this.deadLetters.replayInTx(tx, deadLetterId, this.outbox, mergedOpts);
    });
  }

  async replayBatch(filter: ReplayBatchFilter = {}): Promise<ReplayBatchResult> {
    const candidates = await this.deadLetters.list({
      status: 'PENDING_REVIEW',
      originalDestination: filter.originalDestination,
      limit: filter.limit ?? DEFAULT_REPLAY_BATCH_LIMIT,
    });

    const replayed: OutboxMessage[] = [];
    const failed: Array<{ id: string; error: unknown }> = [];

    for (const record of candidates) {
      try {
        const msg = await this.replayOne(record.id, {
          extraHeaders: filter.extraHeaders,
        });
        replayed.push(msg);
      } catch (err) {
        failed.push({ id: record.id, error: err });
        this.logger.warn('Failed to replay dead-letter record in batch', {
          deadLetterId: record.id,
          error: formatErrorMessage(err),
        });
      }
    }

    return {
      attempted: candidates.length,
      replayed,
      failed,
    };
  }

  async discard(deadLetterId: string, reason?: string): Promise<boolean> {
    return this.deadLetters.discard(deadLetterId, reason);
  }
}
