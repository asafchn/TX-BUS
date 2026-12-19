import {
  formatErrorMessage,
  isRetryableError,
  matchesRoutePattern,
  type BrokerCapabilities,
  type ConsumerContext,
  type ConsumerHandler,
  type IncomingMessage,
  type MessageBrokerAdapter,
  type MessageHeaders,
  type OutboxMessage,
  type SubscribeOptions,
  type SubscriptionHandle,
} from '@txbus/core';
import { SystemClock, type Clock } from './clock.js';

export type MemoryBrokerProfile = 'sqs' | 'rabbitmq' | 'kafka' | 'custom';

export interface MemoryBrokerOptions {
  name?: string;
  profile?: MemoryBrokerProfile;
  capabilities?: Partial<BrokerCapabilities>;
  clock?: Clock;
  visibilityTimeoutMs?: number;
  maxReceiveCount?: number;
  autoDeliver?: boolean;
}

const PROFILE_CAPABILITIES: Record<MemoryBrokerProfile, BrokerCapabilities> = {
  sqs: {
    nativeRetries: true,
    nativeDlq: true,
    priorityQueues: false,
    orderedPartitions: false,
    visibilityExtension: true,
    delayedDelivery: true,
    replayable: false,
  },
  rabbitmq: {
    nativeRetries: true,
    nativeDlq: true,
    priorityQueues: true,
    orderedPartitions: false,
    visibilityExtension: false,
    delayedDelivery: true,
    replayable: false,
  },
  kafka: {
    nativeRetries: false,
    nativeDlq: false,
    priorityQueues: false,
    orderedPartitions: true,
    visibilityExtension: false,
    delayedDelivery: false,
    replayable: true,
  },
  custom: {
    nativeRetries: true,
    nativeDlq: true,
    priorityQueues: true,
    orderedPartitions: true,
    visibilityExtension: true,
    delayedDelivery: true,
    replayable: true,
  },
};

interface SubscriptionEntry {
  id: string;
  topic: string;
  consumerGroup: string;
  handler: ConsumerHandler;
  opts: SubscribeOptions;
  abortController: AbortController;
  stopped: boolean;
}

interface BrokerDeliveryEntry {
  entryId: string;
  seq: number;
  message: OutboxMessage;
  consumerGroup?: string;
  assignedGroups?: Set<string>;
  receiveCount: number;
  availableAt: number;
  inFlight: boolean;
  visibleAt: number;
  inFlightSubId?: string;
  effectiveMaxReceiveCount: number;
  dlqDestination: string;
  deadLettered: boolean;
  acked: boolean;
  lastError?: string;
}

interface CrashRule {
  pattern: string;
  remaining: number;
}

function cloneOutboxMessage(msg: OutboxMessage): OutboxMessage {
  return {
    ...msg,
    payload: structuredClone(msg.payload),
    headers: { ...msg.headers },
    createdAt: new Date(msg.createdAt.getTime()),
    publishedAt: msg.publishedAt ? new Date(msg.publishedAt.getTime()) : msg.publishedAt ?? null,
    lockedUntil: msg.lockedUntil ? new Date(msg.lockedUntil.getTime()) : msg.lockedUntil ?? null,
  };
}

function cloneIncomingMessage(msg: IncomingMessage): IncomingMessage {
  return {
    ...msg,
    payload: structuredClone(msg.payload),
    rawPayload:
      msg.rawPayload instanceof Uint8Array
        ? new Uint8Array(msg.rawPayload)
        : msg.rawPayload,
    headers: { ...msg.headers },
    timestamp: new Date(msg.timestamp.getTime()),
    metadata: msg.metadata !== undefined ? structuredClone(msg.metadata) : undefined,
  };
}

function serializeAndParsePayload(raw: unknown): {
  payload: unknown;
  rawPayload: string | Uint8Array;
} {
  if (typeof raw === 'string') {
    const trimmed = raw.trim();
    if (trimmed.startsWith('{') || trimmed.startsWith('[')) {
      try {
        return {
          payload: JSON.parse(raw) as unknown,
          rawPayload: raw,
        };
      } catch {
        return { payload: raw, rawPayload: raw };
      }
    }
    return { payload: raw, rawPayload: raw };
  }

  if (raw instanceof Uint8Array) {
    const text = Buffer.from(raw).toString('utf8');
    const trimmed = text.trim();
    if (trimmed.startsWith('{') || trimmed.startsWith('[')) {
      try {
        return {
          payload: JSON.parse(text) as unknown,
          rawPayload: new Uint8Array(raw),
        };
      } catch {
        return { payload: text, rawPayload: new Uint8Array(raw) };
      }
    }
    return { payload: text, rawPayload: new Uint8Array(raw) };
  }

  const rawPayload = JSON.stringify(raw ?? null);
  return {
    payload: raw === undefined ? null : structuredClone(raw),
    rawPayload,
  };
}

function matchesHeaders(
  headers: MessageHeaders,
  matcher: NonNullable<SubscribeOptions['headersMatch']>,
): boolean {
  const entries = Object.entries(matcher.headers);
  if (entries.length === 0) {
    return true;
  }
  if (matcher.match === 'all') {
    return entries.every(([k, expected]) => headers[k] === expected);
  }
  return entries.some(([k, expected]) => headers[k] === expected);
}

function subscriptionMatchesMessage(sub: SubscriptionEntry, msg: OutboxMessage): boolean {
  const routingKeys = sub.opts.routingKeys;
  let routeMatched = false;

  if (routingKeys && routingKeys.length > 0) {
    const headerRoutingKey =
      typeof msg.headers['x-routing-key'] === 'string' ? msg.headers['x-routing-key'] : undefined;
    routeMatched =
      msg.destination === sub.topic ||
      routingKeys.some(
        (pattern) =>
          matchesRoutePattern(msg.destination, pattern) ||
          (headerRoutingKey !== undefined && matchesRoutePattern(headerRoutingKey, pattern)),
      );
  } else {
    routeMatched = matchesRoutePattern(msg.destination, sub.topic);
  }

  if (!routeMatched) {
    return false;
  }

  if (sub.opts.headersMatch && !matchesHeaders(msg.headers, sub.opts.headersMatch)) {
    return false;
  }

  return true;
}

/**
 * Zero-infrastructure in-memory `MessageBrokerAdapter` supporting configurable
 * SQS / RabbitMQ / Kafka / custom capability profiles, priority queues, wildcard &
 * headers routing, visibility-timeout redelivery, `maxReceiveCount` auto-DLQ,
 * and deterministic `SIGKILL` hard-crash simulation for chaos testing.
 */
export class MemoryBrokerAdapter implements MessageBrokerAdapter {
  readonly name: string;
  readonly capabilities: BrokerCapabilities;

  private readonly clock: Clock;
  private readonly defaultVisibilityTimeoutMs: number;
  private readonly explicitMaxReceiveCount?: number;
  private readonly defaultMaxReceiveCount: number;
  private readonly autoDeliver: boolean;

  private readonly subscriptions: SubscriptionEntry[] = [];
  private readonly entries: BrokerDeliveryEntry[] = [];
  private readonly publishedMessages: OutboxMessage[] = [];
  private readonly dlqMessages = new Map<string, IncomingMessage[]>();
  private readonly crashRules: CrashRule[] = [];
  private readonly rrCursorByGroup = new Map<string, number>();

  private seqCounter = 0;
  private subCounter = 0;
  private entryCounter = 0;
  private closed = false;
  private pumpTimer: ReturnType<typeof setTimeout> | null = null;
  private pumpDueAt = Number.POSITIVE_INFINITY;

  constructor(options: MemoryBrokerOptions = {}) {
    const profile: MemoryBrokerProfile = options.profile ?? 'custom';
    this.name = options.name ?? (options.profile ? `memory-${profile}` : 'memory');
    this.capabilities = {
      ...PROFILE_CAPABILITIES[profile],
      ...(options.capabilities ?? {}),
    };
    this.clock = options.clock ?? new SystemClock();
    this.defaultVisibilityTimeoutMs = Math.max(0, options.visibilityTimeoutMs ?? 30_000);
    this.explicitMaxReceiveCount = options.maxReceiveCount;
    this.defaultMaxReceiveCount = Math.max(1, options.maxReceiveCount ?? 3);
    this.autoDeliver = options.autoDeliver ?? true;
  }

  async publish(msg: OutboxMessage): Promise<void> {
    if (this.closed) {
      throw new Error(`MemoryBrokerAdapter "${this.name}" is closed`);
    }

    const cloned = cloneOutboxMessage(msg);
    this.publishedMessages.push(cloned);
    this.enqueueMessage(cloned);

    if (this.autoDeliver) {
      this.schedulePump(0);
    }
  }

  async publishBatch(msgs: OutboxMessage[]): Promise<void> {
    if (this.closed) {
      throw new Error(`MemoryBrokerAdapter "${this.name}" is closed`);
    }
    for (const msg of msgs) {
      const cloned = cloneOutboxMessage(msg);
      this.publishedMessages.push(cloned);
      this.enqueueMessage(cloned);
    }
    if (this.autoDeliver && msgs.length > 0) {
      this.schedulePump(0);
    }
  }

  async subscribe(
    topic: string,
    handler: ConsumerHandler,
    opts: SubscribeOptions = {},
  ): Promise<SubscriptionHandle> {
    if (this.closed) {
      throw new Error(`MemoryBrokerAdapter "${this.name}" is closed`);
    }

    this.subCounter += 1;
    const sub: SubscriptionEntry = {
      id: `sub-${this.subCounter}`,
      topic,
      consumerGroup: opts.consumerGroup ?? '__default__',
      handler,
      opts: { ...opts },
      abortController: new AbortController(),
      stopped: false,
    };

    this.subscriptions.push(sub);

    // Fan out any previously queued unassigned template entries to this consumerGroup
    // without mutating away copies for subsequent distinct consumerGroups.
    const templates = this.entries.filter(
      (e) =>
        !e.acked &&
        !e.deadLettered &&
        e.consumerGroup === undefined &&
        subscriptionMatchesMessage(sub, e.message),
    );

    for (const template of templates) {
      const assigned = template.assignedGroups ?? new Set<string>();
      template.assignedGroups = assigned;
      if (!assigned.has(sub.consumerGroup)) {
        assigned.add(sub.consumerGroup);
        this.pushEntry(
          template.message,
          sub.consumerGroup,
          template.availableAt,
          template.seq,
        );
      }
    }

    if (this.autoDeliver) {
      this.schedulePump(0);
    }

    return {
      stop: async (): Promise<void> => {
        sub.stopped = true;
        sub.abortController.abort(new Error(`Subscription "${sub.id}" stopped`));
        const idx = this.subscriptions.indexOf(sub);
        if (idx >= 0) {
          this.subscriptions.splice(idx, 1);
        }
        if (this.subscriptions.length === 0) {
          this.clearPumpTimer();
        }
      },
    };
  }

  async publishToDlq(
    dlqDestination: string,
    msg: IncomingMessage,
    reason: string,
    _error?: unknown,
  ): Promise<void> {
    const existingDeathCount =
      typeof msg.headers['x-txbus-death-count'] === 'number'
        ? msg.headers['x-txbus-death-count']
        : msg.attempt;

    const dlqHeaders: MessageHeaders = {
      ...msg.headers,
      'x-txbus-original-destination':
        typeof msg.headers['x-txbus-original-destination'] === 'string'
          ? msg.headers['x-txbus-original-destination']
          : msg.destination,
      'x-txbus-dlq-reason': reason,
      'x-txbus-death-count': Math.max(1, existingDeathCount),
    };

    if (
      msg.idempotencyKey &&
      msg.idempotencyKey !== msg.id &&
      dlqHeaders['x-txbus-idempotency-key'] === undefined
    ) {
      dlqHeaders['x-txbus-idempotency-key'] = msg.idempotencyKey;
    }

    const dlqIncoming: IncomingMessage = {
      ...cloneIncomingMessage(msg),
      destination: dlqDestination,
      headers: dlqHeaders,
      brokerName: this.name,
      timestamp: new Date(this.clock.now()),
    };

    const list = this.dlqMessages.get(dlqDestination) ?? [];
    list.push(cloneIncomingMessage(dlqIncoming));
    this.dlqMessages.set(dlqDestination, list);

    const outboxEquivalent: OutboxMessage = {
      id: msg.id,
      destination: dlqDestination,
      payload:
        msg.rawPayload instanceof Uint8Array
          ? new Uint8Array(msg.rawPayload)
          : msg.rawPayload,
      headers: dlqHeaders,
      partitionKey: msg.partitionKey,
      priority: msg.priority,
      idempotencyKey: msg.idempotencyKey,
      correlationId: msg.correlationId,
      attempts: 0,
      createdAt: new Date(this.clock.now()),
    };

    this.enqueueMessage(outboxEquivalent);

    if (this.autoDeliver) {
      this.schedulePump(0);
    }
  }

  async healthCheck(): Promise<boolean> {
    return !this.closed;
  }

  async close(): Promise<void> {
    this.closed = true;
    this.clearPumpTimer();
    const activeSubs = [...this.subscriptions];
    this.subscriptions.length = 0;
    for (const sub of activeSubs) {
      sub.stopped = true;
      sub.abortController.abort(new Error(`MemoryBrokerAdapter "${this.name}" closed`));
    }
  }

  /**
   * Simulates a hard pod crash (`SIGKILL`) on the next `count` deliveries matching `topic`
   * (supports AMQP route patterns via `matchesRoutePattern`). Neither the consumer's `catch`
   * block nor ack/nack executes; the message remains in-flight until visibility timeout expires.
   */
  simulateHardCrashOnNextDelivery(topic: string, count = 1): void {
    if (!Number.isFinite(count) || count <= 0) {
      return;
    }
    this.crashRules.push({
      pattern: topic,
      remaining: Math.floor(count),
    });
  }

  /**
   * Deterministically reaps expired visibility leases, routes exhausted entries to DLQ,
   * and delivers all currently due messages to matching active subscribers.
   */
  async deliverPending(): Promise<number> {
    this.clearPumpTimer();
    return this.drainInternal();
  }

  getPublishedMessages(destination?: string): OutboxMessage[] {
    const filtered =
      destination === undefined
        ? this.publishedMessages
        : this.publishedMessages.filter((m) => m.destination === destination);
    return filtered.map(cloneOutboxMessage);
  }

  getDlqMessages(dlqDestination?: string): IncomingMessage[] {
    if (dlqDestination !== undefined) {
      return (this.dlqMessages.get(dlqDestination) ?? []).map(cloneIncomingMessage);
    }
    const all: IncomingMessage[] = [];
    for (const list of this.dlqMessages.values()) {
      for (const msg of list) {
        all.push(cloneIncomingMessage(msg));
      }
    }
    return all;
  }

  getPendingCount(destination?: string): number {
    let count = 0;
    for (const entry of this.entries) {
      if (entry.acked || entry.deadLettered) {
        continue;
      }
      if (entry.consumerGroup === undefined && (entry.assignedGroups?.size ?? 0) > 0) {
        continue;
      }
      if (destination !== undefined && entry.message.destination !== destination) {
        continue;
      }
      count += 1;
    }
    return count;
  }

  clear(): void {
    this.clearPumpTimer();
    this.entries.length = 0;
    this.publishedMessages.length = 0;
    this.dlqMessages.clear();
    this.crashRules.length = 0;
    this.rrCursorByGroup.clear();
  }

  private enqueueMessage(msg: OutboxMessage): void {
    const now = this.clock.now();
    const delayMs =
      this.capabilities.delayedDelivery && msg.delayMs !== undefined && msg.delayMs > 0
        ? Math.max(0, msg.createdAt.getTime() + msg.delayMs - now)
        : 0;
    const availableAt = now + delayMs;

    const matchingGroups = new Set<string>();
    for (const sub of this.subscriptions) {
      if (!sub.stopped && subscriptionMatchesMessage(sub, msg)) {
        matchingGroups.add(sub.consumerGroup);
      }
    }

    if (matchingGroups.size === 0) {
      this.pushEntry(msg, undefined, availableAt);
      return;
    }

    for (const group of matchingGroups) {
      this.pushEntry(msg, group, availableAt);
    }
  }

  private pushEntry(
    msg: OutboxMessage,
    consumerGroup: string | undefined,
    availableAt: number,
    preserveSeq?: number,
  ): void {
    const seq = preserveSeq ?? ++this.seqCounter;
    this.entryCounter += 1;
    this.entries.push({
      entryId: `entry-${this.entryCounter}`,
      seq,
      message: cloneOutboxMessage(msg),
      consumerGroup,
      assignedGroups: consumerGroup === undefined ? new Set<string>() : undefined,
      receiveCount: 0,
      availableAt,
      inFlight: false,
      visibleAt: 0,
      effectiveMaxReceiveCount: this.defaultMaxReceiveCount,
      dlqDestination: `${msg.destination}.dlq`,
      deadLettered: false,
      acked: false,
    });
  }

  private clearPumpTimer(): void {
    if (this.pumpTimer !== null) {
      clearTimeout(this.pumpTimer);
      this.pumpTimer = null;
    }
    this.pumpDueAt = Number.POSITIVE_INFINITY;
  }

  private schedulePump(delayMs: number): void {
    if (this.closed) {
      return;
    }
    const dueAt = this.clock.now() + delayMs;
    if (this.pumpTimer !== null) {
      if (dueAt >= this.pumpDueAt) {
        return;
      }
      clearTimeout(this.pumpTimer);
      this.pumpTimer = null;
    }
    this.pumpDueAt = dueAt;
    this.pumpTimer = setTimeout(() => {
      this.pumpTimer = null;
      this.pumpDueAt = Number.POSITIVE_INFINITY;
      if (!this.closed) {
        void this.deliverPending();
      }
    }, delayMs);
  }

  private async drainInternal(): Promise<number> {
    let totalDelivered = 0;
    const attemptedEntryIds = new Set<string>();

    while (!this.closed) {
      const now = this.clock.now();

      // Step 1: Reap expired visibility leases (e.g. from simulated hard crashes or slow handlers)
      for (const entry of this.entries) {
        if (entry.acked || entry.deadLettered || !entry.inFlight) {
          continue;
        }
        if (entry.visibleAt <= now) {
          entry.inFlight = false;
          entry.inFlightSubId = undefined;

          if (this.capabilities.nativeDlq && entry.receiveCount >= entry.effectiveMaxReceiveCount) {
            await this.moveEntryToDlq(
              entry,
              entry.lastError ??
                `Visibility timeout expired after reaching maxReceiveCount (${entry.effectiveMaxReceiveCount})`,
            );
          } else {
            entry.availableAt = now;
          }
        }
      }

      // Step 2: Select eligible group-scoped due entries not yet attempted in this drain call
      const dueEntries = this.entries.filter(
        (e) =>
          e.consumerGroup !== undefined &&
          !e.acked &&
          !e.deadLettered &&
          !e.inFlight &&
          e.availableAt <= now &&
          !attemptedEntryIds.has(e.entryId),
      );

      if (dueEntries.length === 0) {
        break;
      }

      if (this.capabilities.priorityQueues) {
        dueEntries.sort((a, b) => {
          const prioDiff = (b.message.priority ?? 0) - (a.message.priority ?? 0);
          if (prioDiff !== 0) {
            return prioDiff;
          }
          return a.seq - b.seq;
        });
      } else {
        dueEntries.sort((a, b) => a.seq - b.seq);
      }

      let progressed = false;
      const batchTasks: Promise<void>[] = [];

      for (const entry of dueEntries) {
        if (this.closed) {
          break;
        }
        const sub = this.findMatchingSubscription(entry);
        if (!sub) {
          continue;
        }

        const consumerGroup = entry.consumerGroup ?? sub.consumerGroup;
        if (
          this.capabilities.orderedPartitions &&
          entry.message.partitionKey !== undefined &&
          this.hasEarlierPendingInPartition(entry.message.partitionKey, consumerGroup, entry.seq)
        ) {
          continue;
        }

        attemptedEntryIds.add(entry.entryId);
        progressed = true;

        const maxConcurrency = Math.max(1, sub.opts.concurrency ?? 1);
        const maxReceive =
          this.explicitMaxReceiveCount ??
          (sub.opts.maxRetries !== undefined
            ? Math.max(1, sub.opts.maxRetries + 1)
            : this.defaultMaxReceiveCount);
        const visMs =
          sub.opts.visibilityTimeoutSeconds !== undefined
            ? Math.max(0, sub.opts.visibilityTimeoutSeconds * 1000)
            : this.defaultVisibilityTimeoutMs;

        entry.effectiveMaxReceiveCount = maxReceive;
        entry.dlqDestination = sub.opts.dlqDestination ?? `${entry.message.destination}.dlq`;
        entry.receiveCount += 1;
        entry.inFlight = true;
        entry.inFlightSubId = sub.id;
        entry.visibleAt = this.clock.now() + visMs;
        const deliveryAttempt = entry.receiveCount;
        totalDelivered += 1;

        if (this.consumeCrashRule(entry.message.destination, sub.topic)) {
          // Simulated SIGKILL: handler & catch never execute; message remains inFlight until visibility timeout.
          entry.lastError = 'Simulated hard pod crash (SIGKILL)';
          continue;
        }

        const isCurrentDelivery = (): boolean =>
          entry.inFlight &&
          !entry.acked &&
          !entry.deadLettered &&
          entry.inFlightSubId === sub.id &&
          entry.receiveCount === deliveryAttempt;

        const { payload, rawPayload } = serializeAndParsePayload(entry.message.payload);
        const incoming: IncomingMessage = {
          id: entry.message.id,
          destination: entry.message.destination,
          payload,
          rawPayload,
          headers: { ...entry.message.headers },
          partitionKey: entry.message.partitionKey,
          priority: entry.message.priority,
          idempotencyKey: entry.message.idempotencyKey,
          correlationId: entry.message.correlationId,
          attempt: deliveryAttempt,
          timestamp: new Date(entry.message.createdAt.getTime()),
          brokerName: this.name,
        };

        const ctx: ConsumerContext = {
          signal: sub.abortController.signal,
          brokerName: this.name,
          extendVisibility: this.capabilities.visibilityExtension
            ? async (extraSeconds: number): Promise<void> => {
                if (isCurrentDelivery()) {
                  entry.visibleAt = this.clock.now() + Math.max(0, extraSeconds * 1000);
                }
              }
            : undefined,
          heartbeat: async (): Promise<void> => {
            if (isCurrentDelivery()) {
              entry.visibleAt = this.clock.now() + visMs;
            }
          },
        };

        const runTask = async (): Promise<void> => {
          try {
            await sub.handler(incoming, ctx);
            if (!isCurrentDelivery()) {
              return;
            }
            entry.inFlight = false;
            entry.inFlightSubId = undefined;
            entry.acked = true;
          } catch (err) {
            if (!isCurrentDelivery()) {
              return;
            }
            entry.inFlight = false;
            entry.inFlightSubId = undefined;
            entry.lastError = formatErrorMessage(err);

            const shouldDlqNow =
              this.capabilities.nativeDlq &&
              (!isRetryableError(err) || entry.receiveCount >= maxReceive);

            if (shouldDlqNow) {
              await this.moveEntryToDlq(entry, entry.lastError);
            } else {
              entry.availableAt = this.clock.now() + visMs;
            }
          }
        };

        if (maxConcurrency === 1) {
          await runTask();
        } else {
          batchTasks.push(runTask());
        }
      }

      if (batchTasks.length > 0) {
        await Promise.all(batchTasks);
      }

      if (!progressed) {
        break;
      }
    }

    // Arm timer for future delayed or retry/visibility deadlines when running on SystemClock
    if (this.autoDeliver && !this.closed && this.clock instanceof SystemClock) {
      const now = this.clock.now();
      let minDeadline: number | undefined;

      for (const entry of this.entries) {
        if (entry.acked || entry.deadLettered || entry.consumerGroup === undefined) {
          continue;
        }
        let candidate: number | undefined;
        if (!entry.inFlight && entry.availableAt > now && this.hasAnyActiveSubscriber(entry)) {
          candidate = entry.availableAt;
        } else if (entry.inFlight && entry.visibleAt > now) {
          candidate = entry.visibleAt;
        }
        if (candidate !== undefined && (minDeadline === undefined || candidate < minDeadline)) {
          minDeadline = candidate;
        }
      }

      if (minDeadline !== undefined) {
        this.schedulePump(Math.max(1, minDeadline - now));
      }
    }

    return totalDelivered;
  }

  private hasAnyActiveSubscriber(entry: BrokerDeliveryEntry): boolean {
    return this.subscriptions.some(
      (sub) =>
        !sub.stopped &&
        (entry.consumerGroup === undefined || sub.consumerGroup === entry.consumerGroup) &&
        subscriptionMatchesMessage(sub, entry.message),
    );
  }

  private findMatchingSubscription(entry: BrokerDeliveryEntry): SubscriptionEntry | undefined {
    const candidates: SubscriptionEntry[] = [];
    for (const sub of this.subscriptions) {
      if (sub.stopped) {
        continue;
      }
      if (entry.consumerGroup !== undefined && sub.consumerGroup !== entry.consumerGroup) {
        continue;
      }
      if (!subscriptionMatchesMessage(sub, entry.message)) {
        continue;
      }
      const maxConcurrency = Math.max(1, sub.opts.concurrency ?? 1);
      if (this.countInFlightForSub(sub.id) >= maxConcurrency) {
        continue;
      }
      candidates.push(sub);
    }

    if (candidates.length === 0) {
      return undefined;
    }

    const groupKey = entry.consumerGroup ?? candidates[0]!.consumerGroup;
    const cursor = (this.rrCursorByGroup.get(groupKey) ?? 0) % candidates.length;
    const chosen = candidates[cursor]!;
    this.rrCursorByGroup.set(groupKey, (cursor + 1) % candidates.length);
    return chosen;
  }

  private countInFlightForSub(subId: string): number {
    let count = 0;
    for (const entry of this.entries) {
      if (entry.inFlight && entry.inFlightSubId === subId) {
        count += 1;
      }
    }
    return count;
  }

  private hasEarlierPendingInPartition(
    partitionKey: string,
    consumerGroup: string,
    seq: number,
  ): boolean {
    return this.entries.some(
      (e) =>
        e.seq < seq &&
        e.consumerGroup === consumerGroup &&
        !e.acked &&
        !e.deadLettered &&
        e.message.partitionKey === partitionKey,
    );
  }

  private consumeCrashRule(destination: string, subTopic: string): boolean {
    for (let i = 0; i < this.crashRules.length; i += 1) {
      const rule = this.crashRules[i];
      if (!rule || rule.remaining <= 0) {
        continue;
      }
      if (
        matchesRoutePattern(destination, rule.pattern) ||
        matchesRoutePattern(subTopic, rule.pattern)
      ) {
        rule.remaining -= 1;
        if (rule.remaining <= 0) {
          this.crashRules.splice(i, 1);
        }
        return true;
      }
    }
    return false;
  }

  private async moveEntryToDlq(entry: BrokerDeliveryEntry, reason: string): Promise<void> {
    if (entry.deadLettered) {
      return;
    }
    entry.deadLettered = true;
    entry.inFlight = false;
    entry.inFlightSubId = undefined;

    const { payload, rawPayload } = serializeAndParsePayload(entry.message.payload);
    const incoming: IncomingMessage = {
      id: entry.message.id,
      destination: entry.message.destination,
      payload,
      rawPayload,
      headers: { ...entry.message.headers },
      partitionKey: entry.message.partitionKey,
      priority: entry.message.priority,
      idempotencyKey: entry.message.idempotencyKey,
      correlationId: entry.message.correlationId,
      attempt: entry.receiveCount,
      timestamp: new Date(entry.message.createdAt.getTime()),
      brokerName: this.name,
    };

    await this.publishToDlq(entry.dlqDestination, incoming, reason);
  }
}
