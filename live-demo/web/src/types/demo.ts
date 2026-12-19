export type DemoMode = 'sqs' | 'kafka' | 'rabbitmq' | 'optimal';

export type CrashNodeId = 'api' | 'relay' | 'worker' | 'down';

export type CrashPoint =
  | 'api:before_commit'
  | 'api:after_commit'
  | 'relay:after_claim'
  | 'relay:after_publish'
  | 'worker:before_stripe'
  | 'worker:after_stripe'
  | 'worker:after_commit'
  | 'down:transient_once'
  | 'down:exhaust_dlq';

export const LEGACY_CRASH_POINT_MAP: Readonly<Record<string, CrashPoint>> = {
  api: 'api:before_commit',
  relay: 'relay:after_publish',
  worker: 'worker:after_stripe',
  down: 'down:exhaust_dlq',
};

export interface CodeLineSpec {
  code: string;
  crashPoint?: CrashPoint;
  crashLabel?: string;
  effectHint?: string;
}

export interface NodeCodeSpec {
  nodeId: CrashNodeId;
  title: string;
  fileHint: string;
  lines: readonly CodeLineSpec[];
}

export const CRASH_CODE_SPECS: Readonly<Record<CrashNodeId, NodeCodeSpec>> = {
  api: {
    nodeId: 'api',
    title: 'Order API',
    fileHint: 'triggerTransaction()',
    lines: [
      { code: 'await httpGuard.execute(idempotencyKey, () =>' },
      { code: '  withPostgresTransaction(pool, async (tx) => {' },
      { code: '    await tx.query("INSERT INTO demo_orders ...");' },
      { code: '    await bus.enqueueInTx(tx, { destination, payload });' },
      {
        code: '    // <-- Crash before DB COMMIT',
        crashPoint: 'api:before_commit',
        crashLabel: 'Before DB COMMIT',
        effectHint: 'Tx rolls back -> client retries safely (0 dupes)',
      },
      { code: '  }) // COMMIT' },
      { code: ');' },
      {
        code: '// <-- Crash after COMMIT, before HTTP 201',
        crashPoint: 'api:after_commit',
        crashLabel: 'After COMMIT / pre-201',
        effectHint: 'Client retries -> HTTP idempotency returns cached 201',
      },
      { code: 'return res.status(201).json({ orderId });' },
    ],
  },
  relay: {
    nodeId: 'relay',
    title: 'Outbox Relay',
    fileHint: 'OutboxRelay.runOnce()',
    lines: [
      { code: 'const batch = await outbox.claimBatch({ workerId, leaseMs });' },
      { code: 'for (const msg of batch) {' },
      {
        code: '  // <-- Crash after claimBatch() lease, before publish',
        crashPoint: 'relay:after_claim',
        crashLabel: 'After claim / pre-publish',
        effectHint: 'Lease expires -> relay re-claims & publishes (0 lost)',
      },
      { code: '  await broker.publish(msg);' },
      {
        code: '  // <-- Crash after broker publish, before markPublished()',
        crashPoint: 'relay:after_publish',
        crashLabel: 'After publish / pre-mark',
        effectHint: 'Re-published duplicate -> consumer dedupes (0 double-charge)',
      },
      { code: '  await outbox.markPublished(msg.id, workerId);' },
      { code: '}' },
    ],
  },
  worker: {
    nodeId: 'worker',
    title: 'Payment Worker',
    fileHint: 'executeMoneyMovement()',
    lines: [
      { code: 'const existing = await findPaymentByKey(externalKey);' },
      { code: 'if (existing) return ALREADY_COMMITTED;' },
      {
        code: '// <-- Crash before Stripe charge call',
        crashPoint: 'worker:before_stripe',
        crashLabel: 'Before Stripe call',
        effectHint: 'Unacked -> broker redelivers -> charged once',
      },
      { code: 'const charge = await stripe.charge({ idempotencyKey: externalKey });' },
      {
        code: '// <-- Crash after Stripe charge, before DB COMMIT',
        crashPoint: 'worker:after_stripe',
        crashLabel: 'After Stripe / pre-COMMIT',
        effectHint: 'Redelivery uses same Stripe key -> 0 double-charges',
      },
      { code: 'await withPostgresTransaction(pool, (tx) => commitPaymentAndOutbox(tx));' },
      {
        code: '// <-- Crash after DB COMMIT, before broker ack()',
        crashPoint: 'worker:after_commit',
        crashLabel: 'After COMMIT / pre-ack',
        effectHint: 'Redelivery hits local ledger -> 0 extra Stripe calls',
      },
      { code: 'await broker.ack(msg);' },
    ],
  },
  down: {
    nodeId: 'down',
    title: 'Shipping Service',
    fileHint: 'handleShipping()',
    lines: [
      { code: 'async function handleShipping(msg) {' },
      {
        code: '  // <-- Fail once (transient 503), then recover',
        crashPoint: 'down:transient_once',
        crashLabel: 'Transient 503 (1x)',
        effectHint: 'Broker retries with backoff -> succeeds on attempt 2',
      },
      {
        code: '  // <-- Fail 3x -> exhaust retries -> Dead-Letter Queue',
        crashPoint: 'down:exhaust_dlq',
        crashLabel: 'Persistent fail -> DLQ',
        effectHint: 'Lands in real DLQ -> click Replay DLQ to recover',
      },
      { code: '  await db.query("INSERT INTO demo_shipments ...");' },
      { code: '}' },
    ],
  },
};

export function crashNodeForPoint(point: CrashPoint): CrashNodeId {
  const prefix = point.split(':')[0];
  if (prefix === 'api' || prefix === 'relay' || prefix === 'worker' || prefix === 'down') {
    return prefix;
  }
  return 'api';
}

export type InfraKey = 'pg' | 'redis' | 'kafka' | 'sqs' | 'rmq';

export type InfraStatus = Record<InfraKey, boolean>;

export interface DemoMetrics {
  orders: number;
  stripe: number;
  dedup: number;
  dlq: number;
  lost: number;
  notify: number;
  analytics: number;
}

export interface DemoState {
  mode: DemoMode;
  redisEnabled: boolean;
  armedCrashes: CrashPoint[];
  metrics: DemoMetrics;
  infra: InfraStatus;
  inFlight?: boolean;
  running?: boolean;
  statusText?: string;
}

export type NodeFlashStatus = 'ok' | 'crash' | 'warn' | 'opt';

export type SseEvent =
  | {
      type: 'flow';
      from: string;
      to: string;
      label?: string;
      color?: string;
    }
  | {
      type: 'node';
      id: string;
      status: NodeFlashStatus;
      message?: string;
      note?: string;
    }
  | {
      type: 'state';
      state: Partial<DemoState> & {
        metrics?: Partial<DemoMetrics>;
        infra?: Partial<InfraStatus>;
      };
    };

export type SseConnectionState = 'connected' | 'reconnecting' | 'disconnected';

export const DEFAULT_INFRA_STATUS: InfraStatus = {
  pg: false,
  redis: false,
  kafka: false,
  sqs: false,
  rmq: false,
};

export const DEFAULT_DEMO_STATE: DemoState = {
  mode: 'optimal',
  redisEnabled: true,
  armedCrashes: [],
  metrics: {
    orders: 0,
    stripe: 0,
    dedup: 0,
    dlq: 0,
    lost: 0,
    notify: 0,
    analytics: 0,
  },
  infra: { ...DEFAULT_INFRA_STATUS },
  inFlight: false,
};

const VALID_MODES: ReadonlySet<string> = new Set<DemoMode>(['sqs', 'kafka', 'rabbitmq', 'optimal']);
const VALID_CRASH_POINTS: ReadonlySet<string> = new Set<CrashPoint>([
  'api:before_commit',
  'api:after_commit',
  'relay:after_claim',
  'relay:after_publish',
  'worker:before_stripe',
  'worker:after_stripe',
  'worker:after_commit',
  'down:transient_once',
  'down:exhaust_dlq',
]);

export function normalizeCrashPoint(raw: string): CrashPoint | null {
  if (VALID_CRASH_POINTS.has(raw)) {
    return raw as CrashPoint;
  }
  return LEGACY_CRASH_POINT_MAP[raw] ?? null;
}

export function normalizeDemoState(
  raw: Partial<DemoState> & {
    metrics?: Partial<DemoMetrics> & { stripeCents?: number };
    infra?: Partial<InfraStatus>;
    readiness?: Partial<InfraStatus>;
  },
  prev: DemoState = DEFAULT_DEMO_STATE,
): DemoState {
  const mode = typeof raw.mode === 'string' && VALID_MODES.has(raw.mode)
    ? (raw.mode as DemoMode)
    : prev.mode;

  const armedCrashes = Array.isArray(raw.armedCrashes)
    ? Array.from(
        new Set(
          raw.armedCrashes
            .map((c) => (typeof c === 'string' ? normalizeCrashPoint(c) : null))
            .filter((c): c is CrashPoint => c !== null),
        ),
      )
    : prev.armedCrashes;

  const rawMetrics = raw.metrics;
  const stripeValue =
    typeof rawMetrics?.stripe === 'number'
      ? rawMetrics.stripe
      : typeof rawMetrics?.stripeCents === 'number'
        ? rawMetrics.stripeCents / 100
        : prev.metrics.stripe;

  const rawInfra = raw.infra ?? raw.readiness;

  return {
    mode,
    redisEnabled: typeof raw.redisEnabled === 'boolean' ? raw.redisEnabled : prev.redisEnabled,
    armedCrashes,
    inFlight:
      typeof raw.inFlight === 'boolean'
        ? raw.inFlight
        : typeof raw.running === 'boolean'
          ? raw.running
          : prev.inFlight,
    statusText: typeof raw.statusText === 'string' ? raw.statusText : prev.statusText,
    metrics: {
      orders: typeof rawMetrics?.orders === 'number' ? rawMetrics.orders : prev.metrics.orders,
      stripe: stripeValue,
      dedup: typeof rawMetrics?.dedup === 'number' ? rawMetrics.dedup : prev.metrics.dedup,
      dlq: typeof rawMetrics?.dlq === 'number' ? rawMetrics.dlq : prev.metrics.dlq,
      lost: typeof rawMetrics?.lost === 'number' ? rawMetrics.lost : prev.metrics.lost,
      notify: typeof rawMetrics?.notify === 'number' ? rawMetrics.notify : prev.metrics.notify,
      analytics: typeof rawMetrics?.analytics === 'number' ? rawMetrics.analytics : prev.metrics.analytics,
    },
    infra: {
      pg: typeof rawInfra?.pg === 'boolean' ? rawInfra.pg : prev.infra.pg,
      redis: typeof rawInfra?.redis === 'boolean' ? rawInfra.redis : prev.infra.redis,
      kafka: typeof rawInfra?.kafka === 'boolean' ? rawInfra.kafka : prev.infra.kafka,
      sqs: typeof rawInfra?.sqs === 'boolean' ? rawInfra.sqs : prev.infra.sqs,
      rmq: typeof rawInfra?.rmq === 'boolean' ? rawInfra.rmq : prev.infra.rmq,
    },
  };
}
