export type DemoMode = 'sqs' | 'kafka' | 'rabbitmq' | 'optimal';

export type CrashNodeId = 'security' | 'api' | 'relay' | 'fraud' | 'worker' | 'down';

export type CrashPoint =
  | 'security:invalid_sig'
  | 'security:rate_limit'
  | 'api:before_commit'
  | 'api:after_commit'
  | 'relay:after_claim'
  | 'relay:after_publish'
  | 'fraud:timeout'
  | 'fraud:high_risk'
  | 'worker:before_stripe'
  | 'worker:after_stripe'
  | 'worker:after_commit'
  | 'down:transient_once'
  | 'down:exhaust_dlq';

export const LEGACY_CRASH_POINT_MAP: Readonly<Record<string, CrashPoint>> = {
  security: 'security:rate_limit',
  api: 'api:before_commit',
  relay: 'relay:after_publish',
  fraud: 'fraud:timeout',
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
  security: {
    nodeId: 'security',
    title: 'API Gateway / Security',
    fileHint: 'verifyGatewayRequest()',
    lines: [
      { code: 'const sig = req.headers["x-txbus-signature"];' },
      { code: 'const expected = hmacSha256(signingSecret, req.rawBody);' },
      {
        code: '// reject invalid HMAC-SHA256 signature',
        crashPoint: 'security:invalid_sig',
        crashLabel: 'Invalid HMAC-SHA256',
        effectHint: '401 -> key retry',
      },
      { code: 'if (!timingSafeEqual(sig, expected)) return res.status(401);' },
      { code: 'const allowed = await rateLimiter.consume(req.clientIp);' },
      {
        code: '// trigger token-bucket rate limit (429)',
        crashPoint: 'security:rate_limit',
        crashLabel: 'Rate limit exceeded',
        effectHint: '429 -> backoff retry',
      },
      { code: 'if (!allowed) return res.status(429);' },
      { code: 'return next();' },
    ],
  },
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
        code: '    // crash before DB COMMIT',
        crashPoint: 'api:before_commit',
        crashLabel: 'Before DB COMMIT',
        effectHint: 'Rolls back, retries',
      },
      { code: '  }) // COMMIT' },
      { code: ');' },
      {
        code: '// crash after COMMIT, before HTTP 201',
        crashPoint: 'api:after_commit',
        crashLabel: 'After COMMIT / pre-201',
        effectHint: 'Cached 201, 0 dupes',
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
        code: '  // crash after claimBatch() lease, before publish',
        crashPoint: 'relay:after_claim',
        crashLabel: 'After claim / pre-publish',
        effectHint: 'Lease expires, re-claims',
      },
      { code: '  await broker.publish(msg);' },
      {
        code: '  // crash after publish, before markPublished()',
        crashPoint: 'relay:after_publish',
        crashLabel: 'After publish / pre-mark',
        effectHint: 'Duplicate deduped',
      },
      { code: '  await outbox.markPublished(msg.id, workerId);' },
      { code: '}' },
    ],
  },
  fraud: {
    nodeId: 'fraud',
    title: 'Fraud & Risk',
    fileHint: 'scoreOrderRisk()',
    lines: [
      { code: 'async function scoreOrderRisk(msg) {' },
      {
        code: '  // timeout calling external risk scorer',
        crashPoint: 'fraud:timeout',
        crashLabel: 'Risk engine timeout',
        effectHint: 'Timeout -> retries',
      },
      { code: '  const { score } = await riskEngine.evaluate(msg.payload);' },
      {
        code: '  // high risk score -> NonRetryableError -> DLQ',
        crashPoint: 'fraud:high_risk',
        crashLabel: 'High risk -> DLQ',
        effectHint: 'NonRetryable -> DLQ',
      },
      { code: '  await db.query("INSERT INTO demo_fraud_checks ...");' },
      { code: '  return { decision: "APPROVE", score };' },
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
        code: '// crash before Stripe charge',
        crashPoint: 'worker:before_stripe',
        crashLabel: 'Before Stripe call',
        effectHint: 'Redelivered, charged once',
      },
      { code: 'const charge = await stripe.charge({ idempotencyKey: externalKey });' },
      {
        code: '// crash after Stripe charge, before DB COMMIT',
        crashPoint: 'worker:after_stripe',
        crashLabel: 'After Stripe / pre-COMMIT',
        effectHint: '0 double-charges',
      },
      { code: 'await withPostgresTransaction(pool, (tx) => commitPaymentAndOutbox(tx));' },
      {
        code: '// crash after DB COMMIT, before broker ack()',
        crashPoint: 'worker:after_commit',
        crashLabel: 'After COMMIT / pre-ack',
        effectHint: 'Ledger hit, 0 Stripe calls',
      },
      { code: 'await broker.ack(msg);' },
    ],
  },
  down: {
    nodeId: 'down',
    title: 'Fulfillment & Inventory',
    fileHint: 'handleFulfillment()',
    lines: [
      { code: 'async function handleFulfillment(msg) {' },
      {
        code: '  // fail once (503), then succeed',
        crashPoint: 'down:transient_once',
        crashLabel: 'Transient 503 (1x)',
        effectHint: 'Retries, succeeds',
      },
      {
        code: '  // fail 3x -> Dead-Letter Queue',
        crashPoint: 'down:exhaust_dlq',
        crashLabel: 'Persistent fail -> DLQ',
        effectHint: '3x fail -> DLQ',
      },
      { code: '  await withPostgresTransaction(pool, async (tx) => {' },
      { code: '    await tx.query("UPDATE demo_inventory SET reserved = reserved + 1 ...");' },
      { code: '    await tx.query("INSERT INTO demo_shipments ...");' },
      { code: '  });' },
      { code: '}' },
    ],
  },
};

export function crashNodeForPoint(point: CrashPoint): CrashNodeId {
  const prefix = point.split(':')[0];
  if (
    prefix === 'security' ||
    prefix === 'api' ||
    prefix === 'relay' ||
    prefix === 'fraud' ||
    prefix === 'worker' ||
    prefix === 'down'
  ) {
    return prefix;
  }
  return 'api';
}

export type InfraKey = 'pg' | 'redis' | 'kafka' | 'sqs' | 'rmq';

export type InfraStatus = Record<InfraKey, boolean>;

export interface DemoMetrics {
  orders: number;
  fraudChecks: number;
  stripe: number;
  fulfilled: number;
  dedup: number;
  dlq: number;
  lost: number;
  notify: number;
  analytics: number;
  securityBlocked: number;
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

export interface TraceStep {
  index: number;
  from: string;
  to: string;
  label?: string;
  color?: string;
  isCrash: boolean;
  isRemediation?: boolean;
}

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
    fraudChecks: 0,
    stripe: 0,
    fulfilled: 0,
    dedup: 0,
    dlq: 0,
    lost: 0,
    notify: 0,
    analytics: 0,
    securityBlocked: 0,
  },
  infra: { ...DEFAULT_INFRA_STATUS },
  inFlight: false,
};

const VALID_MODES: ReadonlySet<string> = new Set<DemoMode>(['sqs', 'kafka', 'rabbitmq', 'optimal']);
const VALID_CRASH_POINTS: ReadonlySet<string> = new Set<CrashPoint>([
  'security:invalid_sig',
  'security:rate_limit',
  'api:before_commit',
  'api:after_commit',
  'relay:after_claim',
  'relay:after_publish',
  'fraud:timeout',
  'fraud:high_risk',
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
      fraudChecks: typeof rawMetrics?.fraudChecks === 'number' ? rawMetrics.fraudChecks : prev.metrics.fraudChecks,
      stripe: stripeValue,
      fulfilled: typeof rawMetrics?.fulfilled === 'number' ? rawMetrics.fulfilled : prev.metrics.fulfilled,
      dedup: typeof rawMetrics?.dedup === 'number' ? rawMetrics.dedup : prev.metrics.dedup,
      dlq: typeof rawMetrics?.dlq === 'number' ? rawMetrics.dlq : prev.metrics.dlq,
      lost: typeof rawMetrics?.lost === 'number' ? rawMetrics.lost : prev.metrics.lost,
      notify: typeof rawMetrics?.notify === 'number' ? rawMetrics.notify : prev.metrics.notify,
      analytics: typeof rawMetrics?.analytics === 'number' ? rawMetrics.analytics : prev.metrics.analytics,
      securityBlocked:
        typeof rawMetrics?.securityBlocked === 'number' ? rawMetrics.securityBlocked : prev.metrics.securityBlocked,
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
