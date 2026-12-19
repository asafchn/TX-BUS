export type DemoMode = 'sqs' | 'kafka' | 'rabbitmq' | 'optimal';

export type CrashPoint = 'api' | 'relay' | 'worker' | 'down';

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
const VALID_CRASH_POINTS: ReadonlySet<string> = new Set<CrashPoint>(['api', 'relay', 'worker', 'down']);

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
    ? raw.armedCrashes.filter((c): c is CrashPoint => typeof c === 'string' && VALID_CRASH_POINTS.has(c))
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
