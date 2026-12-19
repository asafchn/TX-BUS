export type DemoMode = 'sqs' | 'kafka' | 'rabbitmq' | 'optimal';

export type CrashNodeId = 'security' | 'api' | 'relay' | 'fraud' | 'worker' | 'down';

export type CrashPoint =
  | 'security:rate_limit'
  | 'security:invalid_sig'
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

export function normalizeCrashPoint(raw: string): CrashPoint | null {
  if (VALID_CRASH_POINTS.has(raw)) {
    return raw as CrashPoint;
  }
  return LEGACY_CRASH_POINT_MAP[raw] ?? null;
}

export type NodeFlashStatus = 'ok' | 'crash' | 'warn' | 'opt';

export interface DemoMetrics {
  orders: number;
  stripeCents: number;
  stripeApiCalls: number;
  stripeCharges: number;
  deduped: number;
  dlq: number;
  lost: number;
  notifications: number;
  analyticsEvents: number;
  fraudChecks: number;
  fulfilled: number;
  securityBlocked: number;
  // Aliases consumed by live-demo/web normalizeDemoState
  stripe: number;
  dedup: number;
  notify: number;
  analytics: number;
}

export interface DlqItem {
  id: string;
  destination: string;
  reason: string;
  deathCount: number;
}

export interface ReadyStatus {
  postgres: boolean;
  redis: boolean;
  kafka: boolean;
  sqs: boolean;
  rabbitmq: boolean;
}

export interface InfraCompatStatus {
  pg: boolean;
  redis: boolean;
  kafka: boolean;
  sqs: boolean;
  rmq: boolean;
}

export interface DemoState {
  mode: DemoMode;
  redisEnabled: boolean;
  armedCrashes: CrashPoint[];
  metrics: DemoMetrics;
  dlqItems: DlqItem[];
  ready: ReadyStatus;
  infra: InfraCompatStatus;
  inFlight: boolean;
  statusText?: string;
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
    }
  | {
      type: 'state';
      state: DemoState;
    };

export interface OrderPayload {
  orderId: string;
  idempotencyKey: string;
  amountCents: number;
  tier: 'vip' | 'standard';
  createdAt: string;
}

export interface TransactionResult {
  orderId: string;
  idempotencyKey: string;
  amountCents: number;
  tier: 'vip' | 'standard';
  outboxEventId: string;
  replayedHttp: boolean;
  apiRetried: boolean;
  state: DemoState;
}

export interface ConfigUpdateInput {
  mode?: DemoMode;
  redisEnabled?: boolean;
  armedCrashes?: CrashPoint[];
}

export const VALID_MODES: ReadonlySet<string> = new Set<DemoMode>([
  'sqs',
  'kafka',
  'rabbitmq',
  'optimal',
]);

export const VALID_CRASH_POINTS: ReadonlySet<string> = new Set<CrashPoint>([
  'security:rate_limit',
  'security:invalid_sig',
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
