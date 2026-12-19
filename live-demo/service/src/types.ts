export type DemoMode = 'sqs' | 'kafka' | 'rabbitmq' | 'optimal';

export type CrashPoint = 'api' | 'relay' | 'worker' | 'down';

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
  'api',
  'relay',
  'worker',
  'down',
]);
