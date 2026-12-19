import type { CrashNodeId, DemoMode } from '@/types/demo';

export type NodeShape =
  | 'client'
  | 'service'
  | 'db'
  | 'redis'
  | 'kafka'
  | 'sqs'
  | 'sns'
  | 'rmq'
  | 'dlq';

export type NodeTier = 'MUST' | 'OPT';

export interface TopologyNode {
  id: string;
  shape: NodeShape;
  x: number;
  y: number;
  w: number;
  h: number;
  title: string;
  sub: string;
  tag?: string;
  accent?: string;
  tier?: NodeTier;
  crashable?: boolean;
  crashPoint?: CrashNodeId;
}

export type TopologyEdge = readonly [from: string, to: string];

export interface TopologyDefinition {
  nodes: TopologyNode[];
  edges: TopologyEdge[];
}

export const MODE_TABS: readonly { mode: DemoMode; label: string }[] = [
  { mode: 'sqs', label: 'SQS / SNS' },
  { mode: 'kafka', label: 'Kafka' },
  { mode: 'rabbitmq', label: 'RabbitMQ' },
  { mode: 'optimal', label: 'Optimal Hybrid' },
];

export const TOPOLOGIES: Record<DemoMode, TopologyDefinition> = {
  sqs: {
    nodes: [
      { id: 'client', shape: 'client', x: 14, y: 142, w: 98, h: 78, title: 'Client', sub: 'Idem-Key', tier: 'MUST' },
      { id: 'api', shape: 'service', x: 142, y: 40, w: 144, h: 70, title: 'Order API', sub: 'POST /orders', tag: 'HTTP Guard', tier: 'MUST', crashable: true, crashPoint: 'api' },
      { id: 'db', shape: 'db', x: 146, y: 162, w: 136, h: 96, title: 'Postgres', sub: 'tx + outbox', tag: 'idem fallback', tier: 'MUST' },
      { id: 'redis', shape: 'redis', x: 320, y: 36, w: 136, h: 66, title: 'Redis', sub: 'SET NX Lua', tier: 'OPT' },
      { id: 'relay', shape: 'service', x: 316, y: 172, w: 146, h: 74, title: 'Outbox Relay', sub: 'SKIP LOCKED', tag: 'Lease Fenced', tier: 'MUST', crashable: true, crashPoint: 'relay' },
      { id: 'broker1', shape: 'sns', x: 498, y: 56, w: 186, h: 66, title: 'AWS SNS', sub: 'Fan-out Topic', tier: 'OPT' },
      { id: 'broker2', shape: 'sqs', x: 498, y: 174, w: 186, h: 74, title: 'AWS SQS', sub: 'pay · ship · vip', tier: 'MUST' },
      { id: 'worker', shape: 'service', x: 856, y: 20, w: 244, h: 74, title: 'Payment + Stripe', sub: 'charge-order-ID', tag: 'Ack Last · 24h Safe', accent: 'var(--success)', tier: 'MUST', crashable: true, crashPoint: 'worker' },
      { id: 'down', shape: 'service', x: 856, y: 112, w: 244, h: 74, title: 'Shipping Service', sub: 'Auto-Extend 12h', tag: 'MaxReceive: 3', accent: 'var(--warning)', tier: 'MUST', crashable: true, crashPoint: 'down' },
      { id: 'notify', shape: 'service', x: 856, y: 204, w: 244, h: 72, title: 'Notification Service', sub: 'VIP → Standard SQS', tag: 'Plug-in Consumer', accent: 'var(--chart-2)', tier: 'OPT' },
      { id: 'analytics', shape: 'service', x: 856, y: 294, w: 244, h: 72, title: 'Analytics Service', sub: 'Warehouse Events', tag: 'Plug-in Consumer', accent: 'var(--chart-5)', tier: 'OPT' },
      { id: 'dlq', shape: 'dlq', x: 316, y: 396, w: 420, h: 54, title: 'SQS DLQ → DB → Outbox Replay', sub: 'PENDING_REVIEW → REPLAYED', tier: 'MUST' },
    ],
    edges: [
      ['client', 'api'],
      ['api', 'redis'],
      ['api', 'db'],
      ['db', 'relay'],
      ['relay', 'broker1'],
      ['broker1', 'broker2'],
      ['broker1', 'worker'],
      ['broker2', 'down'],
      ['broker2', 'notify'],
      ['broker1', 'analytics'],
      ['down', 'dlq'],
      ['dlq', 'db'],
    ],
  },
  kafka: {
    nodes: [
      { id: 'client', shape: 'client', x: 14, y: 142, w: 98, h: 78, title: 'Client', sub: 'Idem-Key', tier: 'MUST' },
      { id: 'api', shape: 'service', x: 142, y: 40, w: 144, h: 70, title: 'Order API', sub: 'POST /orders', tag: 'HTTP Guard', tier: 'MUST', crashable: true, crashPoint: 'api' },
      { id: 'db', shape: 'db', x: 146, y: 162, w: 136, h: 96, title: 'Postgres', sub: 'tx + outbox', tag: 'idem fallback', tier: 'MUST' },
      { id: 'redis', shape: 'redis', x: 320, y: 36, w: 136, h: 66, title: 'Redis', sub: 'SET NX Lua', tier: 'OPT' },
      { id: 'relay', shape: 'service', x: 316, y: 172, w: 146, h: 74, title: 'Outbox Relay', sub: 'SKIP LOCKED', tag: 'Lease Fenced', tier: 'MUST', crashable: true, crashPoint: 'relay' },
      { id: 'broker1', shape: 'kafka', x: 498, y: 162, w: 204, h: 86, title: 'Kafka', sub: 'orders.created', tier: 'MUST' },
      { id: 'worker', shape: 'service', x: 856, y: 20, w: 244, h: 74, title: 'Payment + Stripe', sub: 'eachBatch Commit', tag: 'lastOffset() only', accent: 'var(--success)', tier: 'MUST', crashable: true, crashPoint: 'worker' },
      { id: 'down', shape: 'service', x: 856, y: 112, w: 244, h: 74, title: 'Shipping Service', sub: 'Group: shipping', tag: 'App DLQ Guard', accent: 'var(--warning)', tier: 'MUST', crashable: true, crashPoint: 'down' },
      { id: 'notify', shape: 'service', x: 856, y: 204, w: 244, h: 72, title: 'Notification Service', sub: 'Group: notify', tag: 'Plug-in Consumer', accent: 'var(--chart-2)', tier: 'OPT' },
      { id: 'analytics', shape: 'service', x: 856, y: 294, w: 244, h: 72, title: 'Analytics Service', sub: '500/batch · Replay', tag: 'Historical Stream', accent: 'var(--chart-5)', tier: 'OPT' },
      { id: 'dlq', shape: 'dlq', x: 316, y: 396, w: 420, h: 54, title: 'Kafka DLQ Topic → DB → Outbox Replay', sub: 'App-Level DLQ → Zero Partition Block', tier: 'MUST' },
    ],
    edges: [
      ['client', 'api'],
      ['api', 'redis'],
      ['api', 'db'],
      ['db', 'relay'],
      ['relay', 'broker1'],
      ['broker1', 'worker'],
      ['broker1', 'down'],
      ['broker1', 'notify'],
      ['broker1', 'analytics'],
      ['down', 'dlq'],
      ['dlq', 'db'],
    ],
  },
  rabbitmq: {
    nodes: [
      { id: 'client', shape: 'client', x: 14, y: 142, w: 98, h: 78, title: 'Client', sub: 'Idem-Key', tier: 'MUST' },
      { id: 'api', shape: 'service', x: 142, y: 40, w: 144, h: 70, title: 'Order API', sub: 'POST /orders', tag: 'HTTP Guard', tier: 'MUST', crashable: true, crashPoint: 'api' },
      { id: 'db', shape: 'db', x: 146, y: 162, w: 136, h: 96, title: 'Postgres', sub: 'tx + outbox', tag: 'idem fallback', tier: 'MUST' },
      { id: 'redis', shape: 'redis', x: 320, y: 36, w: 136, h: 66, title: 'Redis', sub: 'SET NX Lua', tier: 'OPT' },
      { id: 'relay', shape: 'service', x: 316, y: 172, w: 146, h: 74, title: 'Outbox Relay', sub: 'ConfirmChannel', tag: 'waitForConfirms', tier: 'MUST', crashable: true, crashPoint: 'relay' },
      { id: 'broker1', shape: 'rmq', x: 498, y: 92, w: 204, h: 78, title: 'Quorum Queue', sub: 'delivery-limit: 3', tier: 'MUST' },
      { id: 'broker2', shape: 'rmq', x: 498, y: 208, w: 204, h: 78, title: 'Priority Queue', sub: 'max-prio:10 pre:1', tier: 'OPT' },
      { id: 'worker', shape: 'service', x: 856, y: 20, w: 244, h: 74, title: 'Payment + Stripe', sub: 'channel.ack() last', tag: 'Zero Double Charge', accent: 'var(--success)', tier: 'MUST', crashable: true, crashPoint: 'worker' },
      { id: 'down', shape: 'service', x: 856, y: 112, w: 244, h: 74, title: 'Shipping Service', sub: 'TTL Retry → DLX', tag: 'prefetch: 1', accent: 'var(--warning)', tier: 'MUST', crashable: true, crashPoint: 'down' },
      { id: 'notify', shape: 'service', x: 856, y: 204, w: 244, h: 72, title: 'Notification Service', sub: 'VIP prio:9 First', tag: 'Topic: notify.*.sms', accent: 'var(--chart-2)', tier: 'OPT' },
      { id: 'analytics', shape: 'service', x: 856, y: 294, w: 244, h: 72, title: 'Analytics Service', sub: 'Topic: #.created', tag: 'Plug-in Consumer', accent: 'var(--chart-5)', tier: 'OPT' },
      { id: 'dlq', shape: 'dlq', x: 316, y: 396, w: 420, h: 54, title: 'DLX → orders.dlq → Outbox Replay', sub: 'Strip x-death → PENDING_REVIEW → REPLAYED', tier: 'MUST' },
    ],
    edges: [
      ['client', 'api'],
      ['api', 'redis'],
      ['api', 'db'],
      ['db', 'relay'],
      ['relay', 'broker1'],
      ['relay', 'broker2'],
      ['broker1', 'worker'],
      ['broker1', 'down'],
      ['broker2', 'notify'],
      ['broker1', 'analytics'],
      ['down', 'dlq'],
      ['dlq', 'db'],
    ],
  },
  optimal: {
    nodes: [
      { id: 'client', shape: 'client', x: 14, y: 142, w: 98, h: 78, title: 'Client', sub: 'Idem-Key', tier: 'MUST' },
      { id: 'api', shape: 'service', x: 142, y: 40, w: 144, h: 70, title: 'Order API', sub: 'POST /orders', tag: 'HTTP Guard', tier: 'MUST', crashable: true, crashPoint: 'api' },
      { id: 'db', shape: 'db', x: 146, y: 162, w: 136, h: 96, title: 'Postgres', sub: 'tx + outbox', tag: 'idem fallback', tier: 'MUST' },
      { id: 'redis', shape: 'redis', x: 320, y: 36, w: 136, h: 66, title: 'Redis', sub: 'SET NX Lua', tier: 'OPT' },
      { id: 'relay', shape: 'service', x: 316, y: 172, w: 146, h: 74, title: 'Outbox Relay', sub: 'Hybrid Router', tag: 'SKIP LOCKED', tier: 'MUST', crashable: true, crashPoint: 'relay' },
      { id: 'broker1', shape: 'kafka', x: 498, y: 28, w: 204, h: 80, title: 'Kafka', sub: 'order.created', tier: 'MUST' },
      { id: 'broker2', shape: 'sqs', x: 498, y: 148, w: 204, h: 74, title: 'AWS SQS', sub: 'shipping.label', tier: 'MUST' },
      { id: 'broker3', shape: 'rmq', x: 498, y: 262, w: 204, h: 78, title: 'RabbitMQ', sub: 'notify.* prio:9', tier: 'OPT' },
      { id: 'worker', shape: 'service', x: 856, y: 20, w: 244, h: 74, title: 'Payment + Stripe', sub: 'charge-order-ID', tag: 'Ack Last · 24h Safe', accent: 'var(--success)', tier: 'MUST', crashable: true, crashPoint: 'worker' },
      { id: 'down', shape: 'service', x: 856, y: 112, w: 244, h: 74, title: 'Shipping Service', sub: 'Auto-Extend 12h', tag: 'MaxReceive: 3', accent: 'var(--warning)', tier: 'MUST', crashable: true, crashPoint: 'down' },
      { id: 'notify', shape: 'service', x: 856, y: 204, w: 244, h: 72, title: 'Notification Service', sub: 'VIP First (pre:1)', tag: 'Plug-in Consumer', accent: 'var(--chart-2)', tier: 'OPT' },
      { id: 'analytics', shape: 'service', x: 856, y: 294, w: 244, h: 72, title: 'Analytics Service', sub: '500/batch · Replay', tag: 'Kafka Consumer Grp', accent: 'var(--chart-5)', tier: 'OPT' },
      { id: 'dlq', shape: 'dlq', x: 316, y: 396, w: 420, h: 54, title: 'DLQ → Remediation → Tx Outbox Replay', sub: 'Zero Dual-Write Loss · Atomic Replay', tier: 'MUST' },
    ],
    edges: [
      ['client', 'api'],
      ['api', 'redis'],
      ['api', 'db'],
      ['db', 'relay'],
      ['relay', 'broker1'],
      ['relay', 'broker2'],
      ['relay', 'broker3'],
      ['broker1', 'worker'],
      ['broker2', 'down'],
      ['broker3', 'notify'],
      ['broker1', 'analytics'],
      ['down', 'dlq'],
      ['dlq', 'db'],
    ],
  },
};

export function edgeId(fromId: string, toId: string): string {
  return `edge-${fromId}-${toId}`;
}

export function isOptOrDashedEdge(fromId: string, toId: string): boolean {
  return fromId === 'dlq' || toId === 'dlq' || toId === 'redis' || toId === 'notify' || toId === 'analytics';
}

export function computeEdgePath(a: TopologyNode, b: TopologyNode): string {
  if (a.x === b.x && a.y + a.h < b.y) {
    const x = a.x + a.w / 2;
    return `M ${x} ${a.y + a.h} L ${x} ${b.y - 3}`;
  }
  if (a.id === 'api' && b.id === 'db') {
    const x = a.x + a.w / 2;
    return `M ${x} ${a.y + a.h} L ${x} ${b.y - 3}`;
  }
  if (a.id === 'dlq' && b.id === 'db') {
    const sx = a.x;
    const sy = a.y + a.h / 2;
    const ex = b.x + b.w / 2;
    const ey = b.y + b.h;
    return `M ${sx} ${sy} L ${ex} ${sy} L ${ex} ${ey + 4}`;
  }
  if (b.id === 'dlq') {
    const sx = a.x;
    const sy = a.y + a.h - 12;
    const channelX = a.x - 22;
    const ex = b.x + b.w;
    const ey = b.y + b.h / 2;
    return `M ${sx} ${sy} L ${channelX} ${sy} L ${channelX} ${ey} L ${ex + 4} ${ey}`;
  }
  const sx = a.x + a.w;
  const sy = a.y + a.h / 2;
  const ex = b.x;
  const ey = b.y + b.h / 2;
  const mx = (sx + ex) / 2;
  return `M ${sx} ${sy} C ${mx} ${sy}, ${mx} ${ey}, ${ex - 4} ${ey}`;
}

export function edgePath(mode: DemoMode, fromId: string, toId: string): string {
  const nodes = TOPOLOGIES[mode].nodes;
  const a = nodes.find((n) => n.id === fromId);
  const b = nodes.find((n) => n.id === toId);
  if (!a || !b) return '';
  return computeEdgePath(a, b);
}

export function resolveColorValue(color?: string): string {
  if (!color) return 'var(--primary)';
  const normalized = color.trim();
  if (normalized.startsWith('var(') || normalized.startsWith('#') || normalized.startsWith('rgb')) {
    return normalized;
  }
  if (normalized.startsWith('--')) {
    return `var(${normalized})`;
  }
  switch (normalized.toLowerCase()) {
    case 'ok':
    case 'green':
    case 'success':
      return 'var(--success)';
    case 'warn':
    case 'amber':
    case 'warning':
      return 'var(--warning)';
    case 'crash':
    case 'red':
    case 'error':
      return 'var(--error)';
    case 'opt':
    case 'cyan':
    case 'chart-2':
      return 'var(--chart-2)';
    case 'purple':
    case 'chart-5':
      return 'var(--chart-5)';
    case 'chart-4':
      return 'var(--chart-4)';
    case 'chart-1':
      return 'var(--chart-1)';
    case 'primary':
    default:
      return 'var(--primary)';
  }
}
