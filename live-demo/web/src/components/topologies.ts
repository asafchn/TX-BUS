import type { CrashNodeId, DemoMode } from '@/types/demo';

export type NodeShape =
  | 'client'
  | 'shield'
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
      { id: 'client', shape: 'client', x: 16, y: 56, w: 94, h: 74, title: 'Client', sub: 'Idem-Key', tier: 'MUST' },
      { id: 'security', shape: 'shield', x: 144, y: 54, w: 160, h: 76, title: 'API Gateway', sub: 'HMAC + Rate Limit', tag: 'TLS · WAF', accent: 'var(--primary)', tier: 'MUST', crashable: true, crashPoint: 'security' },
      { id: 'api', shape: 'service', x: 342, y: 54, w: 148, h: 76, title: 'Order API', sub: 'POST /orders', tag: 'HTTP Guard', tier: 'MUST', crashable: true, crashPoint: 'api' },
      { id: 'db', shape: 'db', x: 344, y: 204, w: 144, h: 100, title: 'Postgres', sub: 'orders + outbox', tag: 'audit + idem', tier: 'MUST' },
      { id: 'redis', shape: 'redis', x: 528, y: 56, w: 148, h: 68, title: 'Redis', sub: 'Idem + Rate Limit', tier: 'OPT' },
      { id: 'relay', shape: 'service', x: 528, y: 216, w: 148, h: 76, title: 'Outbox Relay', sub: 'SKIP LOCKED', tag: 'Lease Fenced', tier: 'MUST', crashable: true, crashPoint: 'relay' },
      { id: 'broker1', shape: 'sns', x: 722, y: 86, w: 184, h: 66, title: 'AWS SNS', sub: 'Fan-out Topic', tier: 'OPT' },
      { id: 'broker2', shape: 'sqs', x: 722, y: 214, w: 184, h: 76, title: 'AWS SQS', sub: 'pay · ship · vip', tier: 'MUST' },
      { id: 'fraud', shape: 'service', x: 1020, y: 20, w: 244, h: 70, title: 'Fraud & Risk', sub: 'scoreOrderRisk()', tag: 'Risk Gate · DLQ', accent: 'var(--chart-4)', tier: 'MUST', crashable: true, crashPoint: 'fraud' },
      { id: 'worker', shape: 'service', x: 1020, y: 104, w: 244, h: 70, title: 'Payment + Stripe', sub: 'charge-order-ID', tag: 'Ack Last · 24h Safe', accent: 'var(--success)', tier: 'MUST', crashable: true, crashPoint: 'worker' },
      { id: 'down', shape: 'service', x: 1020, y: 188, w: 244, h: 70, title: 'Fulfillment + Stock', sub: 'Auto-Extend 12h', tag: 'MaxReceive: 3', accent: 'var(--warning)', tier: 'MUST', crashable: true, crashPoint: 'down' },
      { id: 'notify', shape: 'service', x: 1020, y: 272, w: 244, h: 68, title: 'Notifications', sub: 'VIP -> Standard SQS', tag: 'Plug-in Consumer', accent: 'var(--chart-2)', tier: 'OPT' },
      { id: 'analytics', shape: 'service', x: 1020, y: 354, w: 244, h: 68, title: 'Analytics & Audit', sub: 'Warehouse Events', tag: 'Plug-in Consumer', accent: 'var(--chart-5)', tier: 'OPT' },
      { id: 'dlq', shape: 'dlq', x: 500, y: 446, w: 430, h: 54, title: 'DLQ Vault', sub: 'txbus_dead_letters · Replay -> Outbox', tier: 'MUST' },
    ],
    edges: [
      ['client', 'security'],
      ['security', 'api'],
      ['security', 'redis'],
      ['api', 'redis'],
      ['api', 'db'],
      ['db', 'relay'],
      ['relay', 'broker1'],
      ['broker1', 'broker2'],
      ['broker1', 'fraud'],
      ['fraud', 'worker'],
      ['broker2', 'down'],
      ['broker2', 'notify'],
      ['broker1', 'analytics'],
      ['fraud', 'dlq'],
      ['down', 'dlq'],
      ['dlq', 'db'],
    ],
  },
  kafka: {
    nodes: [
      { id: 'client', shape: 'client', x: 16, y: 56, w: 94, h: 74, title: 'Client', sub: 'Idem-Key', tier: 'MUST' },
      { id: 'security', shape: 'shield', x: 144, y: 54, w: 160, h: 76, title: 'API Gateway', sub: 'HMAC + Rate Limit', tag: 'TLS · WAF', accent: 'var(--primary)', tier: 'MUST', crashable: true, crashPoint: 'security' },
      { id: 'api', shape: 'service', x: 342, y: 54, w: 148, h: 76, title: 'Order API', sub: 'POST /orders', tag: 'HTTP Guard', tier: 'MUST', crashable: true, crashPoint: 'api' },
      { id: 'db', shape: 'db', x: 344, y: 204, w: 144, h: 100, title: 'Postgres', sub: 'orders + outbox', tag: 'audit + idem', tier: 'MUST' },
      { id: 'redis', shape: 'redis', x: 528, y: 56, w: 148, h: 68, title: 'Redis', sub: 'Idem + Rate Limit', tier: 'OPT' },
      { id: 'relay', shape: 'service', x: 528, y: 216, w: 148, h: 76, title: 'Outbox Relay', sub: 'SKIP LOCKED', tag: 'Lease Fenced', tier: 'MUST', crashable: true, crashPoint: 'relay' },
      { id: 'broker1', shape: 'kafka', x: 722, y: 208, w: 184, h: 86, title: 'Kafka', sub: 'orders.created', tier: 'MUST' },
      { id: 'fraud', shape: 'service', x: 1020, y: 20, w: 244, h: 70, title: 'Fraud & Risk', sub: 'scoreOrderRisk()', tag: 'Group: fraud · DLQ', accent: 'var(--chart-4)', tier: 'MUST', crashable: true, crashPoint: 'fraud' },
      { id: 'worker', shape: 'service', x: 1020, y: 104, w: 244, h: 70, title: 'Payment + Stripe', sub: 'eachBatch Commit', tag: 'lastOffset() only', accent: 'var(--success)', tier: 'MUST', crashable: true, crashPoint: 'worker' },
      { id: 'down', shape: 'service', x: 1020, y: 188, w: 244, h: 70, title: 'Fulfillment + Stock', sub: 'Group: fulfill', tag: 'App DLQ Guard', accent: 'var(--warning)', tier: 'MUST', crashable: true, crashPoint: 'down' },
      { id: 'notify', shape: 'service', x: 1020, y: 272, w: 244, h: 68, title: 'Notifications', sub: 'Group: notify', tag: 'Plug-in Consumer', accent: 'var(--chart-2)', tier: 'OPT' },
      { id: 'analytics', shape: 'service', x: 1020, y: 354, w: 244, h: 68, title: 'Analytics & Audit', sub: '500/batch · Replay', tag: 'Historical Stream', accent: 'var(--chart-5)', tier: 'OPT' },
      { id: 'dlq', shape: 'dlq', x: 500, y: 446, w: 430, h: 54, title: 'DLQ Vault', sub: 'txbus_dead_letters · Replay -> Outbox', tier: 'MUST' },
    ],
    edges: [
      ['client', 'security'],
      ['security', 'api'],
      ['security', 'redis'],
      ['api', 'redis'],
      ['api', 'db'],
      ['db', 'relay'],
      ['relay', 'broker1'],
      ['broker1', 'fraud'],
      ['fraud', 'worker'],
      ['broker1', 'down'],
      ['broker1', 'notify'],
      ['broker1', 'analytics'],
      ['fraud', 'dlq'],
      ['down', 'dlq'],
      ['dlq', 'db'],
    ],
  },
  rabbitmq: {
    nodes: [
      { id: 'client', shape: 'client', x: 16, y: 56, w: 94, h: 74, title: 'Client', sub: 'Idem-Key', tier: 'MUST' },
      { id: 'security', shape: 'shield', x: 144, y: 54, w: 160, h: 76, title: 'API Gateway', sub: 'HMAC + Rate Limit', tag: 'TLS · WAF', accent: 'var(--primary)', tier: 'MUST', crashable: true, crashPoint: 'security' },
      { id: 'api', shape: 'service', x: 342, y: 54, w: 148, h: 76, title: 'Order API', sub: 'POST /orders', tag: 'HTTP Guard', tier: 'MUST', crashable: true, crashPoint: 'api' },
      { id: 'db', shape: 'db', x: 344, y: 204, w: 144, h: 100, title: 'Postgres', sub: 'orders + outbox', tag: 'audit + idem', tier: 'MUST' },
      { id: 'redis', shape: 'redis', x: 528, y: 56, w: 148, h: 68, title: 'Redis', sub: 'Idem + Rate Limit', tier: 'OPT' },
      { id: 'relay', shape: 'service', x: 528, y: 216, w: 148, h: 76, title: 'Outbox Relay', sub: 'ConfirmChannel', tag: 'waitForConfirms', tier: 'MUST', crashable: true, crashPoint: 'relay' },
      { id: 'broker1', shape: 'rmq', x: 722, y: 112, w: 184, h: 78, title: 'Quorum Queue', sub: 'delivery-limit: 3', tier: 'MUST' },
      { id: 'broker2', shape: 'rmq', x: 722, y: 236, w: 184, h: 78, title: 'Priority Queue', sub: 'max-prio:10 pre:1', tier: 'OPT' },
      { id: 'fraud', shape: 'service', x: 1020, y: 20, w: 244, h: 70, title: 'Fraud & Risk', sub: 'scoreOrderRisk()', tag: 'DLX on High Risk', accent: 'var(--chart-4)', tier: 'MUST', crashable: true, crashPoint: 'fraud' },
      { id: 'worker', shape: 'service', x: 1020, y: 104, w: 244, h: 70, title: 'Payment + Stripe', sub: 'channel.ack() last', tag: 'Zero Double Charge', accent: 'var(--success)', tier: 'MUST', crashable: true, crashPoint: 'worker' },
      { id: 'down', shape: 'service', x: 1020, y: 188, w: 244, h: 70, title: 'Fulfillment + Stock', sub: 'TTL Retry -> DLX', tag: 'prefetch: 1', accent: 'var(--warning)', tier: 'MUST', crashable: true, crashPoint: 'down' },
      { id: 'notify', shape: 'service', x: 1020, y: 272, w: 244, h: 68, title: 'Notifications', sub: 'VIP prio:9 First', tag: 'Topic: notify.*.sms', accent: 'var(--chart-2)', tier: 'OPT' },
      { id: 'analytics', shape: 'service', x: 1020, y: 354, w: 244, h: 68, title: 'Analytics & Audit', sub: 'Topic: #.created', tag: 'Plug-in Consumer', accent: 'var(--chart-5)', tier: 'OPT' },
      { id: 'dlq', shape: 'dlq', x: 500, y: 446, w: 430, h: 54, title: 'DLQ Vault', sub: 'txbus_dead_letters · Replay -> Outbox', tier: 'MUST' },
    ],
    edges: [
      ['client', 'security'],
      ['security', 'api'],
      ['security', 'redis'],
      ['api', 'redis'],
      ['api', 'db'],
      ['db', 'relay'],
      ['relay', 'broker1'],
      ['relay', 'broker2'],
      ['broker1', 'fraud'],
      ['fraud', 'worker'],
      ['broker1', 'down'],
      ['broker2', 'notify'],
      ['broker1', 'analytics'],
      ['fraud', 'dlq'],
      ['down', 'dlq'],
      ['dlq', 'db'],
    ],
  },
  optimal: {
    nodes: [
      { id: 'client', shape: 'client', x: 16, y: 56, w: 94, h: 74, title: 'Client', sub: 'Idem-Key', tier: 'MUST' },
      { id: 'security', shape: 'shield', x: 144, y: 54, w: 160, h: 76, title: 'API Gateway', sub: 'HMAC + Rate Limit', tag: 'TLS · WAF', accent: 'var(--primary)', tier: 'MUST', crashable: true, crashPoint: 'security' },
      { id: 'api', shape: 'service', x: 342, y: 54, w: 148, h: 76, title: 'Order API', sub: 'POST /orders', tag: 'HTTP Guard', tier: 'MUST', crashable: true, crashPoint: 'api' },
      { id: 'db', shape: 'db', x: 344, y: 204, w: 144, h: 100, title: 'Postgres', sub: 'orders + outbox', tag: 'audit + idem', tier: 'MUST' },
      { id: 'redis', shape: 'redis', x: 528, y: 56, w: 148, h: 68, title: 'Redis', sub: 'Idem + Rate Limit', tier: 'OPT' },
      { id: 'relay', shape: 'service', x: 528, y: 216, w: 148, h: 76, title: 'Outbox Relay', sub: 'Hybrid Router', tag: 'SKIP LOCKED', tier: 'MUST', crashable: true, crashPoint: 'relay' },
      { id: 'broker1', shape: 'kafka', x: 722, y: 46, w: 184, h: 80, title: 'Kafka', sub: 'order.created', tier: 'MUST' },
      { id: 'broker2', shape: 'sqs', x: 722, y: 170, w: 184, h: 74, title: 'AWS SQS', sub: 'fulfill.order', tier: 'MUST' },
      { id: 'broker3', shape: 'rmq', x: 722, y: 288, w: 184, h: 78, title: 'RabbitMQ', sub: 'notify.* prio:9', tier: 'OPT' },
      { id: 'fraud', shape: 'service', x: 1020, y: 20, w: 244, h: 70, title: 'Fraud & Risk', sub: 'scoreOrderRisk()', tag: 'Risk Gate · DLQ', accent: 'var(--chart-4)', tier: 'MUST', crashable: true, crashPoint: 'fraud' },
      { id: 'worker', shape: 'service', x: 1020, y: 104, w: 244, h: 70, title: 'Payment + Stripe', sub: 'charge-order-ID', tag: 'Ack Last · 24h Safe', accent: 'var(--success)', tier: 'MUST', crashable: true, crashPoint: 'worker' },
      { id: 'down', shape: 'service', x: 1020, y: 188, w: 244, h: 70, title: 'Fulfillment + Stock', sub: 'Auto-Extend 12h', tag: 'MaxReceive: 3', accent: 'var(--warning)', tier: 'MUST', crashable: true, crashPoint: 'down' },
      { id: 'notify', shape: 'service', x: 1020, y: 272, w: 244, h: 68, title: 'Notifications', sub: 'VIP First (pre:1)', tag: 'Plug-in Consumer', accent: 'var(--chart-2)', tier: 'OPT' },
      { id: 'analytics', shape: 'service', x: 1020, y: 354, w: 244, h: 68, title: 'Analytics & Audit', sub: '500/batch · Replay', tag: 'Kafka Consumer Grp', accent: 'var(--chart-5)', tier: 'OPT' },
      { id: 'dlq', shape: 'dlq', x: 500, y: 446, w: 430, h: 54, title: 'DLQ Vault', sub: 'txbus_dead_letters · Replay -> Outbox', tier: 'MUST' },
    ],
    edges: [
      ['client', 'security'],
      ['security', 'api'],
      ['security', 'redis'],
      ['api', 'redis'],
      ['api', 'db'],
      ['db', 'relay'],
      ['relay', 'broker1'],
      ['relay', 'broker2'],
      ['relay', 'broker3'],
      ['broker1', 'fraud'],
      ['fraud', 'worker'],
      ['broker2', 'down'],
      ['broker3', 'notify'],
      ['broker1', 'analytics'],
      ['fraud', 'dlq'],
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
  if (a.id === 'security' && b.id === 'redis') {
    const sx = a.x + a.w - 56;
    const sy = a.y;
    const topY = 16;
    const ex = b.x + 28;
    const ey = b.y - 3;
    return `M ${sx} ${sy} L ${sx} ${topY} L ${ex} ${topY} L ${ex} ${ey}`;
  }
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
    const isFraud = a.id === 'fraud';
    const sx = a.x;
    const sy = a.y + a.h - 12;
    const channelX = isFraud ? a.x - 42 : a.x - 24;
    const ex = b.x + b.w;
    const ey = isFraud ? b.y + b.h - 14 : b.y + 18;
    return `M ${sx} ${sy} L ${channelX} ${sy} L ${channelX} ${ey} L ${ex + 4} ${ey}`;
  }
  const sx = a.x + a.w;
  const sy = a.y + a.h / 2;
  const ex = b.x;
  const ey = b.y + b.h / 2;
  const mx = (sx + ex) / 2;
  return `M ${sx} ${sy} C ${mx} ${sy}, ${mx} ${ey}, ${ex - 4} ${ey}`;
}

export function computeEdgeMidpoint(a: TopologyNode, b: TopologyNode): { x: number; y: number } {
  if (a.id === 'security' && b.id === 'redis') {
    const sx = a.x + a.w - 56;
    const ex = b.x + 28;
    return { x: (sx + ex) / 2, y: 16 };
  }
  if ((a.x === b.x && a.y + a.h < b.y) || (a.id === 'api' && b.id === 'db')) {
    const x = a.x + a.w / 2;
    return { x, y: (a.y + a.h + (b.y - 3)) / 2 };
  }
  if (a.id === 'dlq' && b.id === 'db') {
    const sx = a.x;
    const sy = a.y + a.h / 2;
    const ex = b.x + b.w / 2;
    return { x: (sx + ex) / 2, y: sy };
  }
  if (b.id === 'dlq') {
    const isFraud = a.id === 'fraud';
    const sy = a.y + a.h - 12;
    const channelX = isFraud ? a.x - 42 : a.x - 24;
    const ey = isFraud ? b.y + b.h - 14 : b.y + 18;
    return { x: channelX, y: (sy + ey) / 2 };
  }
  const sx = a.x + a.w;
  const sy = a.y + a.h / 2;
  const ex = b.x;
  const ey = b.y + b.h / 2;
  return { x: (sx + ex - 4) / 2, y: (sy + ey) / 2 };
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
