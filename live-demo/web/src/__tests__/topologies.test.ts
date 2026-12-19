import { describe, expect, it } from 'vitest';
import { TOPOLOGIES, edgePath } from '@/components/topologies';
import { DEFAULT_DEMO_STATE, normalizeDemoState, type DemoMode } from '@/types/demo';

const MODES: readonly DemoMode[] = ['sqs', 'kafka', 'rabbitmq', 'optimal'];

describe('topologies', () => {
  it('defines non-empty nodes and valid edge references for all 4 modes', () => {
    for (const mode of MODES) {
      const topo = TOPOLOGIES[mode];
      expect(topo.nodes.length).toBeGreaterThan(0);
      expect(topo.edges.length).toBeGreaterThan(0);

      const ids = new Set(topo.nodes.map((n) => n.id));
      expect(ids.size).toBe(topo.nodes.length);

      for (const node of topo.nodes) {
        expect(node.w).toBeGreaterThan(0);
        expect(node.h).toBeGreaterThan(0);
        expect(node.title.length).toBeGreaterThan(0);
      }

      for (const [from, to] of topo.edges) {
        expect(ids.has(from), `${mode}: missing source node "${from}"`).toBe(true);
        expect(ids.has(to), `${mode}: missing target node "${to}"`).toBe(true);
      }
    }
  });

  it('includes Notification Service and Analytics Service in all 4 modes', () => {
    for (const mode of MODES) {
      const nodes = TOPOLOGIES[mode].nodes;
      const notify = nodes.find((n) => n.id === 'notify');
      const analytics = nodes.find((n) => n.id === 'analytics');

      expect(notify, `${mode}: missing notify node`).toBeDefined();
      expect(notify?.title).toBe('Notification Service');
      expect(notify?.tier).toBe('OPT');

      expect(analytics, `${mode}: missing analytics node`).toBeDefined();
      expect(analytics?.title).toBe('Analytics Service');
      expect(analytics?.tier).toBe('OPT');
    }
  });

  it('marks Redis as OPT and core durability spine as MUST in all 4 modes', () => {
    const mustIds = ['db', 'relay', 'worker', 'down', 'dlq'] as const;

    for (const mode of MODES) {
      const nodes = TOPOLOGIES[mode].nodes;
      const redis = nodes.find((n) => n.id === 'redis');
      expect(redis?.tier).toBe('OPT');

      for (const id of mustIds) {
        const node = nodes.find((n) => n.id === id);
        expect(node, `${mode}: missing durability spine node "${id}"`).toBeDefined();
        expect(node?.tier, `${mode}: expected "${id}" to be MUST`).toBe('MUST');
      }
    }
  });

  it('generates valid SVG path strings for every edge across all 4 modes', () => {
    for (const mode of MODES) {
      for (const [from, to] of TOPOLOGIES[mode].edges) {
        const d = edgePath(mode, from, to);
        expect(d, `${mode}: empty path for ${from}->${to}`).toMatch(/^M\s-?\d+(\.\d+)?\s-?\d+(\.\d+)?\s[LC]\s/);
      }
    }

    expect(edgePath('optimal', 'nonexistent', 'db')).toBe('');
  });

  it('routes SQS broker1->broker2 vertically and down->dlq outside notify/analytics cards', () => {
    expect(edgePath('sqs', 'broker1', 'broker2')).toBe('M 591 122 L 591 171');
    const dlqRoute = edgePath('optimal', 'down', 'dlq');
    expect(dlqRoute).toBe('M 856 174 L 834 174 L 834 423 L 740 423');
  });
});

describe('normalizeDemoState', () => {
  it('safely handles empty, partial, and malformed payloads without throwing', () => {
    const malformed = {
      mode: 'unknown-mode',
      redisEnabled: 'yes',
      armedCrashes: ['relay', 'bogus-node', 42],
      metrics: {
        orders: 'not-a-number',
        stripeCents: 29998,
        dlq: 2,
      },
      readiness: {
        pg: true,
        kafka: 'truthy',
      },
    } as unknown as Parameters<typeof normalizeDemoState>[0];

    const normalized = normalizeDemoState(malformed, DEFAULT_DEMO_STATE);

    expect(normalized.mode).toBe('optimal');
    expect(normalized.redisEnabled).toBe(true);
    expect(normalized.armedCrashes).toEqual(['relay']);
    expect(normalized.metrics.orders).toBe(0);
    expect(normalized.metrics.stripe).toBe(299.98);
    expect(normalized.metrics.dlq).toBe(2);
    expect(normalized.metrics.notify).toBe(0);
    expect(normalized.metrics.analytics).toBe(0);
    expect(normalized.infra.pg).toBe(true);
    expect(normalized.infra.kafka).toBe(false);
  });

  it('preserves valid fields and merges partial updates cleanly', () => {
    const next = normalizeDemoState({
      mode: 'kafka',
      redisEnabled: false,
      armedCrashes: ['api', 'down'],
      metrics: {
        orders: 3,
        stripe: 449.97,
        dedup: 2,
        dlq: 1,
        lost: 0,
        notify: 3,
        analytics: 3,
      },
      infra: { pg: true, redis: true, kafka: true, sqs: false, rmq: false },
    });

    expect(next.mode).toBe('kafka');
    expect(next.redisEnabled).toBe(false);
    expect(next.armedCrashes).toEqual(['api', 'down']);
    expect(next.metrics).toEqual({
      orders: 3,
      stripe: 449.97,
      dedup: 2,
      dlq: 1,
      lost: 0,
      notify: 3,
      analytics: 3,
    });
    expect(next.infra).toEqual({
      pg: true,
      redis: true,
      kafka: true,
      sqs: false,
      rmq: false,
    });
  });
});
