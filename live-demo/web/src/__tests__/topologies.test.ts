import { describe, expect, it } from 'vitest';
import { TOPOLOGIES, edgePath } from '@/components/topologies';
import {
  CRASH_CODE_SPECS,
  DEFAULT_DEMO_STATE,
  crashNodeForPoint,
  normalizeDemoState,
  type DemoMode,
} from '@/types/demo';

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

  it('has zero overlapping node bounding boxes and stays inside 1280x520 viewBox across all 4 modes', () => {
    for (const mode of MODES) {
      const nodes = TOPOLOGIES[mode].nodes;
      for (const node of nodes) {
        expect(node.x, `${mode}:${node.id} x >= 0`).toBeGreaterThanOrEqual(0);
        expect(node.y, `${mode}:${node.id} y >= 18`).toBeGreaterThanOrEqual(18);
        expect(node.x + node.w, `${mode}:${node.id} right <= 1280`).toBeLessThanOrEqual(1280);
        expect(node.y + node.h, `${mode}:${node.id} bottom <= 520`).toBeLessThanOrEqual(520);
      }

      for (let i = 0; i < nodes.length; i += 1) {
        for (let j = i + 1; j < nodes.length; j += 1) {
          const a = nodes[i]!;
          const b = nodes[j]!;
          const overlapsX = a.x < b.x + b.w && a.x + a.w > b.x;
          const overlapsY = a.y < b.y + b.h && a.y + a.h > b.y;
          expect(
            overlapsX && overlapsY,
            `${mode}: nodes "${a.id}" and "${b.id}" overlap`,
          ).toBe(false);
        }
      }
    }
  });

  it('includes Security Gateway (shield), Fraud & Risk, Notifications, and Analytics & Audit in all 4 modes', () => {
    for (const mode of MODES) {
      const nodes = TOPOLOGIES[mode].nodes;
      const security = nodes.find((n) => n.id === 'security');
      const fraud = nodes.find((n) => n.id === 'fraud');
      const notify = nodes.find((n) => n.id === 'notify');
      const analytics = nodes.find((n) => n.id === 'analytics');

      expect(security, `${mode}: missing security node`).toBeDefined();
      expect(security?.shape).toBe('shield');
      expect(security?.tier).toBe('MUST');
      expect(security?.crashable).toBe(true);
      expect(security?.crashPoint).toBe('security');

      expect(fraud, `${mode}: missing fraud node`).toBeDefined();
      expect(fraud?.shape).toBe('service');
      expect(fraud?.title).toBe('Fraud & Risk');
      expect(fraud?.tier).toBe('MUST');
      expect(fraud?.crashable).toBe(true);
      expect(fraud?.crashPoint).toBe('fraud');

      expect(notify, `${mode}: missing notify node`).toBeDefined();
      expect(notify?.title).toBe('Notifications');
      expect(notify?.tier).toBe('OPT');

      expect(analytics, `${mode}: missing analytics node`).toBeDefined();
      expect(analytics?.title).toBe('Analytics & Audit');
      expect(analytics?.tier).toBe('OPT');
    }
  });

  it('marks Redis as OPT and core durability spine as MUST in all 4 modes', () => {
    const mustIds = ['security', 'api', 'db', 'relay', 'fraud', 'worker', 'down', 'dlq'] as const;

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

  it('routes security->redis above API, fraud->worker vertically, and fraud/down->dlq on distinct channels', () => {
    expect(edgePath('sqs', 'broker1', 'broker2')).toBe('M 814 152 L 814 211');
    expect(edgePath('optimal', 'security', 'redis')).toBe('M 248 54 L 248 16 L 556 16 L 556 53');
    expect(edgePath('optimal', 'fraud', 'worker')).toBe('M 1142 90 L 1142 101');
    const fraudDlq = edgePath('optimal', 'fraud', 'dlq');
    const downDlq = edgePath('optimal', 'down', 'dlq');
    expect(fraudDlq).toBe('M 1020 78 L 978 78 L 978 486 L 934 486');
    expect(downDlq).toBe('M 1020 246 L 996 246 L 996 464 L 934 464');
  });
});

describe('crash specs and normalizeDemoState', () => {
  it('maps security and fraud crash points to their respective nodes and defines code specs', () => {
    expect(crashNodeForPoint('security:invalid_sig')).toBe('security');
    expect(crashNodeForPoint('security:rate_limit')).toBe('security');
    expect(crashNodeForPoint('fraud:timeout')).toBe('fraud');
    expect(crashNodeForPoint('fraud:high_risk')).toBe('fraud');
    expect(CRASH_CODE_SPECS.security.title).toBe('API Gateway / Security');
    expect(CRASH_CODE_SPECS.fraud.title).toBe('Fraud & Risk');
    expect(CRASH_CODE_SPECS.down.title).toBe('Fulfillment & Inventory');
  });

  it('safely handles empty, partial, and malformed payloads without throwing', () => {
    const malformed = {
      mode: 'unknown-mode',
      redisEnabled: 'yes',
      armedCrashes: ['relay', 'security:rate_limit', 'fraud:high_risk', 'bogus-node', 42],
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
    expect(normalized.armedCrashes).toEqual(['relay:after_publish', 'security:rate_limit', 'fraud:high_risk']);
    expect(normalized.metrics.orders).toBe(0);
    expect(normalized.metrics.fraudChecks).toBe(0);
    expect(normalized.metrics.stripe).toBe(299.98);
    expect(normalized.metrics.fulfilled).toBe(0);
    expect(normalized.metrics.dlq).toBe(2);
    expect(normalized.metrics.notify).toBe(0);
    expect(normalized.metrics.analytics).toBe(0);
    expect(normalized.metrics.securityBlocked).toBe(0);
    expect(normalized.infra.pg).toBe(true);
    expect(normalized.infra.kafka).toBe(false);
  });

  it('preserves valid fields and merges partial updates cleanly', () => {
    const next = normalizeDemoState({
      mode: 'kafka',
      redisEnabled: false,
      armedCrashes: ['security:invalid_sig', 'api:before_commit', 'fraud:timeout', 'down:exhaust_dlq'],
      metrics: {
        orders: 3,
        fraudChecks: 3,
        stripe: 449.97,
        fulfilled: 2,
        dedup: 2,
        dlq: 1,
        lost: 0,
        notify: 3,
        analytics: 3,
        securityBlocked: 1,
      },
      infra: { pg: true, redis: true, kafka: true, sqs: false, rmq: false },
    });

    expect(next.mode).toBe('kafka');
    expect(next.redisEnabled).toBe(false);
    expect(next.armedCrashes).toEqual([
      'security:invalid_sig',
      'api:before_commit',
      'fraud:timeout',
      'down:exhaust_dlq',
    ]);
    expect(next.metrics).toEqual({
      orders: 3,
      fraudChecks: 3,
      stripe: 449.97,
      fulfilled: 2,
      dedup: 2,
      dlq: 1,
      lost: 0,
      notify: 3,
      analytics: 3,
      securityBlocked: 1,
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
