import { render, screen } from '@testing-library/react';
import userEvent from '@testing-library/user-event';
import { describe, expect, it, vi } from 'vitest';
import { InfraNode } from '@/components/InfraNode';
import type { TopologyNode } from '@/components/topologies';

function renderInSvg(ui: JSX.Element) {
  return render(<svg>{ui}</svg>);
}

const SILHOUETTE_NODES: readonly TopologyNode[] = [
  { id: 'client', shape: 'client', x: 16, y: 56, w: 94, h: 74, title: 'Client', sub: 'Idem-Key', tier: 'MUST' },
  {
    id: 'security',
    shape: 'shield',
    x: 144,
    y: 54,
    w: 160,
    h: 76,
    title: 'API Gateway',
    sub: 'HMAC + Rate Limit',
    tag: 'TLS · WAF',
    accent: 'var(--primary)',
    tier: 'MUST',
    crashable: true,
    crashPoint: 'security',
  },
  {
    id: 'worker',
    shape: 'service',
    x: 856,
    y: 20,
    w: 244,
    h: 74,
    title: 'Payment + Stripe',
    sub: 'charge-order-ID',
    tag: 'Ack Last · 24h Safe',
    accent: 'var(--success)',
    tier: 'MUST',
    crashable: true,
    crashPoint: 'worker',
  },
  { id: 'db', shape: 'db', x: 146, y: 162, w: 136, h: 96, title: 'Postgres', sub: 'tx + outbox', tag: 'idem fallback', tier: 'MUST' },
  { id: 'redis', shape: 'redis', x: 320, y: 36, w: 136, h: 66, title: 'Redis', sub: 'SET NX Lua', tier: 'OPT' },
  { id: 'kafka1', shape: 'kafka', x: 498, y: 28, w: 204, h: 80, title: 'Kafka', sub: 'order.created', tier: 'MUST' },
  { id: 'sqs1', shape: 'sqs', x: 498, y: 148, w: 204, h: 74, title: 'AWS SQS', sub: 'shipping.label', tier: 'MUST' },
  { id: 'sns1', shape: 'sns', x: 498, y: 56, w: 186, h: 66, title: 'AWS SNS', sub: 'Fan-out Topic', tier: 'OPT' },
  { id: 'rmq1', shape: 'rmq', x: 498, y: 262, w: 204, h: 78, title: 'RabbitMQ', sub: 'notify.* prio:9', tier: 'OPT' },
  { id: 'dlq', shape: 'dlq', x: 316, y: 396, w: 420, h: 54, title: 'DLQ Vault', sub: 'PENDING_REVIEW → REPLAYED', tier: 'MUST' },
];

describe('InfraNode', () => {
  it('renders every distinct infra silhouette with unique SVG geometry and tier pills', () => {
    const { container } = renderInSvg(
      <>
        {SILHOUETTE_NODES.map((node) => (
          <InfraNode
            key={node.id}
            node={node}
            isArmed={false}
            redisEnabled={true}
            offsetCount={2}
            onToggleCrash={vi.fn()}
            onToggleRedis={vi.fn()}
          />
        ))}
      </>,
    );

    // Client: monitor chrome dots (3) + stand path
    const clientGroup = container.querySelector('#node-client');
    expect(clientGroup).not.toBeNull();
    expect(clientGroup?.querySelectorAll('circle').length).toBe(3);
    expect(screen.getByText('Client')).toBeInTheDocument();

    // Security Shield: shield icon path, neutral card outline, no idle green status dot
    const securityGroup = container.querySelector('#node-security');
    expect(securityGroup).not.toBeNull();
    expect(securityGroup?.querySelector('.security-shield-icon')).not.toBeNull();
    expect(screen.getByText('API Gateway')).toBeInTheDocument();
    expect(screen.getByText('HMAC + Rate Limit')).toBeInTheDocument();
    expect(securityGroup?.querySelector('circle[fill="var(--success)"]')).toBeNull();

    // Service: accent bar + status dot + tag + crash badge
    const workerGroup = container.querySelector('#node-worker');
    expect(workerGroup).not.toBeNull();
    expect(screen.getByText('Payment + Stripe')).toBeInTheDocument();
    expect(screen.getByText('Ack Last · 24h Safe')).toBeInTheDocument();

    // DB Cylinder: <ellipse> top cap
    const dbGroup = container.querySelector('#node-db');
    expect(dbGroup?.querySelector('ellipse')).not.toBeNull();
    expect(screen.getByText('Postgres')).toBeInTheDocument();

    // Redis: stacked hex paths + OPT pill
    const redisGroup = container.querySelector('#node-redis');
    expect(redisGroup?.querySelectorAll('path').length).toBeGreaterThanOrEqual(2);
    expect(screen.getByText('SET NX Lua')).toBeInTheDocument();

    // Kafka: 3 partitions P0 / P1 / P2
    expect(screen.getByText('P0')).toBeInTheDocument();
    expect(screen.getByText('P1')).toBeInTheDocument();
    expect(screen.getByText('P2')).toBeInTheDocument();

    // SQS: pipe outline + 7 message slots
    const sqsGroup = container.querySelector('#node-sqs1');
    expect(sqsGroup?.querySelectorAll('rect').length).toBeGreaterThanOrEqual(8);
    expect(screen.getByText('AWS SQS')).toBeInTheDocument();

    // SNS: rounded broadcast pill + 2 radiating arcs
    const snsGroup = container.querySelector('#node-sns1');
    expect(snsGroup?.querySelectorAll('path').length).toBe(2);
    expect(snsGroup?.querySelector('circle')).not.toBeNull();
    expect(screen.getByText('AWS SNS')).toBeInTheDocument();

    // RabbitMQ: EX diamond + priority bars
    expect(screen.getByText('EX')).toBeInTheDocument();
    expect(screen.getByText('RabbitMQ')).toBeInTheDocument();

    // DLQ Vault: ☠ icon + dashed vault rect
    expect(screen.getByText('☠')).toBeInTheDocument();
    expect(screen.getByText('DLQ Vault')).toBeInTheDocument();

    // MUST & OPT tier pills
    expect(screen.getAllByText('MUST').length).toBeGreaterThanOrEqual(5);
    expect(screen.getAllByText('OPT').length).toBeGreaterThanOrEqual(3);
  });

  it('triggers onToggleCrash(node.id) and displays armed ring when armed', async () => {
    const user = userEvent.setup();
    const onToggleCrash = vi.fn();
    const apiNode: TopologyNode = {
      id: 'api',
      shape: 'service',
      x: 142,
      y: 40,
      w: 144,
      h: 70,
      title: 'Order API',
      sub: 'POST /orders',
      tier: 'MUST',
      crashable: true,
      crashPoint: 'api',
    };

    const { container, rerender } = renderInSvg(
      <InfraNode
        node={apiNode}
        isArmed={false}
        redisEnabled={true}
        offsetCount={0}
        onToggleCrash={onToggleCrash}
        onToggleRedis={vi.fn()}
      />,
    );

    expect(container.querySelector('.armed-ring')).toBeNull();

    const crashBtn = screen.getByRole('button', { name: 'Inspect code & toggle crash points on Order API' });
    await user.click(crashBtn);
    expect(onToggleCrash).toHaveBeenCalledTimes(1);
    expect(onToggleCrash).toHaveBeenCalledWith('api');

    rerender(
      <svg>
        <InfraNode
          node={apiNode}
          isArmed={true}
          redisEnabled={true}
          offsetCount={0}
          onToggleCrash={onToggleCrash}
          onToggleRedis={vi.fn()}
        />
      </svg>,
    );

    expect(container.querySelector('.armed-ring')).not.toBeNull();
    expect(container.querySelector('.shape-outline')).toHaveAttribute('stroke', 'var(--error)');
  });

  it('triggers onToggleRedis on click and shows OFF (PG fallback) when disabled', async () => {
    const user = userEvent.setup();
    const onToggleRedis = vi.fn();
    const redisNode: TopologyNode = {
      id: 'redis',
      shape: 'redis',
      x: 320,
      y: 36,
      w: 136,
      h: 66,
      title: 'Redis',
      sub: 'SET NX Lua',
      tier: 'OPT',
    };

    const { container, rerender } = renderInSvg(
      <InfraNode
        node={redisNode}
        isArmed={false}
        redisEnabled={true}
        offsetCount={0}
        onToggleCrash={vi.fn()}
        onToggleRedis={onToggleRedis}
      />,
    );

    expect(screen.getByText('SET NX Lua')).toBeInTheDocument();
    const redisBtn = screen.getByRole('button', { name: 'Toggle optional Redis cache' });
    expect(redisBtn).toHaveAttribute('opacity', '1');

    await user.click(redisBtn);
    expect(onToggleRedis).toHaveBeenCalledTimes(1);

    rerender(
      <svg>
        <InfraNode
          node={redisNode}
          isArmed={false}
          redisEnabled={false}
          offsetCount={0}
          onToggleCrash={vi.fn()}
          onToggleRedis={onToggleRedis}
        />
      </svg>,
    );

    expect(screen.getByText('OFF (PG fallback)')).toBeInTheDocument();
    expect(container.querySelector('.opt-toggle-node')).toHaveAttribute('opacity', '0.35');
  });
});
