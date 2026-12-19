import { act, render, screen, waitFor } from '@testing-library/react';
import userEvent from '@testing-library/user-event';
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';
import { LiveDemoApp } from '@/components/LiveDemoApp';
import type { DemoState } from '@/types/demo';

class MockEventSource {
  static instances: MockEventSource[] = [];
  readonly url: string;
  onopen: ((ev: Event) => void) | null = null;
  onmessage: ((ev: MessageEvent<string>) => void) | null = null;
  onerror: ((ev: Event) => void) | null = null;
  closed = false;
  private listeners = new Map<string, Array<(ev: Event) => void>>();

  constructor(url: string) {
    this.url = url;
    MockEventSource.instances.push(this);
  }

  addEventListener(type: string, listener: (ev: Event) => void): void {
    const current = this.listeners.get(type) ?? [];
    current.push(listener);
    this.listeners.set(type, current);
  }

  close(): void {
    this.closed = true;
  }

  emitOpen(): void {
    this.onopen?.(new Event('open'));
  }

  emitMessage(payload: unknown): void {
    const msg = new MessageEvent('message', { data: JSON.stringify(payload) });
    this.onmessage?.(msg);
  }

  emitError(): void {
    this.onerror?.(new Event('error'));
  }
}

function makeState(overrides: Partial<DemoState> = {}): DemoState {
  return {
    mode: 'optimal',
    redisEnabled: true,
    armedCrashes: ['relay:after_publish', 'worker:after_stripe'],
    metrics: {
      orders: 2,
      fraudChecks: 2,
      stripe: 299.98,
      fulfilled: 2,
      dedup: 1,
      dlq: 0,
      lost: 0,
      notify: 2,
      analytics: 2,
      securityBlocked: 0,
    },
    infra: {
      pg: true,
      redis: true,
      kafka: true,
      sqs: true,
      rmq: false,
    },
    inFlight: false,
    ...overrides,
  };
}

describe('LiveDemoApp', () => {
  let fetchMock: ReturnType<typeof vi.fn>;

  beforeEach(() => {
    MockEventSource.instances = [];
    vi.stubGlobal('EventSource', MockEventSource);

    const initialState = makeState();
    fetchMock = vi.fn(async (input: RequestInfo | URL, init?: RequestInit) => {
      const url = String(input);
      if (url.endsWith('/api/state')) {
        return new Response(JSON.stringify(initialState), {
          status: 200,
          headers: { 'Content-Type': 'application/json' },
        });
      }
      if (url.endsWith('/api/config') && init?.method === 'POST') {
        const patch = JSON.parse(String(init.body ?? '{}')) as Partial<DemoState>;
        return new Response(JSON.stringify(makeState(patch)), {
          status: 200,
          headers: { 'Content-Type': 'application/json' },
        });
      }
      return new Response(JSON.stringify({ ok: true }), {
        status: 200,
        headers: { 'Content-Type': 'application/json' },
      });
    });

    vi.stubGlobal('fetch', fetchMock);
  });

  afterEach(() => {
    vi.unstubAllGlobals();
    vi.useRealTimers();
  });

  it('hydrates initial state from GET /api/state and renders metrics & infra readiness', async () => {
    render(<LiveDemoApp />);

    await waitFor(() => {
      expect(screen.getByText('$299.98')).toBeInTheDocument();
    });

    expect(fetchMock).toHaveBeenCalledWith(
      'http://localhost:4000/api/state',
      expect.objectContaining({ cache: 'no-store' }),
    );
    expect(MockEventSource.instances).toHaveLength(1);
    expect(MockEventSource.instances[0]?.url).toBe('http://localhost:4000/api/events');

    // Bottom ledger counters
    expect(screen.getByText('Orders').querySelector('strong')).toHaveTextContent('2');
    expect(screen.getByText('Fraud').querySelector('strong')).toHaveTextContent('2');
    expect(screen.getByText('Stripe').querySelector('strong')).toHaveTextContent('$299.98');
    expect(screen.getByText('Fulfilled').querySelector('strong')).toHaveTextContent('2');
    expect(screen.getByText('Dedup').querySelector('strong')).toHaveTextContent('1');
    expect(screen.getByText('DLQ').querySelector('strong')).toHaveTextContent('0');
    expect(screen.getByText('Lost').querySelector('strong')).toHaveTextContent('0');
    expect(screen.getByText('Notify').querySelector('strong')).toHaveTextContent('2');
    expect(screen.getByText('Audit').querySelector('strong')).toHaveTextContent('2');

    // Infra readiness dots
    expect(screen.getByTitle('PG: ready')).toBeInTheDocument();
    expect(screen.getByTitle('Redis: ready')).toBeInTheDocument();
    expect(screen.getByTitle('Kafka: ready')).toBeInTheDocument();
    expect(screen.getByTitle('SQS: ready')).toBeInTheDocument();
    expect(screen.getByTitle('RMQ: booting')).toBeInTheDocument();
  });

  it('switches topology modes via POST /api/config and updates SVG nodes', async () => {
    const user = userEvent.setup();
    render(<LiveDemoApp />);

    await waitFor(() => expect(screen.getByText('Hybrid Router')).toBeInTheDocument());

    await user.click(screen.getByRole('button', { name: 'SQS / SNS' }));
    expect(fetchMock).toHaveBeenCalledWith(
      'http://localhost:4000/api/config',
      expect.objectContaining({
        method: 'POST',
        body: JSON.stringify({ mode: 'sqs' }),
      }),
    );
    expect(screen.getByText('AWS SNS')).toBeInTheDocument();
    expect(screen.getByText('Fan-out Topic')).toBeInTheDocument();

    await user.click(screen.getByRole('button', { name: 'Kafka' }));
    expect(fetchMock).toHaveBeenCalledWith(
      'http://localhost:4000/api/config',
      expect.objectContaining({
        method: 'POST',
        body: JSON.stringify({ mode: 'kafka' }),
      }),
    );
    expect(screen.getByText('orders.created')).toBeInTheDocument();

    await user.click(screen.getByRole('button', { name: 'RabbitMQ' }));
    expect(fetchMock).toHaveBeenCalledWith(
      'http://localhost:4000/api/config',
      expect.objectContaining({
        method: 'POST',
        body: JSON.stringify({ mode: 'rabbitmq' }),
      }),
    );
    expect(screen.getByText('Quorum Queue')).toBeInTheDocument();
    expect(screen.getByText('Priority Queue')).toBeInTheDocument();

    await user.click(screen.getByRole('button', { name: 'Optimal Hybrid' }));
    expect(fetchMock).toHaveBeenCalledWith(
      'http://localhost:4000/api/config',
      expect.objectContaining({
        method: 'POST',
        body: JSON.stringify({ mode: 'optimal' }),
      }),
    );
    expect(screen.getByText('Hybrid Router')).toBeInTheDocument();
  });

  it('toggles Redis OPT, crash badges, and sends $149.99 transaction', async () => {
    const user = userEvent.setup();
    render(<LiveDemoApp />);

    await waitFor(() => expect(screen.getByText('$299.98')).toBeInTheDocument());

    await user.click(screen.getByRole('button', { name: 'Redis: ON' }));
    expect(fetchMock).toHaveBeenCalledWith(
      'http://localhost:4000/api/config',
      expect.objectContaining({
        method: 'POST',
        body: JSON.stringify({ redisEnabled: false }),
      }),
    );
    expect(screen.getByRole('button', { name: 'Redis: OFF' })).toBeInTheDocument();

    // Expanding Order API opens its code snippet inspector and lets the user toggle exact crash lines
    await user.click(screen.getByRole('button', { name: 'Inspect code & toggle crash points on Order API' }));
    const beforeCommitBtn = screen.getByRole('button', { name: /crash before DB COMMIT/i });
    await user.click(beforeCommitBtn);
    expect(fetchMock).toHaveBeenCalledWith(
      'http://localhost:4000/api/config',
      expect.objectContaining({
        method: 'POST',
        body: JSON.stringify({
          armedCrashes: ['relay:after_publish', 'worker:after_stripe', 'api:before_commit'],
        }),
      }),
    );

    const afterCommitBtn = screen.getByRole('button', { name: /crash after COMMIT, before HTTP 201/i });
    await user.click(afterCommitBtn);
    expect(fetchMock).toHaveBeenCalledWith(
      'http://localhost:4000/api/config',
      expect.objectContaining({
        method: 'POST',
        body: JSON.stringify({
          armedCrashes: ['relay:after_publish', 'worker:after_stripe', 'api:before_commit', 'api:after_commit'],
        }),
      }),
    );

    // Expanding API Gateway opens its security crash lines
    await user.click(screen.getByRole('button', { name: 'Inspect code & toggle crash points on API Gateway' }));
    const invalidSigBtn = screen.getByRole('button', { name: /reject invalid HMAC-SHA256 signature/i });
    await user.click(invalidSigBtn);
    expect(fetchMock).toHaveBeenCalledWith(
      'http://localhost:4000/api/config',
      expect.objectContaining({
        method: 'POST',
        body: JSON.stringify({
          armedCrashes: [
            'relay:after_publish',
            'worker:after_stripe',
            'api:before_commit',
            'api:after_commit',
            'security:invalid_sig',
          ],
        }),
      }),
    );

    // Expanding Fraud & Risk opens its fraud crash lines
    await user.click(screen.getByRole('button', { name: 'Inspect code & toggle crash points on Fraud & Risk' }));
    const fraudHighRiskBtn = screen.getByRole('button', { name: /high risk score -> NonRetryableError -> DLQ/i });
    await user.click(fraudHighRiskBtn);
    expect(fetchMock).toHaveBeenCalledWith(
      'http://localhost:4000/api/config',
      expect.objectContaining({
        method: 'POST',
        body: JSON.stringify({
          armedCrashes: [
            'relay:after_publish',
            'worker:after_stripe',
            'api:before_commit',
            'api:after_commit',
            'security:invalid_sig',
            'fraud:high_risk',
          ],
        }),
      }),
    );

    await user.click(screen.getByRole('button', { name: 'Send $149.99' }));
    expect(fetchMock).toHaveBeenCalledWith(
      'http://localhost:4000/api/transactions',
      expect.objectContaining({
        method: 'POST',
        body: JSON.stringify({ amountCents: 14999 }),
      }),
    );
  });

  it('rolls back optimistic config updates and surfaces error status on HTTP 500', async () => {
    const user = userEvent.setup();
    render(<LiveDemoApp />);
    await waitFor(() => expect(screen.getByText('$299.98')).toBeInTheDocument());

    fetchMock.mockImplementationOnce(async () => new Response(JSON.stringify({ error: 'Broker down' }), { status: 500 }));
    await user.click(screen.getByRole('button', { name: 'Kafka' }));

    await waitFor(() => {
      expect(screen.getByRole('status')).toHaveTextContent('Config update failed (Broker down)');
    });
    expect(screen.getByRole('button', { name: 'Optimal Hybrid' })).toHaveAttribute('aria-pressed', 'true');
    expect(screen.getByRole('button', { name: 'Kafka' })).toHaveAttribute('aria-pressed', 'false');

    fetchMock.mockImplementationOnce(async () => new Response(JSON.stringify({ error: 'DB unavailable' }), { status: 500 }));
    await user.click(screen.getByRole('button', { name: 'Send $149.99' }));
    await waitFor(() => {
      expect(screen.getByRole('status')).toHaveTextContent('Failed to send transaction');
    });
  });

  it('handles SSE state (showing Replay DLQ), node flashes, flow packets, and reconnects on error', async () => {
    const user = userEvent.setup();
    render(<LiveDemoApp />);

    await waitFor(() => expect(screen.getByText('$299.98')).toBeInTheDocument());

    const es = MockEventSource.instances[0];
    expect(es).toBeDefined();

    expect(screen.queryByRole('button', { name: 'Replay DLQ' })).not.toBeInTheDocument();

    act(() => {
      es?.emitOpen();
      es?.emitMessage({
        type: 'state',
        state: {
          metrics: {
            orders: 3,
            stripe: 449.97,
            dedup: 2,
            dlq: 1,
            lost: 0,
            notify: 3,
            analytics: 3,
          },
        },
      });
    });

    const replayBtn = screen.getByRole('button', { name: 'Replay DLQ' });
    expect(replayBtn).toBeInTheDocument();

    await user.click(replayBtn);
    expect(fetchMock).toHaveBeenCalledWith(
      'http://localhost:4000/api/dlq/replay',
      expect.objectContaining({ method: 'POST' }),
    );

    // Emit node flash immediately when idle, then two flow events that play sequentially (2s/step)
    act(() => {
      es?.emitMessage({ type: 'node', id: 'worker', status: 'crash', message: 'Worker crashed' });
    });

    expect(screen.getByText('Worker crashed')).toBeInTheDocument();
    const workerOutline = document.querySelector('#node-worker .shape-outline');
    expect(workerOutline).toHaveAttribute('stroke', 'var(--error)');

    vi.useFakeTimers();
    act(() => {
      es?.emitMessage({ type: 'flow', from: 'client', to: 'api', label: '$149.99', color: '--primary' });
      es?.emitMessage({ type: 'flow', from: 'api', to: 'db', label: 'Order + Outbox', color: 'ok' });
    });

    // First hop is active now; second hop waits 1000ms
    expect(screen.getByRole('status')).toHaveTextContent('client → api · $149.99');
    act(() => {
      vi.advanceTimersByTime(500);
    });
    expect(screen.getByRole('status')).toHaveTextContent('client → api · $149.99');

    act(() => {
      vi.advanceTimersByTime(600);
    });
    expect(screen.getByRole('status')).toHaveTextContent('api → db · Order + Outbox');

    // SSE error closes current EventSource and transitions to reconnecting cleanly
    act(() => {
      es?.emitError();
    });
    expect(es?.closed).toBe(true);
    expect(screen.getByTitle('SSE: reconnecting')).toBeInTheDocument();

    act(() => {
      vi.advanceTimersByTime(1500);
    });
    expect(MockEventSource.instances.length).toBeGreaterThanOrEqual(2);
  });

  it('supports Step mode manual stepping, step pill scrubbing, and Reset clearing trace steps', async () => {
    const user = userEvent.setup();
    render(<LiveDemoApp />);

    await waitFor(() => expect(screen.getByText('$299.98')).toBeInTheDocument());

    const es = MockEventSource.instances[0];
    expect(es).toBeDefined();

    // Switch to manual Step mode
    await user.click(screen.getByRole('button', { name: 'Step' }));
    expect(screen.getByRole('button', { name: 'Step' })).toHaveAttribute('aria-pressed', 'true');

    // Emit 3 causal flow hops (including failure -> remediation pair)
    act(() => {
      es?.emitMessage({ type: 'flow', from: 'api', to: 'db', label: 'Order + Outbox TX', color: 'ok' });
      es?.emitMessage({ type: 'flow', from: 'fraud', to: 'worker', label: 'Crash pre-commit!', color: 'crash' });
      es?.emitMessage({ type: 'flow', from: 'fraud', to: 'worker', label: '0 double-charge', color: 'ok' });
    });

    // In Step mode, hops wait for Next ->
    expect(screen.getByText(/Step mode ready/i)).toBeInTheDocument();

    // Advance Step 1
    await user.click(screen.getByRole('button', { name: 'Next →' }));
    expect(screen.getByTestId('step-explainer-readout')).toHaveTextContent('Step 1 · Order API → Postgres');
    expect(document.querySelector('#edge-api-db')).toHaveAttribute('data-spotlight', 'active');

    // Advance Step 2 (Crash)
    await user.click(screen.getByRole('button', { name: 'Next →' }));
    expect(screen.getByTestId('step-explainer-readout')).toHaveTextContent('Step 2 · Fraud & Risk → Payment + Stripe');
    expect(screen.getByTestId('step-remediation-readout')).toHaveTextContent('Next / Remediation:');

    // Advance Step 3 (Remediation)
    await user.click(screen.getByRole('button', { name: 'Next →' }));
    expect(screen.getByTestId('step-explainer-readout')).toHaveTextContent('Step 3 · Fraud & Risk → Payment + Stripe');
    expect(screen.getByTestId('step-remediation-readout')).toHaveTextContent('Remediated:');

    // Click Step 1 pill to scrub back and spotlight Step 1
    await user.click(screen.getByRole('button', { name: /Step 1: Order API to Postgres/i }));
    expect(screen.getByTestId('step-explainer-readout')).toHaveTextContent('Step 1 · Order API → Postgres');
    expect(document.querySelector('#edge-api-db')).toHaveAttribute('data-spotlight', 'active');
    expect(document.querySelector('#edge-fraud-worker')).toHaveAttribute('data-spotlight', 'dimmed');

    // Reset clears trace steps and spotlight
    await user.click(screen.getByRole('button', { name: 'Reset demo' }));
    expect(screen.queryByTestId('step-explainer-readout')).not.toBeInTheDocument();
    expect(document.querySelector('#edge-api-db')).toHaveAttribute('data-spotlight', 'idle');
  });
});
