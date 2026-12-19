import { createRef } from 'react';
import { act, render, screen } from '@testing-library/react';
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';
import { SystemDiagram, type SystemDiagramHandle } from '@/components/SystemDiagram';
import type { TraceStep } from '@/types/demo';

describe('SystemDiagram packet animation, stage columns & spotlight trace', () => {
  let rafQueue: Array<{ id: number; cb: FrameRequestCallback }> = [];
  let nextRafId = 1;
  let nowMs = 1000;

  beforeEach(() => {
    rafQueue = [];
    nextRafId = 1;
    nowMs = 1000;

    vi.spyOn(performance, 'now').mockImplementation(() => nowMs);
    vi.stubGlobal('requestAnimationFrame', (cb: FrameRequestCallback) => {
      const id = nextRafId++;
      rafQueue.push({ id, cb });
      return id;
    });
    vi.stubGlobal('cancelAnimationFrame', (id: number) => {
      rafQueue = rafQueue.filter((item) => item.id !== id);
    });

    Object.defineProperty(SVGElement.prototype, 'getTotalLength', {
      configurable: true,
      value: () => 100,
    });
    Object.defineProperty(SVGElement.prototype, 'getPointAtLength', {
      configurable: true,
      value: (dist: number) => ({ x: dist, y: 50 }),
    });
  });

  afterEach(() => {
    vi.restoreAllMocks();
    vi.unstubAllGlobals();
  });

  it('renders 4 blueprint stage columns, animates packet along edge, and resets cleanly on mode switch', () => {
    const ref = createRef<SystemDiagramHandle>();
    const { container, rerender } = render(
      <SystemDiagram
        ref={ref}
        mode="optimal"
        redisEnabled={true}
        armedCrashes={new Set()}
        flashes={{}}
        offsetCount={1}
        onSelectCrashNode={() => {}}
        onToggleRedis={() => {}}
      />,
    );

    const svg = container.querySelector('svg');
    expect(svg).toHaveAttribute('viewBox', '0 -28 1280 548');
    expect(screen.getByText('1. INGRESS & SECURITY')).toBeInTheDocument();
    expect(screen.getByText('2. ATOMIC OUTBOX')).toBeInTheDocument();
    expect(screen.getByText('3. BROKER ROUTING')).toBeInTheDocument();
    expect(screen.getByText('4. CONSUMERS & RECOVERY')).toBeInTheDocument();

    expect(container.querySelector('#node-security')).not.toBeNull();
    expect(container.querySelector('#node-fraud')).not.toBeNull();

    const edge = container.querySelector('#edge-client-security') as SVGPathElement | null;
    expect(edge).not.toBeNull();

    act(() => {
      ref.current?.emitFlow('client', 'security', '$149.99', 'ok');
    });

    expect(edge?.classList.contains('edge-active')).toBe(true);
    expect(rafQueue).toHaveLength(1);

    // Mid-flight step
    nowMs = 1230;
    act(() => {
      const batch = rafQueue.splice(0);
      batch.forEach((f) => f.cb(nowMs));
    });
    expect(edge?.classList.contains('edge-active')).toBe(true);

    // Complete animation (default durationMs = 820)
    nowMs = 2800;
    act(() => {
      const batch = rafQueue.splice(0);
      batch.forEach((f) => f.cb(nowMs));
    });
    expect(edge?.classList.contains('edge-active')).toBe(false);
    expect(rafQueue).toHaveLength(0);

    // Start another flow and switch modes mid-flight -> edge-active must reset!
    act(() => {
      ref.current?.emitFlow('client', 'security', 'mid-flight', 'warn');
    });
    expect(edge?.classList.contains('edge-active')).toBe(true);

    rerender(
      <SystemDiagram
        ref={ref}
        mode="kafka"
        redisEnabled={true}
        armedCrashes={new Set()}
        flashes={{}}
        offsetCount={1}
        onSelectCrashNode={() => {}}
        onToggleRedis={() => {}}
      />,
    );

    const kafkaEdge = container.querySelector('#edge-client-security') as SVGPathElement | null;
    expect(kafkaEdge?.classList.contains('edge-active')).toBe(false);
    expect(rafQueue).toHaveLength(0);
  });

  it('spotlights the active edge, dims unrelated edges, and renders numbered badges + active label pill', () => {
    const traceSteps: TraceStep[] = [
      { index: 1, from: 'client', to: 'security', label: 'HMAC + Key', color: 'primary', isCrash: false },
      { index: 2, from: 'security', to: 'api', label: 'Verified', color: 'ok', isCrash: false },
      { index: 3, from: 'api', to: 'db', label: 'Crash pre-commit!', color: 'crash', isCrash: true },
    ];

    const { container } = render(
      <SystemDiagram
        mode="optimal"
        redisEnabled={true}
        armedCrashes={new Set()}
        flashes={{}}
        offsetCount={1}
        traceSteps={traceSteps}
        activeStepIndex={2}
        onSelectCrashNode={() => {}}
        onToggleRedis={() => {}}
      />,
    );

    const activeEdge = container.querySelector('#edge-api-db') as SVGPathElement | null;
    const dimmedEdge = container.querySelector('#edge-db-relay') as SVGPathElement | null;
    expect(activeEdge).toHaveAttribute('data-spotlight', 'active');
    expect(activeEdge).toHaveAttribute('stroke', 'var(--error)');
    expect(activeEdge).toHaveAttribute('stroke-width', '2.6');
    expect(activeEdge).toHaveAttribute('stroke-opacity', '1');

    expect(dimmedEdge).toHaveAttribute('data-spotlight', 'dimmed');
    expect(dimmedEdge).toHaveAttribute('stroke-opacity', '0.18');

    expect(screen.getByTestId('trace-badge-1')).toHaveTextContent('1');
    expect(screen.getByTestId('trace-badge-2')).toHaveTextContent('2');
    expect(screen.getByTestId('trace-badge-3')).toHaveTextContent('3!');
    expect(screen.getByTestId('trace-badge-3')).toHaveAttribute('data-active', 'true');
    expect(screen.getByTestId('active-step-pill')).toHaveTextContent('Crash pre-commit!');
  });
});
