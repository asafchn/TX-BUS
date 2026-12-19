'use client';

import { useCallback, useEffect, useMemo, useRef, useState } from 'react';
import { SystemDiagram, type SystemDiagramHandle } from '@/components/SystemDiagram';
import { MODE_TABS } from '@/components/topologies';
import {
  DEFAULT_DEMO_STATE,
  normalizeDemoState,
  type CrashPoint,
  type DemoMode,
  type DemoState,
  type InfraKey,
  type NodeFlashStatus,
  type SseConnectionState,
  type SseEvent,
} from '@/types/demo';

const API_BASE = (process.env.NEXT_PUBLIC_API_URL ?? 'http://localhost:4000').replace(/\/$/, '');

const INFRA_ITEMS: readonly { key: InfraKey; label: string }[] = [
  { key: 'pg', label: 'PG' },
  { key: 'redis', label: 'Redis' },
  { key: 'kafka', label: 'Kafka' },
  { key: 'sqs', label: 'SQS' },
  { key: 'rmq', label: 'RMQ' },
];

const DEFAULT_HINT = '⚡ = arm crash · Redis = toggle OPT';

export function LiveDemoApp(): JSX.Element {
  const [state, setState] = useState<DemoState>(DEFAULT_DEMO_STATE);
  const [flashes, setFlashes] = useState<Record<string, NodeFlashStatus>>({});
  const [sseStatus, setSseStatus] = useState<SseConnectionState>('reconnecting');
  const [statusMessage, setStatusMessage] = useState<string>(DEFAULT_HINT);
  const [submitting, setSubmitting] = useState<boolean>(false);

  const stateRef = useRef<DemoState>(state);
  stateRef.current = state;
  const diagramRef = useRef<SystemDiagramHandle | null>(null);
  const flashTimersRef = useRef<Map<string, ReturnType<typeof setTimeout>>>(new Map());

  const armedSet = useMemo(() => new Set<CrashPoint>(state.armedCrashes), [state.armedCrashes]);
  const isBusy = submitting || Boolean(state.inFlight);

  const triggerNodeFlash = useCallback((id: string, status: NodeFlashStatus): void => {
    const existing = flashTimersRef.current.get(id);
    if (existing) clearTimeout(existing);

    setFlashes((prev) => ({ ...prev, [id]: status }));

    const duration = status === 'crash' ? 850 : 680;
    const timer = setTimeout(() => {
      flashTimersRef.current.delete(id);
      setFlashes((prev) => {
        if (!(id in prev)) return prev;
        const next = { ...prev };
        delete next[id];
        return next;
      });
    }, duration);

    flashTimersRef.current.set(id, timer);
  }, []);

  const handleSsePayload = useCallback(
    (raw: string): void => {
      if (!raw) return;
      let parsed: SseEvent;
      try {
        parsed = JSON.parse(raw) as SseEvent;
      } catch {
        return;
      }

      if (parsed.type === 'flow') {
        diagramRef.current?.emitFlow(parsed.from, parsed.to, parsed.label, parsed.color);
        return;
      }

      if (parsed.type === 'node') {
        triggerNodeFlash(parsed.id, parsed.status);
        const note = parsed.message ?? parsed.note;
        if (note) {
          setStatusMessage(note);
        }
        return;
      }

      if (parsed.type === 'state' && parsed.state) {
        setState((prev) => normalizeDemoState(parsed.state, prev));
        if (typeof parsed.state.statusText === 'string' && parsed.state.statusText.length > 0) {
          setStatusMessage(parsed.state.statusText);
        }
      }
    },
    [triggerNodeFlash],
  );

  // Hydrate initial state on mount
  useEffect(() => {
    const controller = new AbortController();
    fetch(`${API_BASE}/api/state`, { signal: controller.signal, cache: 'no-store' })
      .then(async (res) => {
        if (!res.ok) return;
        const data = (await res.json()) as Partial<DemoState>;
        setState((prev) => normalizeDemoState(data, prev));
      })
      .catch(() => {
        // SSE reconnect loop will hydrate once backend is ready
      });

    return () => controller.abort();
  }, []);

  // Connect to SSE stream with automatic reconnect
  useEffect(() => {
    let disposed = false;
    let source: EventSource | null = null;
    let reconnectTimer: ReturnType<typeof setTimeout> | null = null;
    let attempt = 0;

    const connect = (): void => {
      if (disposed) return;
      setSseStatus(attempt >= 3 ? 'disconnected' : 'reconnecting');

      source = new EventSource(`${API_BASE}/api/events`);

      source.onopen = () => {
        attempt = 0;
        setSseStatus('connected');
      };

      source.onmessage = (event) => {
        handleSsePayload(event.data);
      };

      const handleNamed = (type: 'flow' | 'node' | 'state') => (event: Event) => {
        const msg = event as MessageEvent<string>;
        if (!msg.data) return;
        try {
          const obj = JSON.parse(msg.data) as Record<string, unknown>;
          if (!('type' in obj)) {
            handleSsePayload(JSON.stringify({ type, ...(type === 'state' ? { state: obj } : obj) }));
          } else {
            handleSsePayload(msg.data);
          }
        } catch {
          // Ignore malformed event
        }
      };

      source.addEventListener('flow', handleNamed('flow'));
      source.addEventListener('node', handleNamed('node'));
      source.addEventListener('state', handleNamed('state'));

      source.onerror = () => {
        source?.close();
        source = null;
        if (disposed) return;
        setSseStatus(attempt + 1 >= 3 ? 'disconnected' : 'reconnecting');
        attempt += 1;
        const delayMs = Math.min(5000, 800 * Math.pow(1.4, attempt));
        reconnectTimer = setTimeout(connect, delayMs);
      };
    };

    connect();

    return () => {
      disposed = true;
      if (reconnectTimer) clearTimeout(reconnectTimer);
      source?.close();
    };
  }, [handleSsePayload]);

  // Clean up pending node flash timers on unmount
  useEffect(() => {
    const timers = flashTimersRef.current;
    return () => {
      timers.forEach((t) => clearTimeout(t));
      timers.clear();
    };
  }, []);

  const postJson = useCallback(async (path: string, body?: unknown): Promise<void> => {
    const res = await fetch(`${API_BASE}${path}`, {
      method: 'POST',
      headers: body !== undefined ? { 'Content-Type': 'application/json' } : undefined,
      body: body !== undefined ? JSON.stringify(body) : undefined,
    });
    const text = await res.text();
    if (!res.ok) {
      let detail = `HTTP ${res.status}`;
      if (text) {
        try {
          const errJson = JSON.parse(text) as { error?: unknown };
          if (typeof errJson.error === 'string' && errJson.error.length > 0) {
            detail = errJson.error;
          }
        } catch {
          // Keep status code detail
        }
      }
      throw new Error(detail);
    }
    if (!text) return;
    try {
      const json = JSON.parse(text) as Partial<DemoState> & { state?: Partial<DemoState> };
      const maybeState = json.state ?? json;
      if ('mode' in maybeState || 'metrics' in maybeState || 'redisEnabled' in maybeState) {
        setState((prev) => normalizeDemoState(maybeState, prev));
      }
    } catch {
      // Non-JSON ack
    }
  }, []);

  const updateConfig = useCallback(
    async (patch: Partial<Pick<DemoState, 'mode' | 'redisEnabled' | 'armedCrashes'>>): Promise<void> => {
      const previous = stateRef.current;
      setState((prev) => ({ ...prev, ...patch }));
      try {
        await postJson('/api/config', patch);
      } catch (err) {
        setState(previous);
        const msg = err instanceof Error && err.message ? err.message : 'Backend unreachable';
        setStatusMessage(`Config update failed (${msg})`);
      }
    },
    [postJson],
  );

  const handleModeChange = (mode: DemoMode): void => {
    if (isBusy || mode === state.mode) return;
    void updateConfig({ mode });
  };

  const handleToggleRedis = (): void => {
    if (isBusy) return;
    void updateConfig({ redisEnabled: !state.redisEnabled });
  };

  const handleToggleCrash = (point: CrashPoint): void => {
    if (isBusy) return;
    const next = armedSet.has(point)
      ? state.armedCrashes.filter((c) => c !== point)
      : [...state.armedCrashes, point];
    void updateConfig({ armedCrashes: next });
  };

  const handleSendTransaction = async (): Promise<void> => {
    if (isBusy) return;
    setSubmitting(true);
    setStatusMessage('Tx in flight...');
    try {
      await postJson('/api/transactions', { amountCents: 14999 });
    } catch {
      setStatusMessage('Failed to send transaction');
    } finally {
      setSubmitting(false);
    }
  };

  const handleReplayDlq = async (): Promise<void> => {
    if (isBusy || state.metrics.dlq === 0) return;
    setSubmitting(true);
    setStatusMessage('↺ Replaying DLQ via Postgres Outbox...');
    try {
      await postJson('/api/dlq/replay');
    } catch {
      setStatusMessage('Failed to replay DLQ');
    } finally {
      setSubmitting(false);
    }
  };

  const handleReset = async (): Promise<void> => {
    if (isBusy) return;
    setSubmitting(true);
    try {
      await postJson('/api/reset');
      setStatusMessage(DEFAULT_HINT);
    } catch {
      setStatusMessage('Failed to reset demo');
    } finally {
      setSubmitting(false);
    }
  };

  const stripeFormatted = `$${state.metrics.stripe.toFixed(2).replace(/\.00$/, '')}`;
  const sseDotColor =
    sseStatus === 'connected'
      ? 'var(--success)'
      : sseStatus === 'reconnecting'
        ? 'var(--warning)'
        : 'var(--error)';

  return (
    <main className="mx-auto max-w-[1160px] px-3 py-2 space-y-2 min-w-0">
      {/* Top Control Bar */}
      <header className="flex flex-wrap items-center justify-between gap-2 pb-2 border-b border-[var(--card-border)]">
        <div className="flex items-center gap-1.5 overflow-x-auto whitespace-nowrap">
          {MODE_TABS.map(({ mode, label }) => {
            const active = state.mode === mode;
            return (
              <button
                key={mode}
                type="button"
                aria-pressed={active}
                disabled={isBusy}
                onClick={() => handleModeChange(mode)}
                className={
                  active
                    ? 'px-2.5 py-1 rounded-md text-xs font-semibold border border-[var(--primary)] bg-[var(--primary)] text-[var(--primary-foreground)] transition disabled:opacity-60'
                    : 'px-2.5 py-1 rounded-md text-xs font-semibold border border-[var(--border)] bg-[var(--card)] text-[var(--muted-foreground)] hover:text-[var(--foreground)] transition disabled:opacity-60'
                }
              >
                {label}
              </button>
            );
          })}
        </div>

        <div className="flex items-center gap-1.5">
          <button
            type="button"
            aria-pressed={state.redisEnabled}
            disabled={isBusy}
            onClick={handleToggleRedis}
            className={`px-2.5 py-1 rounded-md text-xs font-mono font-semibold border bg-[var(--card)] text-[var(--foreground)] hover:opacity-90 transition disabled:opacity-60 ${
              state.redisEnabled ? '' : 'opacity-60'
            }`}
            style={{ borderColor: 'var(--chart-2-border-soft)' }}
            title="Toggle optional Redis fast-path cache"
          >
            {state.redisEnabled ? 'Redis OPT: ON' : 'Redis OPT: OFF (PG)'}
          </button>

          <button
            type="button"
            disabled={isBusy}
            onClick={() => void handleSendTransaction()}
            className="px-3 py-1 rounded-md text-xs font-semibold bg-[var(--primary)] text-[var(--primary-foreground)] hover:opacity-90 active:scale-[0.98] transition disabled:opacity-50"
          >
            ▶ Send $149.99 Tx
          </button>

          {state.metrics.dlq > 0 ? (
            <button
              type="button"
              disabled={isBusy}
              onClick={() => void handleReplayDlq()}
              className="px-2.5 py-1 rounded-md text-xs font-semibold bg-[var(--warning)] text-[var(--primary-foreground)] hover:opacity-90 transition disabled:opacity-50"
            >
              ↺ Replay DLQ
            </button>
          ) : null}

          <button
            type="button"
            disabled={isBusy}
            onClick={() => void handleReset()}
            className="px-2 py-1 rounded-md text-xs font-semibold border border-[var(--border)] bg-[var(--card)] text-[var(--muted-foreground)] hover:text-[var(--foreground)] transition disabled:opacity-50"
            title="Reset"
            aria-label="Reset demo"
          >
            ⟲
          </button>
        </div>
      </header>

      {/* System-Design Diagram */}
      <SystemDiagram
        ref={diagramRef}
        mode={state.mode}
        redisEnabled={state.redisEnabled}
        armedCrashes={armedSet}
        flashes={flashes}
        offsetCount={state.metrics.orders}
        disabled={isBusy}
        onToggleCrash={handleToggleCrash}
        onToggleRedis={handleToggleRedis}
      />

      {/* Compact Legend + Telemetry + Readiness Strip */}
      <footer className="flex flex-wrap items-center justify-between gap-2 pt-0.5 text-xs font-mono">
        <div className="flex flex-wrap items-center gap-1.5">
          <span
            className="px-1.5 py-0.5 rounded font-bold border text-[var(--primary)]"
            style={{
              backgroundColor: 'var(--primary-soft)',
              borderColor: 'var(--primary-border-soft)',
            }}
          >
            MUST
          </span>
          <span className="px-1.5 py-0.5 rounded bg-[var(--card)] border border-dashed border-[var(--muted-foreground)] text-[var(--muted-foreground)]">
            OPT
          </span>
          <span className="px-2 py-0.5 rounded bg-[var(--card)] border border-[var(--border)]">
            Orders <strong className="text-[var(--foreground)]">{state.metrics.orders}</strong>
          </span>
          <span className="px-2 py-0.5 rounded bg-[var(--card)] border border-[var(--border)]">
            Stripe <strong className="text-[var(--success)]">{stripeFormatted}</strong>
          </span>
          <span className="px-2 py-0.5 rounded bg-[var(--card)] border border-[var(--border)]">
            Dedup <strong className="text-[var(--chart-2)]">{state.metrics.dedup}</strong>
          </span>
          <span className="px-2 py-0.5 rounded bg-[var(--card)] border border-[var(--border)]">
            DLQ <strong className="text-[var(--warning)]">{state.metrics.dlq}</strong>
          </span>
          <span className="px-2 py-0.5 rounded bg-[var(--card)] border border-[var(--border)]">
            Lost{' '}
            <strong className={state.metrics.lost > 0 ? 'text-[var(--error)]' : 'text-[var(--success)]'}>
              {state.metrics.lost}
            </strong>
          </span>
          <span className="px-2 py-0.5 rounded bg-[var(--card)] border border-[var(--border)]">
            Notify <strong className="text-[var(--chart-2)]">{state.metrics.notify}</strong>
          </span>
          <span className="px-2 py-0.5 rounded bg-[var(--card)] border border-[var(--border)]">
            Analytics <strong className="text-[var(--chart-5)]">{state.metrics.analytics}</strong>
          </span>
        </div>

        <div className="flex flex-wrap items-center gap-3 text-[var(--muted-foreground)]">
          <div className="inline-flex items-center gap-1.5" role="status" aria-live="polite" title={`SSE: ${sseStatus}`}>
            <span className="w-2 h-2 rounded-full" style={{ backgroundColor: sseDotColor }} />
            <span>{statusMessage}</span>
          </div>

          <div
            className="inline-flex items-center gap-1.5 px-2 py-0.5 rounded bg-[var(--card)] border border-[var(--border)] text-[10.5px]"
            aria-label="Infrastructure readiness"
          >
            {INFRA_ITEMS.map(({ key, label }) => {
              const ready = state.infra[key];
              return (
                <span key={key} className="inline-flex items-center gap-1" title={`${label}: ${ready ? 'ready' : 'booting'}`}>
                  <span
                    className="w-1.5 h-1.5 rounded-full"
                    style={{ backgroundColor: ready ? 'var(--success)' : 'var(--warning)' }}
                  />
                  <span className={ready ? 'text-[var(--foreground)]' : 'text-[var(--muted-foreground)]'}>
                    {label}
                  </span>
                </span>
              );
            })}
          </div>
        </div>
      </footer>
    </main>
  );
}
