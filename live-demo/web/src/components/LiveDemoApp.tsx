'use client';

import { useCallback, useEffect, useMemo, useRef, useState } from 'react';
import { CrashCodePanel } from '@/components/CrashCodePanel';
import { StepTraceBar, type PlaybackMode } from '@/components/StepTraceBar';
import { SystemDiagram, type SystemDiagramHandle } from '@/components/SystemDiagram';
import { MODE_TABS } from '@/components/topologies';
import { isCrashStep, isRemediationStep } from '@/lib/step-explainer';
import {
  DEFAULT_DEMO_STATE,
  crashNodeForPoint,
  normalizeDemoState,
  type CrashNodeId,
  type CrashPoint,
  type DemoMode,
  type DemoState,
  type InfraKey,
  type NodeFlashStatus,
  type SseConnectionState,
  type SseEvent,
  type TraceStep,
} from '@/types/demo';

const API_BASE = (process.env.NEXT_PUBLIC_API_URL ?? 'http://localhost:4000').replace(/\/$/, '');
const STEP_INTERVAL_MS = 1000;
const FLOW_DURATION_MS = 820;

interface PlaybackStep {
  flow: Extract<SseEvent, { type: 'flow' }>;
  nodes: Extract<SseEvent, { type: 'node' }>[];
  states: Extract<SseEvent, { type: 'state' }>[];
}

const INFRA_ITEMS: readonly { key: InfraKey; label: string }[] = [
  { key: 'pg', label: 'PG' },
  { key: 'redis', label: 'Redis' },
  { key: 'kafka', label: 'Kafka' },
  { key: 'sqs', label: 'SQS' },
  { key: 'rmq', label: 'RMQ' },
];

const DEFAULT_HINT = 'Ready';

export function LiveDemoApp(): JSX.Element {
  const [state, setState] = useState<DemoState>(DEFAULT_DEMO_STATE);
  const [flashes, setFlashes] = useState<Record<string, NodeFlashStatus>>({});
  const [sseStatus, setSseStatus] = useState<SseConnectionState>('reconnecting');
  const [statusMessage, setStatusMessage] = useState<string>(DEFAULT_HINT);
  const [submitting, setSubmitting] = useState<boolean>(false);
  const [isPlaying, setIsPlaying] = useState<boolean>(false);
  const [expandedCrashNode, setExpandedCrashNode] = useState<CrashNodeId | null>(null);

  const [playbackMode, setPlaybackMode] = useState<PlaybackMode>('auto');
  const [isPaused, setIsPaused] = useState<boolean>(false);
  const [traceSteps, setTraceSteps] = useState<TraceStep[]>([]);
  const [activeStepIndex, setActiveStepIndex] = useState<number | null>(null);
  const [queuedCount, setQueuedCount] = useState<number>(0);

  const stateRef = useRef<DemoState>(state);
  stateRef.current = state;
  const playbackModeRef = useRef<PlaybackMode>(playbackMode);
  playbackModeRef.current = playbackMode;
  const isPausedRef = useRef<boolean>(isPaused);
  isPausedRef.current = isPaused;
  const traceStepsRef = useRef<TraceStep[]>(traceSteps);
  traceStepsRef.current = traceSteps;
  const activeStepIndexRef = useRef<number | null>(activeStepIndex);
  activeStepIndexRef.current = activeStepIndex;

  const diagramRef = useRef<SystemDiagramHandle | null>(null);
  const flashTimersRef = useRef<Map<string, ReturnType<typeof setTimeout>>>(new Map());

  // Sequential playback queue for step-by-step causal trace visualization
  const playbackQueueRef = useRef<PlaybackStep[]>([]);
  const activeStepRef = useRef<PlaybackStep | null>(null);
  const arriveTimerRef = useRef<ReturnType<typeof setTimeout> | null>(null);
  const nextTimerRef = useRef<ReturnType<typeof setTimeout> | null>(null);
  const scrubReplayTimerRef = useRef<ReturnType<typeof setTimeout> | null>(null);

  const armedSet = useMemo(() => new Set<CrashPoint>(state.armedCrashes), [state.armedCrashes]);
  const isBusy = submitting || Boolean(state.inFlight) || isPlaying;

  const triggerNodeFlash = useCallback((id: string, status: NodeFlashStatus): void => {
    const existing = flashTimersRef.current.get(id);
    if (existing) clearTimeout(existing);

    setFlashes((prev) => ({ ...prev, [id]: status }));

    const duration = status === 'crash' ? 1100 : 850;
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

  const applyNodeEvent = useCallback(
    (ev: Extract<SseEvent, { type: 'node' }>): void => {
      triggerNodeFlash(ev.id, ev.status);
      const note = ev.message ?? ev.note;
      if (note) {
        setStatusMessage(note);
      }
    },
    [triggerNodeFlash],
  );

  const applyStateEvent = useCallback((ev: Extract<SseEvent, { type: 'state' }>): void => {
    if (!ev.state) return;
    setState((prev) => normalizeDemoState(ev.state, prev));
    if (typeof ev.state.statusText === 'string' && ev.state.statusText.length > 0) {
      setStatusMessage(ev.state.statusText);
    }
  }, []);

  const flushActiveStepEvents = useCallback((): void => {
    if (arriveTimerRef.current) {
      clearTimeout(arriveTimerRef.current);
      arriveTimerRef.current = null;
    }
    if (nextTimerRef.current) {
      clearTimeout(nextTimerRef.current);
      nextTimerRef.current = null;
    }
    if (scrubReplayTimerRef.current) {
      clearTimeout(scrubReplayTimerRef.current);
      scrubReplayTimerRef.current = null;
    }
    const current = activeStepRef.current;
    activeStepRef.current = null;
    if (current) {
      for (const n of current.nodes) {
        applyNodeEvent(n);
      }
      for (const s of current.states) {
        applyStateEvent(s);
      }
      current.nodes = [];
      current.states = [];
    }
  }, [applyNodeEvent, applyStateEvent]);

  const clearTrace = useCallback((): void => {
    traceStepsRef.current = [];
    activeStepIndexRef.current = null;
    setTraceSteps([]);
    setActiveStepIndex(null);
  }, []);

  const clearPlaybackQueue = useCallback((): void => {
    if (arriveTimerRef.current) {
      clearTimeout(arriveTimerRef.current);
      arriveTimerRef.current = null;
    }
    if (nextTimerRef.current) {
      clearTimeout(nextTimerRef.current);
      nextTimerRef.current = null;
    }
    if (scrubReplayTimerRef.current) {
      clearTimeout(scrubReplayTimerRef.current);
      scrubReplayTimerRef.current = null;
    }
    playbackQueueRef.current = [];
    activeStepRef.current = null;
    isPausedRef.current = false;
    setQueuedCount(0);
    setIsPaused(false);
    setIsPlaying(false);
    clearTrace();
    diagramRef.current?.clearFlows();
  }, [clearTrace]);

  const runNextPlaybackStep = useCallback((): void => {
    if (activeStepRef.current) return;
    const step = playbackQueueRef.current.shift();
    setQueuedCount(playbackQueueRef.current.length);
    if (!step) {
      setIsPlaying(false);
      return;
    }

    activeStepRef.current = step;
    setIsPlaying(true);

    const { from, to, label, color } = step.flow;
    const nextIdx = traceStepsRef.current.length;
    const recorded: TraceStep = {
      index: nextIdx + 1,
      from,
      to,
      label,
      color,
      isCrash: isCrashStep({ from, to, label, color }),
      isRemediation: isRemediationStep({ from, to, label, color }),
    };
    const nextTrace = [...traceStepsRef.current, recorded];
    traceStepsRef.current = nextTrace;
    activeStepIndexRef.current = nextIdx;
    setTraceSteps(nextTrace);
    setActiveStepIndex(nextIdx);

    diagramRef.current?.emitFlow(from, to, label, color, FLOW_DURATION_MS);
    setStatusMessage(label ? `${from} → ${to} · ${label}` : `${from} → ${to}`);

    arriveTimerRef.current = setTimeout(() => {
      arriveTimerRef.current = null;
      const current = activeStepRef.current;
      if (!current) return;
      for (const n of current.nodes) {
        applyNodeEvent(n);
      }
      for (const s of current.states) {
        applyStateEvent(s);
      }
      current.nodes = [];
      current.states = [];
    }, FLOW_DURATION_MS);

    nextTimerRef.current = setTimeout(() => {
      nextTimerRef.current = null;
      const current = activeStepRef.current;
      activeStepRef.current = null;
      if (current) {
        for (const n of current.nodes) {
          applyNodeEvent(n);
        }
        for (const s of current.states) {
          applyStateEvent(s);
        }
      }
      if (playbackModeRef.current === 'auto' && !isPausedRef.current) {
        runNextPlaybackStep();
      } else {
        setIsPlaying(false);
      }
    }, STEP_INTERVAL_MS);
  }, [applyNodeEvent, applyStateEvent]);

  const advanceRecordedReplay = useCallback((): void => {
    if (isPausedRef.current || playbackModeRef.current !== 'auto') {
      setIsPlaying(false);
      return;
    }
    const curIdx = activeStepIndexRef.current;
    const steps = traceStepsRef.current;
    if (curIdx !== null && curIdx < steps.length - 1) {
      const nextIdx = curIdx + 1;
      const step = steps[nextIdx];
      if (!step) {
        setIsPlaying(false);
        return;
      }
      activeStepIndexRef.current = nextIdx;
      setActiveStepIndex(nextIdx);
      setIsPlaying(true);
      diagramRef.current?.emitFlow(step.from, step.to, step.label, step.color, FLOW_DURATION_MS);
      setStatusMessage(step.label ? `${step.from} → ${step.to} · ${step.label}` : `${step.from} → ${step.to}`);

      scrubReplayTimerRef.current = setTimeout(() => {
        scrubReplayTimerRef.current = null;
        advanceRecordedReplay();
      }, STEP_INTERVAL_MS);
      return;
    }

    if (playbackQueueRef.current.length > 0) {
      runNextPlaybackStep();
    } else {
      setIsPlaying(false);
    }
  }, [runNextPlaybackStep]);

  const handleSelectStep = useCallback(
    (index: number): void => {
      const steps = traceStepsRef.current;
      if (index < 0 || index >= steps.length) return;
      const step = steps[index];
      if (!step) return;

      isPausedRef.current = true;
      setIsPaused(true);
      flushActiveStepEvents();
      setIsPlaying(false);
      diagramRef.current?.clearFlows();

      activeStepIndexRef.current = index;
      setActiveStepIndex(index);
      setStatusMessage(step.label ? `${step.from} → ${step.to} · ${step.label}` : `${step.from} → ${step.to}`);
    },
    [flushActiveStepEvents],
  );

  const handlePrevStep = useCallback((): void => {
    const cur = activeStepIndexRef.current;
    if (cur === null || cur <= 0) return;
    handleSelectStep(cur - 1);
  }, [handleSelectStep]);

  const handleNextStep = useCallback((): void => {
    const cur = activeStepIndexRef.current;
    const steps = traceStepsRef.current;

    if (cur !== null && cur < steps.length - 1) {
      const nextIdx = cur + 1;
      const step = steps[nextIdx];
      if (!step) return;
      flushActiveStepEvents();
      setIsPlaying(false);
      diagramRef.current?.clearFlows();
      activeStepIndexRef.current = nextIdx;
      setActiveStepIndex(nextIdx);
      diagramRef.current?.emitFlow(step.from, step.to, step.label, step.color, FLOW_DURATION_MS);
      setStatusMessage(step.label ? `${step.from} → ${step.to} · ${step.label}` : `${step.from} → ${step.to}`);
      return;
    }

    if (playbackQueueRef.current.length > 0) {
      flushActiveStepEvents();
      diagramRef.current?.clearFlows();
      runNextPlaybackStep();
    }
  }, [flushActiveStepEvents, runNextPlaybackStep]);

  const handleChangePlaybackMode = useCallback(
    (nextMode: PlaybackMode): void => {
      playbackModeRef.current = nextMode;
      setPlaybackMode(nextMode);
      if (nextMode === 'step') {
        isPausedRef.current = true;
        setIsPaused(true);
        flushActiveStepEvents();
        setIsPlaying(false);
      } else {
        isPausedRef.current = false;
        setIsPaused(false);
        const cur = activeStepIndexRef.current;
        if (cur !== null && cur < traceStepsRef.current.length - 1) {
          advanceRecordedReplay();
        } else if (playbackQueueRef.current.length > 0 && !activeStepRef.current) {
          runNextPlaybackStep();
        }
      }
    },
    [advanceRecordedReplay, flushActiveStepEvents, runNextPlaybackStep],
  );

  const handleTogglePause = useCallback((): void => {
    const currentlyPaused = isPausedRef.current || playbackModeRef.current === 'step' || !isPlaying;
    if (currentlyPaused) {
      if (playbackModeRef.current === 'step') {
        playbackModeRef.current = 'auto';
        setPlaybackMode('auto');
      }
      isPausedRef.current = false;
      setIsPaused(false);
      const cur = activeStepIndexRef.current;
      if (cur !== null && cur < traceStepsRef.current.length - 1) {
        advanceRecordedReplay();
      } else if (playbackQueueRef.current.length > 0 && !activeStepRef.current) {
        runNextPlaybackStep();
      }
    } else {
      isPausedRef.current = true;
      setIsPaused(true);
      flushActiveStepEvents();
      setIsPlaying(false);
    }
  }, [advanceRecordedReplay, flushActiveStepEvents, isPlaying, runNextPlaybackStep]);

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
        playbackQueueRef.current.push({ flow: parsed, nodes: [], states: [] });
        setQueuedCount(playbackQueueRef.current.length);
        if (playbackModeRef.current === 'auto' && !isPausedRef.current) {
          runNextPlaybackStep();
        }
        return;
      }

      const tailStep =
        playbackQueueRef.current.length > 0
          ? playbackQueueRef.current[playbackQueueRef.current.length - 1]
          : activeStepRef.current;

      if (parsed.type === 'node') {
        if (tailStep) {
          tailStep.nodes.push(parsed);
        } else {
          applyNodeEvent(parsed);
        }
        return;
      }

      if (parsed.type === 'state' && parsed.state) {
        if (tailStep) {
          tailStep.states.push(parsed);
        } else {
          applyStateEvent(parsed);
        }
      }
    },
    [applyNodeEvent, applyStateEvent, runNextPlaybackStep],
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

  // Clean up pending node flash timers and playback queue on unmount
  useEffect(() => {
    const timers = flashTimersRef.current;
    return () => {
      timers.forEach((t) => clearTimeout(t));
      timers.clear();
      clearPlaybackQueue();
    };
  }, [clearPlaybackQueue]);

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
    clearPlaybackQueue();
    void updateConfig({ mode });
  };

  const handleToggleRedis = (): void => {
    if (isBusy) return;
    void updateConfig({ redisEnabled: !state.redisEnabled });
  };

  const handleSelectCrashNode = (nodeId: CrashNodeId): void => {
    setExpandedCrashNode((prev) => (prev === nodeId ? null : nodeId));
  };

  const handleToggleCrash = (point: CrashPoint): void => {
    if (isBusy) return;
    const next = armedSet.has(point)
      ? state.armedCrashes.filter((c) => c !== point)
      : [...state.armedCrashes, point];
    void updateConfig({ armedCrashes: next });
  };

  const handleClearNodeCrashes = (nodeId: CrashNodeId): void => {
    if (isBusy) return;
    const next = state.armedCrashes.filter((c) => crashNodeForPoint(c) !== nodeId);
    void updateConfig({ armedCrashes: next });
  };

  const handleSendTransaction = async (): Promise<void> => {
    if (isBusy) return;
    clearPlaybackQueue();
    if (playbackModeRef.current === 'step') {
      isPausedRef.current = true;
      setIsPaused(true);
    }
    setSubmitting(true);
    setStatusMessage('Sending...');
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
    clearPlaybackQueue();
    if (playbackModeRef.current === 'step') {
      isPausedRef.current = true;
      setIsPaused(true);
    }
    setSubmitting(true);
    setStatusMessage('Replaying DLQ');
    try {
      await postJson('/api/dlq/replay');
    } catch {
      setStatusMessage('Failed to replay DLQ');
    } finally {
      setSubmitting(false);
    }
  };

  const handleReset = async (): Promise<void> => {
    if (submitting) return;
    clearPlaybackQueue();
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
    <main className="mx-auto max-w-[1320px] px-4 py-3.5 space-y-3 min-w-0">
      {/* Top Control Bar */}
      <header className="flex flex-wrap items-center justify-between gap-3 pb-3 border-b border-[var(--card-border)]">
        <div
          className="inline-flex items-center rounded-lg border border-[var(--card-border)] bg-[var(--card)] p-0.5 overflow-x-auto whitespace-nowrap"
          role="group"
          aria-label="Architecture mode"
        >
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
                    ? 'px-3 py-1 rounded-md text-xs font-medium bg-[var(--primary)] text-[var(--primary-foreground)] transition disabled:opacity-60'
                    : 'px-3 py-1 rounded-md text-xs font-medium text-[var(--muted-foreground)] hover:text-[var(--foreground)] transition disabled:opacity-60'
                }
              >
                {label}
              </button>
            );
          })}
        </div>

        <div className="flex items-center gap-2">
          <button
            type="button"
            aria-pressed={state.redisEnabled}
            disabled={isBusy}
            onClick={handleToggleRedis}
            className={`px-2.5 py-1.5 rounded-md text-xs font-mono border border-[var(--border)] bg-[var(--card)] text-[var(--foreground)] hover:border-[var(--muted-foreground)] transition disabled:opacity-50 ${
              state.redisEnabled ? '' : 'text-[var(--muted-foreground)]'
            }`}
            title="Toggle optional Redis fast-path cache"
          >
            {state.redisEnabled ? 'Redis: ON' : 'Redis: OFF'}
          </button>

          <button
            type="button"
            disabled={isBusy}
            onClick={() => void handleSendTransaction()}
            className="px-3.5 py-1.5 rounded-md text-xs font-semibold bg-[var(--primary)] text-[var(--primary-foreground)] hover:opacity-90 active:scale-[0.99] transition disabled:opacity-45"
          >
            Send $149.99
          </button>

          {state.metrics.dlq > 0 ? (
            <button
              type="button"
              disabled={isBusy}
              onClick={() => void handleReplayDlq()}
              className="px-3 py-1.5 rounded-md text-xs font-semibold bg-[var(--warning)] text-[var(--primary-foreground)] hover:opacity-90 transition disabled:opacity-45"
            >
              Replay DLQ
            </button>
          ) : null}

          <button
            type="button"
            disabled={submitting}
            onClick={() => void handleReset()}
            className="px-2.5 py-1.5 rounded-md text-xs border border-[var(--border)] bg-[var(--card)] text-[var(--muted-foreground)] hover:text-[var(--foreground)] transition disabled:opacity-45"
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
        expandedCrashNode={expandedCrashNode}
        flashes={flashes}
        offsetCount={state.metrics.orders}
        traceSteps={traceSteps}
        activeStepIndex={activeStepIndex}
        disabled={isBusy}
        onSelectCrashNode={handleSelectCrashNode}
        onToggleRedis={handleToggleRedis}
      />

      {/* Interactive Step Scrubber & Why This Order Bar */}
      <StepTraceBar
        mode={state.mode}
        playbackMode={playbackMode}
        isPaused={isPaused}
        isPlaying={isPlaying}
        hasQueuedSteps={queuedCount > 0}
        steps={traceSteps}
        activeStepIndex={activeStepIndex}
        onChangePlaybackMode={handleChangePlaybackMode}
        onTogglePause={handleTogglePause}
        onPrevStep={handlePrevStep}
        onNextStep={handleNextStep}
        onSelectStep={handleSelectStep}
      />

      {/* Expandable Node Code & Per-Line Crash Breakpoint Inspector */}
      {expandedCrashNode ? (
        <CrashCodePanel
          nodeId={expandedCrashNode}
          armedCrashes={armedSet}
          disabled={isBusy}
          onToggleCrash={handleToggleCrash}
          onClearNode={handleClearNodeCrashes}
          onClose={() => setExpandedCrashNode(null)}
        />
      ) : null}

      {/* Telemetry + Readiness Strip */}
      <footer className="flex flex-wrap items-center justify-between gap-3 pt-1 text-xs font-mono border-t border-[var(--card-border)]">
        <div className="flex flex-wrap items-center gap-x-4 gap-y-1 text-[var(--muted-foreground)]">
          <span>
            Orders <strong className="text-[var(--foreground)] font-semibold">{state.metrics.orders}</strong>
          </span>
          <span>
            Fraud <strong className="text-[var(--foreground)] font-semibold">{state.metrics.fraudChecks}</strong>
          </span>
          <span>
            Stripe <strong className="text-[var(--success)] font-semibold">{stripeFormatted}</strong>
          </span>
          <span>
            Fulfilled <strong className="text-[var(--foreground)] font-semibold">{state.metrics.fulfilled}</strong>
          </span>
          <span>
            Dedup <strong className="text-[var(--foreground)] font-semibold">{state.metrics.dedup}</strong>
          </span>
          <span>
            DLQ <strong className={state.metrics.dlq > 0 ? 'text-[var(--warning)] font-semibold' : 'text-[var(--foreground)] font-semibold'}>{state.metrics.dlq}</strong>
          </span>
          <span>
            Lost{' '}
            <strong className={state.metrics.lost > 0 ? 'text-[var(--error)] font-semibold' : 'text-[var(--success)] font-semibold'}>
              {state.metrics.lost}
            </strong>
          </span>
          <span>
            Notify <strong className="text-[var(--foreground)] font-semibold">{state.metrics.notify}</strong>
          </span>
          <span>
            Audit <strong className="text-[var(--foreground)] font-semibold">{state.metrics.analytics}</strong>
          </span>
        </div>

        <div className="flex flex-wrap items-center gap-4 text-[var(--muted-foreground)]">
          <div className="inline-flex items-center gap-1.5" role="status" aria-live="polite" title={`SSE: ${sseStatus}`}>
            <span className="w-1.5 h-1.5 rounded-full" style={{ backgroundColor: sseDotColor }} />
            <span className="text-[var(--foreground)]">{statusMessage}</span>
          </div>

          <div
            className="inline-flex items-center gap-2 text-[11px]"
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
