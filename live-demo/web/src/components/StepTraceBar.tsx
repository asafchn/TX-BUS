'use client';

import { explainStepDetail, getNodeDisplayName, isRemediationStep } from '@/lib/step-explainer';
import type { DemoMode, TraceStep } from '@/types/demo';

export type PlaybackMode = 'auto' | 'step';

export interface StepTraceBarProps {
  mode: DemoMode;
  playbackMode: PlaybackMode;
  isPaused: boolean;
  isPlaying: boolean;
  hasQueuedSteps: boolean;
  steps: readonly TraceStep[];
  activeStepIndex: number | null;
  onChangePlaybackMode: (mode: PlaybackMode) => void;
  onTogglePause: () => void;
  onPrevStep: () => void;
  onNextStep: () => void;
  onSelectStep: (index: number) => void;
}

export function StepTraceBar({
  mode,
  playbackMode,
  isPaused,
  isPlaying,
  hasQueuedSteps,
  steps,
  activeStepIndex,
  onChangePlaybackMode,
  onTogglePause,
  onPrevStep,
  onNextStep,
  onSelectStep,
}: StepTraceBarProps): JSX.Element {
  const activeStep =
    activeStepIndex !== null && activeStepIndex >= 0 && activeStepIndex < steps.length
      ? (steps[activeStepIndex] ?? null)
      : null;

  const activeDetail = activeStep ? explainStepDetail(activeStep) : null;
  const activeIsRemediation = Boolean(
    activeStep && !activeStep.isCrash && (activeStep.isRemediation ?? isRemediationStep(activeStep)),
  );

  const canPrev = activeStepIndex !== null && activeStepIndex > 0;
  const canScrubForward = activeStepIndex !== null && activeStepIndex < steps.length - 1;
  const canNext = hasQueuedSteps || canScrubForward;
  const canPauseOrPlay = isPlaying || hasQueuedSteps || canScrubForward;
  const showPlay = isPaused || playbackMode === 'step' || (!isPlaying && (hasQueuedSteps || canScrubForward));

  return (
    <section
      aria-label="Step trace scrubber"
      className="rounded-lg border border-[var(--card-border)] bg-[var(--card)] px-3 py-2 space-y-2"
    >
      <div className="flex flex-wrap items-center justify-between gap-2">
        <div className="flex flex-wrap items-center gap-2">
          {/* Playback Mode Toggle */}
          <div
            className="inline-flex items-center rounded-md border border-[var(--border)] bg-[#0a0a0b] p-0.5"
            role="group"
            aria-label="Playback mode"
          >
            <button
              type="button"
              aria-pressed={playbackMode === 'auto'}
              onClick={() => onChangePlaybackMode('auto')}
              className={
                playbackMode === 'auto'
                  ? 'px-2 py-0.5 rounded text-[11px] font-mono font-medium bg-[var(--primary)] text-[var(--primary-foreground)] transition cursor-pointer'
                  : 'px-2 py-0.5 rounded text-[11px] font-mono text-[var(--muted-foreground)] hover:text-[var(--foreground)] transition cursor-pointer'
              }
            >
              Auto (1s)
            </button>
            <button
              type="button"
              aria-pressed={playbackMode === 'step'}
              onClick={() => onChangePlaybackMode('step')}
              className={
                playbackMode === 'step'
                  ? 'px-2 py-0.5 rounded text-[11px] font-mono font-medium bg-[var(--primary)] text-[var(--primary-foreground)] transition cursor-pointer'
                  : 'px-2 py-0.5 rounded text-[11px] font-mono text-[var(--muted-foreground)] hover:text-[var(--foreground)] transition cursor-pointer'
              }
            >
              Step
            </button>
          </div>

          {/* Transport Controls */}
          <div className="inline-flex items-center gap-1">
            <button
              type="button"
              disabled={!canPauseOrPlay}
              onClick={onTogglePause}
              className="px-2 py-1 rounded-md text-[11px] font-mono border border-[var(--border)] bg-[#0a0a0b] text-[var(--foreground)] hover:border-[var(--muted-foreground)] transition disabled:opacity-40 cursor-pointer disabled:cursor-not-allowed"
            >
              {showPlay ? 'Play' : 'Pause'}
            </button>
            <button
              type="button"
              disabled={!canPrev}
              onClick={onPrevStep}
              className="px-2 py-1 rounded-md text-[11px] font-mono border border-[var(--border)] bg-[#0a0a0b] text-[var(--foreground)] hover:border-[var(--muted-foreground)] transition disabled:opacity-40 cursor-pointer disabled:cursor-not-allowed"
            >
              ← Prev
            </button>
            <button
              type="button"
              disabled={!canNext}
              onClick={onNextStep}
              className="px-2 py-1 rounded-md text-[11px] font-mono border border-[var(--border)] bg-[#0a0a0b] text-[var(--foreground)] hover:border-[var(--muted-foreground)] transition disabled:opacity-40 cursor-pointer disabled:cursor-not-allowed"
            >
              Next →
            </button>
          </div>
        </div>

        {/* Clickable Numbered Step Pills */}
        <div
          className="flex items-center gap-1 overflow-x-auto max-w-full py-0.5"
          role="group"
          aria-label="Trace steps"
        >
          {steps.length === 0 ? (
            <span className="text-[11px] font-mono text-[var(--muted-foreground)]">
              {hasQueuedSteps
                ? 'Step mode ready. Click Next → to step through hops.'
                : 'Send a transaction to record causal hops.'}
            </span>
          ) : (
            steps.map((step, idx) => {
              const isActive = idx === activeStepIndex;
              const stepIsRemediation = !step.isCrash && (step.isRemediation ?? isRemediationStep(step));
              const fromName = getNodeDisplayName(step.from, mode);
              const toName = getNodeDisplayName(step.to, mode);
              const pillText = step.isCrash ? `${step.index}!` : String(step.index);

              let pillClass: string;
              if (isActive && step.isCrash) {
                pillClass = 'bg-[var(--error)] text-white border-[var(--error)] font-semibold';
              } else if (isActive && stepIsRemediation) {
                pillClass = 'bg-[var(--success)] text-[#0a0a0b] border-[var(--success)] font-semibold';
              } else if (isActive) {
                pillClass =
                  'bg-[var(--primary)] text-[var(--primary-foreground)] border-[var(--primary)] font-semibold';
              } else if (step.isCrash) {
                pillClass =
                  'bg-[rgba(239,68,68,0.14)] text-[#fca5a5] border-[rgba(239,68,68,0.5)] hover:border-[var(--error)]';
              } else if (stepIsRemediation) {
                pillClass =
                  'bg-[rgba(16,185,129,0.14)] text-[#6ee7b7] border-[rgba(16,185,129,0.5)] hover:border-[var(--success)]';
              } else {
                pillClass =
                  'bg-[#0a0a0b] text-[var(--muted-foreground)] border-[var(--border)] hover:text-[var(--foreground)] hover:border-[var(--muted-foreground)]';
              }

              return (
                <button
                  key={step.index}
                  type="button"
                  aria-pressed={isActive}
                  data-step-kind={step.isCrash ? 'crash' : stepIsRemediation ? 'remediation' : 'normal'}
                  aria-label={`Step ${step.index}: ${fromName} to ${toName}${step.label ? ` (${step.label})` : ''}`}
                  onClick={() => onSelectStep(idx)}
                  className={`min-w-[26px] h-[22px] px-1.5 rounded text-[11px] font-mono border transition cursor-pointer shrink-0 ${pillClass}`}
                >
                  {pillText}
                </button>
              );
            })
          )}
        </div>
      </div>

      {/* Active Step, Why This Order, and Failure / Remediation Readout */}
      {activeStep && activeDetail ? (
        <div
          className="space-y-1 pt-1.5 border-t border-[var(--card-border)] text-xs"
          data-testid="step-explainer-readout"
        >
          <div className="flex flex-wrap items-baseline gap-x-2 gap-y-0.5">
            <span
              className={`font-mono font-semibold shrink-0 ${
                activeStep.isCrash
                  ? 'text-[#fca5a5]'
                  : activeIsRemediation
                    ? 'text-[#6ee7b7]'
                    : 'text-[var(--foreground)]'
              }`}
            >
              Step {activeStep.index} · {getNodeDisplayName(activeStep.from, mode)} →{' '}
              {getNodeDisplayName(activeStep.to, mode)}
              {activeStep.label ? ` (${activeStep.label})` : ''}
            </span>
            <span className="text-[var(--muted-foreground)]">
              <strong className="font-mono font-medium text-[var(--foreground)]/80">Why:</strong>{' '}
              {activeDetail.why}
            </span>
          </div>

          {activeDetail.remediation ? (
            <div
              data-testid="step-remediation-readout"
              className={`flex flex-wrap items-baseline gap-x-2 gap-y-0.5 rounded px-2 py-1 text-[11.5px] border ${
                activeIsRemediation
                  ? 'bg-[rgba(16,185,129,0.1)] border-[rgba(16,185,129,0.35)] text-[#a7f3d0]'
                  : 'bg-[rgba(239,68,68,0.09)] border-[rgba(239,68,68,0.3)] text-[#fecaca]'
              }`}
            >
              <span
                className={`font-mono font-semibold shrink-0 ${
                  activeIsRemediation ? 'text-[#34d399]' : 'text-[#fca5a5]'
                }`}
              >
                {activeIsRemediation ? 'Remediated:' : 'Next / Remediation:'}
              </span>
              <span>{activeDetail.remediation}</span>
            </div>
          ) : null}
        </div>
      ) : null}
    </section>
  );
}
