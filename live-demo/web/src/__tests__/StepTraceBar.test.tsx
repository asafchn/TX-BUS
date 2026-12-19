import { render, screen } from '@testing-library/react';
import userEvent from '@testing-library/user-event';
import { describe, expect, it, vi } from 'vitest';
import { StepTraceBar } from '@/components/StepTraceBar';
import { explainStep, explainStepDetail, isCrashStep, isRemediationStep } from '@/lib/step-explainer';
import type { TraceStep } from '@/types/demo';

describe('step-explainer', () => {
  it('explains core causal pipeline edges cleanly', () => {
    expect(explainStep({ from: 'client', to: 'security', label: 'POST /orders' })).toContain('HMAC-SHA256');
    expect(explainStep({ from: 'api', to: 'db', label: 'Order + Outbox TX' })).toContain('atomic DB transaction');
    expect(explainStep({ from: 'db', to: 'relay', label: 'SKIP LOCKED' })).toContain('FOR UPDATE SKIP LOCKED');
    expect(explainStep({ from: 'relay', to: 'broker1', label: 'Publish' })).toContain('markPublished()');
    expect(explainStep({ from: 'broker1', to: 'broker2', label: 'Fan-out' })).toContain('SNS fans out');
    expect(explainStep({ from: 'broker1', to: 'fraud', label: 'Score' })).toContain('before charging money');
    expect(explainStep({ from: 'fraud', to: 'worker', label: 'Approve' })).toContain('charge-order-ID');
    expect(explainStep({ from: 'dlq', to: 'db', label: 'Replay' })).toContain('ReplayController');
  });

  it('provides explicit Next / Remediation guidance for all failure scenarios including Stripe-vs-DB gap', () => {
    const afterStripe = explainStepDetail({
      from: 'fraud',
      to: 'worker',
      label: 'Crash pre-commit!',
      color: 'crash',
    });
    expect(afterStripe.what).toContain('Charged in Stripe');
    expect(afterStripe.remediation).toContain('charge-order-ID');
    expect(afterStripe.remediation).toContain('0 double-charges');

    const afterCommit = explainStepDetail({
      from: 'worker',
      to: 'broker1',
      label: 'Crash pre-ack!',
      color: 'crash',
    });
    expect(afterCommit.remediation).toContain('0 API calls');

    const relayAfterPublish = explainStepDetail({
      from: 'relay',
      to: 'broker1',
      label: 'Crash pre-mark',
      color: 'crash',
    });
    expect(relayAfterPublish.remediation).toContain('IdempotencyStore deduplicates');

    const relayAfterClaim = explainStepDetail({
      from: 'db',
      to: 'relay',
      label: 'Crash pre-publish',
      color: 'crash',
    });
    expect(relayAfterClaim.remediation).toContain('re-claims');

    const apiAfterCommit = explainStepDetail({
      from: 'api',
      to: 'client',
      label: 'HTTP 502 after commit',
      color: 'crash',
    });
    expect(apiAfterCommit.remediation).toContain('cached 201');

    const apiBeforeCommit = explainStepDetail({
      from: 'api',
      to: 'db',
      label: 'Crash before commit',
      color: 'crash',
    });
    expect(apiBeforeCommit.remediation).toContain('rolls back');

    const invalidSig = explainStepDetail({
      from: 'security',
      to: 'client',
      label: '401 Invalid HMAC',
      color: 'crash',
    });
    expect(invalidSig.remediation).toContain('Idempotency-Key');

    const rateLimit = explainStepDetail({
      from: 'security',
      to: 'client',
      label: '429 Rate Limit',
      color: 'crash',
    });
    expect(rateLimit.remediation).toContain('backoff');

    const fraudHighRisk = explainStepDetail({
      from: 'fraud',
      to: 'dlq',
      label: 'High risk -> DLQ',
      color: 'crash',
    });
    expect(fraudHighRisk.remediation).toContain('without touching Stripe');

    const downExhaust = explainStepDetail({
      from: 'down',
      to: 'dlq',
      label: '3x Fail -> DLQ',
      color: 'crash',
    });
    expect(downExhaust.remediation).toContain('Replay DLQ');
  });

  it('detects crash and remediation steps accurately', () => {
    expect(isCrashStep({ from: 'worker', to: 'db', label: 'Crash pre-commit!', color: 'crash' })).toBe(true);
    expect(isRemediationStep({ from: 'worker', to: 'db', label: 'Crash pre-commit!', color: 'crash' })).toBe(false);

    expect(isRemediationStep({ from: 'fraud', to: 'worker', label: '0 double-charge', color: 'ok' })).toBe(true);
    expect(isRemediationStep({ from: 'fraud', to: 'worker', label: 'Local ledger hit', color: 'ok' })).toBe(true);
    expect(isRemediationStep({ from: 'relay', to: 'broker1', label: 'Deduped (0x)', color: 'ok' })).toBe(true);
    expect(isRemediationStep({ from: 'dlq', to: 'db', label: 'Replay', color: 'ok' })).toBe(true);

    const healed = explainStepDetail({ from: 'fraud', to: 'worker', label: '0 double-charge', color: 'ok' });
    expect(healed.isRemediation).toBe(true);
    expect(healed.remediation).toContain('0 double-charges');
  });
});

describe('StepTraceBar', () => {
  const sampleSteps: TraceStep[] = [
    { index: 1, from: 'client', to: 'security', label: 'POST /orders', color: 'primary', isCrash: false },
    { index: 2, from: 'fraud', to: 'worker', label: 'Crash pre-commit!', color: 'crash', isCrash: true },
    {
      index: 3,
      from: 'fraud',
      to: 'worker',
      label: '0 double-charge',
      color: 'ok',
      isCrash: false,
      isRemediation: true,
    },
  ];

  it('renders red failure pill, green remediation pill, and Next / Remediation vs Remediated readouts', async () => {
    const user = userEvent.setup();
    const onSelectStep = vi.fn();
    const onPrevStep = vi.fn();
    const onNextStep = vi.fn();
    const onTogglePause = vi.fn();
    const onChangePlaybackMode = vi.fn();

    const { rerender } = render(
      <StepTraceBar
        mode="optimal"
        playbackMode="auto"
        isPaused={true}
        isPlaying={false}
        hasQueuedSteps={false}
        steps={sampleSteps}
        activeStepIndex={1}
        onChangePlaybackMode={onChangePlaybackMode}
        onTogglePause={onTogglePause}
        onPrevStep={onPrevStep}
        onNextStep={onNextStep}
        onSelectStep={onSelectStep}
      />,
    );

    const crashPill = screen.getByRole('button', { name: /Step 2: Fraud & Risk to Payment \+ Stripe/i });
    const remediationPill = screen.getByRole('button', { name: /Step 3: Fraud & Risk to Payment \+ Stripe/i });
    expect(crashPill).toHaveAttribute('data-step-kind', 'crash');
    expect(crashPill).toHaveTextContent('2!');
    expect(remediationPill).toHaveAttribute('data-step-kind', 'remediation');
    expect(remediationPill).toHaveTextContent('3');

    // Crash step shows Next / Remediation
    expect(screen.getByTestId('step-remediation-readout')).toHaveTextContent('Next / Remediation:');
    expect(screen.getByTestId('step-remediation-readout')).toHaveTextContent('charge-order-ID');

    await user.click(remediationPill);
    expect(onSelectStep).toHaveBeenCalledWith(2);

    await user.click(screen.getByRole('button', { name: '← Prev' }));
    expect(onPrevStep).toHaveBeenCalledTimes(1);

    await user.click(screen.getByRole('button', { name: 'Next →' }));
    expect(onNextStep).toHaveBeenCalledTimes(1);

    await user.click(screen.getByRole('button', { name: 'Step' }));
    expect(onChangePlaybackMode).toHaveBeenCalledWith('step');

    // Rerender with active remediation step -> shows Remediated: badge
    rerender(
      <StepTraceBar
        mode="optimal"
        playbackMode="step"
        isPaused={true}
        isPlaying={false}
        hasQueuedSteps={false}
        steps={sampleSteps}
        activeStepIndex={2}
        onChangePlaybackMode={onChangePlaybackMode}
        onTogglePause={onTogglePause}
        onPrevStep={onPrevStep}
        onNextStep={onNextStep}
        onSelectStep={onSelectStep}
      />,
    );

    expect(screen.getByTestId('step-remediation-readout')).toHaveTextContent('Remediated:');
    expect(screen.getByTestId('step-remediation-readout')).toHaveTextContent('0 double-charges');
  });
});
