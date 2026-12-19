import { ManualClock } from '@txbus/adapter-memory';
import { NonRetryableError } from '@txbus/core';
import { describe, expect, it } from 'vitest';
import { StripeSimulator } from '../src/stripe-simulator.js';
import { runEcommerceMoneyFlowDemo } from '../src/workflow.js';

describe('ecommerce-money-flow E2E', () => {
  it('enforces all money-moving, priority routing, and DLQ replay invariants end-to-end', async () => {
    const report = await runEcommerceMoneyFlowDemo({ silent: true });

    expect(report.allInvariantsPassed).toBe(true);
    expect(report.orderId).toBe('ord_1001');
    expect(report.amountCents).toBe(14999);

    // Stage 1: HTTP Idempotency + atomic order creation
    expect(report.ordersCreatedCount).toBe(2);
    expect(report.httpFirstCallReplayed).toBe(false);
    expect(report.httpDuplicateCallReplayed).toBe(true);

    // Stage 2: Outbox Relay Crash Window #1 + mid-lease zombie fencing + deduplication
    expect(report.relayDuplicatePublishesToKafka).toBe(2);
    expect(report.zombieRelayFenced).toBe(true);

    // Stage 3: Stripe Crash Window #2 + atomic DB rollback + 24h cache hit
    expect(report.paymentHandlerInvocations).toBe(2);
    expect(report.atomicRollbackVerified).toBe(true);
    expect(report.stripeRetryCacheHits).toBe(1);
    expect(report.stripeTotalApiCalls).toBe(3); // ord_1001 (2 calls: 1 live + 1 cached) + ord_2002 (1 live, replay reconciled!)
    expect(report.stripeActualChargeCount).toBe(2);
    expect(report.stripeTotalChargedCents).toBe(19998);
    expect(report.paymentsCommittedCount).toBe(2);
    expect(report.ord1001ChargeMatchesStripe).toBe(true);
    expect(report.analyticsDlqCount).toBe(0);

    // Stage 4: RabbitMQ priority queue ordering (VIP 9 before Marketing 1)
    expect(report.notificationDeliveryOrder).toEqual([
      'notify.vip.sms',
      'notify.marketing.digest',
    ]);
    expect(report.notificationPriorities).toEqual([9, 1]);
    expect(report.vipDeliveredBeforeMarketing).toBe(true);

    // Stage 5: Poison pill hard crashes -> SQS DLQ -> DlqRemediationWorker -> ReplayController
    expect(report.shippingHardCrashCount).toBe(3);
    expect(report.shippingHandlerInvocationsBeforeReplay).toBe(0);
    expect(report.shippingHandlerInvocationsAfterReplay).toBe(1);
    expect(report.dlqAlertCount).toBe(1);
    expect(report.dlqRecordId).toBe('outbox-shipping-ord_1001');
    expect(report.dlqStatusAfterReplay).toBe('REPLAYED');
    expect(report.secondReplayRejectedWithDeadLetterReplayError).toBe(true);
    expect(report.dlqHeadersStrippedOnReplay).toBe(true);
    expect(report.replayedOperatorHeaderValue).toBe('bugfix-v2');
    expect(report.shippingLabelsCreatedCount).toBe(2);
    expect(report.replayedShippingLabelTrackingNumber).toBe('TRK-ORD_1001-991');

    // Stage 6: >24h Stale DLQ Replay Reconciliation (ord_2002)
    expect(report.staleOrderId).toBe('ord_2002');
    expect(report.staleOrderAmountCents).toBe(4999);
    expect(report.staleReplayReconciled).toBe(true);
    expect(report.staleOrderPaymentChargeId).toBe(report.staleOrderOriginalChargeId);
    expect(report.staleOrderStripeChargeCount).toBe(1);
    expect(report.stripeReconciliationLookupCount).toBeGreaterThanOrEqual(1);

    // Stage 7: Clean drain across all queues and outbox
    expect(report.jobsPendingCount).toBe(0);
    expect(report.notificationsPendingCount).toBe(0);
    expect(report.notificationsDlqCount).toBe(0);
    expect(report.pendingOutboxCount).toBe(0);
  });
});

describe('StripeSimulator regressions', () => {
  it('throws NonRetryableError when idempotency key is reused with a mismatched customerId', async () => {
    const clock = new ManualClock(new Date('2026-01-15T12:00:00.000Z'));
    const stripe = new StripeSimulator(clock);

    await stripe.charge({
      orderId: 'ord_1',
      customerId: 'cust_a',
      amountCents: 2500,
      currency: 'usd',
      idempotencyKey: 'charge-ord-1',
    });

    await expect(
      stripe.charge({
        orderId: 'ord_1',
        customerId: 'cust_b',
        amountCents: 2500,
        currency: 'usd',
        idempotencyKey: 'charge-ord-1',
      }),
    ).rejects.toThrow(NonRetryableError);
  });

  it('proves naive retry at exact 24h boundary creates a duplicate charge without reconciliation', async () => {
    const clock = new ManualClock(new Date('2026-01-15T12:00:00.000Z'));
    const stripe = new StripeSimulator(clock);

    const first = await stripe.charge({
      orderId: 'ord_boundary',
      customerId: 'cust_1',
      amountCents: 5000,
      currency: 'usd',
      idempotencyKey: 'charge-order-ord_boundary',
    });
    expect(first.fromIdempotencyCache).toBe(false);
    expect(stripe.getChargeCount()).toBe(1);

    // Advance exactly 24h -> Stripe's 24h idempotency cache expires!
    clock.advance(24 * 60 * 60 * 1000);

    // Reconciliation lookup finds the existing charge and tracks the lookup counter
    const reconciled = await stripe.lookupChargeByOrderId('ord_boundary');
    expect(reconciled?.chargeId).toBe(first.charge.chargeId);
    expect(stripe.getReconciliationLookupCount()).toBe(1);

    // Without reconciliation, a naive charge() call at the exact 24h boundary double-charges
    const naiveRetry = await stripe.charge({
      orderId: 'ord_boundary',
      customerId: 'cust_1',
      amountCents: 5000,
      currency: 'usd',
      idempotencyKey: 'charge-order-ord_boundary',
    });
    expect(naiveRetry.fromIdempotencyCache).toBe(false);
    expect(stripe.getChargeCount()).toBe(2);
  });
});
