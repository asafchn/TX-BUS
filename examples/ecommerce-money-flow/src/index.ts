import { runEcommerceMoneyFlowDemo } from './workflow.js';

async function main(): Promise<void> {
  console.log('=== TxBus Hybrid E-Commerce Money-Moving E2E Demo ===');
  const report = await runEcommerceMoneyFlowDemo({ silent: false });

  const auditPassed =
    report.allInvariantsPassed &&
    report.ordersCreatedCount === 2 &&
    !report.httpFirstCallReplayed &&
    report.httpDuplicateCallReplayed &&
    report.relayDuplicatePublishesToKafka === 2 &&
    report.zombieRelayFenced &&
    report.atomicRollbackVerified &&
    report.stripeRetryCacheHits === 1 &&
    report.stripeActualChargeCount === 2 &&
    report.stripeTotalChargedCents === 19998 &&
    report.paymentsCommittedCount === 2 &&
    report.ord1001ChargeMatchesStripe &&
    report.analyticsDlqCount === 0 &&
    report.vipDeliveredBeforeMarketing &&
    report.shippingHardCrashCount === 3 &&
    report.shippingHandlerInvocationsBeforeReplay === 0 &&
    report.shippingHandlerInvocationsAfterReplay === 1 &&
    report.dlqStatusAfterReplay === 'REPLAYED' &&
    report.secondReplayRejectedWithDeadLetterReplayError &&
    report.dlqHeadersStrippedOnReplay &&
    report.replayedOperatorHeaderValue === 'bugfix-v2' &&
    report.shippingLabelsCreatedCount === 2 &&
    report.staleReplayReconciled &&
    report.staleOrderPaymentChargeId === report.staleOrderOriginalChargeId &&
    report.staleOrderStripeChargeCount === 1 &&
    report.jobsPendingCount === 0 &&
    report.notificationsPendingCount === 0 &&
    report.notificationsDlqCount === 0 &&
    report.pendingOutboxCount === 0;

  if (!auditPassed) {
    console.error('\nLedger audit failed!', report);
    process.exitCode = 1;
    return;
  }

  console.log('\nDemo finished successfully (exit 0).');
}

main().catch((err: unknown) => {
  console.error('Demo crashed with unexpected error:', err);
  process.exitCode = 1;
});
