import {
  ManualClock,
  MemoryBrokerAdapter,
  MemoryDatabase,
  MemoryDeadLetterStore,
  MemoryIdempotencyStore,
  MemoryOutboxStore,
  type MemoryTransaction,
} from '@txbus/adapter-memory';
import {
  createHttpIdempotencyGuard,
  createTxBus,
  DeadLetterReplayError,
  executeMoneyMovement,
  NonRetryableError,
  RetryableError,
  type DeadLetterRecord,
  type DlqRemediationWorker,
  type MessageHeaders,
  type OutboxMessage,
} from '@txbus/core';
import { StripeSimulator } from './stripe-simulator.js';

export interface OrderRecord {
  orderId: string;
  customerId: string;
  amountCents: number;
  currency: string;
  vip: boolean;
  createdAt: Date;
}

export interface PaymentRecord {
  paymentId: string;
  orderId: string;
  chargeId: string;
  amountCents: number;
  currency: string;
  status: 'CAPTURED';
  committedAt: Date;
}

export interface ShippingLabelRecord {
  labelId: string;
  orderId: string;
  trackingNumber: string;
  replayedFromDeadLetterId?: string;
  issuedAt: Date;
}

export interface DeliveredNotificationRecord {
  id: string;
  destination: string;
  priority: number;
  message: string;
  orderId?: string;
}

export interface EcommerceDemoReport {
  orderId: string;
  amountCents: number;
  ordersCreatedCount: number;
  httpFirstCallReplayed: boolean;
  httpDuplicateCallReplayed: boolean;
  relayDuplicatePublishesToKafka: number;
  zombieRelayFenced: boolean;
  paymentHandlerInvocations: number;
  atomicRollbackVerified: boolean;
  stripeRetryCacheHits: number;
  stripeTotalApiCalls: number;
  stripeActualChargeCount: number;
  stripeTotalChargedCents: number;
  stripeReconciliationLookupCount: number;
  paymentsCommittedCount: number;
  ord1001ChargeMatchesStripe: boolean;
  analyticsDlqCount: number;
  notificationDeliveryOrder: string[];
  notificationPriorities: number[];
  vipDeliveredBeforeMarketing: boolean;
  shippingHardCrashCount: number;
  shippingHandlerInvocationsBeforeReplay: number;
  shippingHandlerInvocationsAfterReplay: number;
  dlqAlertCount: number;
  dlqRecordId: string;
  dlqStatusAfterReplay: string;
  secondReplayRejectedWithDeadLetterReplayError: boolean;
  dlqHeadersStrippedOnReplay: boolean;
  replayedOperatorHeaderValue: string | null;
  shippingLabelsCreatedCount: number;
  replayedShippingLabelTrackingNumber: string | null;
  staleOrderId: string;
  staleOrderAmountCents: number;
  staleReplayReconciled: boolean;
  staleOrderOriginalChargeId: string;
  staleOrderPaymentChargeId: string | null;
  staleOrderStripeChargeCount: number;
  jobsPendingCount: number;
  notificationsPendingCount: number;
  notificationsDlqCount: number;
  pendingOutboxCount: number;
  allInvariantsPassed: boolean;
}

export interface RunEcommerceDemoOptions {
  silent?: boolean;
}

interface OrderCreatedPayload {
  orderId: string;
  customerId: string;
  amountCents: number;
  currency: string;
  vip: boolean;
}

interface ShippingLabelPayload {
  orderId: string;
  customerId: string;
  chargeId: string;
}

interface NotificationPayload {
  orderId?: string;
  channel: 'sms' | 'email';
  message: string;
}

function assertInvariant(condition: boolean, message: string): asserts condition {
  if (!condition) {
    throw new Error(`Invariant failed: ${message}`);
  }
}

function putTransactional<T>(
  tx: MemoryTransaction,
  table: Map<string, T>,
  key: string,
  value: T,
): void {
  const hadPrevious = table.has(key);
  const previous = table.get(key);
  table.set(key, value);
  tx.onRollback(() => {
    if (hadPrevious && previous !== undefined) {
      table.set(key, previous);
    } else {
      table.delete(key);
    }
  });
}

/**
 * Executes the end-to-end hybrid e-commerce money-moving workflow using zero-infra
 * in-memory adapters and deterministic crash simulation.
 */
export async function runEcommerceMoneyFlowDemo(
  opts: RunEcommerceDemoOptions = {},
): Promise<EcommerceDemoReport> {
  const silent = opts.silent ?? false;
  const log = (line: string): void => {
    if (!silent) {
      console.log(line);
    }
  };

  const clock = new ManualClock(new Date('2026-01-15T12:00:00.000Z'));
  const db = new MemoryDatabase();
  const outbox = new MemoryOutboxStore({ clock });
  const idempotency = new MemoryIdempotencyStore({ clock });
  const deadLetters = new MemoryDeadLetterStore({ clock });
  const stripe = new StripeSimulator(clock);

  // Transactional application tables
  const orders = new Map<string, OrderRecord>();
  const payments = new Map<string, PaymentRecord>();
  const shippingLabels = new Map<string, ShippingLabelRecord>();
  const deliveredNotifications: DeliveredNotificationRecord[] = [];
  const dlqAlerts: DeadLetterRecord[] = [];
  const orderDlqAlerts: DeadLetterRecord[] = [];

  // Multi-broker hybrid topology (all paused with autoDeliver: false for deterministic orchestration)
  const analytics = new MemoryBrokerAdapter({
    name: 'kafka-analytics',
    profile: 'kafka',
    clock,
    autoDeliver: false,
  });
  const jobs = new MemoryBrokerAdapter({
    name: 'sqs-jobs',
    profile: 'sqs',
    clock,
    visibilityTimeoutMs: 5_000,
    maxReceiveCount: 3,
    autoDeliver: false,
  });
  const notifications = new MemoryBrokerAdapter({
    name: 'rabbitmq-notifications',
    profile: 'rabbitmq',
    clock,
    autoDeliver: false,
  });

  const bus = createTxBus({
    outbox,
    brokers: { analytics, jobs, notifications },
    routes: {
      'order.#': 'analytics',
      'shipping.#': 'jobs',
      'notify.#': 'notifications',
    },
    idempotency,
    deadLetters,
    strictCapabilities: true,
  });

  let dlqWorker: DlqRemediationWorker | null = null;
  let orderDlqWorker: DlqRemediationWorker | null = null;

  try {
    const orderId = 'ord_1001';
    const customerId = 'cust_vip_42';
    const amountCents = 14999; // $149.99
    const currency = 'usd';
    const orderCreatedOutboxId = `outbox-order-created-${orderId}`;
    const shippingOutboxId = `outbox-shipping-${orderId}`;
    const vipNotifyOutboxId = `outbox-notify-vip-${orderId}`;

    // =========================================================================
    // STAGE 1: HTTP Order Creation with Idempotency-Key + Atomic Outbox
    // =========================================================================
    log('\n[Stage 1] HTTP Order Creation (Idempotency-Key + Atomic Outbox)');
    const httpGuard = createHttpIdempotencyGuard(idempotency, {
      ttlSeconds: 86_400,
      leaseTtlSeconds: 30,
      keyPrefix: 'http:orders:',
    });

    const createOrderEndpoint = async (
      httpIdempotencyKey: string,
      spec: {
        orderId: string;
        customerId: string;
        amountCents: number;
        currency: string;
        vip: boolean;
      },
    ) =>
      httpGuard.execute<OrderRecord>(httpIdempotencyKey, async () =>
        db.runInTx(async (tx) => {
          const order: OrderRecord = {
            orderId: spec.orderId,
            customerId: spec.customerId,
            amountCents: spec.amountCents,
            currency: spec.currency,
            vip: spec.vip,
            createdAt: clock.nowDate(),
          };
          putTransactional(tx, orders, spec.orderId, order);

          await bus.enqueueInTx<OrderCreatedPayload>(tx, {
            id: `outbox-order-created-${spec.orderId}`,
            destination: 'order.created',
            partitionKey: spec.orderId,
            idempotencyKey: `evt-order-created-${spec.orderId}`,
            correlationId: `corr-${spec.orderId}`,
            occurredAt: clock.nowDate(),
            payload: {
              orderId: spec.orderId,
              customerId: spec.customerId,
              amountCents: spec.amountCents,
              currency: spec.currency,
              vip: spec.vip,
            },
          });

          return order;
        }),
      );

    const ord1001Spec = { orderId, customerId, amountCents, currency, vip: true };
    const firstHttp = await createOrderEndpoint('req-create-ord-1001', ord1001Spec);
    const duplicateHttp = await createOrderEndpoint('req-create-ord-1001', ord1001Spec);

    assertInvariant(!firstHttp.replayed, 'First HTTP request must not be replayed');
    assertInvariant(duplicateHttp.replayed, 'Duplicate HTTP retry must return cached replay');
    assertInvariant(orders.size === 1, 'Duplicate HTTP retry must not create a second order');
    assertInvariant((await outbox.countPending()) === 1, 'Exactly 1 outbox event staged');

    log(
      `  -> First POST /orders: created ${firstHttp.result.orderId} ($${(amountCents / 100).toFixed(2)}), replayed=${firstHttp.replayed}`,
    );
    log(
      `  -> Retry POST /orders (same Idempotency-Key): returned ${duplicateHttp.result.orderId}, replayed=${duplicateHttp.replayed}, orders=${orders.size}`,
    );

    // =========================================================================
    // STAGE 2: Outbox Relay + Crash Window #1 (Post-Publish, Pre-markPublished)
    // =========================================================================
    log('\n[Stage 2] Outbox Relay Crash Window #1 (Post-Kafka-Publish, Pre-markPublished)');

    // Relay Pod 1 claims batch, publishes 'order.created' to resolved broker, then crashes before markPublished
    const claimedByPod1 = await outbox.claimBatch({
      limit: 10,
      workerId: 'relay-pod-1',
      leaseDurationMs: 10_000,
    });
    assertInvariant(claimedByPod1.length === 1, 'Relay pod 1 should claim 1 outbox row');
    const pod1Msg = claimedByPod1[0]!;
    await bus.resolveBroker(pod1Msg.destination).publish(pod1Msg);
    // Simulated SIGKILL on relay-pod-1 right here (before outbox.markPublished)!
    assertInvariant(
      outbox.getById(orderCreatedOutboxId)?.publishedAt === null,
      'Outbox row must remain unpublished after relay-pod-1 crash',
    );
    log('  -> relay-pod-1 published order.created to Kafka, then crashed BEFORE markPublished');

    // Lease expires after 11s -> Relay Pod 2 recovers and republishes duplicate message
    clock.advance(11_000);
    let zombieFencedDuringActiveLease = false;

    const relay2 = bus.createRelay({
      workerId: 'relay-pod-2',
      leaseDurationMs: 10_000,
      hooks: {
        onBeforePublish: async (msg) => {
          if (msg.id !== orderCreatedOutboxId) {
            return;
          }
          // While relay-pod-2 actively holds the lease, zombie relay-pod-1 wakes up and attempts
          // markPublished, markFailed, and releaseLease -> all must be fenced by owner check!
          const beforeZombie = outbox.getById(orderCreatedOutboxId);
          assertInvariant(
            beforeZombie?.lockedBy === 'relay-pod-2' && beforeZombie.publishedAt === null,
            'relay-pod-2 must actively hold the outbox lease before publish',
          );
          await outbox.markPublished(orderCreatedOutboxId, 'relay-pod-1');
          await outbox.markFailed(orderCreatedOutboxId, 'relay-pod-1', 'stale-zombie-error');
          await outbox.releaseLease(orderCreatedOutboxId, 'relay-pod-1');

          const afterZombie = outbox.getById(orderCreatedOutboxId);
          assertInvariant(
            afterZombie !== null &&
              afterZombie.publishedAt === null &&
              afterZombie.lockedBy === 'relay-pod-2',
            'Zombie relay-pod-1 calls must be ignored while relay-pod-2 holds the lease',
          );
          zombieFencedDuringActiveLease = true;
        },
      },
    });
    const relay2Result = await relay2.runOnce();
    assertInvariant(relay2Result.published === 1, 'relay-pod-2 must recover and republish row');
    assertInvariant(zombieFencedDuringActiveLease, 'Zombie fencing during active lease must be verified');

    // Post-publish zombie call must also be a no-op
    await outbox.markPublished(orderCreatedOutboxId, 'relay-pod-1');
    const afterZombieFence = outbox.getById(orderCreatedOutboxId);
    const zombieRelayFenced =
      zombieFencedDuringActiveLease &&
      afterZombieFence !== null &&
      afterZombieFence.publishedAt !== null &&
      afterZombieFence.lockedBy === null;
    assertInvariant(zombieRelayFenced, 'Zombie relay-pod-1 must be fenced cleanly');

    const kafkaPublishes = analytics.getPublishedMessages('order.created').length;
    assertInvariant(
      kafkaPublishes === 2,
      `Expected 2 duplicate Kafka publications from crash recovery, got ${kafkaPublishes}`,
    );
    log(
      `  -> Lease expired -> relay-pod-2 recovered & republished (total Kafka messages=${kafkaPublishes}); zombie relay-pod-1 fenced mid-lease and post-publish`,
    );

    // Enqueue low-priority marketing digest BEFORE Stage 3 so it enters RabbitMQ FIRST!
    await db.runInTx(async (tx) => {
      await bus.enqueueInTx<NotificationPayload>(tx, {
        id: `outbox-notify-marketing-${orderId}`,
        destination: 'notify.marketing.digest',
        priority: 1,
        idempotencyKey: `notify-marketing-${orderId}`,
        occurredAt: clock.nowDate(),
        payload: {
          channel: 'email',
          message: 'Weekly Storefront Digest: Top Deals This Week',
        },
      });
    });
    await relay2.runOnce();

    // =========================================================================
    // STAGE 3: Payment Service + Stripe Crash Window #2
    // =========================================================================
    log('\n[Stage 3] Payment Service + Stripe Crash Window #2 (Post-Stripe, Pre-DB Commit)');

    let stage3PaymentHandlerInvocations = 0;
    let simulatedCrashInsideTxPending = true;
    let atomicRollbackVerified = false;
    let stripeRetryCacheHits = 0;
    let staleReplayReconciled = false;
    let failOrd2002Permanently = false;
    const staleOrderId = 'ord_2002';

    await bus.subscribe<OrderCreatedPayload>(
      'order.created',
      async (msg) => {
        const { orderId: ordId, customerId: custId, amountCents: cents, currency: curr } = msg.payload;
        if (ordId === orderId) {
          stage3PaymentHandlerInvocations += 1;
        }

        try {
          await executeMoneyMovement({
            externalIdempotencyKey: `charge-order-${ordId}`,
            headers: msg.headers,
            messageTimestamp: orders.get(ordId)?.createdAt ?? msg.timestamp,
            now: () => clock.nowDate(),
            findExistingLocalRecord: async () => payments.get(ordId) ?? null,
            executeExternalEffect: async (extKey) => {
              const res = await stripe.charge({
                orderId: ordId,
                customerId: custId,
                amountCents: cents,
                currency: curr,
                idempotencyKey: extKey,
              });
              if (ordId === orderId && res.fromIdempotencyCache) {
                stripeRetryCacheHits += 1;
              }
              return res;
            },
            reconcileExternalProvider: async () => {
              const existing = await stripe.lookupChargeByOrderId(ordId);
              return existing ? { charge: existing, fromIdempotencyCache: false } : null;
            },
            hooks: {
              onReconciledFromProvider: () => {
                if (ordId === staleOrderId) {
                  staleReplayReconciled = true;
                }
              },
            },
            commitInTransaction: async (external) =>
              db.runInTx(async (tx) => {
                const payment: PaymentRecord = {
                  paymentId: `pay_${ordId}`,
                  orderId: ordId,
                  chargeId: external.charge.chargeId,
                  amountCents: cents,
                  currency: curr,
                  status: 'CAPTURED',
                  committedAt: clock.nowDate(),
                };
                putTransactional(tx, payments, ordId, payment);

                await bus.enqueueBatchInTx(tx, [
                  {
                    id: `outbox-shipping-${ordId}`,
                    destination: 'shipping.label',
                    idempotencyKey: `shipping-label-${ordId}`,
                    correlationId: msg.correlationId,
                    causationId: msg.id,
                    occurredAt: clock.nowDate(),
                    payload: {
                      orderId: ordId,
                      customerId: custId,
                      chargeId: external.charge.chargeId,
                    } satisfies ShippingLabelPayload,
                  },
                  {
                    id: `outbox-notify-vip-${ordId}`,
                    destination: 'notify.vip.sms',
                    priority: 9,
                    idempotencyKey: `notify-vip-sms-${ordId}`,
                    correlationId: msg.correlationId,
                    causationId: msg.id,
                    occurredAt: clock.nowDate(),
                    payload: {
                      orderId: ordId,
                      channel: 'sms',
                      message: `Order ${ordId} confirmed ($${(cents / 100).toFixed(2)})`,
                    } satisfies NotificationPayload,
                  },
                ]);

                if (ordId === orderId && simulatedCrashInsideTxPending) {
                  simulatedCrashInsideTxPending = false;
                  log(
                    `  -> [CRASH WINDOW #2] Stripe charged $${(external.charge.amountCents / 100).toFixed(2)} (${external.charge.chargeId}); simulating crash INSIDE DB transaction after staging payment + outbox!`,
                  );
                  throw new RetryableError(
                    'Simulated pod crash AFTER Stripe charge and staging writes, BEFORE DB commit',
                  );
                }

                if (ordId === staleOrderId && failOrd2002Permanently) {
                  failOrd2002Permanently = false;
                  throw new NonRetryableError(
                    'Simulated permanent DB schema mismatch after Stripe charge for ord_2002',
                  );
                }

                return payment;
              }),
          });
        } catch (err) {
          if (ordId === orderId && !atomicRollbackVerified) {
            assertInvariant(
              payments.get(ordId) === undefined,
              'Atomic rollback must leave 0 payment rows on crash',
            );
            assertInvariant(
              outbox.getById(shippingOutboxId) === null &&
                outbox.getById(vipNotifyOutboxId) === null,
              'Atomic rollback must leave 0 leaked outbox rows on crash',
            );
            atomicRollbackVerified = true;
          }
          throw err;
        }
      },
      {
        consumerGroup: 'payment-service',
        maxRetries: 3,
        retryBackoffMs: 0,
        idempotencyLeaseTtlSeconds: 30,
      },
    );

    // Deliver BOTH duplicate 'order.created' messages from Kafka:
    // - Msg #1 Attempt 1: Charges Stripe ($149.99), stages payment + outbox, crashes -> DB rolls back cleanly
    // - Msg #1 Attempt 2: Hits Stripe with same charge-order-ord_1001 -> 24h cache hit -> commits payment + outbox -> completes idempotency
    // - Msg #2 (duplicate from Relay Crash #1): Short-circuited by IdempotencyMiddleware -> zero handler invocation!
    await analytics.deliverPending();

    assertInvariant(
      atomicRollbackVerified,
      'Atomic DB rollback after staging payment + outbox must be verified',
    );
    assertInvariant(
      stage3PaymentHandlerInvocations === 2,
      `Expected 2 handler invocations (1 crash + 1 retry; duplicate #2 deduplicated), got ${stage3PaymentHandlerInvocations}`,
    );
    assertInvariant(
      stripeRetryCacheHits === 1,
      `Expected 1 Stripe 24h idempotency cache hit on retry, got ${stripeRetryCacheHits}`,
    );
    assertInvariant(
      stripe.getTotalApiCalls() === 2,
      `Expected 2 Stripe API calls (second hit 24h idempotency cache), got ${stripe.getTotalApiCalls()}`,
    );
    assertInvariant(
      stripe.getChargeCount() === 1,
      `Expected exactly 1 actual Stripe charge, got ${stripe.getChargeCount()}`,
    );
    assertInvariant(payments.size === 1, 'Expected exactly 1 committed payment record');
    const ord1001ChargeMatchesStripe =
      payments.get(orderId)?.chargeId !== undefined &&
      payments.get(orderId)?.chargeId === stripe.getCharges()[0]?.chargeId;
    assertInvariant(
      ord1001ChargeMatchesStripe,
      'Committed payment chargeId must match Stripe charge record',
    );
    assertInvariant(
      analytics.getPendingCount('order.created') === 0,
      'All Kafka order.created messages must be acked',
    );
    const analyticsDlqCount = analytics.getDlqMessages().length;
    assertInvariant(analyticsDlqCount === 0, 'Kafka DLQ must remain empty after Stage 3');
    assertInvariant(
      stripe.getTotalChargedCents() === amountCents,
      `Total charged cents must equal ${amountCents}`,
    );

    log(
      `  -> DB rollback verified (0 leaked payment/outbox rows); retry hit Stripe 24h cache; Relay #2 duplicate deduplicated`,
    );
    log(
      `  -> Stripe API calls=${stripe.getTotalApiCalls()}, actual charges=${stripe.getChargeCount()} ($${(stripe.getTotalChargedCents() / 100).toFixed(2)}), payments committed=${payments.size}`,
    );

    // =========================================================================
    // STAGE 4: Priority Notification Delivery (RabbitMQ-profile)
    // =========================================================================
    log('\n[Stage 4] Priority Notification Delivery (RabbitMQ-profile Priority Queue)');

    // Relay publishes shipping.label (SQS) and notify.vip.sms priority 9 (RabbitMQ).
    // Note: notify.marketing.digest (priority 1) is ALREADY queued in paused RabbitMQ!
    const stage4Relay = await relay2.runOnce();
    assertInvariant(
      stage4Relay.published === 2,
      `Expected relay to publish shipping.label and notify.vip.sms, published ${stage4Relay.published}`,
    );

    await bus.subscribe<NotificationPayload>(
      'notify.#',
      async (msg) => {
        deliveredNotifications.push({
          id: msg.id,
          destination: msg.destination,
          priority: msg.priority ?? 0,
          message: msg.payload.message,
          orderId: msg.payload.orderId,
        });
      },
      {
        consumerGroup: 'notification-service',
        concurrency: 1,
        idempotencyLeaseTtlSeconds: 30,
      },
    );

    await notifications.deliverPending();

    assertInvariant(
      deliveredNotifications.length === 2,
      `Expected 2 delivered notifications, got ${deliveredNotifications.length}`,
    );
    const firstNotif = deliveredNotifications[0]!;
    const secondNotif = deliveredNotifications[1]!;
    const vipDeliveredBeforeMarketing =
      firstNotif.destination === 'notify.vip.sms' &&
      firstNotif.priority === 9 &&
      secondNotif.destination === 'notify.marketing.digest' &&
      secondNotif.priority === 1;

    assertInvariant(
      vipDeliveredBeforeMarketing,
      'VIP notification (priority 9) must be delivered BEFORE marketing digest (priority 1)',
    );

    log(
      `  -> Delivered #1: ${firstNotif.destination} (priority ${firstNotif.priority}) -> "${firstNotif.message}"`,
    );
    log(
      `  -> Delivered #2: ${secondNotif.destination} (priority ${secondNotif.priority}) -> "${secondNotif.message}"`,
    );

    // =========================================================================
    // STAGE 5: Poison Pill + Hard Crash -> DLQ -> Remediation -> Transactional Replay
    // =========================================================================
    log('\n[Stage 5] Poison Pill + Hard Crash -> DLQ -> Remediation -> Transactional Replay');

    let shippingHandlerInvocations = 0;
    let shippingHandlerInvocationsBeforeReplay = 0;
    let replayedShippingHeaders: MessageHeaders | null = null;

    await bus.subscribe<ShippingLabelPayload>(
      'shipping.label',
      async (msg) => {
        shippingHandlerInvocations += 1;
        if (msg.payload.orderId === orderId) {
          replayedShippingHeaders = { ...msg.headers };
        }
        const replayedFrom =
          typeof msg.headers['x-txbus-replayed-from'] === 'string'
            ? msg.headers['x-txbus-replayed-from']
            : undefined;
        shippingLabels.set(msg.payload.orderId, {
          labelId: `lbl_${msg.payload.orderId}`,
          orderId: msg.payload.orderId,
          trackingNumber: `TRK-${msg.payload.orderId.toUpperCase()}-991`,
          replayedFromDeadLetterId: replayedFrom,
          issuedAt: clock.nowDate(),
        });
      },
      {
        consumerGroup: 'shipping-service',
        maxRetries: 2,
        visibilityTimeoutSeconds: 5,
        idempotencyLeaseTtlSeconds: 30,
      },
    );

    dlqWorker = bus.createDlqRemediationWorker({
      dlqTopic: 'shipping.label.dlq',
      onAlert: async (record) => {
        dlqAlerts.push(record);
      },
    });
    await dlqWorker.start();

    // Simulate 3 consecutive hard pod crashes (SIGKILL) on shipping.label
    jobs.simulateHardCrashOnNextDelivery('shipping.label', 3);

    let shippingHardCrashCount = 0;
    for (let attempt = 1; attempt <= 3; attempt += 1) {
      const delivered = await jobs.deliverPending();
      if (delivered > 0) {
        shippingHardCrashCount += delivered;
      }
      clock.advance(5_000);
    }

    // Reap 3rd expired visibility timeout -> SQS-profile broker routes to shipping.label.dlq -> DlqRemediationWorker persists + alerts
    await jobs.deliverPending();
    shippingHandlerInvocationsBeforeReplay = shippingHandlerInvocations;

    assertInvariant(shippingHardCrashCount === 3, 'Expected 3 hard pod crashes on shipping.label');
    assertInvariant(
      shippingHandlerInvocationsBeforeReplay === 0,
      'Shipping handler must have 0 invocations during SIGKILL hard crashes',
    );
    assertInvariant(shippingLabels.size === 0, 'Shipping label must not exist while in DLQ');
    assertInvariant(dlqAlerts.length === 1, `Expected 1 DLQ alert, got ${dlqAlerts.length}`);

    const dlqRecord = await deadLetters.getById(shippingOutboxId);
    assertInvariant(dlqRecord !== null, 'DLQ record must be persisted in DeadLetterStore');
    assertInvariant(dlqRecord.status === 'PENDING_REVIEW', 'DLQ record must be PENDING_REVIEW');
    assertInvariant(dlqRecord.deathCount === 3, `Expected deathCount=3, got ${dlqRecord.deathCount}`);

    // Verify idempotent DLQ store ignores duplicate persistence calls
    const duplicateDlqInsert = await deadLetters.record({
      id: dlqRecord.id,
      originalDestination: dlqRecord.originalDestination,
      brokerName: dlqRecord.brokerName,
      payload: dlqRecord.payload,
      headers: dlqRecord.headers,
      failureReason: dlqRecord.failureReason,
      deathCount: dlqRecord.deathCount,
    });
    assertInvariant(!duplicateDlqInsert.inserted, 'Duplicate DLQ record must be ignored idempotently');

    log(
      `  -> 3 SIGKILL crashes (handler invocations=${shippingHandlerInvocationsBeforeReplay}) -> auto-DLQ to shipping.label.dlq -> DlqRemediationWorker recorded ${dlqRecord.id} (status=${dlqRecord.status}, deathCount=${dlqRecord.deathCount})`,
    );

    // Operator deploys fix and triggers transactional ReplayController.replayOne
    const replayController = bus.createReplayController((fn) => db.runInTx(fn));
    const replayedOutboxMsg: OutboxMessage = await replayController.replayOne(shippingOutboxId, {
      extraHeaders: { 'x-operator-remediation': 'bugfix-v2' },
    });

    const dlqAfterReplay = await deadLetters.getById(shippingOutboxId);
    assertInvariant(
      dlqAfterReplay?.status === 'REPLAYED',
      'Dead-letter status must transition atomically to REPLAYED',
    );
    assertInvariant(
      replayedOutboxMsg.headers['x-txbus-replayed-from'] === shippingOutboxId,
      'Replayed outbox message must preserve x-txbus-replayed-from header',
    );

    // Second replay attempt must fail with DeadLetterReplayError
    let secondReplayRejectedWithDeadLetterReplayError = false;
    try {
      await replayController.replayOne(shippingOutboxId);
    } catch (err) {
      if (err instanceof DeadLetterReplayError) {
        secondReplayRejectedWithDeadLetterReplayError = true;
      } else {
        throw err;
      }
    }
    assertInvariant(
      secondReplayRejectedWithDeadLetterReplayError,
      'Second replay of already REPLAYED record must throw DeadLetterReplayError',
    );

    const replayRelayRes = await relay2.runOnce();
    assertInvariant(replayRelayRes.published === 1, 'Relay must publish replayed shipping.label');

    await jobs.deliverPending();
    const shippingHandlerInvocationsAfterReplay = shippingHandlerInvocations;
    assertInvariant(
      shippingHandlerInvocationsAfterReplay === 1,
      `Expected exactly 1 shipping handler invocation after replay, got ${shippingHandlerInvocationsAfterReplay}`,
    );

    const capturedHeaders: MessageHeaders = replayedShippingHeaders ?? {};
    const dlqHeadersStrippedOnReplay =
      capturedHeaders['x-txbus-dlq-reason'] === undefined &&
      capturedHeaders['x-txbus-death-count'] === undefined &&
      capturedHeaders['x-txbus-original-destination'] === undefined;
    assertInvariant(
      dlqHeadersStrippedOnReplay,
      'DLQ metadata headers must be stripped on replayed shipping message',
    );
    const replayedOperatorHeaderValue =
      typeof capturedHeaders['x-operator-remediation'] === 'string'
        ? capturedHeaders['x-operator-remediation']
        : null;
    assertInvariant(
      replayedOperatorHeaderValue === 'bugfix-v2',
      'Replayed shipping message must carry x-operator-remediation=bugfix-v2',
    );

    const label = shippingLabels.get(orderId);
    assertInvariant(label !== undefined, 'Shipping label must succeed after transactional DLQ replay');
    assertInvariant(
      label.replayedFromDeadLetterId === shippingOutboxId,
      'Shipping label should record source dead-letter ID',
    );

    assertInvariant(jobs.getPendingCount() === 0, 'SQS jobs queue must have 0 pending messages');
    assertInvariant(
      notifications.getPendingCount() === 0,
      'RabbitMQ notifications queue must have 0 pending messages',
    );
    assertInvariant(
      notifications.getDlqMessages().length === 0,
      'RabbitMQ notifications DLQ must be empty',
    );

    log(
      `  -> ReplayController replayed ${shippingOutboxId} via outbox -> shipping label issued (${label.trackingNumber}); duplicate replay rejected cleanly`,
    );

    // =========================================================================
    // STAGE 6: >24h Stale DLQ Replay Reconciliation (ord_2002)
    // =========================================================================
    log('\n[Stage 6] >24h Stale DLQ Replay Reconciliation (ord_2002)');

    orderDlqWorker = bus.createDlqRemediationWorker({
      dlqTopic: 'order.created.dlq',
      onAlert: async (record) => {
        orderDlqAlerts.push(record);
      },
    });
    await orderDlqWorker.start();

    const staleOrderAmountCents = 4999; // $49.99
    const staleOutboxId = `outbox-order-created-${staleOrderId}`;
    failOrd2002Permanently = true;

    await createOrderEndpoint('req-create-ord-2002', {
      orderId: staleOrderId,
      customerId: 'cust_std_99',
      amountCents: staleOrderAmountCents,
      currency: 'usd',
      vip: false,
    });

    await relay2.runOnce();
    await analytics.deliverPending();

    const staleOriginalCharge = await stripe.lookupChargeByOrderId(staleOrderId);
    assertInvariant(
      staleOriginalCharge !== null,
      'Stripe must have charged ord_2002 once before DB schema failure',
    );
    const staleOrderOriginalChargeId = staleOriginalCharge.chargeId;
    const reconciliationCountBeforeReplay = stripe.getReconciliationLookupCount();

    assertInvariant(
      payments.get(staleOrderId) === undefined,
      'ord_2002 payment must NOT be committed while message is in order.created.dlq',
    );
    assertInvariant(
      orderDlqAlerts.length === 1,
      `Expected 1 order.created.dlq alert, got ${orderDlqAlerts.length}`,
    );
    const staleDlqRecord = await deadLetters.getById(staleOutboxId);
    assertInvariant(
      staleDlqRecord?.status === 'PENDING_REVIEW',
      'ord_2002 DLQ record must be PENDING_REVIEW',
    );

    log(
      `  -> ord_2002 charged $${(staleOrderAmountCents / 100).toFixed(2)} (${staleOrderOriginalChargeId}) then hit permanent DB error -> routed to order.created.dlq`,
    );

    // Advance clock 25 hours (past Stripe's 24h idempotency cache window!)
    clock.advance(25 * 60 * 60 * 1000);
    const chargeCountBeforeStaleReplay = stripe.getChargeCount();

    await replayController.replayOne(staleOutboxId);
    await relay2.runOnce();
    await analytics.deliverPending();

    assertInvariant(
      staleReplayReconciled,
      'executeMoneyMovement must reconcile from Stripe provider on >24h DLQ replay',
    );
    assertInvariant(
      stripe.getReconciliationLookupCount() > reconciliationCountBeforeReplay,
      'Stripe reconciliation lookup count must increment during >24h replay',
    );
    assertInvariant(
      stripe.getChargeCount() === chargeCountBeforeStaleReplay,
      'stripe.charge() must NOT create a second charge on >24h DLQ replay',
    );

    const stalePayment = payments.get(staleOrderId);
    assertInvariant(
      stalePayment !== undefined && stalePayment.chargeId === staleOrderOriginalChargeId,
      'ord_2002 local payment must commit using the reconciled original Stripe chargeId',
    );

    // Drain downstream outbox + broker deliveries emitted by ord_2002 payment commit
    await relay2.runOnce();
    await jobs.deliverPending();
    await notifications.deliverPending();

    log(
      `  -> Advanced clock +25h (past Stripe 24h TTL) -> ReplayController replayed ${staleOutboxId} -> reconciled ${staleOrderOriginalChargeId} with ZERO second Stripe charge!`,
    );

    // =========================================================================
    // STAGE 7: Final Ledger Audit
    // =========================================================================
    const jobsPendingCount = jobs.getPendingCount();
    const notificationsPendingCount = notifications.getPendingCount();
    const notificationsDlqCount = notifications.getDlqMessages().length;
    const pendingOutboxCount = await outbox.countPending();

    assertInvariant(jobsPendingCount === 0, 'SQS jobs queue must be drained at final audit');
    assertInvariant(
      notificationsPendingCount === 0,
      'RabbitMQ notifications queue must be drained at final audit',
    );
    assertInvariant(pendingOutboxCount === 0, 'Outbox must have 0 pending messages at end');

    const expectedTotalChargedCents = amountCents + staleOrderAmountCents;
    assertInvariant(
      stripe.getTotalChargedCents() === expectedTotalChargedCents,
      `Expected total Stripe charged cents=${expectedTotalChargedCents}, got ${stripe.getTotalChargedCents()}`,
    );

    const report: EcommerceDemoReport = {
      orderId,
      amountCents,
      ordersCreatedCount: orders.size,
      httpFirstCallReplayed: firstHttp.replayed,
      httpDuplicateCallReplayed: duplicateHttp.replayed,
      relayDuplicatePublishesToKafka: kafkaPublishes,
      zombieRelayFenced,
      paymentHandlerInvocations: stage3PaymentHandlerInvocations,
      atomicRollbackVerified,
      stripeRetryCacheHits,
      stripeTotalApiCalls: stripe.getTotalApiCalls(),
      stripeActualChargeCount: stripe.getChargeCount(),
      stripeTotalChargedCents: stripe.getTotalChargedCents(),
      stripeReconciliationLookupCount: stripe.getReconciliationLookupCount(),
      paymentsCommittedCount: payments.size,
      ord1001ChargeMatchesStripe,
      analyticsDlqCount,
      notificationDeliveryOrder: deliveredNotifications.slice(0, 2).map((n) => n.destination),
      notificationPriorities: deliveredNotifications.slice(0, 2).map((n) => n.priority),
      vipDeliveredBeforeMarketing,
      shippingHardCrashCount,
      shippingHandlerInvocationsBeforeReplay,
      shippingHandlerInvocationsAfterReplay,
      dlqAlertCount: dlqAlerts.length,
      dlqRecordId: shippingOutboxId,
      dlqStatusAfterReplay: dlqAfterReplay.status,
      secondReplayRejectedWithDeadLetterReplayError,
      dlqHeadersStrippedOnReplay,
      replayedOperatorHeaderValue,
      shippingLabelsCreatedCount: shippingLabels.size,
      replayedShippingLabelTrackingNumber: label.trackingNumber,
      staleOrderId,
      staleOrderAmountCents,
      staleReplayReconciled,
      staleOrderOriginalChargeId,
      staleOrderPaymentChargeId: stalePayment.chargeId,
      staleOrderStripeChargeCount: stripe
        .getCharges()
        .filter((c) => c.orderId === staleOrderId).length,
      jobsPendingCount,
      notificationsPendingCount,
      notificationsDlqCount,
      pendingOutboxCount,
      allInvariantsPassed: true,
    };

    log('\n[Stage 7] Final Ledger Audit');
    log(
      `  - Orders created           : ${report.ordersCreatedCount} (ord_1001 HTTP retry replayed=${report.httpDuplicateCallReplayed})`,
    );
    log(
      `  - Stripe actual charges    : ${report.stripeActualChargeCount} ($${(report.stripeTotalChargedCents / 100).toFixed(2)}) across ${report.stripeTotalApiCalls} API calls (${report.stripeReconciliationLookupCount} reconciliation lookups)`,
    );
    log(`  - Payments committed       : ${report.paymentsCommittedCount}`);
    log(
      `  - Notification order       : ${report.notificationDeliveryOrder.join(' -> ')} (priorities: ${report.notificationPriorities.join(' -> ')})`,
    );
    log(
      `  - Shipping DLQ replay      : ${report.dlqRecordId} (${report.dlqStatusAfterReplay}) -> label ${report.replayedShippingLabelTrackingNumber}`,
    );
    log(
      `  - >24h Stale DLQ replay    : ${report.staleOrderId} reconciled=${report.staleReplayReconciled} (${report.staleOrderPaymentChargeId}, charges=${report.staleOrderStripeChargeCount})`,
    );
    log(`  - Pending outbox messages  : ${report.pendingOutboxCount}`);
    log('  - ALL MONEY-MOVING INVARIANTS PASSED');

    return report;
  } finally {
    if (dlqWorker) {
      try {
        await dlqWorker.stop();
      } catch {
        // Preserve original failure during cleanup.
      }
    }
    if (orderDlqWorker) {
      try {
        await orderDlqWorker.stop();
      } catch {
        // Preserve original failure during cleanup.
      }
    }
    try {
      await bus.close();
    } catch {
      // Preserve original failure during cleanup.
    }
  }
}
