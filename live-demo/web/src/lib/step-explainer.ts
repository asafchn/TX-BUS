import { TOPOLOGIES } from '@/components/topologies';
import type { DemoMode, TraceStep } from '@/types/demo';

export interface StepExplanation {
  what: string;
  why: string;
  remediation?: string;
  isRemediation?: boolean;
}

const CRASH_COLOR_VALUES: ReadonlySet<string> = new Set([
  'crash',
  'red',
  'error',
  '--error',
  'var(--error)',
]);

const CRASH_LABEL_PATTERN =
  /\b(crash|fail|failed|503|502|401|429|timeout|high risk|reject|rejected|pre-commit|pre-ack|pre-mark|pre-publish)\b/i;

const REMEDIATION_LABEL_PATTERN =
  /(0 double-charge|0 double charge|local ledger|dedup|201 cached|cached 201|retry ok|re-claim|reclaim|recovered|0 stripe|0 dupes|replay|redelivered|existing charge)/i;

const FALLBACK_NODE_NAMES: Readonly<Record<string, string>> = {
  client: 'Client',
  security: 'API Gateway',
  api: 'Order API',
  db: 'Postgres',
  redis: 'Redis',
  relay: 'Outbox Relay',
  broker1: 'Broker',
  broker2: 'Broker',
  broker3: 'Broker',
  fraud: 'Fraud & Risk',
  worker: 'Payment + Stripe',
  down: 'Fulfillment',
  notify: 'Notifications',
  analytics: 'Analytics & Audit',
  dlq: 'DLQ Vault',
};

export function isCrashStep(step: Pick<TraceStep, 'from' | 'to' | 'label' | 'color'>): boolean {
  const normalizedColor = step.color?.trim().toLowerCase() ?? '';
  if (CRASH_COLOR_VALUES.has(normalizedColor)) {
    return true;
  }
  if (step.label && CRASH_LABEL_PATTERN.test(step.label)) {
    return true;
  }
  return false;
}

export function isRemediationStep(step: Pick<TraceStep, 'from' | 'to' | 'label' | 'color'>): boolean {
  if (isCrashStep(step)) {
    return false;
  }
  if (step.from === 'dlq' && step.to === 'db') {
    return true;
  }
  if (step.label && REMEDIATION_LABEL_PATTERN.test(step.label)) {
    return true;
  }
  return false;
}

export function getNodeDisplayName(nodeId: string, mode?: DemoMode): string {
  if (mode) {
    const match = TOPOLOGIES[mode].nodes.find((node) => node.id === nodeId);
    if (match) return match.title;
  }
  return FALLBACK_NODE_NAMES[nodeId] ?? nodeId;
}

export function explainStepDetail(
  step: Pick<TraceStep, 'from' | 'to' | 'label' | 'color'> & {
    isCrash?: boolean;
    isRemediation?: boolean;
  },
): StepExplanation {
  const from = step.from;
  const to = step.to;
  const label = (step.label ?? '').toLowerCase();
  const crash = step.isCrash ?? isCrashStep(step);
  const remediationFlag = !crash && (step.isRemediation ?? isRemediationStep(step));

  if (crash) {
    // 1. Gateway 401 Invalid HMAC-SHA256
    if (label.includes('401') || label.includes('hmac') || label.includes('sig')) {
      return {
        what: 'Gateway rejected request with HTTP 401 (invalid HMAC-SHA256 signature).',
        why: 'Verify HMAC-SHA256 signature at the edge before touching the database.',
        remediation:
          'Next: unauthorized call blocked before DB -> client retries with valid signing key and the same Idempotency-Key.',
      };
    }
    // 2. Gateway 429 Rate Limit
    if (label.includes('429') || label.includes('rate')) {
      return {
        what: 'Gateway rejected request with HTTP 429 (rate limit exceeded).',
        why: 'Throttle bursts at the edge before saturating Postgres or downstream brokers.',
        remediation:
          'Next: throttled call blocked before DB -> client retries after backoff with the same Idempotency-Key.',
      };
    }
    if (from === 'security' && to === 'client') {
      return {
        what: 'Gateway rejected request at the perimeter.',
        why: 'Reject invalid or rate-limited requests at the gateway before touching the database.',
        remediation:
          'Next: unauthorized/throttled call blocked before DB -> client retries with rotated key or after backoff.',
      };
    }

    // 3 & 4. Order API crashes (before_commit / after_commit)
    if (from === 'api' || to === 'api') {
      if (label.includes('after') || label.includes('201') || label.includes('502') || label.includes('cache')) {
        return {
          what: 'Committed in DB, but HTTP 201 response was lost before reaching the client.',
          why: 'DB commit succeeded while the response path failed; naive retries would create duplicate orders.',
          remediation:
            'Next: client retries with same Idempotency-Key -> HTTP guard returns cached 201 without creating a second order.',
        };
      }
      return {
        what: 'Order API crashed before Postgres COMMIT.',
        why: 'Order and Outbox share one DB transaction so partial state can never leak.',
        remediation:
          'Next: Postgres rolls back both order and outbox -> client retries cleanly with same Idempotency-Key.',
      };
    }

    // 5 & 6. Outbox Relay crashes (after_claim / after_publish)
    if (from === 'relay' || to === 'relay') {
      if (label.includes('claim') || label.includes('lease') || label.includes('pre-publish')) {
        return {
          what: 'Relay crashed after claiming outbox lease, before publishing to the broker.',
          why: 'Owner-fenced leases prevent stuck rows when a relay worker dies mid-batch.',
          remediation:
            'Next: lease expires -> another relay poll re-claims the row and publishes (0 lost messages).',
        };
      }
      return {
        what: 'Published to broker, but relay crashed before markPublished().',
        why: 'At-least-once relay guarantees delivery even if the DB mark write fails after publish.',
        remediation:
          'Next: outbox lease expires -> relay re-publishes -> consumer IdempotencyStore deduplicates (0 double-charges).',
      };
    }

    // 7, 8, 9. Payment Worker (before_stripe / after_stripe / after_commit)
    // Checked before fraud so fraud -> worker crashes resolve to Payment Worker.
    if (from === 'worker' || to === 'worker') {
      if (label.includes('pre-ack') || label.includes('after_commit') || label.includes('after commit') || label.includes('ack')) {
        return {
          what: 'Payment committed in Postgres, but worker crashed before broker ack().',
          why: 'Committing local ledger before ack() prevents lost accounting records on crash.',
          remediation:
            'Next: broker redelivers -> local ledger lookup finds committed payment -> skips Stripe (0 API calls) and acks.',
        };
      }
      if (label.includes('before_stripe') || label.includes('before stripe') || label.includes('pre-stripe')) {
        return {
          what: 'Payment worker crashed before calling Stripe.',
          why: 'Broker ack() is never called until Stripe charge and DB commit succeed.',
          remediation:
            'Next: broker redelivers unacked message -> worker charges Stripe once with deterministic charge-order-ID and commits.',
        };
      }
      return {
        what: 'Charged in Stripe, but crashed before DB COMMIT (dual-write gap).',
        why: 'Stored in Stripe, not yet in Postgres; deterministic idempotency keys bridge the dual-write gap.',
        remediation:
          'Next: broker redelivers unacked message -> executeMoneyMovement reuses deterministic charge-order-ID -> Stripe returns existing charge (0 double-charges) -> commits payment + outbox to DB.',
      };
    }

    // 10 & 11. Fraud & Risk (timeout / high_risk)
    if (from === 'fraud' || to === 'fraud') {
      if (to === 'dlq' || label.includes('high') || label.includes('risk') || label.includes('dlq')) {
        return {
          what: 'Fraud engine flagged order as high-risk (NonRetryableError).',
          why: 'Screen order risk before charging money so high-risk orders fail fast without touching Stripe.',
          remediation:
            'Next: NonRetryableError routes straight to DLQ without touching Stripe -> inspect or reject in DLQ Vault.',
        };
      }
      return {
        what: 'Fraud risk engine timed out (RetryableError).',
        why: 'Transient risk-scoring timeouts must not drop the order or bypass fraud checks.',
        remediation:
          'Next: message stays unacked -> broker redelivers and retries scoreOrderRisk() before any Stripe charge.',
      };
    }

    // 12 & 13. Fulfillment & Inventory (transient_once / exhaust_dlq)
    if (from === 'down' || to === 'down') {
      if (to === 'dlq' || label.includes('dlq') || label.includes('3x') || label.includes('exhaust')) {
        return {
          what: 'Fulfillment failed 3x and exhausted retry attempts.',
          why: 'Bounded retries prevent poison messages from blocking healthy shipments.',
          remediation:
            'Next: 3x failures move to DLQ Vault -> fix downstream issue and click Replay DLQ to re-enqueue via Outbox.',
        };
      }
      return {
        what: 'Fulfillment hit a transient 503 error.',
        why: 'Transient downstream outages should retry with backoff rather than losing the shipment.',
        remediation:
          'Next: transient 503 retries with backoff -> inventory reservation and shipment commit atomically on retry.',
      };
    }

    if (to === 'dlq') {
      return {
        what: 'Message moved to Dead-Letter Queue.',
        why: 'Poison or exhausted messages move to the broker DLQ and txbus_dead_letters for safe inspection.',
        remediation:
          'Next: inspect payload in DLQ Vault and click Replay DLQ to re-enqueue via the Outbox transactionally.',
      };
    }

    return {
      what: 'Execution failed on this hop.',
      why: 'Failure halts this attempt without data loss so durable recovery can take over.',
      remediation:
        'Next: broker redelivery, outbox lease expiry, or DLQ replay heals state with zero duplicates.',
    };
  }

  // Remediation / Recovery Hops (highlighted in green)
  if (remediationFlag) {
    if (from === 'dlq' && to === 'db') {
      return {
        what: 'ReplayController re-enqueued DLQ record into Postgres Outbox.',
        why: 'ReplayController marks REPLAYED and re-enqueues to the Outbox inside one DB transaction.',
        remediation:
          'DLQ item atomically marked REPLAYED and returned to the Outbox relay pipeline with zero lost events.',
        isRemediation: true,
      };
    }
    if (label.includes('local ledger') || label.includes('0 stripe')) {
      return {
        what: 'Payment worker hit local Postgres ledger on redelivery.',
        why: 'Local ledger check before external calls makes redeliveries instant and side-effect free.',
        remediation:
          'Committed payment found in Postgres -> skipped Stripe (0 API calls) and acked broker message.',
        isRemediation: true,
      };
    }
    if (label.includes('0 double-charge') || label.includes('0 double charge') || label.includes('existing charge')) {
      return {
        what: 'Stripe returned existing charge for deterministic charge-order-ID.',
        why: 'Deterministic idempotency keys heal the Stripe-vs-DB dual-write gap without double-charging.',
        remediation:
          'Stripe returned the original charge (0 double-charges) -> payment + outbox committed to Postgres and acked.',
        isRemediation: true,
      };
    }
    if (label.includes('dedup')) {
      return {
        what: 'Consumer IdempotencyStore deduplicated redelivered message.',
        why: 'Idempotent consumers turn at-least-once broker delivery into effectively-once state transitions.',
        remediation:
          'Duplicate delivery detected by IdempotencyStore (0x side effects) -> safely acked.',
        isRemediation: true,
      };
    }
    if (label.includes('201 cached') || label.includes('cached 201') || label.includes('0 dupes')) {
      return {
        what: 'HTTP Idempotency Guard returned cached 201 response.',
        why: 'Caching HTTP responses by Idempotency-Key prevents duplicate orders on client retries.',
        remediation:
          'Returned cached HTTP 201 to client with zero duplicate DB rows or Stripe charges.',
        isRemediation: true,
      };
    }
    if (label.includes('re-claim') || label.includes('reclaim')) {
      return {
        what: 'Outbox Relay re-claimed expired lease row.',
        why: 'Owner-fenced leases automatically recover rows left behind by crashed relay workers.',
        remediation:
          'Expired lease re-claimed via FOR UPDATE SKIP LOCKED and published with zero lost events.',
        isRemediation: true,
      };
    }
    return {
      what: 'Retry succeeded after prior failure.',
      why: 'Idempotent retries heal transient faults without duplicating side effects.',
      remediation:
        'State converged cleanly on retry with zero lost messages and zero duplicate charges.',
      isRemediation: true,
    };
  }

  // Normal Causal Hops
  if (from === 'client' && to === 'security') {
    return {
      what: 'Client sends signed request with Idempotency-Key.',
      why: 'Verify HMAC-SHA256 signature and rate limits at the edge before touching the database.',
    };
  }
  if (from === 'security' && to === 'client') {
    return {
      what: 'Gateway returns rejection to client.',
      why: 'Reject invalid or rate-limited requests at the gateway; client retries safely with the same Idempotency-Key.',
    };
  }
  if (from === 'security' && to === 'redis') {
    return {
      what: 'Gateway checks Redis rate-limit bucket.',
      why: 'Check sliding-window rate limit in Redis (falls back to in-memory if Redis OPT is off).',
    };
  }
  if (from === 'security' && to === 'api') {
    return {
      what: 'Gateway forwards authenticated request to Order API.',
      why: 'Authenticated request enters the Order API carrying the client Idempotency-Key.',
    };
  }
  if (from === 'api' && to === 'redis') {
    return {
      what: 'Order API checks/stores HTTP idempotency key in Redis.',
      why: 'Cache the HTTP Idempotency-Key in Redis (OPT) so retries skip duplicate DB work.',
    };
  }
  if (from === 'api' && to === 'db') {
    return {
      what: 'Order API writes Order + Outbox row in Postgres.',
      why: 'Commit Order and Outbox row in one atomic DB transaction so a crash before publish never loses the event.',
    };
  }
  if (from === 'db' && to === 'relay') {
    return {
      what: 'Outbox Relay polls and leases pending outbox rows.',
      why: 'OutboxRelay claims rows with FOR UPDATE SKIP LOCKED + owner lease (works on any DB, zero CDC needed).',
    };
  }
  if (from === 'relay' && (to === 'broker1' || to === 'broker2' || to === 'broker3')) {
    return {
      what: 'Outbox Relay publishes event to broker.',
      why: 'Publish to the routed broker and call markPublished() only after broker confirmation.',
    };
  }
  if (from === 'broker1' && to === 'broker2') {
    return {
      what: 'SNS fans out event to SQS queue.',
      why: 'SNS fans out one domain event to independent downstream SQS queues.',
    };
  }
  if (to === 'fraud') {
    return {
      what: 'Fraud & Risk evaluates order score.',
      why: 'Screen order risk before charging money so high-risk orders fail fast to DLQ without touching Stripe.',
    };
  }
  if ((from === 'fraud' && to === 'worker') || to === 'worker') {
    return {
      what: 'Payment Worker executes Stripe charge and DB commit.',
      why: 'Execute money movement with deterministic charge-order-ID and commit locally before broker ack().',
    };
  }
  if (to === 'down') {
    return {
      what: 'Fulfillment reserves inventory and creates shipment.',
      why: 'Reserve inventory and create shipment atomically; transient 503s retry with backoff, 3x failures move to DLQ.',
    };
  }
  if (to === 'notify') {
    return {
      what: 'Notifications consumer dispatches customer alert.',
      why: 'Fan out priority notifications asynchronously without blocking payment or fulfillment.',
    };
  }
  if (to === 'analytics') {
    return {
      what: 'Analytics & Audit records event to warehouse.',
      why: 'Persist analytics and immutable audit log asynchronously from the same event stream.',
    };
  }
  if (to === 'dlq') {
    return {
      what: 'Message routed to DLQ Vault.',
      why: 'Poison or exhausted messages move to the broker DLQ and txbus_dead_letters for safe inspection.',
      remediation:
        'Next: inspect in DLQ Vault and click Replay DLQ to re-enqueue into the Outbox transactionally.',
    };
  }

  return {
    what: 'Event advances through durable messaging pipeline.',
    why: 'Deliver event along the durable pipeline with at-least-once delivery and idempotent processing.',
  };
}

export function explainStep(
  step: Pick<TraceStep, 'from' | 'to' | 'label' | 'color'> & {
    isCrash?: boolean;
    isRemediation?: boolean;
  },
): string {
  return explainStepDetail(step).why;
}
