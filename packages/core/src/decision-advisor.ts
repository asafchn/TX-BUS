import { BrokerCapabilityError } from './errors.js';
import type { BrokerCapabilities, MessageBrokerAdapter } from './types.js';

export type RecommendedBrokerType = 'kafka' | 'rabbitmq' | 'sqs';

export interface WorkloadRequirements {
  needsReplay?: boolean;
  highThroughputBatching?: boolean;
  multiConsumerStream?: boolean;
  strictOrderingByKey?: boolean;
  needsPriorityQueues?: boolean;
  complexRouting?: boolean;
  slowOrFlakyJobs?: boolean;
  awsMicroservices?: boolean;
  longProcessingTime?: boolean;
}

export interface BrokerRecommendation {
  broker: RecommendedBrokerType;
  rationale: string[];
  pitfalls: string[];
  txbusPolyfillsNeeded: string[];
}

/**
 * Recommends a primary message broker based on workload characteristics ("Finger Rules"):
 * - Replay, high-throughput event streaming, or multi-consumer historical logs -> `kafka`
 * - Native priority queues or complex topic/headers routing -> `rabbitmq`
 * - Standard slow/flaky background jobs or AWS microservices -> `sqs`
 */
export function recommendBroker(req: WorkloadRequirements): BrokerRecommendation {
  if (
    req.needsReplay ||
    req.highThroughputBatching ||
    req.multiConsumerStream ||
    req.strictOrderingByKey
  ) {
    const rationale: string[] = [];
    if (req.needsReplay) {
      rationale.push('Supports offset-based event replay and retention of historical streams.');
    }
    if (req.highThroughputBatching) {
      rationale.push('Optimized for high-throughput partitioned append logs and consumer batching.');
    }
    if (req.multiConsumerStream) {
      rationale.push('Allows independent consumer groups to read the same stream at their own pace.');
    }
    if (req.strictOrderingByKey) {
      rationale.push('Preserves strict per-partition ordering when keyed by partitionKey.');
    }

    const pitfalls = [
      'Never commit offsets inside concurrent per-message callbacks; wait for contiguous batch completion.',
      'A single blocking retry loop stalls the entire partition; route poison messages to DLQ promptly.',
      'Kafka lacks native per-message priority queues and per-message delayed delivery.',
    ];
    if (req.needsPriorityQueues) {
      pitfalls.push(
        'Priority queues were also requested: route priority jobs to RabbitMQ or separate high/low priority Kafka topics.',
      );
    }

    return {
      broker: 'kafka',
      rationale,
      pitfalls,
      txbusPolyfillsNeeded: ['retries-with-backoff', 'dead-letter-topic', 'idempotency-store'],
    };
  }

  if (req.needsPriorityQueues || req.complexRouting) {
    const rationale: string[] = [];
    if (req.needsPriorityQueues) {
      rationale.push('Provides native per-queue message priorities via x-max-priority.');
    }
    if (req.complexRouting) {
      rationale.push('Supports topic wildcards (*, #) and headers-based exchange routing.');
    }

    return {
      broker: 'rabbitmq',
      rationale,
      pitfalls: [
        'Always configure bounded prefetch (QoS) to prevent consumer memory exhaustion.',
        'Classic queues are required for full x-max-priority support; Quorum Queues provide Raft safety and delivery-limit DLQ handling but limit priority semantics.',
        'Per-message TTL retry queues suffer head-of-line blocking when mixing backoff durations—use dedicated tiered delay queues or the delayed-message-exchange plugin.',
        'Do not treat RabbitMQ queues as long-term replayable event logs; deep queues degrade RAM/disk.',
        'Set explicit DLX (dead-letter exchange) and reject non-retryable errors without requeue.',
      ],
      txbusPolyfillsNeeded: ['idempotency-store'],
    };
  }

  const rationale: string[] = [];
  if (req.slowOrFlakyJobs || req.longProcessingTime) {
    rationale.push(
      'Per-message visibility timeouts and native redrive DLQs handle slow or flaky background jobs cleanly.',
    );
  }
  if (req.awsMicroservices) {
    rationale.push('Zero-ops managed AWS queue with native IAM integration and SNS fan-out support.');
  }
  if (rationale.length === 0) {
    rationale.push(
      'Best default for standard asynchronous background jobs without stream replay or priority routing needs.',
    );
  }

  return {
    broker: 'sqs',
    rationale,
    pitfalls: [
      'Extend message visibility (heartbeat) for jobs exceeding VisibilityTimeout, up to the 12h SQS cap.',
      'Standard queues are at-least-once and best-effort ordered; pair with IdempotencyStore.',
      'SQS lacks native priority queues and complex wildcard routing.',
    ],
    txbusPolyfillsNeeded: ['idempotency-store'],
  };
}

/**
 * Verifies that a broker adapter supports all required capabilities, throwing
 * `BrokerCapabilityError` if any required capability is missing.
 */
export function assertBrokerCapabilities(
  broker: MessageBrokerAdapter,
  required: Partial<BrokerCapabilities>,
  context?: string,
): void {
  const entries = Object.entries(required) as Array<
    [keyof BrokerCapabilities, boolean | undefined]
  >;

  for (const [capability, needed] of entries) {
    if (needed === true && broker.capabilities[capability] !== true) {
      const prefix = context ? `${context}: ` : '';
      throw new BrokerCapabilityError(
        broker.name,
        capability,
        `${prefix}Broker "${broker.name}" does not support required capability "${capability}"`,
      );
    }
  }
}
