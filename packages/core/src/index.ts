export {
  BrokerCapabilityError,
  DeadLetterReplayError,
  formatErrorMessage,
  IdempotencyConflictError,
  isRetryableError,
  NonRetryableError,
  PoisonMessageError,
  RetryableError,
  RoutingError,
  TxBusError,
  type TxBusErrorOptions,
} from './errors.js';

export {
  consoleLogger,
  noopLogger,
  type BrokerCapabilities,
  type ClaimBatchOptions,
  type ConsumerContext,
  type ConsumerHandler,
  type ConsumerMiddleware,
  type DeadLetterRecord,
  type DeadLetterRelayStore,
  type DeadLetterStatus,
  type DeadLetterStore,
  type IdempotencyAcquireResult,
  type IdempotencyStore,
  type IncomingMessage,
  type Logger,
  type MessageBrokerAdapter,
  type MessageHeaders,
  type NewDeadLetterEntry,
  type NewOutboxEvent,
  type OutboxMessage,
  type OutboxRelayStore,
  type OutboxStoreAdapter,
  type SubscribeOptions,
  type SubscriptionHandle,
} from './types.js';

export {
  matchesRoutePattern,
  RouteResolver,
  type RouteResolverOptions,
} from './routing.js';

export {
  OutboxRelay,
  type OutboxRelayHooks,
  type OutboxRelayOptions,
  type OutboxRelayRunResult,
} from './outbox-relay.js';

export {
  composeMiddleware,
  createCorrelationMiddleware,
  createIdempotencyMiddleware,
  createRetryAndDlqMiddleware,
  type IdempotencyMiddlewareOptions,
  type RetryAndDlqMiddlewareOptions,
} from './middleware.js';

export {
  createHttpIdempotencyGuard,
  executeMoneyMovement,
  type HttpIdempotencyGuard,
  type HttpIdempotencyGuardOptions,
  type HttpIdempotencyGuardResult,
  type MoneyMovementHooks,
  type MoneyMovementOptions,
  type MoneyMovementResult,
} from './money-movement.js';

export {
  DlqRemediationWorker,
  ReplayController,
  stripDeadLetterHeaders,
  type DlqRemediationWorkerOptions,
  type ReplayBatchFilter,
  type ReplayBatchResult,
  type ReplayControllerOptions,
  type ReplayOneOptions,
} from './dlq.js';

export {
  assertBrokerCapabilities,
  recommendBroker,
  type BrokerRecommendation,
  type RecommendedBrokerType,
  type WorkloadRequirements,
} from './decision-advisor.js';

export {
  createTxBus,
  type BrokerKeyOf,
  type CreateDlqWorkerOptions,
  type TxBus,
  type TxBusConfig,
} from './txbus.js';
