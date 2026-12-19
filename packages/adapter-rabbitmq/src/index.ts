export {
  extractRabbitMqDeathInfo,
  type AmqpAssertExchangeOptions,
  type AmqpAssertQueueOptions,
  type AmqpConfirmChannelLike,
  type AmqpConsumeMessageFieldsLike,
  type AmqpConsumeMessageLike,
  type AmqpConsumeOptions,
  type AmqpMessagePropertiesLike,
  type AmqpPublishOptions,
  type RabbitMqDeathInfo,
} from './amqp-types.js';

export {
  createPriorityResolver,
  type PriorityResolver,
  type PriorityResolverOptions,
  type PriorityRule,
  type PriorityRuleContext,
} from './priority.js';

export {
  DEFAULT_RABBITMQ_EXCHANGE,
  DEFAULT_RABBITMQ_PREFETCH,
  DEFAULT_RABBITMQ_PRIORITY_PREFETCH,
  rabbitmqBroker,
  RabbitMqBrokerAdapter,
  type RabbitMqBrokerOptions,
  type RabbitMqJsonParseMode,
  type RabbitMqSubscribeOptions,
  type RabbitMqTopologyMode,
} from './rabbitmq-broker.js';

export {
  assertDelayedRetryQueue,
  assertPriorityQueueTopology,
  assertQuorumQueueTopology,
  assertTopicOrHeadersBindings,
  DEFAULT_DELIVERY_LIMIT,
  MAX_PRIORITY_BUCKETS,
  MIN_PRIORITY_BUCKETS,
  type DelayedRetryQueueOptions,
  type DelayedRetryQueueResult,
  type HeadersMatchBinding,
  type PriorityQueueTopologyOptions,
  type PriorityQueueTopologyResult,
  type QuorumQueueTopologyOptions,
  type QuorumQueueTopologyResult,
  type TopicOrHeadersBindingsOptions,
} from './topology.js';
