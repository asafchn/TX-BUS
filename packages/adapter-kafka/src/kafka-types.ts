export type KafkaHeaderValue = Buffer | string | Array<Buffer | string> | undefined;

export type KafkaHeaders = Record<string, KafkaHeaderValue>;

export interface KafkaMessageLike {
  key?: Buffer | string | null;
  value: Buffer | string | null;
  headers?: KafkaHeaders;
  offset: string;
  timestamp?: string;
  attributes?: number;
}

export interface KafkaProducerRecordMessage {
  key?: Buffer | string | null;
  value: Buffer | string | null;
  headers?: Record<string, string | Buffer | undefined>;
  partition?: number;
}

export interface KafkaProducerSendInput {
  topic: string;
  messages: KafkaProducerRecordMessage[];
  acks?: number;
  timeout?: number;
  compression?: number;
}

export interface KafkaProducerSendBatchInput {
  topicMessages: Array<{
    topic: string;
    messages: KafkaProducerRecordMessage[];
  }>;
  acks?: number;
  timeout?: number;
  compression?: number;
}

export interface KafkaProducerLike {
  connect(): Promise<void>;
  disconnect(): Promise<void>;
  send(record: KafkaProducerSendInput): Promise<unknown>;
  sendBatch?(batch: KafkaProducerSendBatchInput): Promise<unknown>;
}

export interface KafkaBatchLike {
  topic: string;
  partition: number;
  highWatermark: string;
  messages: KafkaMessageLike[];
  isEmpty?(): boolean;
  firstOffset?(): string | null;
  lastOffset(): string | null;
}

export interface EachBatchPayloadLike {
  batch: KafkaBatchLike;
  resolveOffset(offset: string): void;
  heartbeat(): Promise<void>;
  commitOffsetsIfNecessary(offsets?: unknown): Promise<void>;
  uncommittedOffsets?(): unknown;
  isRunning(): boolean;
  isStale(): boolean;
  pause?(): () => void;
}

export interface EachMessagePayloadLike {
  topic: string;
  partition: number;
  message: KafkaMessageLike;
  heartbeat(): Promise<void>;
  pause?(): () => void;
}

export interface KafkaTopicPartitionOffset {
  topic: string;
  partition: number;
  offset: string;
}

export interface KafkaConsumerRunConfig {
  autoCommit?: boolean;
  autoCommitInterval?: number | null;
  autoCommitThreshold?: number | null;
  eachBatchAutoResolve?: boolean;
  partitionsConsumedConcurrently?: number;
  eachBatch?: (payload: EachBatchPayloadLike) => Promise<void>;
  eachMessage?: (payload: EachMessagePayloadLike) => Promise<void>;
}

export interface KafkaConsumerLike {
  connect(): Promise<void>;
  disconnect(): Promise<void>;
  subscribe(subscription: { topic: string | RegExp; fromBeginning?: boolean }): Promise<void>;
  run(config: KafkaConsumerRunConfig): Promise<void>;
  commitOffsets?(topicPartitions: KafkaTopicPartitionOffset[]): Promise<void>;
  stop?(): Promise<void>;
}

export interface KafkaClientLike {
  producer(config?: Record<string, unknown>): KafkaProducerLike;
  consumer(config: { groupId: string; [key: string]: unknown }): KafkaConsumerLike;
}
