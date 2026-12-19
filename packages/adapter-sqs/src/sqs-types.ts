export interface SqsMessageAttributeValue {
  DataType: string;
  StringValue?: string;
  BinaryValue?: Uint8Array;
}

export interface SqsSendMessageRequest {
  QueueUrl: string;
  MessageBody: string;
  DelaySeconds?: number;
  MessageAttributes?: Record<string, SqsMessageAttributeValue>;
  MessageGroupId?: string;
  MessageDeduplicationId?: string;
}

export interface SqsSendMessageResult {
  MessageId?: string;
}

export interface SqsReceiveMessagesRequest {
  QueueUrl: string;
  MaxNumberOfMessages?: number;
  WaitTimeSeconds?: number;
  VisibilityTimeout?: number;
  MessageSystemAttributeNames?: string[];
  MessageAttributeNames?: string[];
  signal?: AbortSignal;
}

export interface SqsRawMessage {
  MessageId?: string;
  ReceiptHandle?: string;
  Body?: string;
  Attributes?: Record<string, string>;
  MessageAttributes?: Record<string, SqsMessageAttributeValue>;
}

export interface SqsDeleteMessageRequest {
  QueueUrl: string;
  ReceiptHandle: string;
}

export interface SqsChangeMessageVisibilityRequest {
  QueueUrl: string;
  ReceiptHandle: string;
  VisibilityTimeout: number;
}

/**
 * Minimal structural transport abstraction over SQS operations so applications
 * can inject `@aws-sdk/client-sqs`, LocalStack wrappers, or in-memory test doubles.
 */
export interface SqsTransport {
  sendMessage(req: SqsSendMessageRequest): Promise<SqsSendMessageResult>;
  receiveMessages(req: SqsReceiveMessagesRequest): Promise<SqsRawMessage[]>;
  deleteMessage(req: SqsDeleteMessageRequest): Promise<void>;
  changeMessageVisibility(req: SqsChangeMessageVisibilityRequest): Promise<void>;
}

export interface AwsSdkCommandLike<TInput = unknown> {
  readonly input: TInput;
}

export interface AwsSqsClientLike {
  send(command: AwsSdkCommandLike, options?: { abortSignal?: AbortSignal }): Promise<unknown>;
}

export type SqsReceiveCommandInput = Omit<SqsReceiveMessagesRequest, 'signal'>;

export interface AwsSqsCommandConstructors {
  SendMessageCommand: new (
    input: SqsSendMessageRequest,
  ) => AwsSdkCommandLike<SqsSendMessageRequest>;
  ReceiveMessageCommand: new (
    input: SqsReceiveCommandInput,
  ) => AwsSdkCommandLike<SqsReceiveCommandInput>;
  DeleteMessageCommand: new (
    input: SqsDeleteMessageRequest,
  ) => AwsSdkCommandLike<SqsDeleteMessageRequest>;
  ChangeMessageVisibilityCommand: new (
    input: SqsChangeMessageVisibilityRequest,
  ) => AwsSdkCommandLike<SqsChangeMessageVisibilityRequest>;
}

function createStructuralSqsCommands(): AwsSqsCommandConstructors {
  return {
    SendMessageCommand: class SendMessageCommand {
      readonly input: SqsSendMessageRequest;
      constructor(input: SqsSendMessageRequest) {
        this.input = input;
      }
    },
    ReceiveMessageCommand: class ReceiveMessageCommand {
      readonly input: SqsReceiveCommandInput;
      constructor(input: SqsReceiveCommandInput) {
        this.input = input;
      }
    },
    DeleteMessageCommand: class DeleteMessageCommand {
      readonly input: SqsDeleteMessageRequest;
      constructor(input: SqsDeleteMessageRequest) {
        this.input = input;
      }
    },
    ChangeMessageVisibilityCommand: class ChangeMessageVisibilityCommand {
      readonly input: SqsChangeMessageVisibilityRequest;
      constructor(input: SqsChangeMessageVisibilityRequest) {
        this.input = input;
      }
    },
  };
}

/**
 * Bridges an AWS SDK v3 `SQSClient` (or compatible mock) to `SqsTransport` without
 * requiring `@aws-sdk/client-sqs` at compile time.
 */
export function fromAwsSqsClient(
  sqsClient: AwsSqsClientLike,
  commands?: AwsSqsCommandConstructors,
): SqsTransport {
  let cachedCommands: AwsSqsCommandConstructors | undefined = commands;
  let loadPromise: Promise<AwsSqsCommandConstructors> | null = null;

  const getCommands = async (): Promise<AwsSqsCommandConstructors> => {
    if (cachedCommands) {
      return cachedCommands;
    }
    if (!loadPromise) {
      loadPromise = (async () => {
        try {
          const pkg = '@aws-sdk/client-sqs';
          const mod = (await import(pkg)) as Partial<AwsSqsCommandConstructors>;
          if (
            mod.SendMessageCommand &&
            mod.ReceiveMessageCommand &&
            mod.DeleteMessageCommand &&
            mod.ChangeMessageVisibilityCommand
          ) {
            cachedCommands = {
              SendMessageCommand: mod.SendMessageCommand,
              ReceiveMessageCommand: mod.ReceiveMessageCommand,
              DeleteMessageCommand: mod.DeleteMessageCommand,
              ChangeMessageVisibilityCommand: mod.ChangeMessageVisibilityCommand,
            };
            return cachedCommands;
          }
        } catch {
          // Optional peer dependency not installed; fall back to structural commands for mocks.
        }
        cachedCommands = createStructuralSqsCommands();
        return cachedCommands;
      })();
    }
    return loadPromise;
  };

  return {
    async sendMessage(req: SqsSendMessageRequest): Promise<SqsSendMessageResult> {
      const cmds = await getCommands();
      const output = (await sqsClient.send(new cmds.SendMessageCommand(req))) as
        | SqsSendMessageResult
        | undefined;
      return { MessageId: output?.MessageId };
    },

    async receiveMessages(req: SqsReceiveMessagesRequest): Promise<SqsRawMessage[]> {
      const cmds = await getCommands();
      const { signal, ...cmdInput } = req;
      const command = new cmds.ReceiveMessageCommand(cmdInput);
      const output = (signal
        ? await sqsClient.send(command, { abortSignal: signal })
        : await sqsClient.send(command)) as { Messages?: SqsRawMessage[] } | undefined;
      return output?.Messages ?? [];
    },

    async deleteMessage(req: SqsDeleteMessageRequest): Promise<void> {
      const cmds = await getCommands();
      await sqsClient.send(new cmds.DeleteMessageCommand(req));
    },

    async changeMessageVisibility(req: SqsChangeMessageVisibilityRequest): Promise<void> {
      const cmds = await getCommands();
      await sqsClient.send(new cmds.ChangeMessageVisibilityCommand(req));
    },
  };
}

export interface SnsPublishRequest {
  TopicArn: string;
  Message: string;
  Subject?: string;
  MessageAttributes?: Record<string, SqsMessageAttributeValue>;
  MessageGroupId?: string;
  MessageDeduplicationId?: string;
}

export interface SnsPublishResult {
  MessageId?: string;
}

/**
 * Minimal structural transport abstraction over AWS SNS `Publish` operations.
 */
export interface SnsTransport {
  publish(req: SnsPublishRequest): Promise<SnsPublishResult>;
}

export interface AwsSnsClientLike {
  send(command: AwsSdkCommandLike): Promise<unknown>;
}

export interface AwsSnsCommandConstructors {
  PublishCommand: new (input: SnsPublishRequest) => AwsSdkCommandLike<SnsPublishRequest>;
}

/**
 * Bridges an AWS SDK v3 `SNSClient` (or compatible mock) to `SnsTransport` without
 * requiring `@aws-sdk/client-sns` at compile time.
 */
export function fromAwsSnsClient(
  snsClient: AwsSnsClientLike,
  commands?: AwsSnsCommandConstructors,
): SnsTransport {
  let cachedCommands: AwsSnsCommandConstructors | undefined = commands;
  let loadPromise: Promise<AwsSnsCommandConstructors> | null = null;

  const getCommands = async (): Promise<AwsSnsCommandConstructors> => {
    if (cachedCommands) {
      return cachedCommands;
    }
    if (!loadPromise) {
      loadPromise = (async () => {
        try {
          const pkg = '@aws-sdk/client-sns';
          const mod = (await import(pkg)) as Partial<AwsSnsCommandConstructors>;
          if (mod.PublishCommand) {
            cachedCommands = { PublishCommand: mod.PublishCommand };
            return cachedCommands;
          }
        } catch {
          // Optional peer dependency not installed; fall back to structural command for mocks.
        }
        cachedCommands = {
          PublishCommand: class PublishCommand {
            readonly input: SnsPublishRequest;
            constructor(input: SnsPublishRequest) {
              this.input = input;
            }
          },
        };
        return cachedCommands;
      })();
    }
    return loadPromise;
  };

  return {
    async publish(req: SnsPublishRequest): Promise<SnsPublishResult> {
      const cmds = await getCommands();
      const output = (await snsClient.send(new cmds.PublishCommand(req))) as
        | SnsPublishResult
        | undefined;
      return { MessageId: output?.MessageId };
    },
  };
}
