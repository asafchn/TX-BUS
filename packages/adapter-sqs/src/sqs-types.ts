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

export type SqsSystemAttributeName =
  | 'All'
  | 'SenderId'
  | 'SentTimestamp'
  | 'ApproximateReceiveCount'
  | 'ApproximateFirstReceiveTimestamp'
  | 'SequenceNumber'
  | 'MessageDeduplicationId'
  | 'MessageGroupId'
  | 'AWSTraceHeader'
  | 'DeadLetterQueueSourceArn';

export interface SqsReceiveMessagesRequest {
  QueueUrl: string;
  MaxNumberOfMessages?: number;
  WaitTimeSeconds?: number;
  VisibilityTimeout?: number;
  MessageSystemAttributeNames?: SqsSystemAttributeName[];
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
  SendMessageCommand: new (input: SqsSendMessageRequest) => AwsSdkCommandLike;
  ReceiveMessageCommand: new (input: SqsReceiveCommandInput) => AwsSdkCommandLike;
  DeleteMessageCommand: new (input: SqsDeleteMessageRequest) => AwsSdkCommandLike;
  ChangeMessageVisibilityCommand: new (
    input: SqsChangeMessageVisibilityRequest,
  ) => AwsSdkCommandLike;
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
  let usedStructuralFallback = false;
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
          // Optional peer dependency not resolvable from @txbus/adapter-sqs; fall back to structural commands for mocks.
        }
        usedStructuralFallback = true;
        cachedCommands = createStructuralSqsCommands();
        return cachedCommands;
      })();
    }
    return loadPromise;
  };

  const sendWithHint = async (
    command: AwsSdkCommandLike,
    options?: { abortSignal?: AbortSignal },
  ): Promise<unknown> => {
    try {
      return options ? await sqsClient.send(command, options) : await sqsClient.send(command);
    } catch (err) {
      if (
        usedStructuralFallback &&
        err instanceof Error &&
        err.message.includes('resolveMiddleware')
      ) {
        throw new Error(
          'fromAwsSqsClient() could not dynamically resolve "@aws-sdk/client-sqs" from @txbus/adapter-sqs and fell back to mock commands. Pass explicit command constructors: fromAwsSqsClient(sqsClient, { SendMessageCommand, ReceiveMessageCommand, DeleteMessageCommand, ChangeMessageVisibilityCommand }).',
          { cause: err },
        );
      }
      throw err;
    }
  };

  return {
    async sendMessage(req: SqsSendMessageRequest): Promise<SqsSendMessageResult> {
      const cmds = await getCommands();
      const output = (await sendWithHint(new cmds.SendMessageCommand(req))) as
        | SqsSendMessageResult
        | undefined;
      return { MessageId: output?.MessageId };
    },

    async receiveMessages(req: SqsReceiveMessagesRequest): Promise<SqsRawMessage[]> {
      const cmds = await getCommands();
      const { signal, ...cmdInput } = req;
      const command = new cmds.ReceiveMessageCommand(cmdInput);
      const output = (signal
        ? await sendWithHint(command, { abortSignal: signal })
        : await sendWithHint(command)) as { Messages?: SqsRawMessage[] } | undefined;
      return output?.Messages ?? [];
    },

    async deleteMessage(req: SqsDeleteMessageRequest): Promise<void> {
      const cmds = await getCommands();
      await sendWithHint(new cmds.DeleteMessageCommand(req));
    },

    async changeMessageVisibility(req: SqsChangeMessageVisibilityRequest): Promise<void> {
      const cmds = await getCommands();
      await sendWithHint(new cmds.ChangeMessageVisibilityCommand(req));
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
  PublishCommand: new (input: SnsPublishRequest) => AwsSdkCommandLike;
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
  let usedStructuralFallback = false;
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
          // Optional peer dependency not resolvable from @txbus/adapter-sqs; fall back to structural command for mocks.
        }
        usedStructuralFallback = true;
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
      try {
        const output = (await snsClient.send(new cmds.PublishCommand(req))) as
          | SnsPublishResult
          | undefined;
        return { MessageId: output?.MessageId };
      } catch (err) {
        if (
          usedStructuralFallback &&
          err instanceof Error &&
          err.message.includes('resolveMiddleware')
        ) {
          throw new Error(
            'fromAwsSnsClient() could not dynamically resolve "@aws-sdk/client-sns" from @txbus/adapter-sqs and fell back to mock commands. Pass explicit command constructors: fromAwsSnsClient(snsClient, { PublishCommand }).',
            { cause: err },
          );
        }
        throw err;
      }
    },
  };
}
