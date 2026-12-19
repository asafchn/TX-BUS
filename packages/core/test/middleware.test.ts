import { describe, expect, it, vi } from 'vitest';
import {
  composeMiddleware,
  createCorrelationMiddleware,
  createIdempotencyMiddleware,
  createRetryAndDlqMiddleware,
  IdempotencyConflictError,
  NonRetryableError,
  RetryableError,
  type BrokerCapabilities,
  type ConsumerContext,
  type IdempotencyAcquireResult,
  type IdempotencyStore,
  type IncomingMessage,
  type MessageBrokerAdapter,
} from '../src/index.js';

class InMemoryTestIdempotencyStore implements IdempotencyStore {
  private readonly entries = new Map<
    string,
    { status: 'IN_PROGRESS' | 'COMPLETED'; fenceToken: string; result?: unknown; ttl?: number }
  >();
  private counter = 0;
  readonly acquireCalls: Array<{ key: string; ttlSeconds: number }> = [];
  readonly completeCalls: Array<{ key: string; ttlSeconds: number }> = [];
  readonly releaseCalls: Array<{ key: string; fenceToken: string }> = [];
  readonly extendCalls: Array<{ key: string; fenceToken: string; ttlSeconds: number }> = [];

  failNextComplete = false;

  async acquire<TResult = unknown>(
    key: string,
    ttlSeconds: number,
  ): Promise<IdempotencyAcquireResult<TResult>> {
    this.acquireCalls.push({ key, ttlSeconds });
    const existing = this.entries.get(key);
    if (existing) {
      if (existing.status === 'COMPLETED') {
        return { status: 'COMPLETED', result: existing.result as TResult };
      }
      return { status: 'IN_PROGRESS' };
    }
    this.counter += 1;
    const fenceToken = `fence-${this.counter}`;
    this.entries.set(key, { status: 'IN_PROGRESS', fenceToken, ttl: ttlSeconds });
    return { status: 'ACQUIRED', fenceToken };
  }

  async complete<TResult = unknown>(
    key: string,
    fenceToken: string,
    ttlSeconds: number,
    result?: TResult,
  ): Promise<void> {
    this.completeCalls.push({ key, ttlSeconds });
    if (this.failNextComplete) {
      this.failNextComplete = false;
      throw new Error('Redis transient complete error');
    }
    const existing = this.entries.get(key);
    if (!existing || existing.fenceToken !== fenceToken) {
      throw new Error('Invalid fence token');
    }
    this.entries.set(key, { status: 'COMPLETED', fenceToken, result, ttl: ttlSeconds });
  }

  async release(key: string, fenceToken: string): Promise<void> {
    this.releaseCalls.push({ key, fenceToken });
    const existing = this.entries.get(key);
    if (existing && existing.fenceToken === fenceToken && existing.status === 'IN_PROGRESS') {
      this.entries.delete(key);
    }
  }

  async extendLease(key: string, fenceToken: string, ttlSeconds: number): Promise<boolean> {
    this.extendCalls.push({ key, fenceToken, ttlSeconds });
    return true;
  }

  seedInProgress(key: string, fenceToken = 'held-by-other'): void {
    this.entries.set(key, { status: 'IN_PROGRESS', fenceToken });
  }
}

function makeMessage(overrides: Partial<IncomingMessage> = {}): IncomingMessage {
  return {
    id: 'msg-1',
    destination: 'payments.charge',
    payload: { orderId: 'ord-1', amount: 5000 },
    rawPayload: '{"orderId":"ord-1","amount":5000}',
    headers: {},
    idempotencyKey: 'idem-msg-1',
    attempt: 1,
    timestamp: new Date(),
    brokerName: 'mock-kafka',
    ...overrides,
  };
}

function makeContext(
  signal?: AbortSignal,
  heartbeat?: () => Promise<void>,
): ConsumerContext {
  return {
    signal: signal ?? new AbortController().signal,
    brokerName: 'mock-kafka',
    heartbeat,
  };
}

function makeBroker(
  caps: Partial<BrokerCapabilities> = {},
  publishToDlq = vi.fn(async () => {}),
): MessageBrokerAdapter & { publishToDlq: ReturnType<typeof vi.fn> } {
  return {
    name: 'mock-broker',
    capabilities: {
      nativeRetries: false,
      nativeDlq: false,
      priorityQueues: false,
      orderedPartitions: true,
      visibilityExtension: false,
      delayedDelivery: false,
      replayable: true,
      ...caps,
    },
    publish: async () => {},
    subscribe: async () => ({ stop: async () => {} }),
    publishToDlq,
  };
}

describe('composeMiddleware', () => {
  it('composes middlewares in outer-to-inner order', async () => {
    const trace: string[] = [];
    const mw1 = (next: (m: IncomingMessage, c: ConsumerContext) => Promise<void>) =>
      async (m: IncomingMessage, c: ConsumerContext) => {
        trace.push('mw1:before');
        await next(m, c);
        trace.push('mw1:after');
      };
    const mw2 = (next: (m: IncomingMessage, c: ConsumerContext) => Promise<void>) =>
      async (m: IncomingMessage, c: ConsumerContext) => {
        trace.push('mw2:before');
        await next(m, c);
        trace.push('mw2:after');
      };

    const composed = composeMiddleware([mw1, mw2], async () => {
      trace.push('handler');
    });

    await composed(makeMessage(), makeContext());
    expect(trace).toEqual(['mw1:before', 'mw2:before', 'handler', 'mw2:after', 'mw1:after']);
  });
});

describe('createIdempotencyMiddleware', () => {
  it('uses separate leaseTtlSeconds on acquire and ttlSeconds on complete, and skips duplicates', async () => {
    const store = new InMemoryTestIdempotencyStore();
    const onDuplicate = vi.fn(() => {
      throw new Error('telemetry hook failed');
    });
    const mw = createIdempotencyMiddleware(store, {
      ttlSeconds: 86_400,
      leaseTtlSeconds: 45,
      onDuplicate,
    });

    const handler = vi.fn(async () => {});
    const wrapped = mw(handler);

    await wrapped(makeMessage(), makeContext());
    // Throwing onDuplicate hook must not abort duplicate skipping
    await expect(wrapped(makeMessage(), makeContext())).resolves.toBeUndefined();

    expect(handler).toHaveBeenCalledTimes(1);
    expect(store.acquireCalls[0]).toEqual({ key: 'idem-msg-1', ttlSeconds: 45 });
    expect(store.completeCalls[0]).toEqual({ key: 'idem-msg-1', ttlSeconds: 86_400 });
    expect(onDuplicate).toHaveBeenCalledWith(expect.objectContaining({ id: 'msg-1' }), 'COMPLETED');
  });

  it('throws IdempotencyConflictError on IN_PROGRESS by default, or skips when configured', async () => {
    const store = new InMemoryTestIdempotencyStore();
    store.seedInProgress('idem-msg-1');

    const throwMw = createIdempotencyMiddleware(store);
    await expect(throwMw(async () => {})(makeMessage(), makeContext())).rejects.toBeInstanceOf(
      IdempotencyConflictError,
    );

    const onDuplicate = vi.fn();
    const skipMw = createIdempotencyMiddleware(store, {
      onInProgressConflict: 'skip',
      onDuplicate,
    });
    const handler = vi.fn(async () => {});
    await skipMw(handler)(makeMessage(), makeContext());
    expect(handler).not.toHaveBeenCalled();
    expect(onDuplicate).toHaveBeenCalledWith(
      expect.objectContaining({ id: 'msg-1' }),
      'IN_PROGRESS',
    );
  });

  it('releases the lease on handler failure so retries can proceed', async () => {
    const store = new InMemoryTestIdempotencyStore();
    const mw = createIdempotencyMiddleware(store);

    let attempts = 0;
    const wrapped = mw(async () => {
      attempts += 1;
      if (attempts === 1) {
        throw new RetryableError('Transient DB timeout');
      }
    });

    await expect(wrapped(makeMessage(), makeContext())).rejects.toThrow('Transient DB timeout');
    expect(store.releaseCalls).toHaveLength(1);
    await wrapped(makeMessage(), makeContext());
    expect(attempts).toBe(2);

    // Subsequent duplicate after success is skipped
    await wrapped(makeMessage(), makeContext());
    expect(attempts).toBe(2);
  });

  it('NEVER calls release() if handler succeeded and store.complete() threw', async () => {
    const store = new InMemoryTestIdempotencyStore();
    store.failNextComplete = true;
    const mw = createIdempotencyMiddleware(store, { leaseTtlSeconds: 60 });

    const handler = vi.fn(async () => {});
    await expect(mw(handler)(makeMessage(), makeContext())).rejects.toThrow(
      'Redis transient complete error',
    );

    expect(handler).toHaveBeenCalledTimes(1);
    expect(store.releaseCalls).toHaveLength(0);
    // Lock remains IN_PROGRESS so a concurrent redelivery hits conflict instead of double-executing
    await expect(mw(handler)(makeMessage(), makeContext())).rejects.toBeInstanceOf(
      IdempotencyConflictError,
    );
  });

  it('renews in-flight lease periodically via extendLease when handler runs long', async () => {
    vi.useFakeTimers();
    try {
      const store = new InMemoryTestIdempotencyStore();
      const mw = createIdempotencyMiddleware(store, { leaseTtlSeconds: 3 });

      let finishHandler!: () => void;
      const runPromise = mw(
        () =>
          new Promise<void>((resolve) => {
            finishHandler = resolve;
          }),
      )(makeMessage(), makeContext());

      // Flush initial acquire microtask
      await vi.advanceTimersByTimeAsync(0);
      // Interval is floor(3000 / 3) = 1000ms
      await vi.advanceTimersByTimeAsync(2500);
      expect(store.extendCalls.length).toBeGreaterThanOrEqual(2);
      expect(store.extendCalls[0]?.ttlSeconds).toBe(3);

      finishHandler();
      await runPromise;

      const countAtEnd = store.extendCalls.length;
      await vi.advanceTimersByTimeAsync(3000);
      expect(store.extendCalls.length).toBe(countAtEnd);
    } finally {
      vi.useRealTimers();
    }
  });
});

describe('createRetryAndDlqMiddleware', () => {
  it('retries transient errors with backoff and succeeds without hitting DLQ', async () => {
    const broker = makeBroker({ nativeRetries: false, nativeDlq: false });
    const onRetry = vi.fn(() => {
      throw new Error('onRetry telemetry error');
    });
    const mw = createRetryAndDlqMiddleware({
      broker,
      maxRetries: 3,
      retryBackoffMs: 10,
      maxRetryBackoffMs: 40,
      dlqDestination: 'payments.charge.dlq',
      onRetry,
    });

    let calls = 0;
    const wrapped = mw(async () => {
      calls += 1;
      if (calls < 3) {
        throw new Error('ECONNRESET');
      }
    });

    await wrapped(makeMessage(), makeContext());
    expect(calls).toBe(3);
    expect(onRetry).toHaveBeenCalledTimes(2);
    expect(broker.publishToDlq).not.toHaveBeenCalled();
  });

  it('invokes ctx.heartbeat during long retry backoff sleep', async () => {
    const broker = makeBroker({ nativeRetries: false, nativeDlq: false });
    const heartbeat = vi.fn(async () => {});
    const mw = createRetryAndDlqMiddleware({
      broker,
      maxRetries: 1,
      retryBackoffMs: 80,
      maxRetryBackoffMs: 80,
      dlqDestination: 'payments.charge.dlq',
    });

    let calls = 0;
    await mw(async () => {
      calls += 1;
      if (calls === 1) {
        throw new RetryableError('Slow backoff', { retryAfterMs: 80 });
      }
    })(makeMessage(), makeContext(undefined, heartbeat));

    expect(calls).toBe(2);
    expect(heartbeat).toHaveBeenCalled();
  });

  it('NEVER dead-letters IdempotencyConflictError and rethrows immediately', async () => {
    const broker = makeBroker({ nativeRetries: false, nativeDlq: false });
    const mw = createRetryAndDlqMiddleware({
      broker,
      maxRetries: 0,
      retryBackoffMs: 1,
      maxRetryBackoffMs: 10,
      dlqDestination: 'payments.charge.dlq',
    });

    await expect(
      mw(async () => {
        throw new IdempotencyConflictError('idem-msg-1');
      })(makeMessage(), makeContext()),
    ).rejects.toBeInstanceOf(IdempotencyConflictError);

    expect(broker.publishToDlq).not.toHaveBeenCalled();
  });

  it('routes NonRetryableError immediately to DLQ and isolates throwing onDlq hook', async () => {
    const broker = makeBroker({ nativeRetries: true, nativeDlq: true });
    const onDlq = vi.fn(() => {
      throw new Error('Alert sink failed');
    });
    const mw = createRetryAndDlqMiddleware({
      broker,
      maxRetries: 5,
      retryBackoffMs: 10,
      maxRetryBackoffMs: 100,
      dlqDestination: 'payments.charge.dlq',
      onDlq,
    });

    const handler = vi.fn(async () => {
      throw new NonRetryableError('Invalid card checksum');
    });

    await expect(mw(handler)(makeMessage(), makeContext())).resolves.toBeUndefined();
    expect(handler).toHaveBeenCalledTimes(1);
    expect(broker.publishToDlq).toHaveBeenCalledTimes(1);
    expect(onDlq).toHaveBeenCalledTimes(1);
  });

  it('routes exhausted retries to DLQ and returns cleanly so Kafka offset can advance', async () => {
    const broker = makeBroker({ nativeRetries: false, nativeDlq: false });
    const mw = createRetryAndDlqMiddleware({
      broker,
      maxRetries: 2,
      retryBackoffMs: 1,
      maxRetryBackoffMs: 5,
      dlqDestination: 'payments.charge.dlq',
    });

    const handler = vi.fn(async () => {
      throw new RetryableError('Downstream 503');
    });

    await expect(mw(handler)(makeMessage(), makeContext())).resolves.toBeUndefined();
    expect(handler).toHaveBeenCalledTimes(3); // 1 initial + 2 retries
    expect(broker.publishToDlq).toHaveBeenCalledTimes(1);
  });

  it('aborts retry sleep on AbortSignal and rethrows to prevent premature offset commit', async () => {
    const broker = makeBroker({ nativeRetries: false, nativeDlq: false });
    const mw = createRetryAndDlqMiddleware({
      broker,
      maxRetries: 3,
      retryBackoffMs: 5000,
      maxRetryBackoffMs: 5000,
      dlqDestination: 'payments.charge.dlq',
    });

    const ac = new AbortController();
    setTimeout(() => ac.abort(new Error('Shutdown')), 15);

    await expect(
      mw(async () => {
        throw new RetryableError('Temporary glitch');
      })(makeMessage(), makeContext(ac.signal)),
    ).rejects.toThrow('Temporary glitch');

    expect(broker.publishToDlq).not.toHaveBeenCalled();
  });

  it('rethrows transient errors on brokers with nativeRetries and nativeDlq', async () => {
    const broker = makeBroker({ nativeRetries: true, nativeDlq: true });
    const mw = createRetryAndDlqMiddleware({
      broker,
      maxRetries: 3,
      retryBackoffMs: 10,
      maxRetryBackoffMs: 100,
      dlqDestination: 'payments.charge.dlq',
    });

    await expect(
      mw(async () => {
        throw new RetryableError('SQS transient failure');
      })(makeMessage(), makeContext()),
    ).rejects.toThrow('SQS transient failure');

    expect(broker.publishToDlq).not.toHaveBeenCalled();
  });
});

describe('createCorrelationMiddleware', () => {
  it('populates correlationId on shallow-cloned message without mutating input in place', async () => {
    const mw = createCorrelationMiddleware();

    const msgWithHeader = makeMessage({
      id: 'm-1',
      headers: { 'x-correlation-id': 'corr-abc' },
    });
    let received1: IncomingMessage | undefined;
    await mw(async (m) => {
      received1 = m;
    })(msgWithHeader, makeContext());
    expect(received1?.correlationId).toBe('corr-abc');
    expect(msgWithHeader.correlationId).toBeUndefined();

    const msgWithoutHeader = makeMessage({ id: 'm-2', headers: {} });
    let received2: IncomingMessage | undefined;
    await mw(async (m) => {
      received2 = m;
    })(msgWithoutHeader, makeContext());
    expect(received2?.correlationId).toBe('m-2');
    expect(received2?.headers['x-correlation-id']).toBe('m-2');
    expect(msgWithoutHeader.correlationId).toBeUndefined();
    expect(msgWithoutHeader.headers['x-correlation-id']).toBeUndefined();
  });
});
