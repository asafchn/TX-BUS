import { describe, expect, it, vi } from 'vitest';
import {
  consoleLogger,
  createTxBus,
  formatErrorMessage,
  matchesRoutePattern,
  RouteResolver,
  RoutingError,
  TxBusError,
  type MessageBrokerAdapter,
} from '../src/index.js';

describe('matchesRoutePattern', () => {
  it('matches exact literal destinations', () => {
    expect(matchesRoutePattern('orders.created', 'orders.created')).toBe(true);
    expect(matchesRoutePattern('orders.created', 'orders.updated')).toBe(false);
    expect(matchesRoutePattern('orders', 'orders.created')).toBe(false);
    expect(matchesRoutePattern('', '')).toBe(false);
    expect(matchesRoutePattern('', '#')).toBe(false);
  });

  it('matches single-segment * wildcards', () => {
    expect(matchesRoutePattern('orders.created', 'orders.*')).toBe(true);
    expect(matchesRoutePattern('orders.us.created', 'orders.*')).toBe(false);
    expect(matchesRoutePattern('orders.us.created', 'orders.*.created')).toBe(true);
    expect(matchesRoutePattern('orders.created', '*.*')).toBe(true);
    expect(matchesRoutePattern('orders', 'orders.*')).toBe(false);
  });

  it('matches zero-or-more-segment # wildcards', () => {
    expect(matchesRoutePattern('orders', 'orders.#')).toBe(true);
    expect(matchesRoutePattern('orders.created', 'orders.#')).toBe(true);
    expect(matchesRoutePattern('orders.us.v2.created', 'orders.#')).toBe(true);
    expect(matchesRoutePattern('payments.settled', 'orders.#')).toBe(false);
    expect(matchesRoutePattern('dlq', '#.dlq')).toBe(true);
    expect(matchesRoutePattern('orders.payments.dlq', '#.dlq')).toBe(true);
    expect(matchesRoutePattern('orders.dlq.v1', 'orders.#.v1')).toBe(true);
    expect(matchesRoutePattern('orders.v1', 'orders.#.v1')).toBe(true);
    expect(matchesRoutePattern('anything.at.all', '#')).toBe(true);
  });
});

describe('RouteResolver', () => {
  it('orders specificity: exact > literal count > * > # > defaultBroker', () => {
    const resolver = new RouteResolver<'kafka' | 'rabbitmq' | 'sqs'>({
      routes: {
        '#': 'sqs',
        'orders.#': 'sqs',
        'orders.*': 'rabbitmq',
        'orders.*.#': 'rabbitmq',
        'orders.us.*': 'kafka',
        'orders.us.created': 'sqs',
      },
      defaultBroker: 'sqs',
    });

    expect(resolver.resolve('orders.us.created')).toBe('sqs');
    expect(resolver.resolve('orders.us.updated')).toBe('kafka');
    expect(resolver.resolve('orders.eu')).toBe('rabbitmq');
    expect(resolver.resolve('orders')).toBe('sqs');
    expect(resolver.resolve('other.topic')).toBe('sqs');
  });

  it('prefers * over # when literal counts match', () => {
    const resolver = new RouteResolver<'kafka' | 'rabbitmq'>(
      {
        'payments.#': 'kafka',
        'payments.*': 'rabbitmq',
      },
    );

    expect(resolver.resolve('payments.charged')).toBe('rabbitmq');
    expect(resolver.resolve('payments.charged.v2')).toBe('kafka');
  });

  it('falls back to defaultBroker when no pattern matches', () => {
    const resolver = new RouteResolver<'kafka' | 'sqs'>(
      {
        'payments.#': 'kafka',
      },
      'sqs',
    );

    expect(resolver.resolve('emails.welcome')).toBe('sqs');
  });

  it('throws RoutingError when nothing matches and no defaultBroker is configured', () => {
    const resolver = new RouteResolver<'kafka'>({
      'payments.#': 'kafka',
    });

    expect(resolver.tryResolve('emails.welcome')).toBeUndefined();
    expect(resolver.tryResolve('')).toBeUndefined();
    expect(() => resolver.resolve('emails.welcome')).toThrowError(RoutingError);
  });
});

describe('formatErrorMessage & consoleLogger safety', () => {
  it('always returns a non-empty string for undefined, Symbol, empty string, BigInt, and circular refs', () => {
    expect(formatErrorMessage(undefined)).toBe('undefined');
    expect(formatErrorMessage(null)).toBe('null');
    expect(formatErrorMessage(Symbol('boom'))).toBe('Symbol(boom)');
    expect(formatErrorMessage('')).toBe('Unknown error');
    expect(formatErrorMessage(123n)).toBe('123');

    const circular: Record<string, unknown> = { a: 1 };
    circular['self'] = circular;
    expect(formatErrorMessage(circular).length).toBeGreaterThan(0);
  });

  it('consoleLogger handles circular and BigInt metadata without throwing', () => {
    const warnSpy = vi.spyOn(console, 'warn').mockImplementation(() => {});
    try {
      const log = consoleLogger('test');
      const circular: Record<string, unknown> = { count: 99n };
      circular['self'] = circular;
      expect(() => log.warn('check', circular)).not.toThrow();
      expect(warnSpy).toHaveBeenCalledTimes(1);
    } finally {
      warnSpy.mockRestore();
    }
  });
});

describe('consumer-only createTxBus (optional outbox)', () => {
  it('supports subscribe() without an outbox and throws MISSING_OUTBOX_STORE on publish/relay calls', async () => {
    const subscribedTopics: string[] = [];
    const stubBroker: MessageBrokerAdapter = {
      name: 'stub',
      capabilities: {
        nativeRetries: false,
        nativeDlq: false,
        priorityQueues: false,
        orderedPartitions: false,
        visibilityExtension: false,
        delayedDelivery: false,
        replayable: false,
      },
      async publish() {},
      async subscribe(topic) {
        subscribedTopics.push(topic);
        return { async stop() {} };
      },
    };

    const bus = createTxBus({
      brokers: { notify: stubBroker },
      routes: { 'notify.#': 'notify' },
    });

    const handle = await bus.subscribe('notify.vip', async () => {});
    expect(subscribedTopics).toEqual(['notify.vip']);
    await handle.stop();

    await expect(
      bus.enqueueInTx({}, { destination: 'notify.vip', payload: { ok: true } }),
    ).rejects.toThrowError(TxBusError);
    expect(() => bus.createRelay()).toThrowError(TxBusError);
    await bus.close();
  });
});
