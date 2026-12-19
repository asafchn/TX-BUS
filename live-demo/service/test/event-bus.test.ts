import { EventEmitter } from 'node:events';
import type { IncomingMessage, ServerResponse } from 'node:http';
import { afterEach, describe, expect, it, vi } from 'vitest';
import { EventBus } from '../src/event-bus.js';
import type { DemoState } from '../src/types.js';

class MockReq extends EventEmitter {}

class MockRes extends EventEmitter {
  statusCode = 0;
  headers: Record<string, string> = {};
  chunks: string[] = [];
  writableEnded = false;

  writeHead(statusCode: number, headers: Record<string, string>): this {
    this.statusCode = statusCode;
    this.headers = headers;
    return this;
  }

  write(chunk: string): boolean {
    this.chunks.push(chunk);
    return true;
  }

  end(): this {
    this.writableEnded = true;
    return this;
  }
}

function makeInitialState(): DemoState {
  return {
    mode: 'optimal',
    redisEnabled: true,
    armedCrashes: [],
    metrics: {
      orders: 0,
      stripeCents: 0,
      stripeApiCalls: 0,
      stripeCharges: 0,
      deduped: 0,
      dlq: 0,
      lost: 0,
      notifications: 0,
      analyticsEvents: 0,
      stripe: 0,
      dedup: 0,
      notify: 0,
      analytics: 0,
    },
    dlqItems: [],
    ready: {
      postgres: true,
      redis: true,
      kafka: true,
      sqs: true,
      rabbitmq: true,
    },
    infra: { pg: true, redis: true, kafka: true, sqs: true, rmq: true },
    inFlight: false,
  };
}

describe('EventBus', () => {
  afterEach(() => {
    vi.useRealTimers();
  });

  it('sends SSE headers, initial state, flow/node/state events, and keepalive comments', () => {
    vi.useFakeTimers();
    const bus = new EventBus({ keepaliveIntervalMs: 15_000 });
    const req = new MockReq();
    const res = new MockRes();
    const state = makeInitialState();

    bus.addClient(req as unknown as IncomingMessage, res as unknown as ServerResponse, state);

    expect(bus.clientCount).toBe(1);
    expect(res.statusCode).toBe(200);
    expect(res.headers['Content-Type']).toContain('text/event-stream');
    expect(res.headers['Access-Control-Allow-Origin']).toBe('*');

    bus.emitFlow('client', 'api', 'VIP Order', 'ok');
    bus.emitNode('worker', 'crash', 'Boom');
    bus.emitState({ ...state, redisEnabled: false });

    vi.advanceTimersByTime(15_000);

    const fullOutput = res.chunks.join('');
    expect(fullOutput).toContain(': connected\n\n');
    expect(fullOutput).toContain('"type":"state"');
    expect(fullOutput).toContain('"type":"flow","from":"client","to":"api","label":"VIP Order","color":"ok"');
    expect(fullOutput).toContain('"type":"node","id":"worker","status":"crash","message":"Boom"');
    expect(fullOutput).toContain('"redisEnabled":false');
    expect(fullOutput).toContain(': keepalive\n\n');

    bus.close();
    expect(bus.clientCount).toBe(0);
    expect(res.writableEnded).toBe(true);
  });

  it('removes clients cleanly on disconnect with zero timer or client leaks', () => {
    vi.useFakeTimers();
    const bus = new EventBus({ keepaliveIntervalMs: 1000 });

    const req1 = new MockReq();
    const res1 = new MockRes();
    const req2 = new MockReq();
    const res2 = new MockRes();

    bus.addClient(
      req1 as unknown as IncomingMessage,
      res1 as unknown as ServerResponse,
      makeInitialState(),
    );
    bus.addClient(
      req2 as unknown as IncomingMessage,
      res2 as unknown as ServerResponse,
      makeInitialState(),
    );
    expect(bus.clientCount).toBe(2);

    req1.emit('close');
    expect(bus.clientCount).toBe(1);

    const countBeforeEmit = res1.chunks.length;
    bus.emitFlow('api', 'db', 'Order tx', 'ok');
    expect(res1.chunks.length).toBe(countBeforeEmit);
    expect(res2.chunks.join('')).toContain('"from":"api","to":"db"');

    res2.emit('close');
    expect(bus.clientCount).toBe(0);

    vi.advanceTimersByTime(5000);
    expect(res1.chunks.length).toBe(countBeforeEmit);
  });
});
