import { randomUUID } from 'node:crypto';
import type { AddressInfo } from 'node:net';
import type { IdempotencyAcquireResult, IdempotencyStore } from '@txbus/core';
import { afterEach, describe, expect, it } from 'vitest';
import {
  signHmacSha256,
  SlidingWindowRateLimiter,
  SwitchableIdempotencyStore,
  verifyHmacSha256,
} from '../src/engine.js';
import { EventBus } from '../src/event-bus.js';
import { createDemoServer, type DemoEngineLike } from '../src/server.js';
import {
  normalizeCrashPoint,
  VALID_CRASH_POINTS,
  type ConfigUpdateInput,
  type DemoState,
  type TransactionResult,
} from '../src/types.js';

class InMemoryIdemStore implements IdempotencyStore {
  readonly records = new Map<
    string,
    { status: 'IN_PROGRESS' | 'COMPLETED'; fenceToken: string; result?: unknown }
  >();
  acquireCount = 0;

  async acquire<TResult = unknown>(key: string): Promise<IdempotencyAcquireResult<TResult>> {
    this.acquireCount += 1;
    const existing = this.records.get(key);
    if (existing) {
      return existing.status === 'COMPLETED'
        ? { status: 'COMPLETED', result: existing.result as TResult }
        : { status: 'IN_PROGRESS' };
    }
    const fenceToken = randomUUID();
    this.records.set(key, { status: 'IN_PROGRESS', fenceToken });
    return { status: 'ACQUIRED', fenceToken };
  }

  async complete<TResult = unknown>(
    key: string,
    fenceToken: string,
    _ttlSeconds: number,
    result?: TResult,
  ): Promise<void> {
    const existing = this.records.get(key);
    if (existing && existing.fenceToken === fenceToken) {
      this.records.set(key, { status: 'COMPLETED', fenceToken, result });
    }
  }

  async release(key: string, fenceToken: string): Promise<void> {
    const existing = this.records.get(key);
    if (existing && existing.fenceToken === fenceToken && existing.status === 'IN_PROGRESS') {
      this.records.delete(key);
    }
  }

  async extendLease(key: string, fenceToken: string): Promise<boolean> {
    const existing = this.records.get(key);
    return Boolean(existing && existing.fenceToken === fenceToken && existing.status === 'IN_PROGRESS');
  }

  async get<TResult = unknown>(
    key: string,
  ): Promise<{ status: 'IN_PROGRESS' | 'COMPLETED'; result?: TResult } | null> {
    const existing = this.records.get(key);
    if (!existing) {
      return null;
    }
    return { status: existing.status, result: existing.result as TResult };
  }
}

function createFakeEngine(eventBus: EventBus): DemoEngineLike {
  let state: DemoState = {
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
      fraudChecks: 0,
      fulfilled: 0,
      securityBlocked: 0,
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

  return {
    getState: () => state,
    updateConfig(input: ConfigUpdateInput): DemoState {
      if (input.mode !== undefined) {
        if (!['sqs', 'kafka', 'rabbitmq', 'optimal'].includes(input.mode)) {
          throw new Error(`Invalid mode "${String(input.mode)}"`);
        }
        state = { ...state, mode: input.mode };
      }
      if (input.redisEnabled !== undefined) {
        state = { ...state, redisEnabled: input.redisEnabled };
      }
      if (input.armedCrashes !== undefined) {
        for (const c of input.armedCrashes) {
          if (!normalizeCrashPoint(String(c))) {
            throw new Error(`Invalid crash point "${String(c)}"`);
          }
        }
        state = { ...state, armedCrashes: [...input.armedCrashes] };
      }
      eventBus.emitState(state);
      return state;
    },
    async triggerTransaction(input): Promise<TransactionResult> {
      const amountCents = input?.amountCents ?? 14999;
      const tier = input?.tier ?? 'vip';
      state = {
        ...state,
        metrics: {
          ...state.metrics,
          orders: state.metrics.orders + 1,
          stripeCents: state.metrics.stripeCents + amountCents,
          stripe: (state.metrics.stripeCents + amountCents) / 100,
          stripeApiCalls: state.metrics.stripeApiCalls + 1,
          stripeCharges: state.metrics.stripeCharges + 1,
        },
      };
      eventBus.emitFlow('client', 'api', 'VIP Order', 'ok');
      eventBus.emitState(state);
      return {
        orderId: 'ord-test-1',
        idempotencyKey: 'order-ord-test-1',
        amountCents,
        tier,
        outboxEventId: 'evt-test-1',
        replayedHttp: false,
        apiRetried: false,
        state,
      };
    },
    async replayDlq() {
      state = {
        ...state,
        armedCrashes: state.armedCrashes.filter((c) => c !== 'down'),
        dlqItems: [],
        metrics: { ...state.metrics, dlq: 0 },
      };
      eventBus.emitFlow('dlq', 'db', 'Replay x1', 'opt');
      eventBus.emitState(state);
      return { replayedCount: 1, state };
    },
    async reset() {
      state = {
        ...state,
        armedCrashes: [],
        dlqItems: [],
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
          fraudChecks: 0,
          fulfilled: 0,
          securityBlocked: 0,
          stripe: 0,
          dedup: 0,
          notify: 0,
          analytics: 0,
        },
      };
      eventBus.emitState(state);
      return state;
    },
  };
}

describe('SwitchableIdempotencyStore', () => {
  it('switches live between Redis and Postgres stores while pinning in-flight leases', async () => {
    const redisStore = new InMemoryIdemStore();
    const pgStore = new InMemoryIdemStore();
    let redisEnabled = true;

    const store = new SwitchableIdempotencyStore(redisStore, pgStore, () => redisEnabled);

    // Acquire while Redis is enabled
    const acq1 = await store.acquire('k1', 60);
    expect(acq1.status).toBe('ACQUIRED');
    expect(redisStore.acquireCount).toBe(1);
    expect(pgStore.acquireCount).toBe(0);

    // Toggle Redis OFF mid-flight: k1's extendLease + complete MUST still target Redis!
    redisEnabled = false;
    if (acq1.status === 'ACQUIRED') {
      expect(await store.extendLease('k1', acq1.fenceToken, 60)).toBe(true);
      await store.complete('k1', acq1.fenceToken, 3600, { ok: true });
    }
    expect(await redisStore.get('k1')).toEqual({ status: 'COMPLETED', result: { ok: true } });
    expect(await pgStore.get('k1')).toBeNull();

    // New key while Redis is OFF goes to Postgres fallback
    const acq2 = await store.acquire('k2', 60);
    expect(acq2.status).toBe('ACQUIRED');
    expect(pgStore.acquireCount).toBe(1);
    if (acq2.status === 'ACQUIRED') {
      await store.complete('k2', acq2.fenceToken, 3600, { fallback: true });
    }
    expect(await pgStore.get('k2')).toEqual({
      status: 'COMPLETED',
      result: { fallback: true },
    });
  });
});

describe('createDemoServer HTTP + SSE endpoints', () => {
  const cleanups: Array<() => Promise<void>> = [];

  afterEach(async () => {
    while (cleanups.length > 0) {
      const fn = cleanups.pop();
      if (fn) {
        await fn();
      }
    }
  });

  async function startTestServer(): Promise<{
    baseUrl: string;
    eventBus: EventBus;
    engine: DemoEngineLike;
  }> {
    const eventBus = new EventBus({ keepaliveIntervalMs: 60_000 });
    const engine = createFakeEngine(eventBus);
    const server = createDemoServer(engine, eventBus);

    await new Promise<void>((resolve) => {
      server.listen(0, '127.0.0.1', () => resolve());
    });

    const address = server.address() as AddressInfo;
    const baseUrl = `http://127.0.0.1:${address.port}`;

    cleanups.push(async () => {
      eventBus.close();
      await new Promise<void>((resolve) => server.close(() => resolve()));
    });

    return { baseUrl, eventBus, engine };
  }

  it('serves health, CORS preflight, state, config validation, transactions, replay, and reset', async () => {
    const { baseUrl } = await startTestServer();

    const preflight = await fetch(`${baseUrl}/api/transactions`, { method: 'OPTIONS' });
    expect(preflight.status).toBe(204);
    expect(preflight.headers.get('access-control-allow-origin')).toBe('*');

    const health = await fetch(`${baseUrl}/api/health`);
    expect(health.status).toBe(200);
    expect(await health.json()).toEqual({ ok: true });

    const initialStateRes = await fetch(`${baseUrl}/api/state`);
    expect(initialStateRes.status).toBe(200);
    const initialState = (await initialStateRes.json()) as DemoState;
    expect(initialState.mode).toBe('optimal');
    expect(initialState.redisEnabled).toBe(true);

    // Valid config update
    const cfgRes = await fetch(`${baseUrl}/api/config`, {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({
        mode: 'kafka',
        redisEnabled: false,
        armedCrashes: ['relay', 'down'],
      }),
    });
    expect(cfgRes.status).toBe(200);
    const updatedState = (await cfgRes.json()) as DemoState;
    expect(updatedState.mode).toBe('kafka');
    expect(updatedState.redisEnabled).toBe(false);
    expect(updatedState.armedCrashes).toEqual(['relay', 'down']);

    // Invalid config mode -> 400
    const badMode = await fetch(`${baseUrl}/api/config`, {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({ mode: 'nats' }),
    });
    expect(badMode.status).toBe(400);

    // Invalid crash point -> 400
    const badCrash = await fetch(`${baseUrl}/api/config`, {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({ armedCrashes: ['bogus'] }),
    });
    expect(badCrash.status).toBe(400);

    // Trigger transaction
    const txRes = await fetch(`${baseUrl}/api/transactions`, {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({ amountCents: 25000, tier: 'standard' }),
    });
    expect(txRes.status).toBe(200);
    const txBody = (await txRes.json()) as TransactionResult;
    expect(txBody.amountCents).toBe(25000);
    expect(txBody.tier).toBe('standard');
    expect(txBody.state.metrics.orders).toBe(1);
    expect(txBody.state.metrics.stripeCents).toBe(25000);

    // Replay DLQ
    const replayRes = await fetch(`${baseUrl}/api/dlq/replay`, { method: 'POST' });
    expect(replayRes.status).toBe(200);
    const replayBody = (await replayRes.json()) as { replayedCount: number; state: DemoState };
    expect(replayBody.replayedCount).toBe(1);
    expect(replayBody.state.armedCrashes).not.toContain('down');

    // Reset
    const resetRes = await fetch(`${baseUrl}/api/reset`, { method: 'POST' });
    expect(resetRes.status).toBe(200);
    const resetState = (await resetRes.json()) as DemoState;
    expect(resetState.metrics.orders).toBe(0);
    expect(resetState.metrics.stripeCents).toBe(0);

    // Unknown route -> 404
    const notFound = await fetch(`${baseUrl}/api/unknown`);
    expect(notFound.status).toBe(404);
  });

  it('streams live SSE events from GET /api/events and cleans up on client abort', async () => {
    const { baseUrl, eventBus } = await startTestServer();
    const controller = new AbortController();

    const sseRes = await fetch(`${baseUrl}/api/events`, { signal: controller.signal });
    expect(sseRes.status).toBe(200);
    expect(sseRes.headers.get('content-type')).toContain('text/event-stream');
    expect(sseRes.body).not.toBeNull();

    const reader = sseRes.body!.getReader();
    const decoder = new TextDecoder();
    let collected = '';

    // Read initial state event
    while (!collected.includes('"type":"state"')) {
      const { value, done } = await reader.read();
      if (done) {
        break;
      }
      collected += decoder.decode(value, { stream: true });
    }
    expect(collected).toContain(': connected');
    expect(collected).toContain('"mode":"optimal"');
    expect(eventBus.clientCount).toBe(1);

    // Trigger a transaction and assert SSE receives live flow + state events
    await fetch(`${baseUrl}/api/transactions`, {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({}),
    });

    while (!collected.includes('"type":"flow"')) {
      const { value, done } = await reader.read();
      if (done) {
        break;
      }
      collected += decoder.decode(value, { stream: true });
    }
    expect(collected).toContain('"from":"client","to":"api"');

    controller.abort();
    await reader.cancel().catch(() => {});

    // Allow close event to propagate on server socket
    await new Promise((resolve) => setTimeout(resolve, 50));
    expect(eventBus.clientCount).toBe(0);
  });
});

describe('Security HMAC-SHA256, sliding-window rate limiter, and crash points', () => {
  it('signs and verifies HMAC-SHA256 payloads with constant-time comparison', () => {
    const payload = 'order-ord-1234:ord-1234:14999:vip';
    const secret = 'test-hmac-secret';
    const sig = signHmacSha256(payload, secret);

    expect(verifyHmacSha256(payload, sig, secret)).toBe(true);
    expect(verifyHmacSha256(payload, sig, 'wrong-secret')).toBe(false);
    expect(verifyHmacSha256(`${payload}:tampered`, sig, secret)).toBe(false);
    expect(verifyHmacSha256(payload, 'not-valid-hex', secret)).toBe(false);
  });

  it('enforces sliding-window rate limits in memory and falls back when Redis errors', async () => {
    const limiter = new SlidingWindowRateLimiter(1000, 2);

    const r1 = await limiter.check('client-orders', null, 1000);
    const r2 = await limiter.check('client-orders', null, 1200);
    const r3 = await limiter.check('client-orders', null, 1500);
    expect(r1.allowed).toBe(true);
    expect(r2.allowed).toBe(true);
    expect(r3.allowed).toBe(false);
    expect(r3.count).toBe(3);

    // After window slides past first entries
    const r4 = await limiter.check('client-orders', null, 2600);
    expect(r4.allowed).toBe(true);
    expect(r4.count).toBe(1);

    // Fallback when Redis throws
    const brokenRedis = {
      async zremrangebyscore(): Promise<number> {
        throw new Error('Redis down');
      },
      async zadd(): Promise<number> {
        return 1;
      },
      async zcard(): Promise<number> {
        return 1;
      },
      async pexpire(): Promise<number> {
        return 1;
      },
    };
    const r5 = await limiter.check('client-orders', brokenRedis, 2700);
    expect(r5.allowed).toBe(true);
    expect(r5.count).toBe(2);
  });

  it('validates all 13 granular crash points including security and fraud stages', () => {
    expect(VALID_CRASH_POINTS.size).toBe(13);
    expect(normalizeCrashPoint('security:rate_limit')).toBe('security:rate_limit');
    expect(normalizeCrashPoint('security:invalid_sig')).toBe('security:invalid_sig');
    expect(normalizeCrashPoint('fraud:timeout')).toBe('fraud:timeout');
    expect(normalizeCrashPoint('fraud:high_risk')).toBe('fraud:high_risk');
    expect(normalizeCrashPoint('security')).toBe('security:rate_limit');
    expect(normalizeCrashPoint('fraud')).toBe('fraud:timeout');
    expect(normalizeCrashPoint('unknown:point')).toBeNull();
  });
});
