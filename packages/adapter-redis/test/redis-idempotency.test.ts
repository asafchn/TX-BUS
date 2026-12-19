import { describe, expect, it } from 'vitest';
import {
  createHttpIdempotencyGuard,
  createIdempotencyMiddleware,
  IdempotencyConflictError,
  type IncomingMessage,
} from '@txbus/core';
import {
  ACQUIRE_IF_ABSENT_LUA,
  adaptNodeRedis,
  COMPLETE_IF_FENCED_LUA,
  EXTEND_LEASE_IF_FENCED_LUA,
  redisIdempotency,
  RedisIdempotencyStore,
  RELEASE_IF_FENCED_LUA,
  type NodeRedisLikeClient,
  type RedisLikeClient,
} from '../src/index.js';

interface Entry {
  value: string;
  expiresAtMs: number;
}

/**
 * Faithful in-memory Redis + Lua script evaluator test double with controllable clock
 * and strict validation of Lua TTL guards.
 */
class FakeRedisClient implements RedisLikeClient {
  nowMs = 1_700_000_000_000;
  private readonly store = new Map<string, Entry>();
  readonly calls: Array<{ op: 'get' | 'set' | 'eval'; key: string }> = [];

  private readLive(key: string): Entry | null {
    const entry = this.store.get(key);
    if (!entry) {
      return null;
    }
    if (this.nowMs >= entry.expiresAtMs) {
      this.store.delete(key);
      return null;
    }
    return entry;
  }

  readRawEntry(key: string): string | null {
    return this.readLive(key)?.value ?? null;
  }

  private assertValidLuaTtl(rawTtl: unknown): number {
    const ttl = Number(rawTtl);
    if (!Number.isFinite(ttl) || ttl < 1 || ttl !== Math.floor(ttl)) {
      throw new Error('ERR invalid TTL: must be a positive integer');
    }
    return ttl;
  }

  async get(key: string): Promise<string | null> {
    this.calls.push({ op: 'get', key });
    return this.readLive(key)?.value ?? null;
  }

  async set(
    key: string,
    value: string,
    _exMode: 'EX',
    ttlSeconds: number,
    _nxMode: 'NX',
  ): Promise<string | null> {
    this.calls.push({ op: 'set', key });
    const existing = this.readLive(key);
    if (existing !== null) {
      return null;
    }
    this.store.set(key, {
      value,
      expiresAtMs: this.nowMs + ttlSeconds * 1000,
    });
    return 'OK';
  }

  async eval(
    script: string,
    numKeys: number,
    ...args: Array<string | number>
  ): Promise<unknown> {
    if (numKeys !== 1) {
      throw new Error(`Expected numKeys=1, got ${numKeys}`);
    }
    const key = String(args[0]);
    this.calls.push({ op: 'eval', key });

    if (script === ACQUIRE_IF_ABSENT_LUA) {
      const payload = String(args[1]);
      const ttl = this.assertValidLuaTtl(args[2]);
      const existing = this.readLive(key);
      if (existing === null) {
        this.store.set(key, {
          value: payload,
          expiresAtMs: this.nowMs + ttl * 1000,
        });
        return ['ACQUIRED'];
      }
      return ['EXISTING', existing.value];
    }

    if (script === COMPLETE_IF_FENCED_LUA) {
      const fenceToken = String(args[1]);
      const ttl = this.assertValidLuaTtl(args[2]);
      const nextPayload = String(args[3]);
      const entry = this.readLive(key);
      if (!entry) {
        return 0;
      }
      const decoded = JSON.parse(entry.value) as {
        fenceToken?: unknown;
        status?: unknown;
        ownerId?: unknown;
        createdAt?: unknown;
      };
      if (decoded.fenceToken !== fenceToken || decoded.status !== 'IN_PROGRESS') {
        return 0;
      }

      let extra = '';
      if (decoded.ownerId !== undefined && decoded.ownerId !== null) {
        extra += `,"ownerId":${JSON.stringify(String(decoded.ownerId))}`;
      }
      if (decoded.createdAt !== undefined && decoded.createdAt !== null) {
        extra += `,"createdAt":${JSON.stringify(String(decoded.createdAt))}`;
      }
      const finalPayload =
        extra.length > 0 && nextPayload.endsWith('}')
          ? `${nextPayload.slice(0, -1)}${extra}}`
          : nextPayload;

      this.store.set(key, {
        value: finalPayload,
        expiresAtMs: this.nowMs + ttl * 1000,
      });
      return 1;
    }

    if (script === RELEASE_IF_FENCED_LUA) {
      const fenceToken = String(args[1]);
      const entry = this.readLive(key);
      if (!entry) {
        return 0;
      }
      const decoded = JSON.parse(entry.value) as { fenceToken?: unknown; status?: unknown };
      if (decoded.fenceToken !== fenceToken || decoded.status !== 'IN_PROGRESS') {
        return 0;
      }
      this.store.delete(key);
      return 1;
    }

    if (script === EXTEND_LEASE_IF_FENCED_LUA) {
      const fenceToken = String(args[1]);
      const ttl = this.assertValidLuaTtl(args[2]);
      const entry = this.readLive(key);
      if (!entry) {
        return 0;
      }
      const decoded = JSON.parse(entry.value) as { fenceToken?: unknown; status?: unknown };
      if (decoded.fenceToken !== fenceToken || decoded.status !== 'IN_PROGRESS') {
        return 0;
      }
      entry.expiresAtMs = this.nowMs + ttl * 1000;
      return 1;
    }

    throw new Error(`Unexpected Lua script: ${script}`);
  }
}

describe('@txbus/adapter-redis RedisIdempotencyStore', () => {
  it('acquires atomically in a single Lua RTT, detects conflicts, and preserves ownerId/createdAt on complete', async () => {
    const redis = new FakeRedisClient();
    const store = new RedisIdempotencyStore(redis, { keyPrefix: 'pay:idem:' });

    const acq = await store.acquire('order-100', 30, 'worker-1');
    expect(acq.status).toBe('ACQUIRED');
    if (acq.status !== 'ACQUIRED') throw new Error('expected ACQUIRED');

    // Single atomic eval RTT: no separate SET/GET calls!
    expect(redis.calls).toEqual([{ op: 'eval', key: 'pay:idem:order-100' }]);

    // Concurrent acquire returns IN_PROGRESS in 1 RTT
    expect(await store.acquire('order-100', 30, 'worker-2')).toEqual({
      status: 'IN_PROGRESS',
    });
    expect(redis.calls).toHaveLength(2);

    // Wrong fence token is rejected by Lua scripts
    await store.complete('order-100', 'stale-token', 60, { bad: true });
    await store.release('order-100', 'stale-token');
    expect(await store.extendLease('order-100', 'stale-token', 60)).toBe(false);
    expect((await store.get('order-100'))?.status).toBe('IN_PROGRESS');

    // Correct token completes, preserves ownerId/createdAt, and keeps exact JSON types
    await store.complete('order-100', acq.fenceToken, 120, {
      chargeId: 'ch_999',
      emptyArr: [],
      emptyObj: {},
      zero: 0,
      strNum: '12345',
    });

    const rawStored = JSON.parse(redis.readRawEntry('pay:idem:order-100')!) as Record<
      string,
      unknown
    >;
    expect(rawStored.ownerId).toBe('worker-1');
    expect(typeof rawStored.createdAt).toBe('string');

    const replay = await store.acquire<{
      chargeId: string;
      emptyArr: unknown[];
      emptyObj: Record<string, unknown>;
      zero: number;
      strNum: string;
    }>('order-100', 30);
    expect(replay).toEqual({
      status: 'COMPLETED',
      result: {
        chargeId: 'ch_999',
        emptyArr: [],
        emptyObj: {},
        zero: 0,
        strNum: '12345',
      },
    });
  });

  it('rejects non-positive/non-finite TTLs in TypeScript AND in Lua script guards', async () => {
    const redis = new FakeRedisClient();
    const store = redisIdempotency(redis);

    for (const badTtl of [0, -5, 0.5, Number.NaN, Number.POSITIVE_INFINITY]) {
      await expect(store.acquire('k', badTtl)).rejects.toThrow(RangeError);
      await expect(store.complete('k', 'tok', badTtl)).rejects.toThrow(RangeError);
      await expect(store.extendLease('k', 'tok', badTtl)).rejects.toThrow(RangeError);
    }

    // Verify the Lua scripts themselves also contain explicit TTL validation guards
    expect(ACQUIRE_IF_ABSENT_LUA).toContain('ERR invalid TTL');
    expect(COMPLETE_IF_FENCED_LUA).toContain('ERR invalid TTL');
    expect(EXTEND_LEASE_IF_FENCED_LUA).toContain('ERR invalid TTL');

    await expect(
      redis.eval(ACQUIRE_IF_ABSENT_LUA, 1, 'k', '{}', 0),
    ).rejects.toThrow(/ERR invalid TTL/);
    await expect(
      redis.eval(COMPLETE_IF_FENCED_LUA, 1, 'k', 'tok', -1, '{}'),
    ).rejects.toThrow(/ERR invalid TTL/);
    await expect(
      redis.eval(EXTEND_LEASE_IF_FENCED_LUA, 1, 'k', 'tok', 1.5),
    ).rejects.toThrow(/ERR invalid TTL/);
  });

  it('releases IN_PROGRESS leases on failure and isolates zombie workers after TTL expiry', async () => {
    const redis = new FakeRedisClient();
    const store = redisIdempotency(redis);

    const acq1 = await store.acquire('payout-1', 10);
    if (acq1.status !== 'ACQUIRED') throw new Error('expected ACQUIRED');

    await store.release('payout-1', acq1.fenceToken);
    expect(await store.get('payout-1')).toBeNull();

    const workerA = await store.acquire('payout-1', 5, 'worker-a');
    if (workerA.status !== 'ACQUIRED') throw new Error('expected ACQUIRED');

    redis.nowMs += 6_000;
    const workerB = await store.acquire('payout-1', 10, 'worker-b');
    expect(workerB.status).toBe('ACQUIRED');
    if (workerB.status !== 'ACQUIRED') throw new Error('expected ACQUIRED');
    expect(workerB.fenceToken).not.toBe(workerA.fenceToken);

    // Zombie Worker A cannot complete, release, or extend Worker B's lease
    await store.complete('payout-1', workerA.fenceToken, 60, { corrupted: true });
    await store.release('payout-1', workerA.fenceToken);
    expect(await store.extendLease('payout-1', workerA.fenceToken, 60)).toBe(false);
    expect((await store.get('payout-1'))?.status).toBe('IN_PROGRESS');

    expect(await store.extendLease('payout-1', workerB.fenceToken, 20)).toBe(true);
    redis.nowMs += 12_000;
    expect((await store.get('payout-1'))?.status).toBe('IN_PROGRESS');

    await store.complete('payout-1', workerB.fenceToken, 60, { paid: true });
    expect(await store.acquire('payout-1', 10)).toEqual({
      status: 'COMPLETED',
      result: { paid: true },
    });
  });

  it('adapts node-redis v4 clients via adaptNodeRedis with ACQUIRE_IF_ABSENT_LUA and @txbus/core guards', async () => {
    const backing = new FakeRedisClient();
    const calls: string[] = [];

    const nodeRedisClient: NodeRedisLikeClient = {
      async get(key) {
        calls.push(`get:${key}`);
        return backing.get(key);
      },
      async set(key, value, options) {
        calls.push(`set:${key}:NX=${String(options?.NX)}:EX=${String(options?.EX)}`);
        return backing.set(key, value, 'EX', options?.EX ?? 1, 'NX');
      },
      async eval(script, options) {
        calls.push(`eval:keys=${options.keys.join(',')}:args=${options.arguments.length}`);
        return backing.eval(script, options.keys.length, ...options.keys, ...options.arguments);
      },
    };

    const adapted = adaptNodeRedis(nodeRedisClient);
    const store = redisIdempotency(adapted);

    const guard = createHttpIdempotencyGuard(store, { ttlSeconds: 60 });
    let executions = 0;

    const r1 = await guard.execute('req-1', async () => {
      executions += 1;
      return { status: 'charged', total: 500 };
    });
    const r2 = await guard.execute('req-1', async () => {
      executions += 1;
      return { status: 'charged', total: 500 };
    });

    expect(executions).toBe(1);
    expect(r1).toEqual({ replayed: false, result: { status: 'charged', total: 500 } });
    expect(r2).toEqual({ replayed: true, result: { status: 'charged', total: 500 } });
    expect(calls.some((c) => c === 'eval:keys=txbus:idem:http:req-1:args=2')).toBe(true);
    expect(calls.some((c) => c === 'eval:keys=txbus:idem:http:req-1:args=3')).toBe(true);

    let handled = 0;
    const mw = createIdempotencyMiddleware(store, { ttlSeconds: 60 });
    const handler = mw(async () => {
      handled += 1;
    });

    const msg: IncomingMessage = {
      id: 'm-1',
      destination: 'orders.created',
      payload: {},
      rawPayload: '{}',
      headers: {},
      idempotencyKey: 'idem-msg-1',
      attempt: 1,
      timestamp: new Date(),
      brokerName: 'kafka',
    };
    const ctx = { signal: new AbortController().signal, brokerName: 'kafka' };

    await handler(msg, ctx);
    await handler(msg, ctx);
    expect(handled).toBe(1);

    await store.acquire('idem-msg-2', 30);
    await expect(handler({ ...msg, idempotencyKey: 'idem-msg-2' }, ctx)).rejects.toBeInstanceOf(
      IdempotencyConflictError,
    );
  });
});
