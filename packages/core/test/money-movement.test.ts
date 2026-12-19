import { describe, expect, it, vi } from 'vitest';
import {
  createHttpIdempotencyGuard,
  executeMoneyMovement,
  IdempotencyConflictError,
  NonRetryableError,
  type IdempotencyAcquireResult,
  type IdempotencyStore,
} from '../src/index.js';

class TestIdempotencyStore implements IdempotencyStore {
  private readonly store = new Map<
    string,
    { status: 'IN_PROGRESS' | 'COMPLETED'; fenceToken: string; result?: unknown }
  >();
  private seq = 0;
  readonly acquireCalls: Array<{ key: string; ttlSeconds: number }> = [];
  readonly completeCalls: Array<{ key: string; ttlSeconds: number }> = [];
  readonly releaseCalls: string[] = [];
  failNextComplete = false;

  async acquire<TResult = unknown>(
    key: string,
    ttlSeconds: number,
  ): Promise<IdempotencyAcquireResult<TResult>> {
    this.acquireCalls.push({ key, ttlSeconds });
    const existing = this.store.get(key);
    if (existing) {
      if (existing.status === 'COMPLETED') {
        return { status: 'COMPLETED', result: existing.result as TResult };
      }
      return { status: 'IN_PROGRESS' };
    }
    this.seq += 1;
    const fenceToken = `f-${this.seq}`;
    this.store.set(key, { status: 'IN_PROGRESS', fenceToken });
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
      throw new Error('Complete store failure');
    }
    const existing = this.store.get(key);
    if (!existing || existing.fenceToken !== fenceToken) {
      throw new Error('Fence mismatch');
    }
    this.store.set(key, { status: 'COMPLETED', fenceToken, result });
  }

  async release(key: string, fenceToken: string): Promise<void> {
    this.releaseCalls.push(key);
    const existing = this.store.get(key);
    if (existing && existing.fenceToken === fenceToken && existing.status === 'IN_PROGRESS') {
      this.store.delete(key);
    }
  }
}

describe('createHttpIdempotencyGuard', () => {
  it('uses leaseTtlSeconds on acquire, ttlSeconds on complete, and releases on failure', async () => {
    const store = new TestIdempotencyStore();
    const guard = createHttpIdempotencyGuard(store, {
      keyPrefix: 'orders:',
      leaseTtlSeconds: 30,
      ttlSeconds: 7200,
    });

    let count = 0;
    const first = await guard.execute('req-1', async () => {
      count += 1;
      return { orderId: 'o-1', total: 4200 };
    });
    expect(first).toEqual({ replayed: false, result: { orderId: 'o-1', total: 4200 } });
    expect(store.acquireCalls[0]).toEqual({ key: 'orders:req-1', ttlSeconds: 30 });
    expect(store.completeCalls[0]).toEqual({ key: 'orders:req-1', ttlSeconds: 7200 });

    const second = await guard.execute('req-1', async () => {
      count += 1;
      return { orderId: 'o-1', total: 9999 };
    });
    expect(second).toEqual({ replayed: true, result: { orderId: 'o-1', total: 4200 } });
    expect(count).toBe(1);

    // Failure releases lock so retry works
    await expect(
      guard.execute('req-fail', async () => {
        throw new Error('DB deadlock');
      }),
    ).rejects.toThrow('DB deadlock');

    const recovered = await guard.execute('req-fail', async () => ({ ok: true }));
    expect(recovered).toEqual({ replayed: false, result: { ok: true } });
  });

  it('does NOT call release() when work() succeeded and store.complete() threw', async () => {
    const store = new TestIdempotencyStore();
    store.failNextComplete = true;
    const guard = createHttpIdempotencyGuard(store);

    await expect(guard.execute('req-complete-fail', async () => ({ paid: true }))).rejects.toThrow(
      'Complete store failure',
    );
    expect(store.releaseCalls).toHaveLength(0);
    await expect(guard.execute('req-complete-fail', async () => ({ paid: true }))).rejects.toBeInstanceOf(
      IdempotencyConflictError,
    );
  });

  it('throws IdempotencyConflictError on concurrent in-flight duplicate', async () => {
    const store = new TestIdempotencyStore();
    const guard = createHttpIdempotencyGuard(store);

    let releaseFirst!: () => void;
    const firstDone = new Promise<void>((r) => {
      releaseFirst = r;
    });

    const p1 = guard.execute('concurrent-1', async () => {
      await firstDone;
      return 'done';
    });

    await expect(guard.execute('concurrent-1', async () => 'dup')).rejects.toBeInstanceOf(
      IdempotencyConflictError,
    );

    releaseFirst();
    expect(await p1).toEqual({ replayed: false, result: 'done' });
  });

  it('rejects empty idempotency key with NonRetryableError', async () => {
    const store = new TestIdempotencyStore();
    const guard = createHttpIdempotencyGuard(store);
    await expect(guard.execute('', async () => 'x')).rejects.toBeInstanceOf(NonRetryableError);
  });
});

describe('executeMoneyMovement', () => {
  it('survives crash after external charge before local DB commit without double-charging', async () => {
    const stripeCharges: Array<{ chargeId: string; key: string }> = [];
    const stripeIdempotencyCache = new Map<string, { chargeId: string }>();

    const localPayments = new Map<string, { orderId: string; chargeId: string }>();
    let crashOnce = true;

    const run = async () =>
      executeMoneyMovement<{ chargeId: string }, { orderId: string; chargeId: string }>({
        externalIdempotencyKey: 'charge-order-123',
        findExistingLocalRecord: async () => localPayments.get('order-123') ?? null,
        executeExternalEffect: async (idemKey) => {
          const cached = stripeIdempotencyCache.get(idemKey);
          if (cached) {
            return cached;
          }
          const created = { chargeId: `ch_${stripeCharges.length + 1}` };
          stripeCharges.push({ chargeId: created.chargeId, key: idemKey });
          stripeIdempotencyCache.set(idemKey, created);
          return created;
        },
        hooks: {
          onAfterExternalBeforeCommit: async () => {
            if (crashOnce) {
              crashOnce = false;
              throw new Error('Process crashed before DB commit');
            }
          },
        },
        commitInTransaction: async (external) => {
          const record = { orderId: 'order-123', chargeId: external.chargeId };
          localPayments.set('order-123', record);
          return record;
        },
      });

    await expect(run()).rejects.toThrow('Process crashed before DB commit');
    expect(stripeCharges).toHaveLength(1);
    expect(localPayments.size).toBe(0);

    const retryResult = await run();
    expect(retryResult).toEqual({
      status: 'EXECUTED',
      external: { chargeId: 'ch_1' },
      local: { orderId: 'order-123', chargeId: 'ch_1' },
      reconciledFromProvider: false,
    });
    expect(stripeCharges).toHaveLength(1);
    expect(localPayments.size).toBe(1);

    const thirdResult = await run();
    expect(thirdResult).toEqual({
      status: 'ALREADY_COMMITTED',
      local: { orderId: 'order-123', chargeId: 'ch_1' },
    });
    expect(stripeCharges).toHaveLength(1);
  });

  it('uses conservative 23h window and x-txbus-original-occurred-at header to prevent >23h double charge', async () => {
    const executeExternalEffect = vi.fn(async () => ({ chargeId: 'ch_new_double_charge' }));
    const reconcileExternalProvider = vi.fn(async (key: string) =>
      key === 'charge-order-stale' ? { chargeId: 'ch_original_from_yesterday' } : null,
    );

    const localDb = new Map<string, { chargeId: string }>();
    const now = new Date('2026-12-20T00:00:00.000Z');
    const exactly23hEarlier = new Date(now.getTime() - 23 * 60 * 60 * 1000).toISOString();
    // Even if replayed messageTimestamp is fresh, original occurred-at header must win!
    const freshReplayTimestamp = new Date(now.getTime() - 1000);

    const result = await executeMoneyMovement({
      externalIdempotencyKey: 'charge-order-stale',
      headers: { 'x-txbus-original-occurred-at': exactly23hEarlier },
      messageTimestamp: freshReplayTimestamp,
      now: () => now,
      findExistingLocalRecord: async () => localDb.get('order-stale') ?? null,
      executeExternalEffect,
      reconcileExternalProvider,
      commitInTransaction: async (ext) => {
        localDb.set('order-stale', ext);
        return ext;
      },
    });

    expect(reconcileExternalProvider).toHaveBeenCalledWith('charge-order-stale');
    expect(executeExternalEffect).not.toHaveBeenCalled();
    expect(result).toEqual({
      status: 'EXECUTED',
      external: { chargeId: 'ch_original_from_yesterday' },
      local: { chargeId: 'ch_original_from_yesterday' },
      reconciledFromProvider: true,
    });
  });

  it('fail-safe reconciles when age is unknown or x-txbus-replayed-from is set', async () => {
    const executeExternalEffect = vi.fn(async () => ({ chargeId: 'ch_fresh' }));
    const reconcileExternalProvider = vi.fn(async () => ({ chargeId: 'ch_reconciled' }));

    // Case 1: unknown age (no timestamp, no ageMs, no header)
    const r1 = await executeMoneyMovement({
      externalIdempotencyKey: 'k-unknown-age',
      findExistingLocalRecord: async () => null,
      executeExternalEffect,
      reconcileExternalProvider,
      commitInTransaction: async (ext) => ext,
    });
    expect(r1.status).toBe('EXECUTED');
    if (r1.status === 'EXECUTED') {
      expect(r1.reconciledFromProvider).toBe(true);
    }
    expect(executeExternalEffect).not.toHaveBeenCalled();

    // Case 2: fresh age (10s) BUT x-txbus-replayed-from header is present
    const r2 = await executeMoneyMovement({
      externalIdempotencyKey: 'k-replayed',
      messageAgeMs: 10_000,
      headers: { 'x-txbus-replayed-from': 'dlq-99' },
      findExistingLocalRecord: async () => null,
      executeExternalEffect,
      reconcileExternalProvider,
      commitInTransaction: async (ext) => ext,
    });
    expect(r2.status).toBe('EXECUTED');
    expect(reconcileExternalProvider).toHaveBeenCalledTimes(2);
    expect(executeExternalEffect).not.toHaveBeenCalled();
  });

  it('converts concurrent commitInTransaction unique violation into ALREADY_COMMITTED when local row exists', async () => {
    let localRow: { orderId: string; chargeId: string } | null = null;

    const result = await executeMoneyMovement({
      externalIdempotencyKey: 'race-1',
      messageAgeMs: 100,
      findExistingLocalRecord: async () => localRow,
      executeExternalEffect: async () => ({ chargeId: 'ch_race' }),
      commitInTransaction: async () => {
        // Simulate sibling worker committing right before us, causing unique constraint failure
        localRow = { orderId: 'o-race', chargeId: 'ch_race' };
        throw new Error('duplicate key value violates unique constraint');
      },
    });

    expect(result).toEqual({
      status: 'ALREADY_COMMITTED',
      local: { orderId: 'o-race', chargeId: 'ch_race' },
    });

    // If local row still does NOT exist, original commit error is rethrown
    await expect(
      executeMoneyMovement({
        externalIdempotencyKey: 'real-db-err',
        messageAgeMs: 100,
        findExistingLocalRecord: async () => null,
        executeExternalEffect: async () => ({ chargeId: 'ch_err' }),
        commitInTransaction: async () => {
          throw new Error('disk full');
        },
      }),
    ).rejects.toThrow('disk full');
  });
});
