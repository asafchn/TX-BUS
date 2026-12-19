import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import {
  DeadLetterReplayError,
  type DeadLetterStore,
  type IdempotencyStore,
  type NewDeadLetterEntry,
  type OutboxMessage,
  type OutboxStoreAdapter,
} from '@txbus/core';

export type MaybePromise<T> = T | Promise<T>;

export interface OutboxStoreContractContext<TTx> {
  outbox: OutboxStoreAdapter<TTx>;
  runInTx: <TResult>(fn: (tx: TTx) => Promise<TResult>) => Promise<TResult>;
  now?: () => number;
  advanceTime?: (ms: number) => MaybePromise<void>;
  cleanup?: () => MaybePromise<void>;
}

export type OutboxStoreContractFactory<TTx> =
  | OutboxStoreContractContext<TTx>
  | (() => MaybePromise<OutboxStoreContractContext<TTx>>);

export interface IdempotencyStoreContractContext {
  store: IdempotencyStore;
  advanceTime?: (ms: number) => MaybePromise<void>;
  cleanup?: () => MaybePromise<void>;
}

export type IdempotencyStoreContractFactory =
  | IdempotencyStoreContractContext
  | (() => MaybePromise<IdempotencyStoreContractContext>);

export interface DeadLetterStoreContractContext<TTx> {
  deadLetters: DeadLetterStore<TTx>;
  outbox: OutboxStoreAdapter<TTx>;
  runInTx: <TResult>(fn: (tx: TTx) => Promise<TResult>) => Promise<TResult>;
  now?: () => number;
  cleanup?: () => MaybePromise<void>;
}

export type DeadLetterStoreContractFactory<TTx> =
  | DeadLetterStoreContractContext<TTx>
  | (() => MaybePromise<DeadLetterStoreContractContext<TTx>>);

async function resolveContext<T>(factory: T | (() => MaybePromise<T>)): Promise<T> {
  if (typeof factory === 'function') {
    return await (factory as () => MaybePromise<T>)();
  }
  return factory;
}

function makeSampleOutboxMessage(
  id: string,
  destination = 'orders.created',
  nowMs = Date.now(),
  overrides: Partial<OutboxMessage> = {},
): OutboxMessage {
  return {
    id,
    destination,
    payload: { id, amount: 1000, nested: { currency: 'USD' } },
    headers: { 'x-correlation-id': `corr-${id}` },
    idempotencyKey: `idem-${id}`,
    attempts: 0,
    createdAt: new Date(nowMs),
    publishedAt: null,
    lockedBy: null,
    lockedUntil: null,
    lastError: null,
    ...overrides,
  };
}

/**
 * Verifies that an `OutboxStoreAdapter` satisfies `@txbus/core` transactional atomicity,
 * uncommitted-write isolation, concurrent `claimBatch` exclusivity, field round-trip fidelity,
 * owner-fenced completion/failure/dead-letter/release, retry backoff scheduling, and optional
 * `countPending` invariants.
 *
 * Uses pure `node:assert/strict` checks so it runs in Vitest, Jest, or `node:test`.
 */
export async function verifyOutboxStoreContract<TTx>(
  factory: OutboxStoreContractFactory<TTx>,
): Promise<void> {
  // 1. Transactional rollback leaves zero phantom outbox messages & uncommitted writes stay invisible
  {
    const ctx = await resolveContext(factory);
    try {
      const nowMs = ctx.now ? ctx.now() : Date.now();
      const phantomId = `phantom-${randomUUID()}`;

      await assert.rejects(
        ctx.runInTx(async (tx) => {
          await ctx.outbox.insertInTx(
            tx,
            makeSampleOutboxMessage(phantomId, 'orders.created', nowMs),
          );

          const uncommittedClaim = await ctx.outbox.claimBatch({
            limit: 100,
            workerId: 'uncommitted-observer',
            leaseDurationMs: 5000,
          });
          assert.equal(
            uncommittedClaim.some((m) => m.id === phantomId),
            false,
            'Uncommitted outbox insert must remain invisible to claimBatch before commit',
          );

          throw new Error('Simulated DB rollback');
        }),
        /Simulated DB rollback/,
      );

      const claimed = await ctx.outbox.claimBatch({
        limit: 100,
        workerId: 'contract-w1',
        leaseDurationMs: 5000,
      });
      assert.equal(
        claimed.some((m) => m.id === phantomId),
        false,
        'Rolled-back outbox insert must never be visible to claimBatch',
      );
    } finally {
      await ctx.cleanup?.();
    }
  }

  // 2. Commit visibility, field round-trip fidelity, limit, and concurrent claimBatch race
  {
    const ctx = await resolveContext(factory);
    try {
      const nowMs = ctx.now ? ctx.now() : Date.now();
      const richId = `rich-${randomUUID()}`;
      const richMsg = makeSampleOutboxMessage(richId, 'payments.capture', nowMs, {
        partitionKey: 'acct-42',
        priority: 7,
        idempotencyKey: `capture-42-${richId}`,
        correlationId: 'corr-42',
        causationId: 'cause-41',
        headers: { 'x-correlation-id': 'corr-42', 'x-tenant': 'acme' },
      });

      await ctx.runInTx(async (tx) => {
        await ctx.outbox.insertInTx(tx, richMsg);
      });

      const richClaimed = await ctx.outbox.claimBatch({
        limit: 10,
        workerId: 'fidelity-worker',
        leaseDurationMs: 5000,
      });
      const roundTripped = richClaimed.find((m) => m.id === richId);
      assert.ok(roundTripped, 'Committed message must be claimed');
      assert.equal(roundTripped.destination, 'payments.capture');
      assert.deepEqual(roundTripped.payload, richMsg.payload);
      assert.equal(roundTripped.headers['x-tenant'], 'acme');
      assert.equal(roundTripped.partitionKey, 'acct-42');
      assert.equal(roundTripped.priority, 7);
      assert.equal(roundTripped.idempotencyKey, richMsg.idempotencyKey);
      assert.equal(roundTripped.correlationId, 'corr-42');
      assert.equal(roundTripped.causationId, 'cause-41');
      await ctx.outbox.markPublished(richId, 'fidelity-worker');

      // Concurrent claimBatch race across two workers
      const ids = [
        `race-1-${randomUUID()}`,
        `race-2-${randomUUID()}`,
        `race-3-${randomUUID()}`,
        `race-4-${randomUUID()}`,
      ];
      await ctx.runInTx(async (tx) => {
        const messages = ids.map((id) => makeSampleOutboxMessage(id, 'orders.created', nowMs));
        if (ctx.outbox.insertBatchInTx) {
          await ctx.outbox.insertBatchInTx(tx, messages);
        } else {
          for (const msg of messages) {
            await ctx.outbox.insertInTx(tx, msg);
          }
        }
      });

      const [c1, c2] = await Promise.all([
        ctx.outbox.claimBatch({ limit: 2, workerId: 'race-w1', leaseDurationMs: 5000 }),
        ctx.outbox.claimBatch({ limit: 2, workerId: 'race-w2', leaseDurationMs: 5000 }),
      ]);

      const c1Ids = c1.filter((m) => ids.includes(m.id)).map((m) => m.id);
      const c2Ids = c2.filter((m) => ids.includes(m.id)).map((m) => m.id);
      const overlap = c1Ids.filter((id) => c2Ids.includes(id));

      assert.ok(c1.length <= 2, 'claimBatch must respect limit');
      assert.ok(c2.length <= 2, 'claimBatch must respect limit');
      assert.equal(overlap.length, 0, 'Concurrent claimBatch calls must yield disjoint rows');
      assert.equal(c1Ids.length + c2Ids.length, 4, 'All 4 rows must be claimed across workers');

      for (const id of c1Ids) {
        await ctx.outbox.markPublished(id, 'race-w1');
      }
      for (const id of c2Ids) {
        await ctx.outbox.markPublished(id, 'race-w2');
      }
    } finally {
      await ctx.cleanup?.();
    }
  }

  // 3. Lease expiration reclaim & owner fencing across markPublished / markFailed / moveToDeadLetter / releaseLease
  {
    const ctx = await resolveContext(factory);
    try {
      const nowMs = ctx.now ? ctx.now() : Date.now();
      const msgId = `fence-${randomUUID()}`;
      const leaseMs = ctx.advanceTime ? 1000 : 40;

      await ctx.runInTx(async (tx) => {
        await ctx.outbox.insertInTx(tx, makeSampleOutboxMessage(msgId, 'orders.created', nowMs));
      });

      const claimA = await ctx.outbox.claimBatch({
        limit: 10,
        workerId: 'worker-a',
        leaseDurationMs: leaseMs,
      });
      assert.ok(
        claimA.some((m) => m.id === msgId),
        'worker-a should claim freshly inserted message',
      );

      if (ctx.advanceTime) {
        await ctx.advanceTime(leaseMs + 50);
      } else {
        await new Promise<void>((r) => setTimeout(r, leaseMs + 30));
      }

      const claimB = await ctx.outbox.claimBatch({
        limit: 10,
        workerId: 'worker-b',
        leaseDurationMs: 5000,
      });
      assert.ok(
        claimB.some((m) => m.id === msgId),
        'worker-b should reclaim message once worker-a lease expires',
      );

      // Stale zombie worker-a calls all owner-fenced mutators -> none may affect worker-b's lease
      await ctx.outbox.markPublished(msgId, 'worker-a');
      await ctx.outbox.markFailed(msgId, 'worker-a', 'zombie-error', new Date(nowMs - 5_000));
      if (ctx.outbox.moveToDeadLetter) {
        await ctx.outbox.moveToDeadLetter(msgId, 'worker-a', 'zombie-dlq');
      }
      if (ctx.outbox.releaseLease) {
        await ctx.outbox.releaseLease(msgId, 'worker-a');
      }

      // Another worker must NOT be able to steal worker-b's active lease after stale releaseLease
      const stealAttempt = await ctx.outbox.claimBatch({
        limit: 10,
        workerId: 'worker-thief',
        leaseDurationMs: 5000,
      });
      assert.equal(
        stealAttempt.some((m) => m.id === msgId),
        false,
        'Stale releaseLease by worker-a must not release worker-b active lease',
      );

      // Verify message is still unpublished & owned by worker-b via skew-safe past nextAttemptAt
      const immediateRetryAt = new Date((ctx.now ? ctx.now() : Date.now()) - 5_000);
      await ctx.outbox.markFailed(msgId, 'worker-b', 'verify-still-unpublished', immediateRetryAt);

      const claimC = await ctx.outbox.claimBatch({
        limit: 10,
        workerId: 'worker-c',
        leaseDurationMs: 5000,
      });
      const reclaimed = claimC.find((m) => m.id === msgId);
      assert.ok(reclaimed, 'Message must remain unpublished after stale worker-a mutations');
      assert.ok(reclaimed.attempts >= 1);
      assert.equal(reclaimed.lastError, 'verify-still-unpublished');

      await ctx.outbox.markPublished(msgId, 'worker-c');
      const afterPublish = await ctx.outbox.claimBatch({
        limit: 10,
        workerId: 'worker-d',
        leaseDurationMs: 5000,
      });
      assert.equal(
        afterPublish.some((m) => m.id === msgId),
        false,
        'Published message must never be claimed again',
      );
    } finally {
      await ctx.cleanup?.();
    }
  }

  // 4. markFailed backoff scheduling & optional methods (releaseLease, moveToDeadLetter, countPending)
  {
    const ctx = await resolveContext(factory);
    try {
      const nowMs = ctx.now ? ctx.now() : Date.now();
      const backoffId = `backoff-${randomUUID()}`;
      const backoffMs = ctx.advanceTime ? 2000 : 50;

      await ctx.runInTx(async (tx) => {
        await ctx.outbox.insertInTx(tx, makeSampleOutboxMessage(backoffId, 'orders.created', nowMs));
      });

      if (ctx.outbox.countPending) {
        const pendingBefore = await ctx.outbox.countPending();
        assert.ok(pendingBefore >= 1, 'countPending should include newly committed row');
      }

      const claimed = await ctx.outbox.claimBatch({
        limit: 10,
        workerId: 'worker-1',
        leaseDurationMs: 5000,
      });
      assert.ok(claimed.some((m) => m.id === backoffId));

      const retryAt = new Date((ctx.now ? ctx.now() : Date.now()) + backoffMs);
      await ctx.outbox.markFailed(backoffId, 'worker-1', 'Transient 503', retryAt);

      const tooEarly = await ctx.outbox.claimBatch({
        limit: 10,
        workerId: 'worker-1',
        leaseDurationMs: 5000,
      });
      assert.equal(
        tooEarly.some((m) => m.id === backoffId),
        false,
        'markFailed with future nextAttemptAt must defer claimBatch until due',
      );

      if (ctx.advanceTime) {
        await ctx.advanceTime(backoffMs + 50);
      } else {
        await new Promise<void>((r) => setTimeout(r, backoffMs + 30));
      }

      const due = await ctx.outbox.claimBatch({
        limit: 10,
        workerId: 'worker-1',
        leaseDurationMs: 5000,
      });
      const dueMsg = due.find((m) => m.id === backoffId);
      assert.ok(dueMsg, 'Message must become claimable once nextAttemptAt passes');
      assert.equal(dueMsg.lastError, 'Transient 503');

      if (ctx.outbox.releaseLease) {
        await ctx.outbox.releaseLease(backoffId, 'worker-1');
        const reClaimed = await ctx.outbox.claimBatch({
          limit: 10,
          workerId: 'worker-2',
          leaseDurationMs: 5000,
        });
        assert.ok(
          reClaimed.some((m) => m.id === backoffId),
          'releaseLease must allow immediate reclaim by another worker',
        );
        if (ctx.outbox.moveToDeadLetter) {
          await ctx.outbox.moveToDeadLetter(backoffId, 'worker-2', 'Fatal poison');
          const afterDlq = await ctx.outbox.claimBatch({
            limit: 10,
            workerId: 'worker-3',
            leaseDurationMs: 5000,
          });
          assert.equal(
            afterDlq.some((m) => m.id === backoffId),
            false,
            'Dead-lettered outbox row must not be claimed again',
          );
        } else {
          await ctx.outbox.markPublished(backoffId, 'worker-2');
        }
      } else {
        await ctx.outbox.markPublished(backoffId, 'worker-1');
      }
    } finally {
      await ctx.cleanup?.();
    }
  }
}

/**
 * Verifies that an `IdempotencyStore` satisfies `@txbus/core` mutual exclusion,
 * concurrent `acquire` race safety, result replay, post-completion `release` protection,
 * `COMPLETED` & `IN_PROGRESS` TTL expiration, `extendLease`, and `get` invariants.
 */
export async function verifyIdempotencyStoreContract(
  factory: IdempotencyStoreContractFactory,
): Promise<void> {
  // 1. Concurrent acquire race -> complete -> COMPLETED replay -> release protection
  {
    const ctx = await resolveContext(factory);
    try {
      const raceKey = `idem-race-${randomUUID()}`;
      const raceResults = await Promise.all([
        ctx.store.acquire<{ winner: string }>(raceKey, 60, 'owner-1'),
        ctx.store.acquire<{ winner: string }>(raceKey, 60, 'owner-2'),
        ctx.store.acquire<{ winner: string }>(raceKey, 60, 'owner-3'),
      ]);

      const acquired = raceResults.filter((r) => r.status === 'ACQUIRED');
      const inProgress = raceResults.filter((r) => r.status === 'IN_PROGRESS');
      assert.equal(acquired.length, 1, 'Exactly one concurrent acquire() may succeed');
      assert.equal(inProgress.length, 2, 'Concurrent losers must observe IN_PROGRESS');

      const winnerToken = acquired[0]!.fenceToken;
      assert.ok(winnerToken.length > 0);

      await ctx.store.complete(raceKey, winnerToken, 60, { winner: 'owner-x' });

      // Calling release() with the valid token AFTER complete() must NOT delete the completed record
      await ctx.store.release(raceKey, winnerToken);

      const replay = await ctx.store.acquire<{ winner: string }>(raceKey, 60, 'owner-4');
      assert.equal(replay.status, 'COMPLETED');
      assert.deepEqual(replay.result, { winner: 'owner-x' });

      if (ctx.store.get) {
        const inspected = await ctx.store.get<{ winner: string }>(raceKey);
        assert.equal(inspected?.status, 'COMPLETED');
        assert.deepEqual(inspected?.result, { winner: 'owner-x' });
      }
    } finally {
      await ctx.cleanup?.();
    }
  }

  // 2. Owner-fenced release allows retry while rejecting wrong fence tokens
  {
    const ctx = await resolveContext(factory);
    try {
      const key = `idem-release-${randomUUID()}`;
      const acq1 = await ctx.store.acquire(key, 60, 'owner-1');
      assert.equal(acq1.status, 'ACQUIRED');

      await ctx.store.release(key, 'wrong-fence-token');
      const stillInProgress = await ctx.store.acquire(key, 60, 'owner-2');
      assert.equal(
        stillInProgress.status,
        'IN_PROGRESS',
        'release() with wrong fenceToken must not clear an active lock',
      );

      await ctx.store.release(key, acq1.fenceToken);
      const reacquired = await ctx.store.acquire(key, 60, 'owner-2');
      assert.equal(reacquired.status, 'ACQUIRED');
    } finally {
      await ctx.cleanup?.();
    }
  }

  // 3. IN_PROGRESS TTL expiration, real extendLease midpoint check, stale fence blocking, and COMPLETED TTL expiration
  {
    const ctx = await resolveContext(factory);
    try {
      const key = `idem-ttl-${randomUUID()}`;
      const ttlSeconds = ctx.advanceTime ? 4 : 1;
      const halfMs = ctx.advanceTime ? 2500 : 600;
      const fullExpireMs = ctx.advanceTime ? 4500 : 1150;

      const acq1 = await ctx.store.acquire<string>(key, ttlSeconds, 'worker-1');
      assert.equal(acq1.status, 'ACQUIRED');

      if (ctx.store.extendLease) {
        const wrongExtend = await ctx.store.extendLease(key, 'wrong-token', ttlSeconds);
        assert.equal(wrongExtend, false);

        // Advance past midpoint (2.5s of 4s), extend lease by another 4s, then advance another 2.5s (total 5s > original 4s)
        if (ctx.advanceTime) {
          await ctx.advanceTime(halfMs);
        } else {
          await new Promise<void>((r) => setTimeout(r, halfMs));
        }

        const okExtend = await ctx.store.extendLease(key, acq1.fenceToken, ttlSeconds);
        assert.equal(okExtend, true);

        if (ctx.advanceTime) {
          await ctx.advanceTime(halfMs);
        } else {
          await new Promise<void>((r) => setTimeout(r, halfMs));
        }

        const stillLocked = await ctx.store.acquire<string>(key, ttlSeconds, 'intruder');
        assert.equal(
          stillLocked.status,
          'IN_PROGRESS',
          'extendLease must keep lock alive past original TTL',
        );
      }

      if (ctx.advanceTime) {
        await ctx.advanceTime(fullExpireMs);
      } else {
        await new Promise<void>((r) => setTimeout(r, fullExpireMs));
      }

      const acq2 = await ctx.store.acquire<string>(key, 60, 'recovery-worker');
      assert.equal(acq2.status, 'ACQUIRED', 'Expired IN_PROGRESS lock must be re-acquirable');
      assert.notEqual(acq2.fenceToken, acq1.fenceToken);

      // Stale zombie worker tries to complete with old fence token
      try {
        await ctx.store.complete(key, acq1.fenceToken, 60, 'stale-result');
      } catch {
        // Stores may either ignore or reject stale fence tokens; both are valid as long as state is untouched.
      }

      const checkActive = await ctx.store.acquire<string>(key, 60, 'observer');
      assert.equal(
        checkActive.status,
        'IN_PROGRESS',
        'Stale fenceToken must not overwrite active owner lock',
      );

      // Complete with short TTL and verify COMPLETED entry expires after TTL
      const completedTtlSec = ctx.advanceTime ? 3 : 1;
      const completedWaitMs = ctx.advanceTime ? 3500 : 1150;
      await ctx.store.complete(key, acq2.fenceToken, completedTtlSec, 'fresh-result');

      const completed = await ctx.store.acquire<string>(key, 60, 'observer');
      assert.equal(completed.status, 'COMPLETED');
      assert.equal(completed.result, 'fresh-result');

      if (ctx.advanceTime) {
        await ctx.advanceTime(completedWaitMs);
      } else {
        await new Promise<void>((r) => setTimeout(r, completedWaitMs));
      }

      if (ctx.store.get) {
        assert.equal(await ctx.store.get(key), null, 'Expired COMPLETED record must return null');
      }
      const afterCompletedExpiry = await ctx.store.acquire<string>(key, 60, 'new-worker');
      assert.equal(
        afterCompletedExpiry.status,
        'ACQUIRED',
        'Expired COMPLETED record must allow fresh acquisition',
      );
    } finally {
      await ctx.cleanup?.();
    }
  }
}

/**
 * Verifies that a `DeadLetterStore` satisfies `@txbus/core` idempotent recording,
 * transactional replay rollback/commit atomicity, `insertInTx`-failure recovery,
 * concurrent `replayInTx` race safety, `overridePayload`, dead-letter header stripping,
 * single-replay enforcement, and discard semantics.
 */
export async function verifyDeadLetterStoreContract<TTx>(
  factory: DeadLetterStoreContractFactory<TTx>,
): Promise<void> {
  // 1. Idempotent record, getById, list
  {
    const ctx = await resolveContext(factory);
    try {
      const id = `dlq-${randomUUID()}`;
      const entry: NewDeadLetterEntry = {
        id,
        originalDestination: 'payments.charge',
        brokerName: 'test-broker',
        payload: JSON.stringify({ orderId: 'ord-1' }),
        headers: {
          'x-correlation-id': 'corr-1',
          'x-death': '3',
          'x-txbus-dlq-reason': 'Timeout',
          'x-txbus-death-count': 3,
        },
        partitionKey: 'ord-1',
        priority: 5,
        failureReason: 'Timeout',
        deathCount: 3,
      };

      const first = await ctx.deadLetters.record(entry);
      assert.equal(first.inserted, true);

      const dup = await ctx.deadLetters.record(entry);
      assert.equal(dup.inserted, false, 'Duplicate record() must be idempotent');

      const fetched = await ctx.deadLetters.getById(id);
      assert.ok(fetched);
      assert.equal(fetched.status, 'PENDING_REVIEW');
      assert.equal(fetched.originalDestination, 'payments.charge');

      const listed = await ctx.deadLetters.list({
        status: 'PENDING_REVIEW',
        originalDestination: 'payments.charge',
      });
      assert.ok(listed.some((r) => r.id === id));
    } finally {
      await ctx.cleanup?.();
    }
  }

  // 2. Transactional replayInTx rollback, insertInTx failure recovery, overridePayload, & double-replay prevention
  {
    const ctx = await resolveContext(factory);
    try {
      const id = `dlq-replay-${randomUUID()}`;
      await ctx.deadLetters.record({
        id,
        originalDestination: 'orders.fulfill',
        brokerName: 'test-broker',
        payload: JSON.stringify({ orderId: 'ord-2' }),
        headers: {
          'x-correlation-id': 'corr-2',
          'x-death': '2',
          'x-first-death-queue': 'orders.fulfill',
          'x-txbus-dlq-reason': 'Gateway 503',
          'x-txbus-original-destination': 'orders.fulfill',
          'x-txbus-death-count': 2,
        },
        failureReason: 'Gateway 503',
        deathCount: 2,
      });

      // If outbox.insertInTx fails inside replayInTx, record must stay PENDING_REVIEW and not wedge
      const failingOutbox: OutboxStoreAdapter<TTx> = {
        ...ctx.outbox,
        insertInTx: async () => {
          throw new Error('Simulated outbox insert failure');
        },
      };
      await assert.rejects(
        ctx.runInTx(async (tx) => ctx.deadLetters.replayInTx(tx, id, failingOutbox)),
        /Simulated outbox insert failure/,
      );
      assert.equal((await ctx.deadLetters.getById(id))?.status, 'PENDING_REVIEW');

      // Abort transaction after replayInTx -> status must remain PENDING_REVIEW and outbox stays clean
      await assert.rejects(
        ctx.runInTx(async (tx) => {
          await ctx.deadLetters.replayInTx(tx, id, ctx.outbox);
          throw new Error('Abort replay transaction');
        }),
        /Abort replay transaction/,
      );

      const afterAbort = await ctx.deadLetters.getById(id);
      assert.equal(afterAbort?.status, 'PENDING_REVIEW');

      const outboxAfterAbort = await ctx.outbox.claimBatch({
        limit: 100,
        workerId: 'contract-w1',
        leaseDurationMs: 5000,
      });
      assert.equal(
        outboxAfterAbort.some((m) => m.headers['x-txbus-replayed-from'] === id),
        false,
        'Rolled-back replayInTx must not leave phantom outbox messages',
      );

      // Commit replayInTx with overridePayload -> transitions to REPLAYED and strips DLQ headers
      const overridePayload = JSON.stringify({ orderId: 'ord-2', repaired: true });
      const replayedMsg = await ctx.runInTx(async (tx) =>
        ctx.deadLetters.replayInTx(tx, id, ctx.outbox, {
          overridePayload,
          extraHeaders: { 'x-operator': 'oncall' },
        }),
      );

      assert.equal(replayedMsg.destination, 'orders.fulfill');
      const parsedPayload: unknown =
        typeof replayedMsg.payload === 'string'
          ? JSON.parse(replayedMsg.payload)
          : replayedMsg.payload;
      assert.deepEqual(parsedPayload, { orderId: 'ord-2', repaired: true });
      assert.equal(replayedMsg.headers['x-correlation-id'], 'corr-2');
      assert.equal(replayedMsg.headers['x-operator'], 'oncall');
      assert.equal(replayedMsg.headers['x-death'], undefined);
      assert.equal(replayedMsg.headers['x-txbus-dlq-reason'], undefined);
      assert.equal(replayedMsg.headers['x-txbus-death-count'], undefined);

      const afterCommit = await ctx.deadLetters.getById(id);
      assert.equal(afterCommit?.status, 'REPLAYED');
      assert.ok(afterCommit?.replayedAt instanceof Date);

      const claimedReplayed = await ctx.outbox.claimBatch({
        limit: 100,
        workerId: 'contract-w1',
        leaseDurationMs: 5000,
      });
      assert.ok(claimedReplayed.some((m) => m.id === replayedMsg.id));
      await ctx.outbox.markPublished(replayedMsg.id, 'contract-w1');

      // Second replay must throw DeadLetterReplayError
      await assert.rejects(
        ctx.runInTx(async (tx) => ctx.deadLetters.replayInTx(tx, id, ctx.outbox)),
        (err: unknown) => err instanceof DeadLetterReplayError,
      );
    } finally {
      await ctx.cleanup?.();
    }
  }

  // 3. Concurrent replayInTx race allows at most one replay
  {
    const ctx = await resolveContext(factory);
    try {
      const id = `dlq-race-${randomUUID()}`;
      await ctx.deadLetters.record({
        id,
        originalDestination: 'orders.race',
        brokerName: 'test-broker',
        payload: '{"race":1}',
        headers: {},
        failureReason: 'Transient',
        deathCount: 1,
      });

      const results = await Promise.allSettled([
        ctx.runInTx(async (tx) => ctx.deadLetters.replayInTx(tx, id, ctx.outbox)),
        ctx.runInTx(async (tx) => ctx.deadLetters.replayInTx(tx, id, ctx.outbox)),
      ]);

      const fulfilled = results.filter((r) => r.status === 'fulfilled');
      const rejected = results.filter((r) => r.status === 'rejected');
      assert.equal(fulfilled.length, 1, 'Exactly one concurrent replayInTx may succeed');
      assert.equal(rejected.length, 1, 'Concurrent replay loser must reject');

      const loserReason = (rejected[0] as PromiseRejectedResult).reason;
      assert.ok(
        loserReason instanceof DeadLetterReplayError,
        'Concurrent replay loser must reject with DeadLetterReplayError',
      );
    } finally {
      await ctx.cleanup?.();
    }
  }

  // 4. Discard semantics & missing record rejection
  {
    const ctx = await resolveContext(factory);
    try {
      const id = `dlq-discard-${randomUUID()}`;
      await ctx.deadLetters.record({
        id,
        originalDestination: 'orders.notify',
        brokerName: 'test-broker',
        payload: '{}',
        headers: {},
        failureReason: 'Obsolete event',
        deathCount: 1,
      });

      assert.equal(await ctx.deadLetters.discard(id, 'no longer needed'), true);
      assert.equal(await ctx.deadLetters.discard(id, 'duplicate discard'), false);

      const discarded = await ctx.deadLetters.getById(id);
      assert.equal(discarded?.status, 'DISCARDED');
      assert.ok(discarded?.discardedAt instanceof Date);

      await assert.rejects(
        ctx.runInTx(async (tx) => ctx.deadLetters.replayInTx(tx, id, ctx.outbox)),
        (err: unknown) => err instanceof DeadLetterReplayError,
      );

      await assert.rejects(
        ctx.runInTx(async (tx) =>
          ctx.deadLetters.replayInTx(tx, `missing-${randomUUID()}`, ctx.outbox),
        ),
        (err: unknown) => err instanceof DeadLetterReplayError,
      );
    } finally {
      await ctx.cleanup?.();
    }
  }
}
