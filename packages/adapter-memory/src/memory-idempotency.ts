import { randomUUID } from 'node:crypto';
import type { IdempotencyAcquireResult, IdempotencyStore } from '@txbus/core';
import { SystemClock, type Clock } from './clock.js';

export interface MemoryIdempotencyStoreOptions {
  clock?: Clock;
}

interface IdempotencyEntry<TResult = unknown> {
  status: 'IN_PROGRESS' | 'COMPLETED';
  fenceToken: string;
  ownerId?: string;
  expiresAt: number;
  result?: TResult;
  completedAt?: Date;
}

function assertPositiveTtl(ttlSeconds: number, op: string): void {
  if (!Number.isFinite(ttlSeconds) || ttlSeconds <= 0) {
    throw new RangeError(
      `MemoryIdempotencyStore.${op}() requires a finite positive ttlSeconds, got ${ttlSeconds}`,
    );
  }
}

/**
 * Owner-fenced, TTL-aware in-memory `IdempotencyStore`.
 *
 * Uses an injectable `Clock` so lease expirations after worker crashes and
 * 24-hour completion cache windows can be verified deterministically.
 */
export class MemoryIdempotencyStore implements IdempotencyStore {
  private readonly clock: Clock;
  private readonly entries = new Map<string, IdempotencyEntry>();
  private seq = 0;

  constructor(options: MemoryIdempotencyStoreOptions = {}) {
    this.clock = options.clock ?? new SystemClock();
  }

  private getActiveEntry(key: string, now: number): IdempotencyEntry | undefined {
    const existing = this.entries.get(key);
    if (!existing) {
      return undefined;
    }
    if (existing.expiresAt <= now) {
      this.entries.delete(key);
      return undefined;
    }
    return existing;
  }

  async acquire<TResult = unknown>(
    key: string,
    ttlSeconds: number,
    ownerId?: string,
  ): Promise<IdempotencyAcquireResult<TResult>> {
    assertPositiveTtl(ttlSeconds, 'acquire');

    const now = this.clock.now();
    const existing = this.getActiveEntry(key, now);

    if (existing) {
      if (existing.status === 'COMPLETED') {
        return {
          status: 'COMPLETED',
          result:
            existing.result !== undefined
              ? structuredClone(existing.result as TResult)
              : undefined,
        };
      }
      return { status: 'IN_PROGRESS' };
    }

    this.seq += 1;
    const fenceToken = `${ownerId ?? 'worker'}-${this.seq}-${randomUUID().slice(0, 8)}`;
    const ttlMs = ttlSeconds * 1000;

    this.entries.set(key, {
      status: 'IN_PROGRESS',
      fenceToken,
      ownerId,
      expiresAt: now + ttlMs,
    });

    return {
      status: 'ACQUIRED',
      fenceToken,
    };
  }

  async complete<TResult = unknown>(
    key: string,
    fenceToken: string,
    ttlSeconds: number,
    result?: TResult,
  ): Promise<void> {
    assertPositiveTtl(ttlSeconds, 'complete');

    const now = this.clock.now();
    const existing = this.getActiveEntry(key, now);
    if (!existing || existing.status !== 'IN_PROGRESS' || existing.fenceToken !== fenceToken) {
      return;
    }

    const ttlMs = ttlSeconds * 1000;
    this.entries.set(key, {
      status: 'COMPLETED',
      fenceToken,
      ownerId: existing.ownerId,
      expiresAt: now + ttlMs,
      result: result !== undefined ? structuredClone(result) : undefined,
      completedAt: new Date(now),
    });
  }

  async release(key: string, fenceToken: string): Promise<void> {
    const now = this.clock.now();
    const existing = this.getActiveEntry(key, now);
    if (!existing || existing.status !== 'IN_PROGRESS' || existing.fenceToken !== fenceToken) {
      return;
    }
    this.entries.delete(key);
  }

  async extendLease(key: string, fenceToken: string, ttlSeconds: number): Promise<boolean> {
    assertPositiveTtl(ttlSeconds, 'extendLease');

    const now = this.clock.now();
    const existing = this.getActiveEntry(key, now);
    if (!existing || existing.status !== 'IN_PROGRESS' || existing.fenceToken !== fenceToken) {
      return false;
    }
    existing.expiresAt = now + ttlSeconds * 1000;
    return true;
  }

  async get<TResult = unknown>(
    key: string,
  ): Promise<{
    status: 'IN_PROGRESS' | 'COMPLETED';
    result?: TResult;
    completedAt?: Date;
  } | null> {
    const now = this.clock.now();
    const existing = this.getActiveEntry(key, now);
    if (!existing) {
      return null;
    }
    return {
      status: existing.status,
      result:
        existing.result !== undefined
          ? structuredClone(existing.result as TResult)
          : undefined,
      completedAt: existing.completedAt ? new Date(existing.completedAt.getTime()) : undefined,
    };
  }

  clear(): void {
    this.entries.clear();
  }
}
