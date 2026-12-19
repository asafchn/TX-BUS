import { randomUUID } from 'node:crypto';
import type { IdempotencyAcquireResult, IdempotencyStore } from '@txbus/core';
import {
  ACQUIRE_IF_ABSENT_LUA,
  COMPLETE_IF_FENCED_LUA,
  EXTEND_LEASE_IF_FENCED_LUA,
  RELEASE_IF_FENCED_LUA,
} from './lua-scripts.js';
import type { RedisLikeClient } from './redis-client.js';

export interface RedisIdempotencyOptions {
  keyPrefix?: string;
}

interface StoredIdempotencyRecord<TResult = unknown> {
  status: 'IN_PROGRESS' | 'COMPLETED';
  fenceToken: string;
  ownerId?: string | null;
  createdAt?: string;
  completedAt?: string;
  result?: TResult;
  hasResult?: boolean;
}

function normalizePositiveInt(value: number, name: string): number {
  if (typeof value !== 'number' || !Number.isFinite(value) || value <= 0) {
    throw new RangeError(
      `${name} must be a positive finite number, received ${String(value)}`,
    );
  }
  const truncated = Math.trunc(value);
  if (truncated < 1) {
    throw new RangeError(`${name} must be at least 1, received ${String(value)}`);
  }
  return truncated;
}

function parseStoredRecord<TResult>(raw: string): StoredIdempotencyRecord<TResult> | null {
  try {
    const parsed = JSON.parse(raw) as unknown;
    if (typeof parsed !== 'object' || parsed === null) {
      return null;
    }
    const candidate = parsed as Partial<StoredIdempotencyRecord<TResult>>;
    if (candidate.status !== 'IN_PROGRESS' && candidate.status !== 'COMPLETED') {
      return null;
    }
    if (typeof candidate.fenceToken !== 'string') {
      return null;
    }
    return candidate as StoredIdempotencyRecord<TResult>;
  } catch {
    return null;
  }
}

/**
 * Redis-backed distributed idempotency store using atomic single-RTT Lua
 * `ACQUIRE_IF_ABSENT_LUA` acquisition and Lua-enforced `fenceToken` fencing for
 * `complete`, `release`, and `extendLease`.
 */
export class RedisIdempotencyStore implements IdempotencyStore {
  private readonly keyPrefix: string;

  constructor(
    private readonly client: RedisLikeClient,
    opts: RedisIdempotencyOptions = {},
  ) {
    this.keyPrefix = opts.keyPrefix ?? 'txbus:idem:';
  }

  private formatKey(key: string): string {
    return `${this.keyPrefix}${key}`;
  }

  async acquire<TResult = unknown>(
    key: string,
    ttlSeconds: number,
    ownerId?: string,
  ): Promise<IdempotencyAcquireResult<TResult>> {
    const redisKey = this.formatKey(key);
    const ttl = normalizePositiveInt(ttlSeconds, 'ttlSeconds');
    const maxAttempts = 2;

    for (let attempt = 0; attempt < maxAttempts; attempt += 1) {
      const fenceToken = randomUUID();
      const inProgressRecord: StoredIdempotencyRecord = {
        status: 'IN_PROGRESS',
        fenceToken,
        ownerId: ownerId ?? null,
        createdAt: new Date().toISOString(),
      };

      const reply = await this.client.eval(
        ACQUIRE_IF_ABSENT_LUA,
        1,
        redisKey,
        JSON.stringify(inProgressRecord),
        ttl,
      );

      if (!Array.isArray(reply) || reply.length === 0) {
        return { status: 'IN_PROGRESS' };
      }

      const tag = reply[0];
      if (tag === 'ACQUIRED') {
        return {
          status: 'ACQUIRED',
          fenceToken,
        };
      }

      if (tag === 'RETRY') {
        continue;
      }

      if (tag === 'EXISTING' && typeof reply[1] === 'string') {
        const existing = parseStoredRecord<TResult>(reply[1]);
        if (!existing) {
          return { status: 'IN_PROGRESS' };
        }

        if (existing.status === 'COMPLETED') {
          return existing.hasResult || existing.result !== undefined
            ? { status: 'COMPLETED', result: existing.result as TResult }
            : { status: 'COMPLETED' };
        }
      }

      return { status: 'IN_PROGRESS' };
    }

    return { status: 'IN_PROGRESS' };
  }

  async complete<TResult = unknown>(
    key: string,
    fenceToken: string,
    ttlSeconds: number,
    result?: TResult,
  ): Promise<void> {
    const redisKey = this.formatKey(key);
    const ttl = normalizePositiveInt(ttlSeconds, 'ttlSeconds');
    const completedRecord: StoredIdempotencyRecord<TResult> = {
      status: 'COMPLETED',
      fenceToken,
      completedAt: new Date().toISOString(),
      ...(result !== undefined ? { result, hasResult: true } : { hasResult: false }),
    };

    await this.client.eval(
      COMPLETE_IF_FENCED_LUA,
      1,
      redisKey,
      fenceToken,
      ttl,
      JSON.stringify(completedRecord),
    );
  }

  async release(key: string, fenceToken: string): Promise<void> {
    const redisKey = this.formatKey(key);
    await this.client.eval(RELEASE_IF_FENCED_LUA, 1, redisKey, fenceToken);
  }

  async extendLease(
    key: string,
    fenceToken: string,
    ttlSeconds: number,
  ): Promise<boolean> {
    const redisKey = this.formatKey(key);
    const ttl = normalizePositiveInt(ttlSeconds, 'ttlSeconds');
    const res = await this.client.eval(
      EXTEND_LEASE_IF_FENCED_LUA,
      1,
      redisKey,
      fenceToken,
      ttl,
    );
    return res === 1 || res === true || res === '1';
  }

  async get<TResult = unknown>(
    key: string,
  ): Promise<{
    status: 'IN_PROGRESS' | 'COMPLETED';
    result?: TResult;
    completedAt?: Date;
  } | null> {
    const raw = await this.client.get(this.formatKey(key));
    if (raw === null) {
      return null;
    }

    const parsed = parseStoredRecord<TResult>(raw);
    if (!parsed) {
      return null;
    }

    return {
      status: parsed.status,
      ...(parsed.hasResult || parsed.result !== undefined
        ? { result: parsed.result as TResult }
        : {}),
      ...(parsed.completedAt ? { completedAt: new Date(parsed.completedAt) } : {}),
    };
  }
}

/**
 * Factory helper for creating a `RedisIdempotencyStore`.
 */
export function redisIdempotency(
  client: RedisLikeClient,
  opts?: RedisIdempotencyOptions,
): RedisIdempotencyStore {
  return new RedisIdempotencyStore(client, opts);
}
