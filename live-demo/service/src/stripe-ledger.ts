import { randomUUID } from 'node:crypto';
import { NonRetryableError } from '@txbus/core';

export interface StripeChargeResult {
  chargeId: string;
  orderId: string;
  amountCents: number;
  idempotencyKey: string;
  deduped: boolean;
}

interface CachedCharge {
  chargeId: string;
  orderId: string;
  amountCents: number;
  idempotencyKey: string;
  createdAtMs: number;
}

const STRIPE_IDEMPOTENCY_TTL_MS = 24 * 60 * 60 * 1000;

export interface StripeLedgerOptions {
  now?: () => number;
  ttlMs?: number;
}

/**
 * In-process Stripe charge ledger simulator with a 24h `charge-order-${orderId}`
 * idempotency cache, parameter mismatch guard, and reconciliation lookup to prove
 * zero double charges across post-charge / pre-DB-commit worker crashes.
 */
export class StripeLedgerSimulator {
  private readonly cache = new Map<string, CachedCharge>();
  private readonly now: () => number;
  private readonly ttlMs: number;
  private apiCalls = 0;
  private charges = 0;
  private totalChargedCents = 0;

  constructor(opts: StripeLedgerOptions = {}) {
    this.now = opts.now ?? (() => Date.now());
    this.ttlMs = opts.ttlMs ?? STRIPE_IDEMPOTENCY_TTL_MS;
  }

  charge(input: {
    orderId: string;
    amountCents: number;
    idempotencyKey: string;
  }): StripeChargeResult {
    this.apiCalls += 1;
    const now = this.now();
    const existing = this.cache.get(input.idempotencyKey);

    if (existing && now - existing.createdAtMs < this.ttlMs) {
      if (
        existing.orderId !== input.orderId ||
        existing.amountCents !== input.amountCents
      ) {
        throw new NonRetryableError(
          `Stripe idempotency parameter mismatch for "${input.idempotencyKey}": expected order=${existing.orderId}, amount=${existing.amountCents}; got order=${input.orderId}, amount=${input.amountCents}`,
        );
      }

      return {
        chargeId: existing.chargeId,
        orderId: existing.orderId,
        amountCents: existing.amountCents,
        idempotencyKey: existing.idempotencyKey,
        deduped: true,
      };
    }

    const chargeId = `ch_${randomUUID().replace(/-/g, '').slice(0, 16)}`;
    const entry: CachedCharge = {
      chargeId,
      orderId: input.orderId,
      amountCents: input.amountCents,
      idempotencyKey: input.idempotencyKey,
      createdAtMs: now,
    };
    this.cache.set(input.idempotencyKey, entry);
    this.charges += 1;
    this.totalChargedCents += input.amountCents;

    return {
      chargeId,
      orderId: entry.orderId,
      amountCents: entry.amountCents,
      idempotencyKey: entry.idempotencyKey,
      deduped: false,
    };
  }

  lookupByIdempotencyKey(idempotencyKey: string): StripeChargeResult | null {
    const existing = this.cache.get(idempotencyKey);
    if (!existing) {
      return null;
    }
    if (this.now() - existing.createdAtMs >= this.ttlMs) {
      this.cache.delete(idempotencyKey);
      return null;
    }
    return {
      chargeId: existing.chargeId,
      orderId: existing.orderId,
      amountCents: existing.amountCents,
      idempotencyKey: existing.idempotencyKey,
      deduped: true,
    };
  }

  lookupChargeByOrderId(orderId: string): StripeChargeResult | null {
    return this.lookupByIdempotencyKey(`charge-order-${orderId}`);
  }

  getMetrics(): { totalChargedCents: number; apiCalls: number; charges: number } {
    return {
      totalChargedCents: this.totalChargedCents,
      apiCalls: this.apiCalls,
      charges: this.charges,
    };
  }

  reset(): void {
    this.cache.clear();
    this.apiCalls = 0;
    this.charges = 0;
    this.totalChargedCents = 0;
  }
}

export { StripeLedgerSimulator as StripeLedger };
