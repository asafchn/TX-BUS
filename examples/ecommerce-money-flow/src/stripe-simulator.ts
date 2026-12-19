import type { Clock } from '@txbus/adapter-memory';
import { NonRetryableError } from '@txbus/core';

const STRIPE_IDEMPOTENCY_TTL_MS = 24 * 60 * 60 * 1000;

export interface StripeChargeRequest {
  orderId: string;
  customerId: string;
  amountCents: number;
  currency: string;
  idempotencyKey: string;
}

export interface StripeChargeRecord {
  chargeId: string;
  orderId: string;
  customerId: string;
  amountCents: number;
  currency: string;
  idempotencyKey: string;
  createdAt: Date;
}

export interface StripeChargeResponse {
  charge: StripeChargeRecord;
  fromIdempotencyCache: boolean;
}

interface CachedIdempotencyEntry {
  charge: StripeChargeRecord;
  expiresAtMs: number;
}

/**
 * In-memory Stripe PaymentIntents/Charges simulator with 24-hour idempotency key
 * caching (`clock.now()`) and an authoritative charge lookup API for reconciliation.
 */
export class StripeSimulator {
  private readonly clock: Clock;
  private readonly charges: StripeChargeRecord[] = [];
  private readonly idempotencyCache = new Map<string, CachedIdempotencyEntry>();
  private apiCalls = 0;
  private reconciliationLookups = 0;

  constructor(clock: Clock) {
    this.clock = clock;
  }

  async charge(request: StripeChargeRequest): Promise<StripeChargeResponse> {
    this.apiCalls += 1;

    if (!request.idempotencyKey) {
      throw new NonRetryableError('Stripe charge requires a non-empty idempotencyKey');
    }
    if (!request.orderId) {
      throw new NonRetryableError('Stripe charge requires a non-empty orderId');
    }
    if (!request.customerId) {
      throw new NonRetryableError('Stripe charge requires a non-empty customerId');
    }
    if (!request.currency) {
      throw new NonRetryableError('Stripe charge requires a non-empty currency');
    }
    if (!Number.isInteger(request.amountCents) || request.amountCents <= 0) {
      throw new NonRetryableError(`Invalid charge amountCents: ${request.amountCents}`);
    }

    const nowMs = this.clock.now();
    const cached = this.idempotencyCache.get(request.idempotencyKey);

    if (cached && cached.expiresAtMs > nowMs) {
      if (
        cached.charge.orderId !== request.orderId ||
        cached.charge.customerId !== request.customerId ||
        cached.charge.amountCents !== request.amountCents ||
        cached.charge.currency !== request.currency
      ) {
        throw new NonRetryableError(
          `Stripe idempotency key "${request.idempotencyKey}" reused with different parameters`,
        );
      }
      return {
        charge: { ...cached.charge, createdAt: new Date(cached.charge.createdAt.getTime()) },
        fromIdempotencyCache: true,
      };
    }

    const charge: StripeChargeRecord = {
      chargeId: `ch_live_${String(this.charges.length + 1).padStart(4, '0')}`,
      orderId: request.orderId,
      customerId: request.customerId,
      amountCents: request.amountCents,
      currency: request.currency,
      idempotencyKey: request.idempotencyKey,
      createdAt: new Date(nowMs),
    };

    this.charges.push(charge);
    this.idempotencyCache.set(request.idempotencyKey, {
      charge,
      expiresAtMs: nowMs + STRIPE_IDEMPOTENCY_TTL_MS,
    });

    return {
      charge: { ...charge, createdAt: new Date(charge.createdAt.getTime()) },
      fromIdempotencyCache: false,
    };
  }

  async lookupChargeByOrderId(orderId: string): Promise<StripeChargeRecord | null> {
    this.reconciliationLookups += 1;
    const found = this.charges.find((c) => c.orderId === orderId);
    return found ? { ...found, createdAt: new Date(found.createdAt.getTime()) } : null;
  }

  async lookupChargeByIdempotencyKey(idempotencyKey: string): Promise<StripeChargeRecord | null> {
    this.reconciliationLookups += 1;
    const found = this.charges.find((c) => c.idempotencyKey === idempotencyKey);
    return found ? { ...found, createdAt: new Date(found.createdAt.getTime()) } : null;
  }

  getChargeCount(): number {
    return this.charges.length;
  }

  getTotalApiCalls(): number {
    return this.apiCalls;
  }

  getReconciliationLookupCount(): number {
    return this.reconciliationLookups;
  }

  getTotalChargedCents(): number {
    return this.charges.reduce((sum, c) => sum + c.amountCents, 0);
  }

  getCharges(): StripeChargeRecord[] {
    return this.charges.map((c) => ({ ...c, createdAt: new Date(c.createdAt.getTime()) }));
  }
}
