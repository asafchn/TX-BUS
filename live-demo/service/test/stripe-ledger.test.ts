import { NonRetryableError } from '@txbus/core';
import { describe, expect, it } from 'vitest';
import { StripeLedger } from '../src/stripe-ledger.js';

describe('StripeLedger', () => {
  it('caches idempotency keys and prevents double charging on retries', () => {
    const ledger = new StripeLedger();

    const first = ledger.charge({
      orderId: 'order-1',
      amountCents: 14999,
      idempotencyKey: 'charge-order-1',
    });

    expect(first.deduped).toBe(false);
    expect(first.chargeId).toMatch(/^ch_/);
    expect(first.amountCents).toBe(14999);

    const retry = ledger.charge({
      orderId: 'order-1',
      amountCents: 14999,
      idempotencyKey: 'charge-order-1',
    });

    expect(retry.deduped).toBe(true);
    expect(retry.chargeId).toBe(first.chargeId);
    expect(ledger.getMetrics()).toEqual({
      totalChargedCents: 14999,
      apiCalls: 2,
      charges: 1,
    });
  });

  it('throws NonRetryableError on idempotency parameter mismatch', () => {
    const ledger = new StripeLedger();

    ledger.charge({
      orderId: 'order-1',
      amountCents: 14999,
      idempotencyKey: 'charge-order-1',
    });

    expect(() =>
      ledger.charge({
        orderId: 'order-1',
        amountCents: 20000,
        idempotencyKey: 'charge-order-1',
      }),
    ).toThrow(NonRetryableError);

    expect(() =>
      ledger.charge({
        orderId: 'order-2',
        amountCents: 14999,
        idempotencyKey: 'charge-order-1',
      }),
    ).toThrow(NonRetryableError);

    expect(ledger.getMetrics()).toEqual({
      totalChargedCents: 14999,
      apiCalls: 3,
      charges: 1,
    });
  });

  it('expires cached idempotency keys after 24 hours', () => {
    let nowMs = 1_700_000_000_000;
    const ledger = new StripeLedger({ now: () => nowMs });

    const first = ledger.charge({
      orderId: '1',
      amountCents: 5000,
      idempotencyKey: 'charge-order-1',
    });

    nowMs += 23 * 60 * 60 * 1000;
    expect(ledger.lookupChargeByOrderId('1')?.chargeId).toBe(first.chargeId);

    // Cross the 24h boundary
    nowMs += 60 * 60 * 1000;
    expect(ledger.lookupChargeByOrderId('1')).toBeNull();

    const afterExpiry = ledger.charge({
      orderId: '1',
      amountCents: 5000,
      idempotencyKey: 'charge-order-1',
    });
    expect(afterExpiry.deduped).toBe(false);
    expect(afterExpiry.chargeId).not.toBe(first.chargeId);
    expect(ledger.getMetrics()).toEqual({
      totalChargedCents: 10000,
      apiCalls: 2,
      charges: 2,
    });
  });

  it('supports lookupChargeByOrderId and reset()', () => {
    const ledger = new StripeLedger();

    expect(ledger.lookupChargeByOrderId('42')).toBeNull();

    const charged = ledger.charge({
      orderId: '42',
      amountCents: 9900,
      idempotencyKey: 'charge-order-42',
    });

    const found = ledger.lookupChargeByOrderId('42');
    expect(found).not.toBeNull();
    expect(found?.chargeId).toBe(charged.chargeId);
    expect(found?.deduped).toBe(true);

    ledger.reset();
    expect(ledger.lookupChargeByOrderId('42')).toBeNull();
    expect(ledger.getMetrics()).toEqual({
      totalChargedCents: 0,
      apiCalls: 0,
      charges: 0,
    });
  });
});
