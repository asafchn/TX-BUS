/**
 * Minimal clock abstraction used across in-memory stores and brokers
 * so TTLs, leases, visibility timeouts, and 24h replay windows can be
 * tested deterministically without real sleeps.
 */
export interface Clock {
  now(): number;
}

/**
 * Wall-clock implementation backed by `Date.now()`.
 */
export class SystemClock implements Clock {
  now(): number {
    return Date.now();
  }
}

/**
 * Deterministic controllable clock for unit and crash-window chaos tests.
 */
export class ManualClock implements Clock {
  private currentMs: number;

  constructor(initialTime: number | Date = Date.now()) {
    const ms = initialTime instanceof Date ? initialTime.getTime() : initialTime;
    if (!Number.isFinite(ms)) {
      throw new RangeError(`Invalid initialTime for ManualClock: ${String(initialTime)}`);
    }
    this.currentMs = ms;
  }

  now(): number {
    return this.currentMs;
  }

  nowDate(): Date {
    return new Date(this.currentMs);
  }

  advance(ms: number): number {
    if (!Number.isFinite(ms) || ms < 0) {
      throw new RangeError(`ManualClock.advance(ms) requires a finite non-negative number, got ${ms}`);
    }
    this.currentMs += ms;
    return this.currentMs;
  }

  set(time: number | Date): number {
    const ms = time instanceof Date ? time.getTime() : time;
    if (!Number.isFinite(ms)) {
      throw new RangeError(`Invalid time for ManualClock.set: ${String(time)}`);
    }
    this.currentMs = ms;
    return this.currentMs;
  }
}
