import { matchesRoutePattern, type MessageHeaders } from '@txbus/core';
import { MAX_PRIORITY_BUCKETS, MIN_PRIORITY_BUCKETS } from './topology.js';

export interface PriorityRuleContext {
  destination: string;
  payload?: unknown;
  headers?: MessageHeaders;
  priority?: number;
}

export interface PriorityRule {
  /** Exact destination or AMQP wildcard pattern (`*`, `#`). */
  destination?: string;
  /** Header key/value assertions that must all match. */
  headers?: Record<string, string | number | boolean>;
  /** Custom predicate inspecting payload, headers, or destination. */
  match?: (ctx: PriorityRuleContext) => boolean;
  /** Assigned RabbitMQ priority (`1`–`10`). */
  priority: number;
}

export interface PriorityResolverOptions {
  /** Default priority returned when no rule matches (omit to leave priority unset). */
  defaultPriority?: number;
  /** Lower bound for resolved priorities (default: 1). */
  minPriority?: number;
  /** Upper bound for resolved priorities (default: 10). */
  maxPriority?: number;
  /** Whether an explicit numeric `msg.priority` wins over rules (default: true). */
  respectExplicitPriority?: boolean;
}

export type PriorityResolver = (ctx: PriorityRuleContext) => number | undefined;

const CANDIDATE_FIELDS = [
  'tier',
  'accountTier',
  'account_tier',
  'x-account-tier',
  'plan',
  'eventType',
  'event_type',
  'x-event-type',
  'type',
] as const;

function validatePriorityValue(value: number, minPriority: number, maxPriority: number): number {
  if (!Number.isInteger(value) || value < minPriority || value > maxPriority) {
    throw new RangeError(
      `Priority must be an integer between ${minPriority} and ${maxPriority} (received ${String(value)})`,
    );
  }
  return value;
}

function clampPriority(value: number, minPriority: number, maxPriority: number): number {
  if (!Number.isFinite(value)) {
    return minPriority;
  }
  return Math.min(maxPriority, Math.max(minPriority, Math.trunc(value)));
}

function extractCandidateKeys(ctx: PriorityRuleContext): string[] {
  const candidates: string[] = [];
  if (ctx.destination) {
    candidates.push(ctx.destination);
  }

  if (ctx.headers) {
    for (const field of CANDIDATE_FIELDS) {
      const val = ctx.headers[field];
      if (typeof val === 'string' && val.length > 0) {
        candidates.push(val);
      }
    }
  }

  if (typeof ctx.payload === 'object' && ctx.payload !== null && !Array.isArray(ctx.payload)) {
    const record = ctx.payload as Record<string, unknown>;
    for (const field of CANDIDATE_FIELDS) {
      const val = record[field];
      if (typeof val === 'string' && val.length > 0) {
        candidates.push(val);
      }
    }
  }

  return candidates;
}

function matchesRule(rule: PriorityRule, ctx: PriorityRuleContext): boolean {
  if (rule.destination !== undefined && !matchesRoutePattern(ctx.destination, rule.destination)) {
    return false;
  }

  if (rule.headers !== undefined) {
    if (!ctx.headers) {
      return false;
    }
    for (const [key, expected] of Object.entries(rule.headers)) {
      if (ctx.headers[key] !== expected) {
        return false;
      }
    }
  }

  if (rule.match !== undefined && !rule.match(ctx)) {
    return false;
  }

  return true;
}

/**
 * Creates a reusable priority resolver that maps event types, routing keys,
 * or account tiers (e.g. `enterprise -> 9`, `auth.otp -> 10`, `order.standard -> 5`,
 * `marketing.digest -> 1`) to AMQP message priority integers (`1`–`10`) before publishing,
 * since RabbitMQ inspects AMQP properties rather than JSON message bodies.
 */
export function createPriorityResolver(
  rules: PriorityRule[] | Record<string, number>,
  options: PriorityResolverOptions = {},
): PriorityResolver {
  const minPriority = options.minPriority ?? MIN_PRIORITY_BUCKETS;
  const maxPriority = options.maxPriority ?? MAX_PRIORITY_BUCKETS;
  const respectExplicitPriority = options.respectExplicitPriority ?? true;

  if (
    !Number.isInteger(minPriority) ||
    !Number.isInteger(maxPriority) ||
    minPriority < MIN_PRIORITY_BUCKETS ||
    maxPriority > MAX_PRIORITY_BUCKETS ||
    minPriority > maxPriority
  ) {
    throw new RangeError(
      `Priority bounds must satisfy ${MIN_PRIORITY_BUCKETS} <= minPriority <= maxPriority <= ${MAX_PRIORITY_BUCKETS}`,
    );
  }

  const defaultPriority =
    options.defaultPriority !== undefined
      ? validatePriorityValue(options.defaultPriority, minPriority, maxPriority)
      : undefined;

  if (Array.isArray(rules)) {
    const validatedRules = rules.map((rule) => ({
      ...rule,
      priority: validatePriorityValue(rule.priority, minPriority, maxPriority),
    }));

    return (ctx: PriorityRuleContext): number | undefined => {
      if (respectExplicitPriority && typeof ctx.priority === 'number') {
        return clampPriority(ctx.priority, minPriority, maxPriority);
      }
      for (const rule of validatedRules) {
        if (matchesRule(rule, ctx)) {
          return rule.priority;
        }
      }
      return defaultPriority;
    };
  }

  const entries = Object.entries(rules).map(([pattern, priority]) => ({
    pattern,
    priority: validatePriorityValue(priority, minPriority, maxPriority),
  }));

  return (ctx: PriorityRuleContext): number | undefined => {
    if (respectExplicitPriority && typeof ctx.priority === 'number') {
      return clampPriority(ctx.priority, minPriority, maxPriority);
    }

    const candidates = extractCandidateKeys(ctx);
    let highestMatch: number | undefined;

    for (const candidate of candidates) {
      for (const entry of entries) {
        if (matchesRoutePattern(candidate, entry.pattern)) {
          if (highestMatch === undefined || entry.priority > highestMatch) {
            highestMatch = entry.priority;
          }
        }
      }
    }

    return highestMatch ?? defaultPriority;
  };
}
