import { RoutingError } from './errors.js';

function splitSegments(value: string): string[] {
  if (value === '') {
    return [];
  }
  return value.split('.');
}

/**
 * Matches a dot-delimited destination against an AMQP-style route pattern.
 *
 * Supported wildcards:
 * - Exact literal segment match (`orders.created`)
 * - `*`: matches exactly one segment (`orders.*` matches `orders.created`)
 * - `#`: matches zero or more segments (`orders.#` matches `orders`, `orders.created`, `orders.us.created`)
 */
export function matchesRoutePattern(destination: string, pattern: string): boolean {
  if (destination === pattern && !pattern.includes('*') && !pattern.includes('#')) {
    return destination.length > 0;
  }
  if (destination === '' || pattern === '') {
    return false;
  }

  const destParts = splitSegments(destination);
  const patParts = splitSegments(pattern);
  const m = patParts.length;
  const n = destParts.length;

  // dp[i][j] = whether patParts[0..i-1] matches destParts[0..j-1]
  const dp: boolean[][] = Array.from({ length: m + 1 }, () =>
    Array.from({ length: n + 1 }, () => false),
  );
  dp[0]![0] = true;

  for (let i = 1; i <= m; i += 1) {
    if (patParts[i - 1] === '#') {
      dp[i]![0] = dp[i - 1]![0]!;
    }
  }

  for (let i = 1; i <= m; i += 1) {
    const p = patParts[i - 1]!;
    for (let j = 1; j <= n; j += 1) {
      const d = destParts[j - 1]!;
      if (p === '#') {
        // '#' matches zero segments (dp[i-1][j]) OR one/more segments (dp[i][j-1])
        dp[i]![j] = Boolean(dp[i - 1]![j] || dp[i]![j - 1]);
      } else if (p === '*' || p === d) {
        dp[i]![j] = Boolean(dp[i - 1]![j - 1]);
      }
    }
  }

  return Boolean(dp[m]![n]);
}

interface CompiledRoute<TBrokerKey extends string> {
  pattern: string;
  brokerKey: TBrokerKey;
  isExact: boolean;
  literalCount: number;
  starCount: number;
  hashCount: number;
  order: number;
}

export interface RouteResolverOptions<TBrokerKey extends string> {
  routes: Record<string, TBrokerKey>;
  defaultBroker?: TBrokerKey;
}

function isRouteResolverOptions<TBrokerKey extends string>(
  value: RouteResolverOptions<TBrokerKey> | Record<string, TBrokerKey>,
): value is RouteResolverOptions<TBrokerKey> {
  return (
    'routes' in value &&
    typeof value.routes === 'object' &&
    value.routes !== null &&
    !Array.isArray(value.routes)
  );
}

function compareRouteSpecificity<TBrokerKey extends string>(
  a: CompiledRoute<TBrokerKey>,
  b: CompiledRoute<TBrokerKey>,
): number {
  if (a.isExact !== b.isExact) {
    return a.isExact ? -1 : 1;
  }
  if (a.literalCount !== b.literalCount) {
    return b.literalCount - a.literalCount;
  }
  if (a.hashCount !== b.hashCount) {
    return a.hashCount - b.hashCount;
  }
  if (a.starCount !== b.starCount) {
    return b.starCount - a.starCount;
  }
  return a.order - b.order;
}

/**
 * Resolves a message destination to a broker key using deterministic specificity
 * ordering: exact match > highest literal segment count > `*` > `#` > `defaultBroker`.
 */
export class RouteResolver<TBrokerKey extends string> {
  private readonly exactRoutes = new Map<string, TBrokerKey>();
  private readonly wildcardRoutes: CompiledRoute<TBrokerKey>[] = [];
  private readonly defaultBroker?: TBrokerKey;

  constructor(options: RouteResolverOptions<TBrokerKey>);
  constructor(routes: Record<string, TBrokerKey>, defaultBroker?: TBrokerKey);
  constructor(
    routesOrOptions: RouteResolverOptions<TBrokerKey> | Record<string, TBrokerKey>,
    defaultBroker?: TBrokerKey,
  ) {
    const routes = isRouteResolverOptions(routesOrOptions)
      ? routesOrOptions.routes
      : routesOrOptions;
    this.defaultBroker = isRouteResolverOptions(routesOrOptions)
      ? routesOrOptions.defaultBroker
      : defaultBroker;

    Object.entries(routes).forEach(([pattern, brokerKey], order) => {
      if (pattern.length === 0) {
        return;
      }

      const segments = splitSegments(pattern);
      let literalCount = 0;
      let starCount = 0;
      let hashCount = 0;
      for (const seg of segments) {
        if (seg === '*') {
          starCount += 1;
        } else if (seg === '#') {
          hashCount += 1;
        } else {
          literalCount += 1;
        }
      }

      if (starCount === 0 && hashCount === 0) {
        this.exactRoutes.set(pattern, brokerKey);
        return;
      }

      this.wildcardRoutes.push({
        pattern,
        brokerKey,
        isExact: false,
        literalCount,
        starCount,
        hashCount,
        order,
      });
    });

    this.wildcardRoutes.sort(compareRouteSpecificity);
  }

  /**
   * Returns the matched broker key for `destination`, or `undefined` if no route
   * or `defaultBroker` is configured.
   */
  tryResolve(destination: string): TBrokerKey | undefined {
    if (destination.length === 0) {
      return this.defaultBroker;
    }

    const exactMatch = this.exactRoutes.get(destination);
    if (exactMatch !== undefined) {
      return exactMatch;
    }

    for (const route of this.wildcardRoutes) {
      if (matchesRoutePattern(destination, route.pattern)) {
        return route.brokerKey;
      }
    }

    return this.defaultBroker;
  }

  /**
   * Resolves `destination` to a broker key or throws `RoutingError` if nothing matches.
   */
  resolve(destination: string): TBrokerKey {
    const resolved = this.tryResolve(destination);
    if (resolved === undefined) {
      throw new RoutingError(destination);
    }
    return resolved;
  }
}
