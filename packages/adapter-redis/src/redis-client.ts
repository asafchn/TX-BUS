/**
 * Minimal structural Redis client contract compatible with `ioredis` (`Redis` / `Cluster`),
 * `adaptNodeRedis()`, and lightweight in-memory test doubles.
 */
export interface RedisLikeClient {
  get(key: string): Promise<string | null>;
  set(
    key: string,
    value: string,
    exMode: 'EX',
    ttlSeconds: number,
    nxMode: 'NX',
  ): Promise<string | null>;
  eval(
    script: string,
    numKeys: number,
    ...args: Array<string | number>
  ): Promise<unknown>;
}

/**
 * Minimal structural interface matching `node-redis` v4 (`createClient()`) command signatures.
 */
export interface NodeRedisLikeClient {
  get(key: string): Promise<string | null>;
  set(
    key: string,
    value: string,
    options?: { NX?: boolean; EX?: number },
  ): Promise<string | null>;
  eval(
    script: string,
    options: { keys: string[]; arguments: string[] },
  ): Promise<unknown>;
}

/**
 * Adapts a `node-redis` v4 client (`createClient()`) to `RedisLikeClient`.
 */
export function adaptNodeRedis(client: NodeRedisLikeClient): RedisLikeClient {
  return {
    get(key: string): Promise<string | null> {
      return client.get(key);
    },
    set(
      key: string,
      value: string,
      _exMode: 'EX',
      ttlSeconds: number,
      _nxMode: 'NX',
    ): Promise<string | null> {
      return client.set(key, value, { NX: true, EX: ttlSeconds });
    },
    eval(
      script: string,
      numKeys: number,
      ...args: Array<string | number>
    ): Promise<unknown> {
      const normalized = args.map((arg) => String(arg));
      const keys = normalized.slice(0, numKeys);
      const scriptArgs = normalized.slice(numKeys);
      return client.eval(script, { keys, arguments: scriptArgs });
    },
  };
}
