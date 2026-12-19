/**
 * Atomically acquires an idempotency key with `SET ... EX ttl NX` or returns the
 * existing value in a single Redis round-trip (eliminating `SET` -> `GET` expiry races).
 *
 * KEYS[1] = Redis key
 * ARGV[1] = serialized IN_PROGRESS JSON payload
 * ARGV[2] = TTL in seconds (positive integer)
 * Returns `{ 'ACQUIRED' }` or `{ 'EXISTING', existingJson }`.
 */
export const ACQUIRE_IF_ABSENT_LUA = `
local ttl = tonumber(ARGV[2])
if not ttl or ttl < 1 or ttl ~= math.floor(ttl) then
  return redis.error_reply('ERR invalid TTL: must be a positive integer')
end
local acquired = redis.call('SET', KEYS[1], ARGV[1], 'EX', ttl, 'NX')
if acquired then
  return { 'ACQUIRED' }
end
local existing = redis.call('GET', KEYS[1])
if not existing then
  return { 'RETRY' }
end
return { 'EXISTING', existing }
`.trim();

/**
 * Atomically transitions an `IN_PROGRESS` idempotency key to `COMPLETED` with TTL
 * only if the stored `fenceToken` matches `ARGV[1]`, preserving `ownerId` and
 * `createdAt` metadata if present on the existing `IN_PROGRESS` record.
 *
 * KEYS[1] = Redis key
 * ARGV[1] = expected fenceToken
 * ARGV[2] = TTL in seconds (positive integer)
 * ARGV[3] = serialized JSON payload for the COMPLETED record
 * Returns 1 if transitioned, 0 if missing / expired / fenceToken mismatch / already COMPLETED.
 */
export const COMPLETE_IF_FENCED_LUA = `
local ttl = tonumber(ARGV[2])
if not ttl or ttl < 1 or ttl ~= math.floor(ttl) then
  return redis.error_reply('ERR invalid TTL: must be a positive integer')
end
local raw = redis.call('GET', KEYS[1])
if not raw then
  return 0
end
local ok, decoded = pcall(cjson.decode, raw)
if not ok or type(decoded) ~= 'table' then
  return 0
end
if decoded['fenceToken'] ~= ARGV[1] or decoded['status'] ~= 'IN_PROGRESS' then
  return 0
end
local extra = ''
if decoded['ownerId'] ~= nil and decoded['ownerId'] ~= cjson.null then
  extra = extra .. ',"ownerId":' .. cjson.encode(tostring(decoded['ownerId']))
end
if decoded['createdAt'] ~= nil and decoded['createdAt'] ~= cjson.null then
  extra = extra .. ',"createdAt":' .. cjson.encode(tostring(decoded['createdAt']))
end
local payload = ARGV[3]
if #extra > 0 and string.sub(payload, -1) == '}' then
  payload = string.sub(payload, 1, -2) .. extra .. '}'
end
redis.call('SET', KEYS[1], payload, 'EX', ttl)
return 1
`.trim();

/**
 * Atomically deletes an `IN_PROGRESS` idempotency key only if the stored
 * `fenceToken` matches `ARGV[1]`.
 *
 * KEYS[1] = Redis key
 * ARGV[1] = expected fenceToken
 * Returns 1 if deleted, 0 otherwise.
 */
export const RELEASE_IF_FENCED_LUA = `
local raw = redis.call('GET', KEYS[1])
if not raw then
  return 0
end
local ok, decoded = pcall(cjson.decode, raw)
if not ok or type(decoded) ~= 'table' then
  return 0
end
if decoded['fenceToken'] ~= ARGV[1] or decoded['status'] ~= 'IN_PROGRESS' then
  return 0
end
return redis.call('DEL', KEYS[1])
`.trim();

/**
 * Atomically extends the TTL of an `IN_PROGRESS` idempotency key only if the
 * stored `fenceToken` matches `ARGV[1]`.
 *
 * KEYS[1] = Redis key
 * ARGV[1] = expected fenceToken
 * ARGV[2] = new TTL in seconds (positive integer)
 * Returns 1 if extended, 0 otherwise.
 */
export const EXTEND_LEASE_IF_FENCED_LUA = `
local ttl = tonumber(ARGV[2])
if not ttl or ttl < 1 or ttl ~= math.floor(ttl) then
  return redis.error_reply('ERR invalid TTL: must be a positive integer')
end
local raw = redis.call('GET', KEYS[1])
if not raw then
  return 0
end
local ok, decoded = pcall(cjson.decode, raw)
if not ok or type(decoded) ~= 'table' then
  return 0
end
if decoded['fenceToken'] ~= ARGV[1] or decoded['status'] ~= 'IN_PROGRESS' then
  return 0
end
return redis.call('EXPIRE', KEYS[1], ttl)
`.trim();
