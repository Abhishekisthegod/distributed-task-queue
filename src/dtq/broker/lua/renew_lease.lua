-- Atomically renew an active inflight task lease using Redis server TIME.
--
-- Guards:
--   1. Lease exists in inflight ZSET and has NOT expired (Redis server TIME).
--   2. lease_token matches inflight metadata.
--   3. Exact three-way fencing equality: supplied == metadata == state.
--
-- KEYS:
--   1: inflight_key
--   2: state_key
--   3: meta_key
--
-- ARGV:
--   1: task_id
--   2: lease_token
--   3: fencing_token
--   4: lease_ttl_seconds

local inflight_key = KEYS[1]
local state_key = KEYS[2]
local meta_key = KEYS[3]

local task_id = ARGV[1]
local lease_token = ARGV[2]
local supplied_gen = tonumber(ARGV[3])
local lease_ttl = tonumber(ARGV[4])

if lease_ttl == nil or lease_ttl <= 0 then
    return { 0, "invalid_lease_ttl" }
end

local time_parts = redis.call("TIME")
local now = tonumber(time_parts[1]) + (tonumber(time_parts[2]) / 1000000.0)
local now_str = string.format("%.6f", now)

local score = tonumber(redis.call("ZSCORE", inflight_key, task_id))
if score == nil or score <= now then
    return { 0, "lease_expired" }
end

local meta_lease = redis.call("HGET", meta_key, "lease_token")
if meta_lease == false or meta_lease ~= lease_token then
    return { 0, "lease_token_mismatch" }
end

local meta_gen = tonumber(redis.call("HGET", meta_key, "fencing_token"))
local state_gen = tonumber(redis.call("HGET", state_key, "fencing_token"))
if supplied_gen == nil
    or meta_gen == nil
    or state_gen == nil
    or supplied_gen ~= meta_gen
    or supplied_gen ~= state_gen
then
    return { 0, "fencing_token_mismatch" }
end

local new_expires_at = now + lease_ttl
local expires_str = string.format("%.6f", new_expires_at)

redis.call("ZADD", inflight_key, new_expires_at, task_id)
redis.call("HSET", state_key, "updated_at", now_str)

return { 1, expires_str }
