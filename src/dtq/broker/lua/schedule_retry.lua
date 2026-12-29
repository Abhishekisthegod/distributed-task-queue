-- Atomically move an active inflight lease into the delayed ZSET for retry
-- WITHOUT writing a terminal tombstone (preserving monotonic fencing_token).
--
-- Guards:
--   1. Lease exists in inflight ZSET and has NOT expired (Redis server TIME).
--   2. lease_token matches inflight metadata.
--   3. Exact three-way fencing equality: supplied == metadata == state.
--
-- KEYS:
--   1: inflight_key
--   2: delayed_key
--   3: state_key
--   4: meta_key
--
-- ARGV:
--   1: task_id
--   2: lease_token
--   3: fencing_token
--   4: run_at_epoch (Unix epoch float string)
--   5: priority ("HIGH" | "MEDIUM" | "LOW")

local inflight_key = KEYS[1]
local delayed_key = KEYS[2]
local state_key = KEYS[3]
local meta_key = KEYS[4]

local task_id = ARGV[1]
local lease_token = ARGV[2]
local supplied_gen = tonumber(ARGV[3])
local run_at = tonumber(ARGV[4])
local priority = ARGV[5]

if priority ~= "HIGH" and priority ~= "MEDIUM" and priority ~= "LOW" then
    return { 0, "invalid_priority" }
end

if run_at == nil then
    return { 0, "invalid_run_at" }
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

redis.call("ZREM", inflight_key, task_id)
redis.call("DEL", meta_key)
redis.call("ZADD", delayed_key, run_at, task_id)
redis.call(
    "HSET",
    state_key,
    "state",
    "delayed",
    "priority",
    priority,
    "scheduled_at",
    string.format("%.6f", run_at),
    "updated_at",
    now_str
)
redis.call("PERSIST", state_key)

return { 1, "delayed" }
