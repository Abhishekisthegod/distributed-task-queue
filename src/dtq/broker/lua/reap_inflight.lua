-- Atomically recover an expired lease in Redis ONLY if inflight metadata
-- still matches the expected (lease_token, fencing_token) recovered in
-- PostgreSQL. Never disturbs a newer lease generation.
--
-- KEYS:
--   1: inflight_key
--   2: delayed_key
--   3: state_key
--   4: meta_key
--
-- ARGV:
--   1: task_id
--   2: expected_lease_token
--   3: expected_fencing_token
--   4: target ("delayed" | "terminal")
--   5: run_at_epoch_or_empty
--   6: priority ("HIGH" | "MEDIUM" | "LOW")
--   7: tombstone_ttl_seconds

local inflight_key = KEYS[1]
local delayed_key = KEYS[2]
local state_key = KEYS[3]
local meta_key = KEYS[4]

local task_id = ARGV[1]
local expected_lease = ARGV[2]
local expected_gen = tonumber(ARGV[3])
local target = ARGV[4]
local run_at_str = ARGV[5]
local priority = ARGV[6]
local tombstone_ttl = tonumber(ARGV[7])

if expected_gen == nil or expected_gen < 0 then
    return { 0, "invalid_fencing_token" }
end

if target ~= "delayed" and target ~= "terminal" then
    return { 0, "invalid_target" }
end

if priority ~= "HIGH" and priority ~= "MEDIUM" and priority ~= "LOW" then
    return { 0, "invalid_priority" }
end

if tombstone_ttl == nil or tombstone_ttl < 1 then
    return { 0, "invalid_tombstone_ttl" }
end

local time_parts = redis.call("TIME")
local now = tonumber(time_parts[1]) + (tonumber(time_parts[2]) / 1000000.0)
local now_str = string.format("%.6f", now)

-- Refuse to disturb a live/newer inflight lease.
local meta_lease = redis.call("HGET", meta_key, "lease_token")
local meta_gen = tonumber(redis.call("HGET", meta_key, "fencing_token"))
local in_inflight = redis.call("ZSCORE", inflight_key, task_id)

if in_inflight ~= false or meta_lease ~= false or meta_gen ~= nil then
    if meta_lease == false or meta_lease ~= expected_lease or meta_gen ~= expected_gen then
        return { 0, "superseded_inflight" }
    end
    local score = tonumber(in_inflight)
    if score ~= nil and score > now then
        return { 0, "redis_lease_unexpired" }
    end
    redis.call("ZREM", inflight_key, task_id)
    redis.call("DEL", meta_key)
end

-- Preserve monotonic fencing token (never decrease).
local cur_gen = tonumber(redis.call("HGET", state_key, "fencing_token"))
if cur_gen == nil or expected_gen > cur_gen then
    redis.call("HSET", state_key, "fencing_token", tostring(math.floor(expected_gen)))
end

if target == "terminal" then
    redis.call("HSET", state_key, "state", "terminal", "updated_at", now_str)
    redis.call("EXPIRE", state_key, math.floor(tombstone_ttl))
    return { 1, "terminal" }
end

local run_at = tonumber(run_at_str)
if run_at == nil then
    return { 0, "invalid_run_at" }
end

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
