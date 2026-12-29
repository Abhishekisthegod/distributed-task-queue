-- Best-effort cancellation cleanup for queued or delayed tasks.
--
-- Safeguard: checks ACTUAL inflight membership (inflight ZSET, inflight meta
-- hash, AND state hash) before performing any deletion or writing a terminal
-- tombstone. Never invalidates an active or unreaped lease, even if the state
-- hash is missing or inconsistent.
--
-- KEYS:
--   1: queue_high
--   2: queue_medium
--   3: queue_low
--   4: delayed_key
--   5: inflight_key
--   6: state_key
--   7: meta_key
--
-- ARGV:
--   1: task_id
--   2: tombstone_ttl_seconds

local queue_high = KEYS[1]
local queue_medium = KEYS[2]
local queue_low = KEYS[3]
local delayed_key = KEYS[4]
local inflight_key = KEYS[5]
local state_key = KEYS[6]
local meta_key = KEYS[7]

local task_id = ARGV[1]
local tombstone_ttl = tonumber(ARGV[2])

if tombstone_ttl == nil or tombstone_ttl < 1 then
    return { 0, "invalid_tombstone_ttl" }
end

-- Check actual inflight membership BEFORE any mutation.
if redis.call("ZSCORE", inflight_key, task_id) ~= false then
    return { 0, "inflight" }
end
if redis.call("EXISTS", meta_key) == 1 then
    return { 0, "inflight" }
end
if redis.call("HGET", state_key, "state") == "inflight" then
    return { 0, "inflight" }
end

local time_parts = redis.call("TIME")
local now = tonumber(time_parts[1]) + (tonumber(time_parts[2]) / 1000000.0)
local now_str = string.format("%.6f", now)

redis.call("LREM", queue_high, 0, task_id)
redis.call("LREM", queue_medium, 0, task_id)
redis.call("LREM", queue_low, 0, task_id)
redis.call("ZREM", delayed_key, task_id)

redis.call("HSET", state_key, "state", "terminal", "updated_at", now_str)
redis.call("EXPIRE", state_key, math.floor(tombstone_ttl))

return { 1, "removed" }
