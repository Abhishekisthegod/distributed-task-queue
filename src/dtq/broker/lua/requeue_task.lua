-- Atomically release an active inflight lease and push the task_id back onto
-- its priority FIFO queue (duplicate-safe; preserves fencing_token).
--
-- Guards:
--   1. Lease exists in inflight ZSET and has NOT expired (Redis server TIME).
--   2. lease_token matches inflight metadata.
--   3. Exact three-way fencing equality: supplied == metadata == state.
--   4. Requested priority matches both inflight metadata and task state.
--
-- KEYS:
--   1: queue_key
--   2: inflight_key
--   3: state_key
--   4: meta_key
--   5: notify_key
--
-- ARGV:
--   1: task_id
--   2: lease_token
--   3: fencing_token
--   4: front_flag ("1" -> RPUSH head, "0" -> LPUSH tail)
--   5: max_notify_len
--   6: priority ("HIGH" | "MEDIUM" | "LOW")

local queue_key = KEYS[1]
local inflight_key = KEYS[2]
local state_key = KEYS[3]
local meta_key = KEYS[4]
local notify_key = KEYS[5]

local task_id = ARGV[1]
local lease_token = ARGV[2]
local supplied_gen = tonumber(ARGV[3])
local front_flag = ARGV[4]
local max_notify_len = tonumber(ARGV[5])
local requested_priority = ARGV[6]

if requested_priority ~= "HIGH"
    and requested_priority ~= "MEDIUM"
    and requested_priority ~= "LOW"
then
    return { 0, "invalid_priority" }
end

if max_notify_len == nil or max_notify_len < 1 then
    return { 0, "invalid_notify_cap" }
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

local meta_priority = redis.call("HGET", meta_key, "priority")
local state_priority = redis.call("HGET", state_key, "priority")
if meta_priority == false
    or state_priority == false
    or meta_priority ~= requested_priority
    or state_priority ~= requested_priority
then
    return { 0, "priority_mismatch" }
end

redis.call("ZREM", inflight_key, task_id)
redis.call("DEL", meta_key)

-- Duplicate-safe push: only push if not already present in the queue list.
if redis.call("LPOS", queue_key, task_id) == false then
    if front_flag == "1" then
        redis.call("RPUSH", queue_key, task_id)
    else
        redis.call("LPUSH", queue_key, task_id)
    end
end

redis.call("HSET", state_key, "state", "queued", "updated_at", now_str)
redis.call("PERSIST", state_key)

redis.call("LPUSH", notify_key, "1")
redis.call("LTRIM", notify_key, 0, max_notify_len - 1)

return { 1, "requeued" }
