-- Atomically enqueue a task_id into a priority FIFO list or the delayed ZSET
-- with duplicate suppression across active queues, delayed, inflight, and
-- terminal tombstones (including structural fallback when state hash is missing).
--
-- KEYS:
--   1: queue_high
--   2: queue_medium
--   3: queue_low
--   4: delayed_key
--   5: inflight_key
--   6: state_key
--   7: notify_key
--
-- ARGV:
--   1: task_id
--   2: priority ("HIGH" | "MEDIUM" | "LOW")
--   3: delayed_epoch_or_empty ("" for immediate, numeric Unix epoch for delayed)
--   4: min_fencing_token (non-negative integer seed from PostgreSQL)
--   5: front_flag ("1" -> RPUSH head, "0" -> LPUSH tail)
--   6: max_notify_len (positive integer cap on notify list)

local queue_high = KEYS[1]
local queue_medium = KEYS[2]
local queue_low = KEYS[3]
local delayed_key = KEYS[4]
local inflight_key = KEYS[5]
local state_key = KEYS[6]
local notify_key = KEYS[7]

local task_id = ARGV[1]
local priority = ARGV[2]
local delayed_epoch = ARGV[3]
local min_fencing_token = tonumber(ARGV[4])
local front_flag = ARGV[5]
local max_notify_len = tonumber(ARGV[6])

local priority_queues = {
    HIGH = queue_high,
    MEDIUM = queue_medium,
    LOW = queue_low,
}

local target_queue = priority_queues[priority]
if not target_queue then
    return { 0, "invalid_priority" }
end

if min_fencing_token == nil or min_fencing_token < 0 then
    return { 0, "invalid_fencing_seed" }
end

if max_notify_len == nil or max_notify_len < 1 then
    return { 0, "invalid_notify_cap" }
end

local time_parts = redis.call("TIME")
local now = tonumber(time_parts[1]) + (tonumber(time_parts[2]) / 1000000.0)
local now_str = string.format("%.6f", now)

-- 1. Check authoritative Redis state hash first.
local existing_state = redis.call("HGET", state_key, "state")
if existing_state == "queued"
    or existing_state == "delayed"
    or existing_state == "inflight"
    or existing_state == "terminal"
then
    return { 0, existing_state }
end

-- 2. Structural duplicate detection when state hash is missing or incomplete.
if redis.call("ZSCORE", delayed_key, task_id) ~= false then
    redis.call("HSET", state_key, "state", "delayed", "updated_at", now_str)
    redis.call("PERSIST", state_key)
    return { 0, "delayed" }
end

if redis.call("ZSCORE", inflight_key, task_id) ~= false then
    -- Fail closed: repair state marker only; do not guess/seed fencing_token.
    redis.call("HSET", state_key, "state", "inflight", "updated_at", now_str)
    redis.call("PERSIST", state_key)
    return { 0, "inflight" }
end

local ordered_queues = {
    { "HIGH", queue_high },
    { "MEDIUM", queue_medium },
    { "LOW", queue_low },
}
for _, pair in ipairs(ordered_queues) do
    local found_priority = pair[1]
    local found_key = pair[2]
    if redis.call("LPOS", found_key, task_id) ~= false then
        redis.call(
            "HSET",
            state_key,
            "state",
            "queued",
            "priority",
            found_priority,
            "updated_at",
            now_str
        )
        redis.call("PERSIST", state_key)
        return { 0, "queued" }
    end
end

-- 3. Seed monotonic fencing token from PostgreSQL (never decrease).
local cur_gen = tonumber(redis.call("HGET", state_key, "fencing_token"))
if cur_gen == nil or min_fencing_token > cur_gen then
    redis.call("HSET", state_key, "fencing_token", tostring(math.floor(min_fencing_token)))
end

-- 4. Delayed enqueue vs immediate FIFO enqueue.
if delayed_epoch ~= "" then
    local run_at = tonumber(delayed_epoch)
    if run_at == nil then
        return { 0, "invalid_delayed_epoch" }
    end
    redis.call("ZADD", delayed_key, run_at, task_id)
    redis.call(
        "HSET",
        state_key,
        "state",
        "delayed",
        "priority",
        priority,
        "enqueued_at",
        now_str,
        "scheduled_at",
        string.format("%.6f", run_at),
        "updated_at",
        now_str
    )
    redis.call("PERSIST", state_key)
    return { 1, "delayed" }
end

if front_flag == "1" then
    redis.call("RPUSH", target_queue, task_id)
else
    redis.call("LPUSH", target_queue, task_id)
end

redis.call(
    "HSET",
    state_key,
    "state",
    "queued",
    "priority",
    priority,
    "enqueued_at",
    now_str,
    "updated_at",
    now_str
)
redis.call("HDEL", state_key, "scheduled_at")
redis.call("PERSIST", state_key)

-- Bounded best-effort wakeup hint for idle consumers.
redis.call("LPUSH", notify_key, "1")
redis.call("LTRIM", notify_key, 0, max_notify_len - 1)

return { 1, "queued" }
