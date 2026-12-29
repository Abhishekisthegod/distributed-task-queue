-- Atomically promote a due delayed task, replayed task, or reconstructed task
-- into its priority FIFO queue (or restore it to delayed) WITHOUT duplicating
-- queue entries or clobbering an active inflight lease.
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
--   3: min_fencing_token (non-negative integer from PostgreSQL)
--   4: allow_from_terminal ("1" for RETRYING/DLQ replay, "0" otherwise)
--   5: max_notify_len

local queue_high = KEYS[1]
local queue_medium = KEYS[2]
local queue_low = KEYS[3]
local delayed_key = KEYS[4]
local inflight_key = KEYS[5]
local state_key = KEYS[6]
local notify_key = KEYS[7]

local task_id = ARGV[1]
local priority = ARGV[2]
local min_fencing_token = tonumber(ARGV[3])
local allow_from_terminal = ARGV[4] == "1"
local max_notify_len = tonumber(ARGV[5])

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

-- Never clobber an active inflight lease.
if redis.call("ZSCORE", inflight_key, task_id) ~= false then
    return { 0, "inflight" }
end

local existing_state = redis.call("HGET", state_key, "state")
if existing_state == "inflight" then
    return { 0, "inflight" }
end
if existing_state == "terminal" and not allow_from_terminal then
    return { 0, "terminal" }
end

-- Check whether task is already present in any priority queue list.
local ordered_queues = {
    { "HIGH", queue_high },
    { "MEDIUM", queue_medium },
    { "LOW", queue_low },
}
for _, pair in ipairs(ordered_queues) do
    local found_priority = pair[1]
    local found_key = pair[2]
    if redis.call("LPOS", found_key, task_id) ~= false then
        local time_parts = redis.call("TIME")
        local now = tonumber(time_parts[1]) + (tonumber(time_parts[2]) / 1000000.0)
        redis.call("ZREM", delayed_key, task_id)
        local cur_gen = tonumber(redis.call("HGET", state_key, "fencing_token"))
        if cur_gen == nil or min_fencing_token > cur_gen then
            redis.call("HSET", state_key, "fencing_token", tostring(math.floor(min_fencing_token)))
        end
        redis.call(
            "HSET",
            state_key,
            "state",
            "queued",
            "priority",
            found_priority,
            "updated_at",
            string.format("%.6f", now)
        )
        redis.call("HDEL", state_key, "scheduled_at")
        redis.call("PERSIST", state_key)
        return { 0, "queued" }
    end
end

local time_parts = redis.call("TIME")
local now = tonumber(time_parts[1]) + (tonumber(time_parts[2]) / 1000000.0)
local now_str = string.format("%.6f", now)

-- Seed monotonic fencing token from PostgreSQL (never decrease).
local cur_gen = tonumber(redis.call("HGET", state_key, "fencing_token"))
if cur_gen == nil or min_fencing_token > cur_gen then
    redis.call("HSET", state_key, "fencing_token", tostring(math.floor(min_fencing_token)))
end

redis.call("ZREM", delayed_key, task_id)
redis.call("LPUSH", target_queue, task_id)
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

redis.call("LPUSH", notify_key, "1")
redis.call("LTRIM", notify_key, 0, max_notify_len - 1)

return { 1, "promoted" }
