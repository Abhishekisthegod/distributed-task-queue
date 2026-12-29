-- Atomically claim a task_id using 5:2:1 Weighted Fair Queuing (FIFO per queue),
-- record a time-bounded lease using Redis server TIME, and increment the
-- per-task monotonic fencing_token.
--
-- Safeguard (M1/M2): refuses to run HINCRBY if the task-state hash, state
-- field, or fencing_token seed is missing or corrupted. Before pushing back,
-- checks LPOS to prevent duplicate list insertion. Returns
-- {"missing_state", task_id, priority} after pushing the task_id back to the
-- queue tail (anti-spin trade-off: sacrifices strict FIFO position for that
-- damaged task so healthy tasks behind it are not blocked by a tight spin loop).
-- Only drops popped entries when state is explicitly "inflight", "delayed", or
-- "terminal" (confirmed duplicates). Never advances wfq_cursor on failed claims.
--
-- KEYS:
--   1: queue_high
--   2: queue_medium
--   3: queue_low
--   4: inflight_key
--   5: wfq_cursor_key
--
-- ARGV:
--   1: state_prefix (e.g. "dtq:task:state:")
--   2: meta_prefix  (e.g. "dtq:inflight:meta:")
--   3: worker_id
--   4: lease_token (random UUID ownership token)
--   5: lease_ttl_seconds (> 0)
--   6: allowed_queues_csv (e.g. "HIGH,MEDIUM,LOW")

local queue_high = KEYS[1]
local queue_medium = KEYS[2]
local queue_low = KEYS[3]
local inflight_key = KEYS[4]
local wfq_cursor_key = KEYS[5]

local state_prefix = ARGV[1]
local meta_prefix = ARGV[2]
local worker_id = ARGV[3]
local lease_token = ARGV[4]
local lease_ttl = tonumber(ARGV[5])
local allowed_csv = ARGV[6]

if lease_ttl == nil or lease_ttl <= 0 then
    return { "error", "invalid_lease_ttl" }
end

local queue_keys = {
    HIGH = queue_high,
    MEDIUM = queue_medium,
    LOW = queue_low,
}

-- Parse allowed priority set.
local allowed = {}
for token in string.gmatch(allowed_csv, "[^,]+") do
    local p = string.upper(token)
    if queue_keys[p] then
        allowed[p] = true
    end
end

-- Build filtered WFQ schedule from the 5:2:1 base cycle so any subset preserves
-- exact relative fairness (e.g. MEDIUM:LOW = 2:1, HIGH:LOW = 5:1).
local base_schedule = { "HIGH", "HIGH", "HIGH", "MEDIUM", "HIGH", "HIGH", "MEDIUM", "LOW" }
local schedule = {}
for _, p in ipairs(base_schedule) do
    if allowed[p] then
        table.insert(schedule, p)
    end
end

if #schedule == 0 then
    return { "empty" }
end

local cursor = tonumber(redis.call("GET", wfq_cursor_key)) or 0
local start_idx = (cursor % #schedule) + 1

-- Deduplicated probe order starting from the current WFQ slot.
local probe_order = {}
local seen = {}
for offset = 0, #schedule - 1 do
    local idx = ((start_idx - 1 + offset) % #schedule) + 1
    local p = schedule[idx]
    if not seen[p] then
        seen[p] = true
        table.insert(probe_order, p)
    end
end

local task_id = false
local chosen_priority = nil
local chosen_queue_key = nil

for _, p in ipairs(probe_order) do
    local qkey = queue_keys[p]
    local popped = redis.call("RPOP", qkey)
    if popped ~= false then
        task_id = popped
        chosen_priority = p
        chosen_queue_key = qkey
        break
    end
end

if task_id == false then
    return { "empty" }
end

local state_key = state_prefix .. task_id
local meta_key = meta_prefix .. task_id

local function restore_to_tail(queue_key, id)
    if redis.call("LPOS", queue_key, id) == false then
        redis.call("LPUSH", queue_key, id)
    end
end

-- Safeguard: never call HINCRBY on a missing state hash or missing fencing seed.
if redis.call("EXISTS", state_key) == 0
    or redis.call("HEXISTS", state_key, "fencing_token") == 0
then
    restore_to_tail(chosen_queue_key, task_id)
    return { "missing_state", task_id, chosen_priority, "missing_hash_or_seed" }
end

local cur_gen = tonumber(redis.call("HGET", state_key, "fencing_token"))
if cur_gen == nil or cur_gen < 0 or math.floor(cur_gen) ~= cur_gen then
    restore_to_tail(chosen_queue_key, task_id)
    return { "missing_state", task_id, chosen_priority, "invalid_fencing_seed" }
end

local current_state = redis.call("HGET", state_key, "state")
if current_state == "inflight"
    or current_state == "delayed"
    or current_state == "terminal"
then
    -- Confirmed duplicate entry whose task already lives elsewhere or finished.
    return { "invalid_state", task_id, chosen_priority, current_state }
end

if current_state ~= "queued" then
    -- Missing or corrupted state field: never silently drop the task.
    restore_to_tail(chosen_queue_key, task_id)
    local detail = current_state == false and "missing_state_field" or tostring(current_state)
    return { "missing_state", task_id, chosen_priority, detail }
end

local time_parts = redis.call("TIME")
local now = tonumber(time_parts[1]) + (tonumber(time_parts[2]) / 1000000.0)
local now_str = string.format("%.6f", now)
local expires_at = now + lease_ttl
local expires_str = string.format("%.6f", expires_at)

local new_fencing_token = redis.call("HINCRBY", state_key, "fencing_token", 1)
redis.call(
    "HSET",
    state_key,
    "state",
    "inflight",
    "priority",
    chosen_priority,
    "updated_at",
    now_str
)
redis.call("PERSIST", state_key)

redis.call(
    "HSET",
    meta_key,
    "worker_id",
    worker_id,
    "lease_token",
    lease_token,
    "fencing_token",
    tostring(new_fencing_token),
    "priority",
    chosen_priority,
    "claimed_at",
    now_str
)
redis.call("ZADD", inflight_key, expires_at, task_id)

-- Advance WFQ cursor ONLY when a task is actually claimed.
redis.call("INCR", wfq_cursor_key)

return { "claimed", task_id, chosen_priority, tostring(new_fencing_token), expires_str }
