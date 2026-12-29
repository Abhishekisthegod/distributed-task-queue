-- Atomically remove an orphaned expired Redis inflight entry ONLY when it
-- matches the verified (lease_token, fencing_token) and does not conflict with
-- a newer generation or non-inflight Redis task state.
--
-- Strictly compare-and-remove: returns { 0, "not_inflight" } without modifying
-- meta_key or state_key if the inflight entry is already gone, making repeated
-- calls across concurrent scheduler replicas 100% idempotent.
--
-- KEYS:
--   1: inflight_key
--   2: state_key
--   3: meta_key
--
-- ARGV:
--   1: task_id
--   2: expected_lease_token
--   3: expected_fencing_token
--   4: authoritative_fencing_token (from PostgreSQL)
--   5: tombstone_ttl_seconds

local inflight_key = KEYS[1]
local state_key = KEYS[2]
local meta_key = KEYS[3]

local task_id = ARGV[1]
local expected_lease = ARGV[2]
local expected_gen = tonumber(ARGV[3])
local auth_gen = tonumber(ARGV[4])
local tombstone_ttl = tonumber(ARGV[5])

if expected_lease == nil or expected_lease == "" then
    return { 0, "invalid_lease_token" }
end

if expected_gen == nil or expected_gen < 0 then
    return { 0, "invalid_fencing_token" }
end

if auth_gen == nil or auth_gen < 0 then
    return { 0, "invalid_authoritative_fencing_token" }
end

if expected_gen > auth_gen then
    return { 0, "fencing_token_mismatch" }
end

if tombstone_ttl == nil or tombstone_ttl < 1 then
    return { 0, "invalid_tombstone_ttl" }
end

local time_parts = redis.call("TIME")
local now = tonumber(time_parts[1]) + (tonumber(time_parts[2]) / 1000000.0)
local now_str = string.format("%.6f", now)

-- Strictly do nothing if already removed (prevents clobbering a later replay).
local in_inflight = redis.call("ZSCORE", inflight_key, task_id)
if in_inflight == false then
    return { 0, "not_inflight" }
end

-- Never remove an unexpired Redis lease.
local score = tonumber(in_inflight)
if score == nil or score > now then
    return { 0, "redis_lease_unexpired" }
end

-- Verify exact lease_token and fencing_token ownership on inflight metadata.
local meta_lease = redis.call("HGET", meta_key, "lease_token")
local meta_gen = tonumber(redis.call("HGET", meta_key, "fencing_token"))
if meta_lease == false or meta_lease ~= expected_lease or meta_gen == nil or meta_gen ~= expected_gen then
    return { 0, "superseded_inflight" }
end

-- Fail closed if state_key already progressed to a higher generation or conflicting state.
local state_gen = tonumber(redis.call("HGET", state_key, "fencing_token"))
if state_gen ~= nil and state_gen > auth_gen then
    return { 0, "fencing_token_mismatch" }
end

local cur_state = redis.call("HGET", state_key, "state")
if cur_state ~= false and cur_state ~= "inflight" and cur_state ~= "terminal" then
    return { 0, "state_conflict" }
end

local next_gen = math.max(state_gen or 0, expected_gen, auth_gen)

redis.call("ZREM", inflight_key, task_id)
redis.call("DEL", meta_key)
redis.call(
    "HSET",
    state_key,
    "fencing_token",
    tostring(math.floor(next_gen)),
    "state",
    "terminal",
    "updated_at",
    now_str
)
redis.call("EXPIRE", state_key, math.floor(tombstone_ttl))

return { 1, "cleaned" }
