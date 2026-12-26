#pragma once

// Every task state transition is a single Lua script, so Redis applies it
// atomically. A coordinator that dies mid-call can no longer leave a task
// removed from `pending` but missing from `running` (a silently lost task),
// and several coordinators can serve the same Redis without a global lock.
//
// Time comes from Redis (TIME), not the coordinator, so lease deadlines are
// consistent no matter which coordinator handled the call.

namespace lua {

// Shared helpers prepended to each script.
inline constexpr const char* kPrelude = R"LUA(
local function now_ms()
  local t = redis.call('TIME')
  return tonumber(t[1]) * 1000 + math.floor(tonumber(t[2]) / 1000)
end

local function event(kind, task, worker, msg)
  local id = redis.call('INCR', 'keel:next_event_id')
  local t = redis.call('TIME')
  redis.call('LPUSH', 'keel:events',
    id .. '\31' .. t[1] .. '\31' .. kind .. '\31' .. task .. '\31' .. worker .. '\31' .. msg)
  redis.call('LTRIM', 'keel:events', 0, 199)
end

local function enqueue(id, prio, now)
  local seq = redis.call('INCR', 'keel:queue_seq')
  redis.call('ZADD', 'keel:pending', tonumber(prio) * 1000000000 - seq, id)
  redis.call('HSET', 'keel:task:' .. id, 'queued_at_ms', now)
end

local function touch_worker(worker, task, now)
  if worker == '' then return end
  redis.call('SADD', 'keel:workers', worker)
  redis.call('HSET', 'keel:worker:' .. worker,
    'worker_id', worker, 'current_task_id', task, 'last_seen_at', math.floor(now / 1000))
end

-- A write is accepted only from the worker holding the current lease token.
local function owned(key, worker, token)
  local s = redis.call('HMGET', key, 'status', 'worker_id', 'lease_token')
  return s[1] == 'RUNNING' and s[2] == worker and s[3] == token
end
)LUA";

// ARGV: name kind range_start range_end chunk_size priority max_attempts
// Returns the new task id.
inline constexpr const char* kSubmit = R"LUA(
local now = now_ms()
local id = 'task-' .. redis.call('INCR', 'keel:next_task_id')
local key = 'keel:task:' .. id
redis.call('HSET', key,
  'id', id, 'name', ARGV[1], 'kind', ARGV[2],
  'range_start', ARGV[3], 'range_end', ARGV[4], 'chunk_size', ARGV[5],
  'priority', ARGV[6], 'max_attempts', ARGV[7],
  'attempts', 0, 'preemptions', 0, 'status', 'QUEUED', 'worker_id', '',
  'checkpoint', ARGV[3], 'result', 0, 'progress_percent', 0, 'error', '',
  'lease_token', 0, 'created_at', math.floor(now / 1000),
  'updated_at', math.floor(now / 1000), 'lease_expires_at', 0)
redis.call('SADD', 'keel:tasks', id)
enqueue(id, ARGV[6], now)
event('SUBMIT', id, '', 'queued ' .. ARGV[1])
return id
)LUA";

// ARGV: worker_id lease_ms
// Returns {task_id, lease_token, queue_wait_ms} or nil when the queue is empty.
inline constexpr const char* kLease = R"LUA(
local worker = ARGV[1]
local now = now_ms()
local top = redis.call('ZREVRANGE', 'keel:pending', 0, 0)
if #top == 0 then
  touch_worker(worker, '', now)
  return false
end
local id = top[1]
local key = 'keel:task:' .. id
redis.call('ZREM', 'keel:pending', id)
local token = redis.call('INCR', 'keel:lease_seq')
local attempts = redis.call('HINCRBY', key, 'attempts', 1)
local expires = now + tonumber(ARGV[2])
local queued_at = tonumber(redis.call('HGET', key, 'queued_at_ms') or now)
redis.call('HSET', key,
  'status', 'RUNNING', 'worker_id', worker, 'lease_token', token, 'error', '',
  'updated_at', math.floor(now / 1000), 'lease_expires_at', math.floor(expires / 1000))
redis.call('ZADD', 'keel:running', expires, id)
touch_worker(worker, id, now)
event('LEASE', id, worker, 'attempt ' .. attempts .. ', token ' .. token)
return {id, tostring(token), tostring(now - queued_at)}
)LUA";

// ARGV: task_id worker_id lease_token lease_ms
// Returns 1 if the lease was extended, 0 if the caller no longer owns it.
inline constexpr const char* kHeartbeat = R"LUA(
local key = 'keel:task:' .. ARGV[1]
if not owned(key, ARGV[2], ARGV[3]) then return 0 end
local now = now_ms()
local expires = now + tonumber(ARGV[4])
redis.call('ZADD', 'keel:running', expires, ARGV[1])
redis.call('HSET', key, 'updated_at', math.floor(now / 1000), 'lease_expires_at', math.floor(expires / 1000))
touch_worker(ARGV[2], ARGV[1], now)
return 1
)LUA";

// ARGV: task_id worker_id lease_token expected_checkpoint new_checkpoint
//       partial_result progress_percent lease_ms
// Returns OK | DUPLICATE | STALE_LEASE | CONFLICT.
inline constexpr const char* kCheckpoint = R"LUA(
local id = ARGV[1]
local key = 'keel:task:' .. id
if not owned(key, ARGV[2], ARGV[3]) then return 'STALE_LEASE' end
local now = now_ms()
local expires = now + tonumber(ARGV[8])
local current = redis.call('HGET', key, 'checkpoint')
if current == ARGV[5] then
  -- Retry of a write that already landed (reply was lost): acknowledge, no-op.
  redis.call('ZADD', 'keel:running', expires, id)
  return 'DUPLICATE'
end
if current ~= ARGV[4] then return 'CONFLICT' end
redis.call('HSET', key,
  'checkpoint', ARGV[5], 'result', ARGV[6], 'progress_percent', ARGV[7],
  'updated_at', math.floor(now / 1000), 'lease_expires_at', math.floor(expires / 1000))
redis.call('ZADD', 'keel:running', expires, id)
touch_worker(ARGV[2], id, now)
event('CHECKPOINT', id, ARGV[2], ARGV[7] .. '%')
return 'OK'
)LUA";

// ARGV: task_id worker_id lease_token success(0|1) result error
// Returns OK | DUPLICATE | STALE_LEASE | CONFLICT.
inline constexpr const char* kComplete = R"LUA(
local id = ARGV[1]
local key = 'keel:task:' .. id
if redis.call('HGET', key, 'completed_token') == ARGV[3] then return 'DUPLICATE' end
if not owned(key, ARGV[2], ARGV[3]) then return 'STALE_LEASE' end
local now = now_ms()
local f = redis.call('HMGET', key, 'checkpoint', 'range_end', 'attempts', 'max_attempts', 'priority')
-- Refuse to finish a task whose final chunk was never committed.
if ARGV[4] == '1' and tonumber(f[1]) <= tonumber(f[2]) then return 'CONFLICT' end
redis.call('ZREM', 'keel:running', id)
touch_worker(ARGV[2], '', now)
if ARGV[4] == '1' then
  redis.call('HSET', key, 'status', 'DONE', 'worker_id', '', 'result', ARGV[5],
    'progress_percent', 100, 'error', '', 'completed_token', ARGV[3],
    'updated_at', math.floor(now / 1000), 'lease_expires_at', 0)
  event('DONE', id, ARGV[2], 'result ' .. ARGV[5])
  return 'OK'
end
redis.call('HSET', key, 'worker_id', '', 'error', ARGV[6], 'completed_token', ARGV[3],
  'updated_at', math.floor(now / 1000), 'lease_expires_at', 0)
if tonumber(f[3]) < tonumber(f[4]) then
  redis.call('HSET', key, 'status', 'QUEUED')
  enqueue(id, f[5], now)
  event('RETRY', id, ARGV[2], ARGV[6])
else
  redis.call('HSET', key, 'status', 'FAILED')
  event('FAILED', id, ARGV[2], ARGV[6])
end
return 'OK'
)LUA";

// ARGV: task_id worker_id lease_token
// Returns the waiting priority if the task yielded, 0 if it should continue,
// -1 if the caller no longer owns the task.
inline constexpr const char* kPreempt = R"LUA(
local id = ARGV[1]
local key = 'keel:task:' .. id
if not owned(key, ARGV[2], ARGV[3]) then return -1 end
local top = redis.call('ZREVRANGE', 'keel:pending', 0, 0)
if #top == 0 then return 0 end
local running_prio = tonumber(redis.call('HGET', key, 'priority'))
local queued_prio = tonumber(redis.call('HGET', 'keel:task:' .. top[1], 'priority'))
if queued_prio <= running_prio then return 0 end
local now = now_ms()
redis.call('ZREM', 'keel:running', id)
local attempts = tonumber(redis.call('HGET', key, 'attempts'))
redis.call('HSET', key, 'status', 'QUEUED', 'worker_id', '', 'lease_expires_at', 0,
  'updated_at', math.floor(now / 1000), 'attempts', math.max(0, attempts - 1))
redis.call('HINCRBY', key, 'preemptions', 1)
enqueue(id, running_prio, now)
touch_worker(ARGV[2], '', now)
event('PREEMPT', id, ARGV[2], 'yielded priority ' .. running_prio .. ' for priority ' .. queued_prio)
return queued_prio
)LUA";

// ARGV: max_batch
// Requeues (or fails) tasks whose lease deadline has passed. Returns
// {requeued, failed}. Idempotent, so overlapping reapers are harmless.
inline constexpr const char* kReap = R"LUA(
local now = now_ms()
local expired = redis.call('ZRANGEBYSCORE', 'keel:running', '-inf', now, 'LIMIT', 0, tonumber(ARGV[1]))
local requeued, failed = 0, 0
for _, id in ipairs(expired) do
  redis.call('ZREM', 'keel:running', id)
  local key = 'keel:task:' .. id
  local f = redis.call('HMGET', key, 'status', 'worker_id', 'attempts', 'max_attempts', 'priority')
  if f[1] == 'RUNNING' then
    redis.call('HSET', key, 'worker_id', '', 'lease_expires_at', 0, 'updated_at', math.floor(now / 1000))
    if tonumber(f[3]) < tonumber(f[4]) then
      redis.call('HSET', key, 'status', 'QUEUED', 'error', 'worker lease expired; task returned to queue')
      enqueue(id, f[5], now)
      event('REQUEUE', id, f[2], 'lease expired')
      requeued = requeued + 1
    else
      redis.call('HSET', key, 'status', 'FAILED', 'error', 'worker lease expired; no attempts left')
      event('FAILED', id, f[2], 'lease expired; no attempts left')
      failed = failed + 1
    end
  end
end
return {requeued, failed}
)LUA";

// ARGV: coordinator_id ttl_ms
// Acquires or renews the reaper leadership lease. Returns 1 if leader.
inline constexpr const char* kLeader = R"LUA(
local current = redis.call('GET', 'keel:leader')
if current == false then
  redis.call('SET', 'keel:leader', ARGV[1], 'PX', ARGV[2])
  event('LEADER', '', ARGV[1], 'acquired reaper leadership')
  return 1
end
if current == ARGV[1] then
  redis.call('PEXPIRE', 'keel:leader', ARGV[2])
  return 1
end
return 0
)LUA";

}  // namespace lua
