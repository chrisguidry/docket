local stream_key = KEYS[1]
local known_key = KEYS[2]
local parked_key = KEYS[3]
local queue_key = KEYS[4]
local stream_id_key = KEYS[5]
local runs_key = KEYS[6]
local state_channel = KEYS[7]
local waiter_index = KEYS[8]
local parked_total = KEYS[9]
local progress_key = KEYS[10]
local task_key = ARGV[1]
local when_timestamp = tonumber(ARGV[2])
local is_immediate = ARGV[3] == '1'
local replace = ARGV[4] == '1'
local reschedule_message_id = ARGV[5]
local expected_generation = tonumber(ARGV[6])
local worker_group_name = ARGV[7]
local state_payload = ARGV[8]
local message_start = 9

-- TODO: Remove known_key / parked_key / queue_key / stream_id_key
-- handling in v0.14.0 (legacy key locations).

-- A caller that is rescheduling on behalf of the attempt it just ran
-- (Perpetual's on_complete, or a Retry) passes the generation it holds, so
-- the supersession check rides along with the schedule instead of costing
-- its own HGET.  A newer stored generation means someone else has taken
-- the key and this schedule must not touch it.  A missing runs hash does
-- not refuse the schedule: an eviction or an older clear() can remove the
-- hash of a run that is still going, and that run's retry or next
-- Perpetual run went ahead before this check existed.  0 means "no check",
-- both for callers that don't have a generation and for messages that
-- predate generation tracking.
if expected_generation > 0 then
    local stored = redis.call('HGET', runs_key, 'generation')
    if stored and tonumber(stored) > expected_generation then
        return 'SUPERSEDED'
    end
end

-- Extract message fields
local message = {}
local function_name = nil
local args_data = nil
local kwargs_data = nil
local generation_index = nil
local attempt = 1

for i = message_start, #ARGV, 2 do
    local field_name = ARGV[i]
    local field_value = ARGV[i + 1]
    message[#message + 1] = field_name
    message[#message + 1] = field_value

    -- Extract task data fields for runs hash
    if field_name == 'function' then
        function_name = field_value
    elseif field_name == 'args' then
        args_data = field_value
    elseif field_name == 'kwargs' then
        kwargs_data = field_value
    elseif field_name == 'attempt' then
        attempt = field_value
    elseif field_name == 'generation' then
        generation_index = #message
    end
end

-- Handle rescheduling from stream: atomically ACK the original message and
-- re-route the task.  Prevents both task loss (ACK before reschedule) and
-- duplicate execution (reschedule before ACK with slow reschedule causing
-- redelivery).  Honors is_immediate so a retry with delay=0 lands in the
-- stream right away instead of waiting for the scheduler poll.  Sets
-- 'known' so a concurrent docket.add() for the same key dedups against
-- this rescheduled task.
if reschedule_message_id ~= '' then
    -- Acknowledge and delete the message from the stream
    redis.call('XACK', stream_key, worker_group_name, reschedule_message_id)
    redis.call('XDEL', stream_key, reschedule_message_id)

    -- Increment generation counter
    local new_gen = redis.call('HINCRBY', runs_key, 'generation', 1)
    if generation_index then
        message[generation_index] = tostring(new_gen)
    end

    if is_immediate then
        -- Add directly to stream for immediate execution
        local new_message_id = redis.call('XADD', stream_key, '*', unpack(message))
        redis.call('HSET', runs_key,
            'state', 'queued',
            'when', when_timestamp,
            'known', when_timestamp,
            'stream_id', new_message_id,
            'attempt', attempt,
            'function', function_name,
            'args', args_data,
            'kwargs', kwargs_data
        )
    else
        -- Park task data for future execution
        redis.call('HSET', parked_key, unpack(message))
        redis.call('ZADD', queue_key, when_timestamp, task_key)
        redis.call('HSET', runs_key,
            'state', 'scheduled',
            'when', when_timestamp,
            'known', when_timestamp,
            'attempt', attempt,
            'function', function_name,
            'args', args_data,
            'kwargs', kwargs_data
        )
        redis.call('HDEL', runs_key, 'stream_id')
    end

    -- Clear fields written by the previous attempt's ``_claim`` so the
    -- runs hash describes the rescheduled (queued/scheduled) attempt,
    -- not the worker and start-time of the attempt that just failed.
    redis.call('HDEL', runs_key, 'worker', 'started_at')

    redis.call('PUBLISH', state_channel, state_payload)

    return 'OK'
end

-- Handle replacement: cancel existing task if needed
if replace then
    -- Get stream ID from runs hash (check new location first)
    local existing_message_id = redis.call('HGET', runs_key, 'stream_id')

    -- TODO: Remove in next breaking release (v0.14.0) - check legacy location
    if not existing_message_id then
        existing_message_id = redis.call('GET', stream_id_key)
    end

    if existing_message_id then
        redis.call('XDEL', stream_key, existing_message_id)
        -- A future replacement gets no stream_id when it comes due.
        -- Keeping the old ID would make requeue.lua refuse its delivery.
        redis.call('HDEL', runs_key, 'stream_id')
    end

    redis.call('ZREM', queue_key, task_key)
    redis.call('DEL', parked_key)

    -- TODO: Remove in next breaking release (v0.14.0) - clean up legacy keys
    redis.call('DEL', known_key, stream_id_key)

    -- Note: runs_key is updated below, not deleted
else
    -- An add of a key that holds a run changes nothing.  This script writes
    -- 'known' for each run it queues or schedules, and a claim removes it.  A
    -- claimed run is running, or it waits behind a concurrency limit: parked
    -- in state 'scheduled' with a waiter entry, or woken by a release into
    -- state 'queued' with a stream message.  A worker that parks a run writes
    -- 'known' back, but a worker on an earlier version does not, so those
    -- states are checked too.  The legacy location is checked last.
    local known_exists = redis.call('HEXISTS', runs_key, 'known') == 1
    if not known_exists then
        local state = redis.call('HGET', runs_key, 'state')
        if state == 'running'
            or (state == 'scheduled' and redis.call('HEXISTS', runs_key, 'waiter_entry_id') == 1)
            or (state == 'queued' and redis.call('HEXISTS', runs_key, 'stream_id') == 1) then
            return 'EXISTS'
        end
        -- TODO: Remove in next breaking release (v0.14.0) - check legacy location
        known_exists = redis.call('EXISTS', known_key) == 1
    end
    if known_exists then
        return 'EXISTS'
    end
end


-- A run parked behind a concurrency limit has an entry on that limit's
-- waiter stream, named by its record.  The new run replaces that run, so
-- its entry and the safeguard task it scheduled when it parked are removed
-- here, and the stream's parked counts move with it.  Left on the stream,
-- the entry would be woken in place of the new run, with the old run's
-- arguments.  This runs before the reset below, which would drop the
-- record's waiter fields, and so the entry's location, for a cancelled run.
-- The waiter stream and the safeguard's keys share the docket's hash tag
-- with runs_key.  pydocket's in-memory backend has no HMGET in Lua, so each field
-- is its own HGET, and a key that never parked costs one.
local waiter_stream = redis.call('HGET', runs_key, 'waiter_stream')
local waiter_entry_id = waiter_stream and redis.call('HGET', runs_key, 'waiter_entry_id')
if waiter_entry_id then
    redis.call('XDEL', waiter_stream, waiter_entry_id)
    redis.call('HDEL', runs_key, 'waiter_stream', 'waiter_entry_id')

    -- The same count update as record_parked() in release_and_wake.lua.
    local now = redis.call('XLEN', waiter_stream)
    local before = tonumber(redis.call('ZSCORE', waiter_index, waiter_stream) or 0)
    if now == 0 then
        redis.call('DEL', waiter_stream)
        redis.call('ZREM', waiter_index, waiter_stream)
    else
        redis.call('ZADD', waiter_index, tostring(now), waiter_stream)
    end
    if now ~= before then
        local total = tonumber(redis.call('GET', parked_total) or 0) + now - before
        if total > 0 then
            redis.call('SET', parked_total, tostring(total))
        else
            redis.call('DEL', parked_total)
        end
    end

    -- parked_key and runs_key end with task_key, so cutting it off leaves
    -- the prefixes of the safeguard's parked hash and record.
    local safeguard_key = '__safeguard__:' .. task_key
    redis.call('ZREM', queue_key, safeguard_key)
    redis.call('DEL', string.sub(parked_key, 1, #parked_key - #task_key) .. safeguard_key)
    redis.call('DEL', string.sub(runs_key, 1, #runs_key - #task_key) .. safeguard_key)

    -- The replaced run was claimed before it parked, and the claim made its
    -- progress hash.  A record that a producer without this cleanup moved to
    -- a newer run still names the old entry, and once a worker claims that
    -- run the hash is its own, so the hash stays while the record is running.
    -- A caller from before progress_key was declared passes nine keys, and
    -- its replace leaves the hash as it did then.
    if progress_key and redis.call('HGET', runs_key, 'state') ~= 'running' then
        redis.call('DEL', progress_key)
    end
end

-- A key used again after its run ended: terminal.lua gave that run's
-- record an expiry of execution_ttl, which the new run would inherit, so
-- the record could expire before a worker claims the new run (it is then
-- refused as superseded) or while it runs (it then can't be seen, and the
-- key no longer refuses a duplicate).  The new run starts a record of its
-- own, keeping only the generation counter.
local previous_state = redis.call('HGET', runs_key, 'state')
if previous_state == 'completed' or previous_state == 'failed' or previous_state == 'cancelled' then
    local previous_generation = redis.call('HGET', runs_key, 'generation')
    redis.call('DEL', runs_key)
    if previous_generation then
        redis.call('HSET', runs_key, 'generation', previous_generation)
    end
end

-- A Perpetual schedules its own successor before it publishes completion.
-- Its generation tells terminal.lua whose completion the key still expects.
-- An outside replace has no expected generation.
if replace and expected_generation > 0 then
    redis.call('HSET', runs_key, 'perpetual_from', expected_generation)
elseif previous_state then
    redis.call('HDEL', runs_key, 'perpetual_from')
end

-- Increment generation counter
local new_gen = redis.call('HINCRBY', runs_key, 'generation', 1)
if generation_index then
    message[generation_index] = tostring(new_gen)
end

-- A new run starts without the previous run's ending, so a reused key
-- never shows the old worker, error, completion time, or result.
redis.call('HDEL', runs_key, 'worker', 'started_at', 'completed_at', 'error', 'error_type', 'result_key')

if is_immediate then
    -- Add to stream for immediate execution
    local message_id = redis.call('XADD', stream_key, '*', unpack(message))

    -- Store state and metadata in runs hash
    redis.call('HSET', runs_key,
        'state', 'queued',
        'when', when_timestamp,
        'known', when_timestamp,
        'stream_id', message_id,
        'attempt', attempt,
        'function', function_name,
        'args', args_data,
        'kwargs', kwargs_data
    )
else
    -- Park task data for future execution
    redis.call('HSET', parked_key, unpack(message))

    -- Add to sorted set queue
    redis.call('ZADD', queue_key, when_timestamp, task_key)

    -- Store state and metadata in runs hash
    redis.call('HSET', runs_key,
        'state', 'scheduled',
        'when', when_timestamp,
        'known', when_timestamp,
        'attempt', attempt,
        'function', function_name,
        'args', args_data,
        'kwargs', kwargs_data
    )
end

redis.call('PUBLISH', state_channel, state_payload)

return 'OK'
