local slots_key = KEYS[1]
local waiters_stream = KEYS[2]
local stream_key = KEYS[3]
local runs_key = KEYS[4]
local waiter_index = KEYS[5]
local parked_total = KEYS[6]
local max_concurrent = tonumber(ARGV[1])
local task_key = ARGV[2]
local current_time = tonumber(ARGV[3])
local is_redelivery = ARGV[4] == '1'
local stale_threshold = tonumber(ARGV[5])
local key_ttl = tonumber(ARGV[6])
local message_id = ARGV[7]
local worker_group_name = ARGV[8]
local state_channel = ARGV[9]
local state_payload = ARGV[10]
local token = ARGV[11]
local message_start = 12

-- Records how many tasks are parked on this stream, and moves the docket's
-- total by the difference from the count recorded before.  A count that is
-- wrong for a stream is right again after any script runs on that stream.
local function record_parked()
    local now = redis.call('XLEN', waiters_stream)
    local before = tonumber(redis.call('ZSCORE', waiter_index, waiters_stream) or 0)
    if now == 0 then
        redis.call('DEL', waiters_stream)
        redis.call('ZREM', waiter_index, waiters_stream)
    else
        redis.call('ZADD', waiter_index, tostring(now), waiters_stream)
    end
    if now ~= before then
        local total = tonumber(redis.call('GET', parked_total) or 0) + now - before
        if total > 0 then
            redis.call('SET', parked_total, tostring(total))
        else
            redis.call('DEL', parked_total)
        end
    end
end

-- Acquire a concurrency slot, or park the task on the waiter stream
-- atomically.  Returns 1 if acquired (task should run), 0 if parked
-- (the inflight stream message has been XACK+XDEL'd and re-XADD'd
-- into the waiter stream; caller raises ConcurrencyBlocked(handled=True)
-- so the worker takes no further action).  It also returns 0 for a
-- delivery that a newer one superseded, after acking and deleting its
-- message and writing nothing else.
--
-- A client can send this script again after its connection dropped before
-- the reply, though Redis already ran it.  The caller makes token once for
-- each admission, so a repeat carries the same token and a distinct
-- delivery of the same key carries another.  A first run that acquired
-- writes its token to the task's record as slot_token, and a repeat that
-- finds its token there while the task holds a slot runs, as the first run
-- would have had its reply arrived: even when a replace has since put a
-- newer delivery in place, which parks behind that slot and is woken by its
-- release.
--
-- A cancel with no execution TTL between the first run and the repeat
-- deletes the task's record, so the repeat cannot find its token.  The
-- repeat parks behind its own slot, and the park writes the record back, so
-- the cancelled task runs about one redelivery timeout later, once that slot
-- goes stale.  A cancel followed by a replace resets the record, because
-- schedule.lua keeps only its generation, so slot_token is gone: the repeat
-- is superseded, and the replacement waits behind the unreleased slot until
-- the slot goes stale.  The reset does not carry slot_token over, because
-- the repeat would then run the cancelled task's old arguments.
if redis.call('ZSCORE', slots_key, task_key)
    and redis.call('HGET', runs_key, 'slot_token') == token then
    redis.call('EXPIRE', slots_key, key_ttl)
    return 1
end

-- The task's record holds the generation of its newest delivery.  One newer
-- than this delivery's message means something superseded this delivery
-- after its claim: a first run of this call parked the task, which raised
-- the generation, and moved it to the waiter stream (a release may since
-- have woken it), or a replace, a reschedule, or another delivery's park put
-- a newer run in place.  That newer run is the one to run, so this delivery
-- acks and deletes its message, as claim.lua does for a superseded delivery,
-- and returns 0, which the caller handles by doing nothing more.  Without the
-- ack, the message would stay pending until its redelivery, and if the key
-- is used again by then, a record that restarted at generation 1 would let
-- it run with its old arguments.  After a park, the message is already gone,
-- so the ack and the delete change nothing.  Generation 0 means a message
-- from before generations were tracked, which claim.lua does not check
-- either.
local message_generation = 0
for i = message_start, #ARGV, 2 do
    if ARGV[i] == 'generation' then
        message_generation = tonumber(ARGV[i + 1]) or 0
    end
end
if message_generation > 0 then
    local stored = tonumber(redis.call('HGET', runs_key, 'generation') or 0)
    if stored > message_generation then
        redis.call('XACK', stream_key, worker_group_name, message_id)
        redis.call('XDEL', stream_key, message_id)
        return 0
    end
end

-- A task that already holds a slot holds it from an earlier delivery.  Only
-- a redelivery whose original holder went stale can take it over, so the
-- task never runs twice alongside a live peer.  Each acquire below records
-- this call's token, so that a repeat of it runs.
local slot_time = redis.call('ZSCORE', slots_key, task_key)
if slot_time then
    slot_time = tonumber(slot_time)
    if is_redelivery and slot_time <= stale_threshold then
        redis.call('ZADD', slots_key, current_time, task_key)
        redis.call('EXPIRE', slots_key, key_ttl)
        redis.call('HSET', runs_key, 'slot_token', token)
        return 1
    end
else
    if redis.call('ZCARD', slots_key) < max_concurrent then
        redis.call('ZADD', slots_key, current_time, task_key)
        redis.call('EXPIRE', slots_key, key_ttl)
        redis.call('HSET', runs_key, 'slot_token', token)
        return 1
    end

    -- All slots full.  Scavenge any that have gone stale (holder is dead).
    local stale_slots = redis.call('ZRANGEBYSCORE', slots_key, 0, stale_threshold, 'LIMIT', 0, 1)
    if #stale_slots > 0 then
        redis.call('ZREM', slots_key, stale_slots[1])
        redis.call('ZADD', slots_key, current_time, task_key)
        redis.call('EXPIRE', slots_key, key_ttl)
        redis.call('HSET', runs_key, 'slot_token', token)
        return 1
    end
end

-- Park: ACK the main-stream message, re-XADD the payload into the waiter
-- stream.  Doing this here, atomically with the acquire check, keeps a
-- concurrent slot release from missing us in the gap between "blocked" and
-- "parked".
redis.call('XACK', stream_key, worker_group_name, message_id)
redis.call('XDEL', stream_key, message_id)

-- Bump generation so stale redeliveries of this task are superseded on wake,
-- and splice the new value into the message as we forward it.
local new_gen = redis.call('HINCRBY', runs_key, 'generation', 1)
local message = {}
local function_name, args_data, kwargs_data
for i = message_start, #ARGV, 2 do
    local field_name = ARGV[i]
    local field_value = ARGV[i + 1]
    if field_name == 'generation' then
        field_value = tostring(new_gen)
    elseif field_name == 'function' then
        function_name = field_value
    elseif field_name == 'args' then
        args_data = field_value
    elseif field_name == 'kwargs' then
        kwargs_data = field_value
    end
    message[#message + 1] = field_name
    message[#message + 1] = field_value
end

local waiter_entry_id = redis.call('XADD', waiters_stream, '*', unpack(message))

record_parked()

-- Record the waiter's location so the dependency's cancel subscriber can
-- find and XDEL the waiter entry when the task transitions to 'cancelled'.
-- The claim before admission removed 'known', and writing it back makes a
-- docket.add() of this key change nothing, as it does for any queued or
-- scheduled run, including from a producer whose schedule.lua checks only
-- 'known' and 'running'.  The claim after the wake removes it again.
redis.call('HSET', runs_key,
    'state', 'scheduled',
    'known', redis.call('HGET', runs_key, 'when') or tostring(current_time),
    'waiter_stream', waiters_stream,
    'waiter_entry_id', waiter_entry_id,
    'function', function_name,
    'args', args_data,
    'kwargs', kwargs_data
)
-- The claim before admission wrote a worker and a start time, and a parked
-- task has neither until a worker claims it again.
redis.call('HDEL', runs_key, 'stream_id', 'worker', 'started_at')

redis.call('PUBLISH', state_channel, state_payload)

return 0
