local slots_key = KEYS[1]
local waiters_stream = KEYS[2]
local stream_key = KEYS[3]
local queue_key = KEYS[4]
local waiter_index = KEYS[5]
local parked_total = KEYS[6]
local task_key = ARGV[1]
local max_concurrent = tonumber(ARGV[2])
local stale_threshold = tonumber(ARGV[3])
local runs_prefix = ARGV[4]
local state_prefix = ARGV[5]
local parked_prefix = ARGV[6]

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

-- Release this task's slot and, if waiters are parked, hand the freed
-- capacity off by re-injecting the oldest waiter(s) into the main
-- stream.  Stale peer slots are scavenged opportunistically, but only
-- when waiters exist -- we don't want to prematurely evict slots held
-- by briefly-paused live workers.
--
-- A waiter entry is forwarded only while it belongs to its key's current
-- run: the run is parked (state ``scheduled``), its record names this
-- entry, and the entry carries the record's generation.  Any other entry
-- is XDEL'd without being forwarded, and the wake reads on until it has
-- forwarded one waiter for each free slot or the stream ends.  This is the
-- backstop for a cancel whose publish the dependency's cancel subscriber
-- missed (Redis pub/sub is fire-and-forget), and for an entry that a
-- schedule.lua which does not remove waiter entries left behind when it
-- replaced the run: neither may run.

-- Inline JSON-string escaper for the common cases (`\`, `"`, and the
-- three named whitespace controls).  Task keys are user-supplied: if a
-- caller passes a key containing other control characters (NUL, BEL,
-- VT, FF, ESC, etc.) the published payload will not parse as strict
-- JSON.  GIGO -- callers should give us readable keys.
local function json_escape(s)
    s = s:gsub('\\', '\\\\')
    s = s:gsub('"', '\\"')
    s = s:gsub('\n', '\\n')
    s = s:gsub('\r', '\\r')
    s = s:gsub('\t', '\\t')
    return s
end

redis.call('ZREM', slots_key, task_key)

local waiters_count = redis.call('XLEN', waiters_stream)
if waiters_count > 0 then
    local stale = redis.call('ZRANGEBYSCORE', slots_key, 0, stale_threshold)
    for _, s in ipairs(stale) do
        redis.call('ZREM', slots_key, s)
    end
end

local capacity = max_concurrent - redis.call('ZCARD', slots_key)
local forwarded = 0
local next_id = '-'
while forwarded < capacity do
    local entries = redis.call('XRANGE', waiters_stream, next_id, '+', 'COUNT', capacity - forwarded)
    if #entries == 0 then
        break
    end
    for _, entry in ipairs(entries) do
        local waiter_id = entry[1]
        local fields = entry[2]
        next_id = '(' .. waiter_id

        -- The waiter's task_key addresses its runs hash and its state-change
        -- pubsub channel.
        local waiter_task_key, waiter_generation
        for i = 1, #fields, 2 do
            if fields[i] == 'key' then
                waiter_task_key = fields[i + 1]
            elseif fields[i] == 'generation' then
                waiter_generation = fields[i + 1]
            end
        end

        local runs_key = runs_prefix .. waiter_task_key
        local state = redis.call('HGET', runs_key, 'state')
        local named_entry = redis.call('HGET', runs_key, 'waiter_entry_id')

        -- A missing runs hash (DELed by a cancel with execution_ttl=0), a
        -- cancelled or finished run, or a newer run of the key all mean this
        -- entry must not be revived.  An entry without a generation comes
        -- from a message that predates generations, which claim.lua does
        -- not check either.
        local live = state == 'scheduled'
            and named_entry == waiter_id
            and (waiter_generation == nil or waiter_generation == redis.call('HGET', runs_key, 'generation'))
        local safeguard_key = '__safeguard__:' .. waiter_task_key
        if not live then
            redis.call('XDEL', waiters_stream, waiter_id)
            -- The safeguard is named for the key, so while the record names
            -- another parked entry, the safeguard belongs to that entry.
            if not (state == 'scheduled' and named_entry and named_entry ~= waiter_id) then
                redis.call('ZREM', queue_key, safeguard_key)
                redis.call('DEL', parked_prefix .. safeguard_key)
                redis.call('DEL', runs_prefix .. safeguard_key)
            end
        else
            local new_gen = redis.call('HINCRBY', runs_key, 'generation', 1)
            for i = 1, #fields, 2 do
                if fields[i] == 'generation' then
                    fields[i + 1] = tostring(new_gen)
                end
            end

            local main_id = redis.call('XADD', stream_key, '*', unpack(fields))
            redis.call('XDEL', waiters_stream, waiter_id)
            redis.call('HSET', runs_key, 'state', 'queued', 'stream_id', main_id)
            redis.call('HDEL', runs_key, 'waiter_stream', 'waiter_entry_id')

            -- Cancel the safeguard task this waiter scheduled on park.
            -- It's no longer needed; leaving it in the future queue would
            -- keep the worker awake for one redelivery_timeout for nothing.
            redis.call('ZREM', queue_key, safeguard_key)
            redis.call('DEL', parked_prefix .. safeguard_key)
            redis.call('DEL', runs_prefix .. safeguard_key)

            local payload = '{"type":"state","key":"' .. json_escape(waiter_task_key) .. '","state":"queued"}'
            redis.call('PUBLISH', state_prefix .. waiter_task_key, payload)
            forwarded = forwarded + 1
        end
    end
end

if redis.call('ZCARD', slots_key) == 0 then
    redis.call('DEL', slots_key)
end
record_parked()
