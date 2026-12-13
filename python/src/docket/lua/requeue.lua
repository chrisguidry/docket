local stream_key = KEYS[1]
local runs_key = KEYS[2]
local progress_key = KEYS[3]
local state_channel = KEYS[4]
local worker_group_name = ARGV[1]
local message_id = ARGV[2]
local worker = ARGV[3]
local generation = tonumber(ARGV[4])
local started_at = ARGV[5]
local state_payload = ARGV[6]
local token = ARGV[7]

-- A shutdown can interrupt claim before or after Redis commits it. Requeue
-- only this delivery. Another worker may already have reclaimed it, or a
-- cancel or replacement may have taken the key while the task unwound.
local entry = redis.call('XRANGE', stream_key, message_id, message_id)[1]
if not entry or generation == 0 then
    return 0
end
local current = tonumber(redis.call('HGET', runs_key, 'generation'))
if not current or current > generation then
    redis.call('XACK', stream_key, worker_group_name, message_id)
    redis.call('XDEL', stream_key, message_id)
    if tonumber(redis.call('HGET', progress_key, 'generation')) == generation then
        redis.call('DEL', progress_key)
    end
    return 0
end
local state = redis.call('HGET', runs_key, 'state')
if current ~= generation then
    return 0
end
if state == 'running' then
    -- Two claims can share a name and timestamp. Keep checking both for
    -- older workers whose claim script leaves the previous ID in place.
    if redis.call('HGET', progress_key, 'claim_id') ~= token
        or redis.call('HGET', runs_key, 'worker') ~= worker
        or redis.call('HGET', runs_key, 'started_at') ~= started_at then
        return 0
    end
elseif state == 'queued' then
    local queued = redis.call('HGET', runs_key, 'stream_id')
    if queued and queued ~= message_id then
        return 0
    end
else
    return 0
end

-- Advance the generation so a worker that picked up this message before
-- the handoff, but has not claimed it yet, will refuse its stale copy.
-- Keep the original arguments, attempt and trace fields byte for byte.
local fields = entry[2]
local marked = false
for i = 1, #fields, 2 do
    if fields[i] == 'generation' then
        fields[i + 1] = tostring(generation + 1)
    elseif fields[i] == 'redelivered' then
        marked = true
    end
end
if not marked then
    fields[#fields + 1] = 'redelivered'
    fields[#fields + 1] = '1'
end
local new_id = redis.call('XADD', stream_key, '*', unpack(fields))
redis.call('HSET', runs_key, 'state', 'queued', 'stream_id', new_id,
    'known', redis.call('HGET', runs_key, 'when'), 'generation', generation + 1)
redis.call('HDEL', runs_key, 'worker', 'started_at')
redis.call('DEL', progress_key)
redis.call('XACK', stream_key, worker_group_name, message_id)
redis.call('XDEL', stream_key, message_id)
redis.call('PUBLISH', state_channel, state_payload)
return 1
