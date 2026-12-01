local key = KEYS[1]
local token = ARGV[1]
local window_ms = tonumber(ARGV[2])

-- Takes a cooldown for window_ms.  Returns 1 when this call holds the
-- cooldown and the task runs, 0 when another call holds it.
--
-- The key holds a token made for this call alone.  A client can send this
-- script again after its connection dropped before the reply, though Redis
-- already ran it, and the repeat finds its own token in the key.  token
-- must be unique to each call: a later delivery of the same task makes a
-- new one, so it still cools down.
if redis.call('SET', key, token, 'NX', 'PX', window_ms) then
    return 1
end
if redis.call('GET', key) == token then
    return 1
end
return 0
