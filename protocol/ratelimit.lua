local ratelimit_key = KEYS[1]
local member = ARGV[1]
local now_ms = tonumber(ARGV[2])
local window_ms = tonumber(ARGV[3])
local limit = tonumber(ARGV[4])
local ttl_ms = tonumber(ARGV[5])

-- Atomic sliding-window rate-limit check.  Returns
-- ``[action, retry_after_ms]`` where action is PROCEED (1) or
-- BLOCKED (2).
--
-- A client can send this script again after its connection dropped before
-- the reply, though Redis already ran it.  The caller builds member from a
-- token made once for each admission, so a member already in the window is
-- this call's own entry, and a distinct admission in the same millisecond
-- adds an entry of its own.

-- Prune entries older than the window
local cutoff = now_ms - window_ms
redis.call('ZREMRANGEBYSCORE', ratelimit_key, '-inf', cutoff)

-- Finding this call's member means a first run of this call admitted it.
-- Counting it again would block the run it admitted.
if redis.call('ZSCORE', ratelimit_key, member) then
    return {1, 0}
end

-- Count remaining entries
local count = redis.call('ZCARD', ratelimit_key)

if count < limit then
    -- Under limit: record this execution and set safety TTL
    redis.call('ZADD', ratelimit_key, now_ms, member)
    redis.call('PEXPIRE', ratelimit_key, ttl_ms)
    return {1, 0}
end

-- Over limit: compute when the oldest entry will expire
local oldest = redis.call('ZRANGE', ratelimit_key, 0, 0, 'WITHSCORES')
local oldest_score = tonumber(oldest[2])
local retry_after = oldest_score + window_ms - now_ms
if retry_after < 1 then
    retry_after = 1
end
return {2, retry_after}
