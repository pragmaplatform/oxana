-- KEYS: throttle, then (for a claim) processing, ready, jobs, recovery epoch, cancellations.
-- ARGV: window, limit, cost, job ID, created_at, then one UUID per slot.
local window, limit, cost = tonumber(ARGV[1]), tonumber(ARGV[2]), tonumber(ARGV[3])
local id = KEYS[2] and ARGV[4]
local time = redis.call('time')
local now = time[1] * 1000000 + time[2]
local cutoff = now - window * 1000
redis.call('zremrangebyscore', KEYS[1], 0, cutoff)
local count = redis.call('zcard', KEYS[1])
if id and redis.call('hexists', KEYS[4], id) == 0 then
    redis.call('lrem', KEYS[2], 1, id)
    return {0, count, 0}
end
if id and redis.call('hget', KEYS[6], id) == ARGV[5] then
    if redis.call('lrem', KEYS[2], 1, id) == 1 then
        redis.call('hdel', KEYS[6], id)
        redis.call('hdel', KEYS[4], id)
    end
    return {0, count, 0}
end
local deficit = count + math.max(cost, 1) - limit
if deficit > 0 then
    if id and redis.call('lpos', KEYS[2], id) then
        -- Invalidate orphan scans before another worker can claim this ID.
        redis.call('incr', KEYS[5])
        redis.call('rpush', KEYS[3], id)
        redis.call('lrem', KEYS[2], 1, id)
    end
    local entry = redis.call('zrange', KEYS[1], deficit - 1, deficit - 1, 'withscores')
    local wait = entry[2] and math.ceil((entry[2] - cutoff) / 1000)
    return {0, count, wait or false}
end
for i = 6, #ARGV do
    redis.call('zadd', KEYS[1], now, ARGV[i])
end
if cost > 0 then redis.call('pexpire', KEYS[1], ARGV[1]) end
return {1, count + cost, false}
