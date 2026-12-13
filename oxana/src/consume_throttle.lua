-- The sorted set retains the existing microsecond scores and UUID members.
local window, limit, cost = tonumber(ARGV[1]), tonumber(ARGV[2]), tonumber(ARGV[3])
local time = redis.call('time')
local now = time[1] * 1000000 + time[2]
local cutoff = now - window * 1000
redis.call('zremrangebyscore', KEYS[1], 0, cutoff)
local count = redis.call('zcard', KEYS[1])
if count >= limit or count + cost > limit then
    -- Wait until enough entries have expired for the whole reservation.
    local index = count + math.max(cost, 1) - limit - 1
    local entry = redis.call('zrange', KEYS[1], index, index, 'withscores')
    local wait = entry[2] and math.ceil((entry[2] - cutoff) / 1000)
    return {0, count, wait or false}
end
for i = 4, #ARGV do
    redis.call('zadd', KEYS[1], now, ARGV[i])
end
if cost > 0 then redis.call('pexpire', KEYS[1], ARGV[1]) end
return {1, count + cost, false}
