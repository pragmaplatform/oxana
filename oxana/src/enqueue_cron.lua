-- The marker outlives completion, so a delayed replica or lost reply cannot
-- enqueue the same occurrence again. Cron always uses Skip on conflict.
if redis.call('exists', KEYS[3]) == 1 or redis.call('hexists', KEYS[1], ARGV[1]) == 1 then
    return nil
end
local scheduled = ARGV[3] ~= '0'
local expected = scheduled and 'zset' or 'list'
local actual = redis.call('type', KEYS[2]).ok
if KEYS[1] == KEYS[2] or KEYS[2] == KEYS[3] or (actual ~= 'none' and actual ~= expected) then
    return redis.error_reply('WRONGTYPE invalid cron destination')
end
redis.call('hset', KEYS[1], ARGV[1], ARGV[2])
if scheduled then
    redis.call('zadd', KEYS[2], ARGV[3], ARGV[1])
else
    redis.call('lpush', KEYS[2], ARGV[1])
end
redis.call('set', KEYS[3], '1', 'EX', ARGV[4])
return nil
