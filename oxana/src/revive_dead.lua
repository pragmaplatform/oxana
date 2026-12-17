-- Never replace active work when reviving an older failure of the same ID.
if redis.call('hexists', KEYS[1], ARGV[1]) == 1 then return 0 end
if not redis.call('lpos', KEYS[2], ARGV[2]) then return 0 end
local queue_type = redis.call('type', KEYS[3]).ok
if KEYS[3] == KEYS[1] or KEYS[3] == KEYS[2] or (queue_type ~= 'none' and queue_type ~= 'list') then
    return redis.error_reply('WRONGTYPE invalid revival destination')
end
redis.call('hset', KEYS[1], ARGV[1], ARGV[3])
redis.call('lpush', KEYS[3], ARGV[1])
return redis.call('lrem', KEYS[2], 1, ARGV[2])
