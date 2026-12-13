-- Keep the snapshot and deletion atomic. Limit each HDEL argument list.
local length = redis.call('llen', KEYS[2])
for first = 0, length - 1, 500 do
    local ids = redis.call('lrange', KEYS[2], first, first + 499)
    redis.call('hdel', KEYS[1], unpack(ids))
end
redis.call('del', KEYS[2])
