-- Script errors do not roll back earlier writes, so validate both keys before
-- deleting payloads. Repeating a committed acknowledgment is harmless.
local types = {'hash', 'list'}
for i, expected in ipairs(types) do
    local actual = redis.call('type', KEYS[i]).ok
    if actual ~= 'none' and actual ~= expected then
        return redis.error_reply('WRONGTYPE acknowledgment key is not a ' .. expected)
    end
end
for i = 1, #ARGV, 2 do
    local id = ARGV[i]
    local payload = redis.call('hget', KEYS[1], id)
    -- Deletion can leave this worker's claim behind while the ID is reused.
    local current = payload and cjson.decode(payload).meta.created_at == tonumber(ARGV[i + 1])
    if redis.call('lrem', KEYS[2], 1, id) == 1 and current then
        redis.call('hdel', KEYS[1], id)
    end
end
return nil
