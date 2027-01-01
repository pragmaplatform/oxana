-- Script errors do not roll back earlier writes, so validate all keys before
-- deleting payloads. Repeating a committed acknowledgment is harmless.
local has_cancellations = false
local types = {'hash', 'list', 'hash'}
for i, expected in ipairs(types) do
    local actual = redis.call('type', KEYS[i]).ok
    if actual ~= 'none' and actual ~= expected then
        return redis.error_reply('WRONGTYPE acknowledgment key is not a ' .. expected)
    end
    -- No other client can create the hash during this script.
    if i == 3 then
        has_cancellations = actual == 'hash'
    end
end
-- Expiry arguments are (id, created_at, original payload). Recheck the
-- entire batch before writing. An empty snapshot releases only a stale claim.
local stride = tonumber(ARGV[1])
if stride == 3 then
    for i = 2, #ARGV, stride do
        local expected = ARGV[i + 2]
        if expected ~= '' and redis.call('hget', KEYS[1], ARGV[i]) ~= expected then
            return nil
        end
    end
end
local expired = {}
for i = 2, #ARGV, stride do
    local id = ARGV[i]
    -- Claims enter at the head. Search from the oldest end, removing one match.
    if redis.call('lrem', KEYS[2], -1, id) == 1 and (stride == 1 or ARGV[i + 2] ~= '') then
        local cancelled = stride == 3 and has_cancellations
            and redis.call('hget', KEYS[3], id) == ARGV[i + 1]
        local removed = redis.call('hdel', KEYS[1], id)
        if has_cancellations then
            redis.call('hdel', KEYS[3], id)
        end
        if stride == 3 and not cancelled and removed == 1 then
            table.insert(expired, (i - 2) / stride)
        end
    end
end
return expired
