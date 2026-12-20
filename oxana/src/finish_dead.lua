-- Save the terminal payload before releasing either the active payload or claim.
local types = {'hash', 'list', 'list'}
for i, expected in ipairs(types) do
    local actual = redis.call('type', KEYS[i]).ok
    if actual ~= 'none' and actual ~= expected then
        return redis.error_reply('WRONGTYPE dead transition key is not a ' .. expected)
    end
end
-- Recovery may have transferred this job to a different process.
if not redis.call('lpos', KEYS[3], ARGV[1]) then return nil end
-- A checkpoint raced the snapshot. Keep the claim and retry with fresh state.
if redis.call('hget', KEYS[1], ARGV[1]) ~= ARGV[4] then return 1 end
if redis.call('hget', KEYS[4], ARGV[1]) == ARGV[5] then
    redis.call('hdel', KEYS[4], ARGV[1])
    redis.call('hdel', KEYS[1], ARGV[1])
    redis.call('lrem', KEYS[3], 1, ARGV[1])
    return nil
end
redis.call('lpush', KEYS[2], ARGV[2])
redis.call('hdel', KEYS[1], ARGV[1])
redis.call('lrem', KEYS[3], 1, ARGV[1])
local limit = tonumber(ARGV[3])
if limit > 0 then redis.call('ltrim', KEYS[2], 0, limit - 1) end
return nil
