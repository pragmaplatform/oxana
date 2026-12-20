-- Never remove a claim until its destination is durable. Membership/payload
-- checks let recovery skip malformed claims without duplicating concurrent moves.
local types = {'hash', 'list', 'list'}
for i, expected in ipairs(types) do
    local actual = redis.call('type', KEYS[i]).ok
    if actual ~= 'none' and actual ~= expected then
        return redis.error_reply('WRONGTYPE recovery transition key is not a ' .. expected)
    end
end
-- A worker may have resumed heartbeating since the sweep began.
local heartbeat = redis.call('zscore', KEYS[4], ARGV[4])
if heartbeat and tonumber(heartbeat) >= tonumber(ARGV[5]) then return 0 end
if not redis.call('lpos', KEYS[2], ARGV[1]) then return 0 end
local payload = redis.call('hget', KEYS[1], ARGV[1])
local expected = ARGV[2] ~= '' and ARGV[2] or false
if payload ~= expected then return 0 end
local cancelled = redis.call('hget', KEYS[6], ARGV[1]) == ARGV[6]
if payload then
    if ARGV[3] == '1' and not cancelled then
        -- Invalidate orphan scans before another worker can claim this ID.
        redis.call('incr', KEYS[5])
        redis.call('lpush', KEYS[3], ARGV[1])
    else
        redis.call('hdel', KEYS[1], ARGV[1])
    end
end
redis.call('hdel', KEYS[6], ARGV[1])
redis.call('lrem', KEYS[2], 1, ARGV[1])
return 1
