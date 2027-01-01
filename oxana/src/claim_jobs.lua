-- KEYS: ready list, processing list, jobs hash. Rust bounds the permit count.
local limit = tonumber(ARGV[1])
if KEYS[1] == KEYS[2] or KEYS[1] == KEYS[3] or KEYS[2] == KEYS[3] then
    return redis.error_reply('Claim keys must be distinct')
end
local jobs = redis.call('type', KEYS[3]).ok
if jobs ~= 'none' and jobs ~= 'hash' then
    return redis.error_reply('WRONGTYPE claim payload key is not a hash')
end

local ids = {}
if redis.acl_check_cmd then
    -- LRANGE validates the source. Reverse its tail into FIFO order so LPUSH
    -- leaves the newest claim at the head, just like repeated LMOVE.
    local tail = redis.call('lrange', KEYS[1], -limit, -1)
    if #tail == 0 then return {{}, {}} end
    for i = 1, #tail do ids[i] = tail[#tail - i + 1] end

    -- Lua errors do not roll back writes. Check trim permission before adding
    -- claims, and let LPUSH validate the destination before removing ready IDs.
    local last = -#ids - 1
    if not redis.acl_check_cmd('ltrim', KEYS[1], 0, last) then
        return redis.error_reply('NOPERM cannot trim ready list')
    end
    redis.call('lpush', KEYS[2], unpack(ids))
    redis.call('ltrim', KEYS[1], 0, last)
else
    -- Redis 6.2 cannot preflight a second write. Move each ID atomically.
    for i = 1, limit do
        local id = redis.call('lmove', KEYS[1], KEYS[2], 'RIGHT', 'LEFT')
        if not id then break end
        ids[i] = id
    end
    if #ids == 0 then return {{}, {}} end
end

-- A failed read can be retried individually once the claims are known.
local payloads = redis.pcall('hmget', KEYS[3], unpack(ids))
return {ids, payloads.err and {} or payloads}
