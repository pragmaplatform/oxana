-- Only expire unchanged payloads. Older workers can schedule a retry without
-- updating scheduled_at, so also check both sorted sets.
local function current(id, raw)
    return redis.call('hget', KEYS[1], id) == raw
        and not redis.call('zscore', KEYS[2], id)
        and not redis.call('zscore', KEYS[3], id)
end

if #KEYS > 4 then
    -- A recovery can move a claim to a list absent from the scan.
    if (redis.call('get', KEYS[5]) or '0') ~= ARGV[3] then return nil end
    if not current(ARGV[1], ARGV[2]) then return 0 end
    if KEYS[4] ~= '' and redis.call('lpos', KEYS[4], ARGV[1]) then return 0 end
    for i = 6, #KEYS do
        if redis.call('lpos', KEYS[i], ARGV[1]) then return 0 end
    end
    return redis.call('hdel', KEYS[1], ARGV[1])
end

-- HSCAN returns IDs in arbitrary order. Filter the queue once instead of
-- searching the entire list for each expired ID.
local candidates = {}
for i = 1, #ARGV, 2 do
    if current(ARGV[i], ARGV[i + 1]) then candidates[ARGV[i]] = true end
end
local removed = 0
if KEYS[4] ~= '' and next(candidates) then
    if #ARGV == 2 then
        -- Avoid copying a whole queue to remove a single old job.
        if redis.call('lrem', KEYS[4], -1, ARGV[1]) == 0 then return {0, {ARGV[1]}} end
        return {redis.call('hdel', KEYS[1], ARGV[1]), {}}
    end
    local ready = redis.call('lrange', KEYS[4], 0, -1)
    local keep = {}
    for _, id in ipairs(ready) do
        if candidates[id] then
            removed = removed + redis.call('hdel', KEYS[1], id)
            candidates[id] = nil
        else
            table.insert(keep, id)
        end
    end
    if removed > 0 then
        -- Append survivors in order before trimming the original list.
        for i = 1, #keep, 500 do
            redis.call('rpush', KEYS[4], unpack(keep, i, math.min(i + 499, #keep)))
        end
        redis.call('ltrim', KEYS[4], #ready, -1)
    end
end
local unqueued = {}
for id in pairs(candidates) do table.insert(unqueued, id) end
return {removed, unqueued}
