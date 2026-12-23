-- Plan in input order. Skip reads only existence, and preceding writes supply
-- the old queue for subsequent replacements of the same ID in this chunk.
local writes, outcomes, planned = {}, {}, {}
for i = 3 + snapshot_count * 4, #ARGV, 5 do
    local id, queue, conflict = ARGV[i], KEYS[tonumber(ARGV[i + 2])], ARGV[i + 3]
    local exists = present[id]
    if exists == nil and conflict ~= 'default' then
        exists = redis.call('hexists', KEYS[1], id) == 1
        present[id] = exists
    end
    -- An existing ID outside the pending queues can belong to a worker,
    -- even before started_at is set. Its eventual acknowledgment owns the ID.
    local claimed = conflict == 'replace' and exists and not planned[id]
        and not redis.call('zscore', KEYS[2], id)
        and not redis.call('zscore', KEYS[3], id)
        and not redis.call('lpos', queue_keys[id], id)
    if claimed or (conflict == 'skip' and exists) then
        table.insert(outcomes, 0)
    else
        local old_queue = false
        local replacing = conflict == 'replace' and exists
        if replacing then
            old_queue = queue_keys[id]
        end
        table.insert(writes, {arg = i, old_queue = old_queue, new_queue = queue, replacing = replacing})
        table.insert(outcomes, replacing and 2 or 1)
        present[id], queue_keys[id], planned[id] = true, queue, true
    end
end

-- Redis script errors do not roll back writes. Preflight every destination and
-- cleanup key, including aliases, before committing any job in the chunk.
local scheduled = ARGV[1] == 'schedule'
for _, write in ipairs(writes) do
    if scheduled and not require_type(KEYS[2], 'zset') then return wrong_type() end
    if not scheduled and not require_type(write.new_queue, 'list') then return wrong_type() end
    if write.replacing then
        if not require_type(KEYS[2], 'zset')
            or not require_type(KEYS[3], 'zset')
            or not require_type(write.old_queue, 'list')
            or not require_type(write.new_queue, 'list') then
            return wrong_type()
        end
    end
end

local payloads, queues, scores, buffered = {}, {}, {}, {}
local function flush()
    if #payloads == 0 then return end
    redis.call('hset', KEYS[1], unpack(payloads))
    if scheduled then
        redis.call('zadd', KEYS[2], unpack(scores))
    else
        for queue, ids in pairs(queues) do
            redis.call('lpush', queue, unpack(ids))
        end
    end
    payloads, queues, scores, buffered = {}, {}, {}, {}
end

for _, write in ipairs(writes) do
    local i = write.arg
    local id = ARGV[i]
    -- Bound unpack to 500 arguments. A replacement must see earlier writes
    -- of its ID so that cleanup removes them before the new position is added.
    if #payloads >= 500 or buffered[id] then flush() end
    if write.replacing then
        redis.call('zrem', KEYS[2], id)
        redis.call('zrem', KEYS[3], id)
        redis.call('lrem', write.old_queue, 0, id)
        if write.old_queue ~= write.new_queue then
            redis.call('lrem', write.new_queue, 0, id)
        end
    end
    -- Preserve the original JSON bytes, including integers outside Lua's range.
    buffered[id] = true
    table.insert(payloads, id)
    table.insert(payloads, ARGV[i + 1])
    if scheduled then
        table.insert(scores, ARGV[i + 4])
        table.insert(scores, id)
    else
        local queue = write.new_queue
        queues[queue] = queues[queue] or {}
        table.insert(queues[queue], id)
    end
end
flush()
return {{}, outcomes}
