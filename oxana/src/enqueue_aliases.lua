-- Each input extends the five standard arguments with an alias count
-- and that many alias IDs. Zero is valid for a mixed chunk.
-- Plan in input order. Skip reads only existence, and preceding writes supply
-- the old queue for subsequent replacements of the same ID in this chunk.
local writes, outcomes, planned = {}, {}, {}
local i = 3 + snapshot_count * 4
while i <= #ARGV do
    local id, queue, conflict = ARGV[i], KEYS[tonumber(ARGV[i + 2])], ARGV[i + 3]
    local count = tonumber(ARGV[i + 5])
    local skip, removals = false, nil
    if conflict ~= 'default' then
        for j = 0, count do
            local candidate = j == 0 and id or ARGV[i + 5 + j]
            if present[candidate] == nil then
                present[candidate] = redis.call('hexists', KEYS[1], candidate) == 1
            end
            if present[candidate] then
                -- A worker owns an ID outside the pending queues, even before
                -- started_at is set. One claim protects the entire group.
                if conflict == 'skip' or (not planned[candidate]
                    and not redis.call('zscore', KEYS[2], candidate)
                    and not redis.call('zscore', KEYS[3], candidate)
                    and not redis.call('lpos', queue_keys[candidate], candidate)) then
                    skip = true
                    break
                end
                removals = removals or {}
                removals[candidate] = queue_keys[candidate]
            end
        end
    end
    if skip then
        table.insert(outcomes, 0)
    else
        if removals then
            for old_id in pairs(removals) do
                present[old_id], planned[old_id] = false, nil
            end
        end
        table.insert(writes, {arg = i, id = id, new_queue = queue, removals = removals})
        table.insert(outcomes, removals and 2 or 1)
        present[id], queue_keys[id], planned[id] = true, queue, true
    end
    i = i + 6 + count
end

-- Redis script errors do not roll back writes. Preflight every destination and
-- cleanup key, including aliases, before committing any job in the chunk.
local scheduled = ARGV[1] == 'schedule'
for _, write in ipairs(writes) do
    if scheduled and not require_type(KEYS[2], 'zset') then return wrong_type() end
    if not scheduled and not require_type(write.new_queue, 'list') then return wrong_type() end
    if write.removals then
        if not require_type(KEYS[2], 'zset')
            or not require_type(KEYS[3], 'zset')
            or not require_type(write.new_queue, 'list') then
            return wrong_type()
        end
        for _, old_queue in pairs(write.removals) do
            if not require_type(old_queue, 'list') then return wrong_type() end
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
    local id = write.id
    -- Cleanup must see earlier writes of either the canonical ID or an alias.
    if #payloads >= 500 or buffered[id] then flush() end
    if write.removals then
        for old_id, old_queue in pairs(write.removals) do
            if buffered[old_id] then flush() end
            redis.call('zrem', KEYS[2], old_id)
            redis.call('zrem', KEYS[3], old_id)
            redis.call('lrem', old_queue, 0, old_id)
            if old_queue ~= write.new_queue then
                redis.call('lrem', write.new_queue, 0, old_id)
            end
            if old_id ~= id then redis.call('hdel', KEYS[1], old_id) end
        end
    end
    -- Preserve the original JSON bytes, including integers outside Lua's range.
    buffered[id] = true
    table.insert(payloads, id)
    table.insert(payloads, ARGV[write.arg + 1])
    if scheduled then
        table.insert(scores, ARGV[write.arg + 4])
        table.insert(scores, id)
    else
        local queue = write.new_queue
        queues[queue] = queues[queue] or {}
        table.insert(queues[queue], id)
    end
end
flush()
return {{}, outcomes}
