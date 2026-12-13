-- Legacy raw lists can contain jobs from multiple namespaces. Look past
-- foreign IDs without moving them or changing FIFO order for either owner.
local offset, count = tonumber(ARGV[1]), tonumber(ARGV[2])
-- A consumer can remove foreign IDs between calls, shifting the next page.
-- Restart if the last ID of the previous page has moved.
if offset > 0 and redis.call('lindex', KEYS[1], -offset) ~= ARGV[3] then
    offset = 0
end
local ids = redis.call('lrange', KEYS[1], -offset - count, -offset - 1)
for i = #ids, 1, -1 do
    local id = ids[i]
    local payload = redis.call('hget', KEYS[3], id)
    if payload then
        -- An identical unique ID can also be pending in a different local queue.
        -- Only read the queue name. Never re-encode the stored payload.
        local ok, job = pcall(cjson.decode, payload)
        if ok and type(job) == 'table' and job.queue == KEYS[1]
            and not redis.call('zscore', KEYS[4], id)
            and not redis.call('zscore', KEYS[5], id) then
            redis.call('lpush', KEYS[2], id)
            redis.call('lrem', KEYS[1], -1, id)
            return {id, 0, 0, ''}
        end
    end
end
return {false, redis.call('llen', KEYS[1]), offset + count, ids[1] or ''}
