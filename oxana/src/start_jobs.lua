-- A prefetched job may have been deleted and its ID reused before start.
for i = 1, #ARGV, 3 do
    local payload = redis.call('hget', KEYS[1], ARGV[i])
    if payload and cjson.decode(payload).meta.created_at == tonumber(ARGV[i + 1]) then
        redis.call('hset', KEYS[1], ARGV[i], ARGV[i + 2])
    end
end
