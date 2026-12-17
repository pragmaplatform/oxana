-- An older worker can schedule a retry without updating scheduled_at.
if redis.call('hget', KEYS[1], ARGV[1]) ~= ARGV[2] then return 0 end
if redis.call('zscore', KEYS[2], ARGV[1]) or redis.call('zscore', KEYS[3], ARGV[1]) then return 0 end
if not ARGV[3] then
    -- Missing from ready can mean claimed. Defer until after the processing scan.
    if KEYS[4] == '' or redis.call('lrem', KEYS[4], 0, ARGV[1]) == 0 then return -1 end
else
    if KEYS[4] ~= '' and redis.call('lpos', KEYS[4], ARGV[1]) then return 0 end
    for i = 5, #KEYS do
        if redis.call('lpos', KEYS[i], ARGV[1]) then return 0 end
    end
end
return redis.call('hdel', KEYS[1], ARGV[1])
