-- An older worker can schedule a retry without updating scheduled_at.
-- Expire only the unchanged ready entry, never a claim or a future job.
if redis.call('hget', KEYS[1], ARGV[1]) ~= ARGV[2] then return 0 end
if redis.call('zscore', KEYS[3], ARGV[1]) or redis.call('zscore', KEYS[4], ARGV[1]) then return 0 end
if redis.call('lrem', KEYS[2], 0, ARGV[1]) == 0 then return 0 end
return redis.call('hdel', KEYS[1], ARGV[1])
