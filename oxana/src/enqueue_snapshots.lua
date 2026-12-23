-- KEYS: jobs, schedule, retry, followed by old and new queue keys.
-- ARGV: destination, snapshot count,
-- then (id, comparison mode, expected bytes, old queue key index) snapshots,
-- then (id, payload, new queue key index, conflict mode, score) inputs.
-- Comparison modes: 0 = absent, 1 = exact payload,
-- 2 = JSON suffix starting at root queue, 3 = JSON prefix ending at root queue.
-- Return (changed snapshots, outcomes). A stale snapshot causes no writes.
-- Outcomes: 0 = skipped, 1 = enqueued, 2 = replaced.
local types = {}
local function require_type(key, expected)
    if types[key] then return types[key] == expected end
    types[key] = expected
    local actual = redis.call('type', key).ok
    return actual == 'none' or actual == expected
end
local function wrong_type()
    return redis.error_reply('WRONGTYPE enqueue transition key has an incompatible type')
end
if not require_type(KEYS[1], 'hash') then return wrong_type() end

-- Rust extracts previous queue names. Validate the original JSON prefix/suffix
-- (or full payload for other layouts) without parsing JSON on Redis's event loop.
local snapshot_count = tonumber(ARGV[2])
local present = {}
local queue_keys = {}
local changed = {}
for i = 3, 2 + snapshot_count * 4, 4 do
    local id = ARGV[i]
    local payload = redis.call('hget', KEYS[1], id)
    local expected = ARGV[i + 1] ~= '0' and ARGV[i + 2] or false
    local actual = payload
    if payload and ARGV[i + 1] == '2' then
        actual = string.sub(payload, -#expected)
    elseif payload and ARGV[i + 1] == '3' then
        actual = string.sub(payload, 1, #expected)
    end
    if actual ~= expected then
        table.insert(changed, {id, payload})
    end
    present[id] = payload ~= false
    queue_keys[id] = KEYS[tonumber(ARGV[i + 3])]
end
if #changed > 0 then return {changed, {}} end
