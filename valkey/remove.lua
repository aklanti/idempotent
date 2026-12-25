-- KEYS[1] = idempotency key
-- ARGV[1] = token run id
-- ARGV[2] = token sequence
local stored = redis.call('HMGET', KEYS[1], 'run_id', 'ft', 'status')
if not stored[2] then
  return 2 -- key missing / expired
end
if stored[1] ~= ARGV[1] or stored[2] ~= ARGV[2] then
  return 1 -- fencing mismatch
end

-- Only a live claim can be removed; a completed entry keeps its cached response.
if stored[3] ~= 'in_progress' then
  return 4
end

redis.call('DEL', KEYS[1])
return 0
