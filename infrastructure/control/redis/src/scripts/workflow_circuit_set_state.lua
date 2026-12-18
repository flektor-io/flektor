local time = redis.call('TIME')
local now_ms = tonumber(time[1]) * 1000 + math.floor(tonumber(time[2]) / 1000)
local next_state = ARGV[1]
local open_until = ARGV[2]
local previous = redis.call('HGET', KEYS[1], 'state') or 'closed'
if next_state ~= 'closed' and next_state ~= 'recovering' and next_state ~= 'open' then
  return redis.error_reply('invalid workflow circuit state')
end
redis.call('HSET', KEYS[1], 'state', next_state, 'updatedAtMs', now_ms)
if next_state == 'open' and open_until ~= '' then
  redis.call('HSET', KEYS[1], 'openUntilMs', open_until)
else
  redis.call('HDEL', KEYS[1], 'openUntilMs')
end
if next_state == 'recovering' then redis.call('DEL', KEYS[3]) end
local transition_from = cjson.null
local transition_to = cjson.null
if previous ~= next_state then
  transition_from = previous
  transition_to = next_state
end
local failures = redis.call('GET', KEYS[2])
local successes = redis.call('GET', KEYS[3])
if not failures then failures = '0' end
if not successes then successes = '0' end
return cjson.encode({
  state = next_state,
  openUntilMs = next_state == 'open' and open_until ~= '' and tonumber(open_until) or cjson.null,
  failures = tonumber(failures),
  successes = tonumber(successes),
  transitionFrom = transition_from,
  transitionTo = transition_to
})
