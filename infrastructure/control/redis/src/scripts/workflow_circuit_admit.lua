local time = redis.call('TIME')
local now_ms = tonumber(time[1]) * 1000 + math.floor(tonumber(time[2]) / 1000)
local state = redis.call('HGET', KEYS[1], 'state') or 'closed'
local open_until_raw = redis.call('HGET', KEYS[1], 'openUntilMs')
local transition_from = cjson.null
local transition_to = cjson.null

if state == 'open' then
  if open_until_raw and tonumber(open_until_raw) <= now_ms then
    state = 'recovering'
    redis.call('HSET', KEYS[1], 'state', state, 'updatedAtMs', now_ms)
    redis.call('HDEL', KEYS[1], 'openUntilMs')
    redis.call('DEL', KEYS[3])
    transition_from = 'open'
    transition_to = 'recovering'
  else
    return cjson.encode({
      admitted = false,
      mode = 'none',
      state = 'open',
      openUntilMs = open_until_raw and tonumber(open_until_raw) or cjson.null,
      transitionFrom = cjson.null,
      transitionTo = cjson.null
    })
  end
end

if state ~= 'closed' and state ~= 'recovering' then
  return redis.error_reply('invalid workflow circuit state')
end

return cjson.encode({
  admitted = true,
  mode = state == 'closed' and 'countFailures' or 'countSuccesses',
  state = state,
  openUntilMs = cjson.null,
  transitionFrom = transition_from,
  transitionTo = transition_to
})
