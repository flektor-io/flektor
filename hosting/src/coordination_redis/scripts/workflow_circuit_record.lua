local time = redis.call('TIME')
local now_ms = tonumber(time[1]) * 1000 + math.floor(tonumber(time[2]) / 1000)
local mode = ARGV[1]
local failed = ARGV[2] == 'true'
local failure_threshold = tonumber(ARGV[3])
local failure_window_ms = tonumber(ARGV[4])
local open_for_ms = tonumber(ARGV[5])
local recovery_threshold = tonumber(ARGV[6])
local recovery_window_ms = tonumber(ARGV[7])
local state = redis.call('HGET', KEYS[1], 'state') or 'closed'
local previous = state

if mode == 'countFailures' and failed then
  local failures = redis.call('INCR', KEYS[2])
  if failures > 4294967295 then
    failures = 4294967295
    redis.call('SET', KEYS[2], failures, 'PX', failure_window_ms)
  else
    redis.call('PEXPIRE', KEYS[2], failure_window_ms)
  end
  if failures > failure_threshold then
    state = 'open'
    redis.call('HSET', KEYS[1], 'state', state, 'openUntilMs', now_ms + open_for_ms, 'updatedAtMs', now_ms)
  end
elseif mode == 'countSuccesses' and not failed then
  local successes = redis.call('INCR', KEYS[3])
  if successes > 4294967295 then
    successes = 4294967295
    redis.call('SET', KEYS[3], successes, 'PX', recovery_window_ms)
  else
    redis.call('PEXPIRE', KEYS[3], recovery_window_ms)
  end
  if successes > recovery_threshold then
    state = 'closed'
    redis.call('HSET', KEYS[1], 'state', state, 'updatedAtMs', now_ms)
    redis.call('HDEL', KEYS[1], 'openUntilMs')
    redis.call('DEL', KEYS[2])
  end
elseif mode == 'countSuccesses' and failed then
  state = 'open'
  redis.call('HSET', KEYS[1], 'state', state, 'openUntilMs', now_ms + open_for_ms, 'updatedAtMs', now_ms)
elseif mode ~= 'countFailures' and mode ~= 'countSuccesses' and mode ~= 'none' then
  return redis.error_reply('invalid workflow circuit admission mode')
end

local transition_from = cjson.null
local transition_to = cjson.null
if previous ~= state then
  transition_from = previous
  transition_to = state
end
return cjson.encode({
  transitionFrom = transition_from,
  transitionTo = transition_to
})
