if ARGV[1] == 'true' then redis.call('DEL', KEYS[2]) end
if ARGV[2] == 'true' then redis.call('DEL', KEYS[3]) end
local state = redis.call('HGET', KEYS[1], 'state') or 'closed'
local open_until = redis.call('HGET', KEYS[1], 'openUntilMs')
local failures = redis.call('GET', KEYS[2])
local successes = redis.call('GET', KEYS[3])
if not failures then failures = '0' end
if not successes then successes = '0' end
return cjson.encode({
  state = state,
  openUntilMs = open_until and tonumber(open_until) or cjson.null,
  failures = tonumber(failures),
  successes = tonumber(successes)
})
