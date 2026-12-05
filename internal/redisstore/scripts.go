package redisstore

import "github.com/redis/go-redis/v9"

// Redis runs a script atomically: no other command is executed between its first and last
// line. That is what makes "check that the user has not voted, then count" safe.

// createScript: KEYS meta, counts, [idempotency]. Returns the ID of the poll that exists
// under the idempotency key afterwards.
// ARGV: poll_id, creator_id, title, created_ms, expires_ms, evict_at_ms, options_json, option ids...
var createScript = redis.NewScript(`
if KEYS[3] then
  local existing = redis.call('GET', KEYS[3])
  if existing then return existing end
end
redis.call('HSET', KEYS[1], 'creator', ARGV[2], 'title', ARGV[3], 'status', '0',
  'created_ms', ARGV[4], 'expires_ms', ARGV[5], 'evict_ms', ARGV[6], 'options', ARGV[7])
for i = 8, #ARGV do redis.call('HSET', KEYS[2], ARGV[i], 0) end
redis.call('PEXPIREAT', KEYS[1], ARGV[6])
redis.call('PEXPIREAT', KEYS[2], ARGV[6])
if KEYS[3] then redis.call('SET', KEYS[3], ARGV[1], 'PXAT', ARGV[6]) end
return ARGV[1]
`)

// voteScript: KEYS meta, counts, voters, idempotency. ARGV: user_id, option_id,
// idempotency field ("" without a key), now_ms.
// Returns {code} or {'OK', replay, options_json, counts as field/value pairs}.
var voteScript = redis.NewScript(`
local meta, counts, voters, idem = KEYS[1], KEYS[2], KEYS[3], KEYS[4]
local user, option, field, now = ARGV[1], ARGV[2], ARGV[3], tonumber(ARGV[4])

local function ok(replay)
  return {'OK', replay, redis.call('HGET', meta, 'options'), redis.call('HGETALL', counts)}
end
local function remember()
  if field ~= '' then
    redis.call('HSET', idem, field, option)
    redis.call('PEXPIREAT', idem, redis.call('HGET', meta, 'evict_ms'))
  end
end

if redis.call('EXISTS', meta) == 0 then return {'NOT_FOUND'} end
if field ~= '' then
  local previous = redis.call('HGET', idem, field)
  if previous then
    if previous ~= option then return {'KEY_REUSE'} end
    return ok(1)
  end
end
if redis.call('HGET', meta, 'status') == '1' or now > tonumber(redis.call('HGET', meta, 'expires_ms')) then
  redis.call('HSET', meta, 'status', '1')
  return {'CLOSED'}
end
if redis.call('HEXISTS', counts, option) == 0 then return {'BAD_OPTION'} end

local voted = redis.call('HGET', voters, user)
if voted then
  if voted ~= option then return {'CONFLICT'} end
  remember()
  return ok(1)
end
redis.call('HSET', voters, user, option)
redis.call('PEXPIREAT', voters, redis.call('HGET', meta, 'evict_ms'))
redis.call('HINCRBY', counts, option, 1)
remember()
return ok(0)
`)

// closeScript: KEYS meta. ARGV: user_id.
var closeScript = redis.NewScript(`
local creator = redis.call('HGET', KEYS[1], 'creator')
if not creator then return 'NOT_FOUND' end
if creator ~= ARGV[1] then return 'FORBIDDEN' end
redis.call('HSET', KEYS[1], 'status', '1')
return 'OK'
`)
