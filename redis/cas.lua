-- The compare-and-set of the Redis store (docs/interfaces.md I-26): the object replaced only if
-- its value's SHA-1 is the ETag named, its new ETag in the ETags, its expiry set anew, a
-- notification of the key. KEYS: object, index, fence, expiries, ETags. ARGV: key, bytes, ETag,
-- the expiry in ms (0: none), channel, PUBLISH or SPUBLISH, the SHA-1 of the bytes. Returns 1 when
-- written, 0 on a mismatch, a missing key included.
--
-- A writer that knows the value named sends the ranges that differ, its bytes empty, no expiry, then
-- the length of the value named and each range as an offset and its bytes. Returns 2, having written
-- nothing, when it must send the whole value: the ETag kept is another one, the key expires, or its
-- length is not the one given. Every check, and the first `SETRANGE`, comes before any write, so a
-- user denied one of these commands leaves the key as it was.
--
-- Every write keeps its value's SHA-1 in the ETags, so the value is hashed, holding the server for
-- as long, only when the one kept is not the one named: a mismatch, or a key without one.
--
-- A mismatch may be another writer's write not yet fsynced: the fence written here puts a write
-- behind it, so the WAITAOF that follows on this connection covers it too.
local ms = tonumber(ARGV[4])
local held = redis.call('HMGET', KEYS[5], ARGV[1])[1] == ARGV[3]
if #ARGV > 7 then
  -- § naqfm5qr4@1vynq
  if not held or redis.call('ZMSCORE', KEYS[4], ARGV[1])[1]
    or redis.call('STRLEN', KEYS[1]) ~= tonumber(ARGV[8]) then
    return 2
  end
  for i = 9, #ARGV, 2 do
    redis.call('SETRANGE', KEYS[1], ARGV[i], ARGV[i + 1])
  end
  -- § end naqfm5qr4
else
  -- § rz3se15bd@gd7eb
  if not held then
    local cur = redis.call('GET', KEYS[1])
    held = cur and redis.sha1hex(cur) == ARGV[3]
  end
  -- `XX` writes nothing over a key gone, whose ETag may still be kept. A plain SET clears the
  -- object's TTL, as a write without an expiry must.
  local written = false
  if held and ms == 0 then
    written = redis.call('SET', KEYS[1], ARGV[2], 'XX')
  elseif held then
    written = redis.call('SET', KEYS[1], ARGV[2], 'XX', 'PX', ms)
  end
  if not written then
    redis.call('INCR', KEYS[3])
    return 0
  end
  -- § end rz3se15bd
end
-- § hxvcx7f2a@5a73c
local t = redis.call('TIME')
local now = t[1] * 1000 + math.floor(t[2] / 1000)
if ms == 0 then
  redis.call('ZREM', KEYS[4], ARGV[1])
else
  redis.call('ZADD', KEYS[4], now + ms, ARGV[1])
end
redis.call('ZADD', KEYS[2], 0, ARGV[1])
redis.call('HSET', KEYS[5], ARGV[1], ARGV[7])
for _, k in ipairs(redis.call('ZRANGEBYSCORE', KEYS[4], '-inf', now, 'LIMIT', 0, 16)) do
  redis.call('ZREM', KEYS[2], k)
  redis.call('ZREM', KEYS[4], k)
  redis.call('HDEL', KEYS[5], k)
end
-- § end hxvcx7f2a
redis.call(ARGV[6], ARGV[5], ARGV[1])
return 1
