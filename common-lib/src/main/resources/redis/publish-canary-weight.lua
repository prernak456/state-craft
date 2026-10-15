-- Atomically: stamp a new version, store the update as the current weight, and publish it.
-- Doing all three in one script means a gateway can never see a version that the current-weight
-- key does not yet hold, and two publishers can never interleave a SET out of version order.
--
-- KEYS[1] version counter       (RedisChannels.CANARY_WEIGHT_VERSION)
-- KEYS[2] current weight key    (RedisChannels.CANARY_WEIGHT_CURRENT)
-- ARGV[1] canaryWeightPercent   ARGV[2] reason   ARGV[3] issuedAt (ISO-8601)   ARGV[4] channel
local version = redis.call('INCR', KEYS[1])
local message = cjson.encode({
  canaryWeightPercent = tonumber(ARGV[1]),
  reason = ARGV[2],
  issuedAt = ARGV[3],
  version = version
})
redis.call('SET', KEYS[2], message)
redis.call('PUBLISH', ARGV[4], message)
return message
