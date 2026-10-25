-- Atomically: stamp a new version, store the update as the current weight, and publish it.
-- Doing all three in one script means a gateway can never see a version that the current-weight
-- key does not yet hold, and two publishers can never interleave a SET out of version order.
--
-- KEYS[1] version counter       (RedisChannels.canaryWeightVersionKey(deploymentId))
-- KEYS[2] current weight key    (RedisChannels.canaryWeightCurrentKey(deploymentId))
-- ARGV[1] deploymentId   ARGV[2] canaryWeightPercent   ARGV[3] reason
-- ARGV[4] issuedAt (ISO-8601)   ARGV[5] channel
local version = redis.call('INCR', KEYS[1])
local message = cjson.encode({
  deploymentId = ARGV[1],
  canaryWeightPercent = tonumber(ARGV[2]),
  reason = ARGV[3],
  issuedAt = ARGV[4],
  version = version
})
redis.call('SET', KEYS[2], message)
redis.call('PUBLISH', ARGV[5], message)
return message
