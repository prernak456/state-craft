package com.statecraft.common.messaging;

/** Names of the Redis Pub/Sub channels used to coordinate services. */
public final class RedisChannels {

    /** Published by control-plane-service, consumed by every gateway-service instance. */
    public static final String CANARY_WEIGHT_UPDATES = "statecraft:canary-weight-updates";

    /** Redisson lock name used for control-plane leader election (RedissonRedLock). */
    public static final String CONTROL_PLANE_LEADER_LOCK = "statecraft:control-plane-leader-lock";

    private RedisChannels() {
    }
}
