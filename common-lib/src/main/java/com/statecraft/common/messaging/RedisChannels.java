package com.statecraft.common.messaging;

/** Names of the Redis channels and keys used to coordinate services. */
public final class RedisChannels {

    /** Published by control-plane-service, consumed by every gateway-service instance. */
    public static final String CANARY_WEIGHT_UPDATES = "statecraft:canary-weight-updates";

    /**
     * Holds the latest {@link CanaryWeightUpdate} as JSON. Pub/Sub is fire-and-forget, so a gateway
     * that starts (or reconnects) after a publish reads this key to learn the current weight instead
     * of sitting at 0% until the next publish.
     */
    public static final String CANARY_WEIGHT_CURRENT = "statecraft:canary-weight:current";

    /** Monotonic counter that stamps every {@link CanaryWeightUpdate#version()}. */
    public static final String CANARY_WEIGHT_VERSION = "statecraft:canary-weight:version";

    /** Redisson lock name used for control-plane leader election (RedissonRedLock). */
    public static final String CONTROL_PLANE_LEADER_LOCK = "statecraft:control-plane-leader-lock";

    private RedisChannels() {
    }
}
