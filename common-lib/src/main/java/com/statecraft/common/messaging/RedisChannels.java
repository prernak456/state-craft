package com.statecraft.common.messaging;

/**
 * Names of the Redis channels and keys used to coordinate services.
 * <p>
 * The canary weight protocol is scoped per deployment (Phase 3): each deployment gets its own
 * channel and its own pair of keys, so one deployment's weight updates can never be observed on
 * another's subscription and two deployments' version counters never collide.
 */
public final class RedisChannels {

    private static final String CANARY_WEIGHT_UPDATES_PREFIX = "statecraft:canary-weight-updates:";
    private static final String CANARY_WEIGHT_CURRENT_PREFIX = "statecraft:canary-weight:current:";
    private static final String CANARY_WEIGHT_VERSION_PREFIX = "statecraft:canary-weight:version:";

    /** Published by control-plane-service, consumed by every gateway-service instance routing this deployment. */
    public static String canaryWeightUpdatesChannel(String deploymentId) {
        return CANARY_WEIGHT_UPDATES_PREFIX + deploymentId;
    }

    /**
     * Holds the latest {@link CanaryWeightUpdate} for this deployment as JSON. Pub/Sub is
     * fire-and-forget, so a gateway that starts (or reconnects) after a publish reads this key to
     * learn the current weight instead of sitting at 0% until the next publish.
     */
    public static String canaryWeightCurrentKey(String deploymentId) {
        return CANARY_WEIGHT_CURRENT_PREFIX + deploymentId;
    }

    /** Monotonic counter, one per deployment, that stamps every {@link CanaryWeightUpdate#version()} for it. */
    public static String canaryWeightVersionKey(String deploymentId) {
        return CANARY_WEIGHT_VERSION_PREFIX + deploymentId;
    }

    /** Redisson lock name used for control-plane leader election (RedissonRedLock). */
    public static final String CONTROL_PLANE_LEADER_LOCK = "statecraft:control-plane-leader-lock";

    private RedisChannels() {
    }
}
