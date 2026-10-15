package com.statecraft.gateway.routing;

import java.util.function.IntSupplier;

/**
 * Pure routing decision: the request goes to the canary when its bucket (0-99) is below the canary
 * weight. With an identity the bucket is derived from it, so the same user always lands on the same
 * side for a given weight; without one it is a fresh random draw. The random source is injected so
 * tests can pin it.
 */
public class RoutingDecider {

    private final IntSupplier randomBucket;

    /** @param randomBucket supplies a value in [0, 100) */
    public RoutingDecider(IntSupplier randomBucket) {
        this.randomBucket = randomBucket;
    }

    public RoutingTarget decide(int canaryPercent, String stickyKey) {
        int bucket = stickyKey != null ? StickyBucket.of(stickyKey) : randomBucket.getAsInt();
        return bucket < canaryPercent ? RoutingTarget.CANARY : RoutingTarget.STABLE;
    }
}
