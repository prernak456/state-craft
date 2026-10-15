package com.statecraft.gateway.routing;

import java.nio.charset.StandardCharsets;

/**
 * Maps an identity (a user id header, a sticky cookie value) to a stable bucket in [0, 100).
 * <p>
 * The mapping must be identical on every gateway instance and across restarts, so it is a fixed
 * algorithm (FNV-1a with a SplitMix64 finalizer for good avalanche), not {@code String.hashCode} or
 * anything seeded. A request goes to the canary when its bucket is below the canary weight, which
 * gives stickiness a useful property: raising the weight only moves users from stable to canary,
 * and lowering it only moves users back; nobody bounces while the weight stays put.
 */
public final class StickyBucket {

    public static int of(String key) {
        long hash = 0xcbf29ce484222325L;
        for (byte b : key.getBytes(StandardCharsets.UTF_8)) {
            hash ^= (b & 0xffL);
            hash *= 0x100000001b3L;
        }
        hash ^= hash >>> 33;
        hash *= 0xff51afd7ed558ccdL;
        hash ^= hash >>> 33;
        hash *= 0xc4ceb9fe1a85ec53L;
        hash ^= hash >>> 33;
        return (int) Math.floorMod(hash, 100L);
    }

    private StickyBucket() {
    }
}
