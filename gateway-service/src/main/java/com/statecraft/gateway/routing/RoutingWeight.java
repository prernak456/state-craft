package com.statecraft.gateway.routing;

import com.statecraft.common.messaging.CanaryWeightUpdate;
import java.time.Instant;

/**
 * Immutable snapshot of the routing split this gateway instance is currently using. It is held in an
 * {@code AtomicReference} and replaced as a whole, never mutated, so a request thread always reads a
 * consistent (percent, version) pair.
 *
 * @param canaryPercent 0-100, the share of traffic sent to the canary
 * @param version       the control plane's version stamp; higher always wins
 * @param issuedAt      informational only
 * @param reason        informational only
 */
public record RoutingWeight(int canaryPercent, long version, Instant issuedAt, String reason) {

    /** Before any update has arrived: all traffic to stable. Version 0 loses to every real update. */
    public static final RoutingWeight INITIAL = new RoutingWeight(0, 0, Instant.EPOCH, "initial");

    public RoutingWeight {
        if (canaryPercent < 0 || canaryPercent > 100) {
            throw new IllegalArgumentException("canaryPercent must be between 0 and 100");
        }
    }

    public static RoutingWeight from(CanaryWeightUpdate update) {
        return new RoutingWeight(update.canaryWeightPercent(), update.version(), update.issuedAt(), update.reason());
    }
}
