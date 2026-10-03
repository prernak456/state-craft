package com.statecraft.common.messaging;

import java.time.Instant;

/**
 * Message published on {@link RedisChannels#CANARY_WEIGHT_UPDATES} whenever the control plane
 * changes the percentage of traffic the gateway should send to the canary workload.
 *
 * @param canaryWeightPercent 0-100, the share of traffic routed to the canary target
 * @param reason              human-readable cause (e.g. "manual", "p99-breach", "5xx-breach", "rollback")
 * @param issuedAt            when the decision was made
 */
public record CanaryWeightUpdate(int canaryWeightPercent, String reason, Instant issuedAt) {

    public CanaryWeightUpdate {
        if (canaryWeightPercent < 0 || canaryWeightPercent > 100) {
            throw new IllegalArgumentException("canaryWeightPercent must be between 0 and 100");
        }
    }
}
