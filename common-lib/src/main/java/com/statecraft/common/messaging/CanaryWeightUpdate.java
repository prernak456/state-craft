package com.statecraft.common.messaging;

import java.time.Instant;

/**
 * Message published on {@link RedisChannels#CANARY_WEIGHT_UPDATES} (and stored under
 * {@link RedisChannels#CANARY_WEIGHT_CURRENT}) whenever the control plane changes the percentage of
 * traffic the gateway should send to the canary workload.
 *
 * @param canaryWeightPercent 0-100, the share of traffic routed to the canary target
 * @param reason              human-readable cause (e.g. "manual", "p99-breach", "5xx-breach", "rollback")
 * @param issuedAt            when the decision was made (informational; never used for ordering)
 * @param version             strictly increasing across all updates, assigned by Redis in the same
 *                            atomic step that publishes the message. Gateways apply an update only if
 *                            its version is newer than the one they hold, so a delayed or duplicated
 *                            message can never move the weight backwards, and ordering does not
 *                            depend on any control-plane instance's clock. A missing version
 *                            deserializes as 0, which a gateway never accepts.
 */
public record CanaryWeightUpdate(int canaryWeightPercent, String reason, Instant issuedAt, long version) {

    public CanaryWeightUpdate {
        if (canaryWeightPercent < 0 || canaryWeightPercent > 100) {
            throw new IllegalArgumentException("canaryWeightPercent must be between 0 and 100");
        }
    }
}
