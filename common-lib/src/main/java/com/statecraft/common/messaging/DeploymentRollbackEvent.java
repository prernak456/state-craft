package com.statecraft.common.messaging;

import java.time.Instant;
import java.util.UUID;

/**
 * Kafka event published (via the outbox relay) when the control plane's saga decides a canary
 * deployment must be rolled back because it breached its latency/error-rate SLO.
 *
 * @param eventId        unique id, also the outbox row's id, so consumers can dedupe
 * @param deploymentId   identifier of the deployment being rolled back
 * @param breachedMetric which SLO tripped, e.g. "p99_latency_ms" or "5xx_rate"
 * @param observedValue  the metric value that triggered the rollback
 * @param triggeredAt    when the saga decided to roll back
 */
public record DeploymentRollbackEvent(
        UUID eventId,
        String deploymentId,
        String breachedMetric,
        double observedValue,
        Instant triggeredAt) {
}
