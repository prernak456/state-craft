package com.statecraft.controlplane.deployment.domain;

import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.EnumType;
import jakarta.persistence.Enumerated;
import jakarta.persistence.Id;
import jakarta.persistence.Table;
import java.time.Instant;
import java.util.UUID;

/**
 * A single deployment's current, persisted state. The row is the only source of truth: a restarted
 * control-plane-service resumes by reading it back rather than keeping any in-memory tracking of
 * "active" deployments. {@code lastFencingToken} is not a JPA optimistic-lock version — it's
 * updated only through {@link com.statecraft.controlplane.deployment.repository.DeploymentRepository#applyFencedTransition}'s conditional query, so
 * that a leader holding a stale (lower) token can never overwrite a transition a newer leader
 * already applied. See {@link com.statecraft.controlplane.deployment.lock.DeploymentLeaderElector}.
 */
@Entity
@Table(name = "deployment")
public class Deployment {

    @Id
    private UUID id;

    @Column(name = "service_id", nullable = false)
    private String serviceId;

    @Enumerated(EnumType.STRING)
    @Column(nullable = false, length = 50)
    private DeploymentState state;

    @Column(name = "last_fencing_token", nullable = false)
    private long lastFencingToken;

    @Column(name = "created_at", nullable = false)
    private Instant createdAt;

    @Column(name = "updated_at", nullable = false)
    private Instant updatedAt;

    /**
     * SLO thresholds for this deployment's own canary evaluation (Phase 3 step 2). Defaults match
     * the global {@code statecraft.canary.*} values the single-deployment loop still uses today;
     * once the per-deployment evaluator (steps 3-4) reads these instead of global config, setting a
     * deployment's own values here is how its thresholds actually differ from another's.
     */
    @Column(name = "p99_threshold_ms", nullable = false)
    private double p99ThresholdMs;

    @Column(name = "error_rate_threshold", nullable = false)
    private double errorRateThreshold;

    protected Deployment() {
    }

    public Deployment(UUID id, String serviceId, DeploymentState state, Instant now) {
        this(id, serviceId, state, now, 500, 0.05);
    }

    public Deployment(UUID id, String serviceId, DeploymentState state, Instant now, double p99ThresholdMs, double errorRateThreshold) {
        this.id = id;
        this.serviceId = serviceId;
        this.state = state;
        this.lastFencingToken = 0;
        this.createdAt = now;
        this.updatedAt = now;
        this.p99ThresholdMs = p99ThresholdMs;
        this.errorRateThreshold = errorRateThreshold;
    }

    public UUID getId() {
        return id;
    }

    public String getServiceId() {
        return serviceId;
    }

    public DeploymentState getState() {
        return state;
    }

    public long getLastFencingToken() {
        return lastFencingToken;
    }

    public Instant getCreatedAt() {
        return createdAt;
    }

    public Instant getUpdatedAt() {
        return updatedAt;
    }

    public double getP99ThresholdMs() {
        return p99ThresholdMs;
    }

    public double getErrorRateThreshold() {
        return errorRateThreshold;
    }
}
