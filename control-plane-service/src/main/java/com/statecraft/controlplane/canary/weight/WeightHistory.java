package com.statecraft.controlplane.canary.weight;

import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.GeneratedValue;
import jakarta.persistence.GenerationType;
import jakarta.persistence.Id;
import jakarta.persistence.Table;
import java.time.Instant;

/** Audit trail of every canary weight decision the control plane has made, and why. */
@Entity
@Table(name = "weight_history")
public class WeightHistory {

    @Id
    @GeneratedValue(strategy = GenerationType.IDENTITY)
    private Long id;

    @Column(name = "canary_weight_percent", nullable = false)
    private int canaryWeightPercent;

    @Column(nullable = false)
    private String reason;

    @Column(name = "created_at", nullable = false)
    private Instant createdAt;

    /**
     * The weight version in force when this decision's breach was first observed, or {@code null}
     * for a non-rollback entry. Rollback rows use it as an idempotency key (see migration V3): a
     * standby that takes over mid-rollback and independently re-detects the same still-unresolved
     * breach computes this same value, so its write is recognized as a duplicate instead of
     * durably recording the same decision twice.
     */
    @Column(name = "triggered_at_version")
    private Long triggeredAtVersion;

    protected WeightHistory() {
    }

    public WeightHistory(int canaryWeightPercent, String reason, Instant createdAt) {
        this(canaryWeightPercent, reason, createdAt, null);
    }

    public WeightHistory(int canaryWeightPercent, String reason, Instant createdAt, Long triggeredAtVersion) {
        this.canaryWeightPercent = canaryWeightPercent;
        this.reason = reason;
        this.createdAt = createdAt;
        this.triggeredAtVersion = triggeredAtVersion;
    }

    public Long getId() {
        return id;
    }

    public int getCanaryWeightPercent() {
        return canaryWeightPercent;
    }

    public String getReason() {
        return reason;
    }

    public Instant getCreatedAt() {
        return createdAt;
    }

    public Long getTriggeredAtVersion() {
        return triggeredAtVersion;
    }
}
