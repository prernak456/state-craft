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

    protected WeightHistory() {
    }

    public WeightHistory(int canaryWeightPercent, String reason, Instant createdAt) {
        this.canaryWeightPercent = canaryWeightPercent;
        this.reason = reason;
        this.createdAt = createdAt;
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
}
