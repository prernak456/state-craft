package com.statecraft.controlplane.deployment.domain;

import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.EnumType;
import jakarta.persistence.Enumerated;
import jakarta.persistence.GeneratedValue;
import jakarta.persistence.GenerationType;
import jakarta.persistence.Id;
import jakarta.persistence.Table;
import java.time.Instant;
import java.util.UUID;

/** Append-only audit trail: one row per transition actually applied, with the fencing token used. */
@Entity
@Table(name = "deployment_transition")
public class DeploymentTransition {

    @Id
    @GeneratedValue(strategy = GenerationType.IDENTITY)
    private Long id;

    @Column(name = "deployment_id", nullable = false)
    private UUID deploymentId;

    @Enumerated(EnumType.STRING)
    @Column(name = "from_state", length = 50)
    private DeploymentState fromState;

    @Enumerated(EnumType.STRING)
    @Column(name = "to_state", nullable = false, length = 50)
    private DeploymentState toState;

    @Column(name = "fencing_token", nullable = false)
    private long fencingToken;

    @Column
    private String reason;

    @Column(name = "occurred_at", nullable = false)
    private Instant occurredAt;

    protected DeploymentTransition() {
    }

    public DeploymentTransition(
            UUID deploymentId,
            DeploymentState fromState,
            DeploymentState toState,
            long fencingToken,
            String reason,
            Instant occurredAt) {
        this.deploymentId = deploymentId;
        this.fromState = fromState;
        this.toState = toState;
        this.fencingToken = fencingToken;
        this.reason = reason;
        this.occurredAt = occurredAt;
    }

    public Long getId() {
        return id;
    }

    public UUID getDeploymentId() {
        return deploymentId;
    }

    public DeploymentState getFromState() {
        return fromState;
    }

    public DeploymentState getToState() {
        return toState;
    }

    public long getFencingToken() {
        return fencingToken;
    }

    public String getReason() {
        return reason;
    }

    public Instant getOccurredAt() {
        return occurredAt;
    }
}
