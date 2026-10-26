package com.statecraft.controlplane.deployment.repository;

import com.statecraft.controlplane.deployment.domain.Deployment;
import com.statecraft.controlplane.deployment.domain.DeploymentState;
import java.time.Instant;
import java.util.List;
import java.util.UUID;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Modifying;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.query.Param;

public interface DeploymentRepository extends JpaRepository<Deployment, UUID> {

    /** Every deployment currently in this state — what the evaluator polls each tick. */
    List<Deployment> findByState(DeploymentState state);

    /**
     * Applies a state transition only if {@code token} is strictly greater than the row's current
     * {@code lastFencingToken} — the fencing check. Returns 0 rows updated (never an exception) when
     * the token is stale, so the caller can distinguish "someone else, holding a newer token, already
     * moved this deployment on" from an actual failure.
     * <p>
     * {@code clearAutomatically = true} evicts the persistence context afterward so a subsequent
     * {@code findById} in the same transaction re-reads the row this bulk update just changed,
     * instead of returning a stale first-level-cache copy.
     */
    @Modifying(clearAutomatically = true)
    @Query("UPDATE Deployment d SET d.state = :newState, d.lastFencingToken = :token, d.updatedAt = :updatedAt "
            + "WHERE d.id = :id AND d.lastFencingToken < :token")
    int applyFencedTransition(
            @Param("id") UUID id,
            @Param("newState") DeploymentState newState,
            @Param("token") long token,
            @Param("updatedAt") Instant updatedAt);
}
