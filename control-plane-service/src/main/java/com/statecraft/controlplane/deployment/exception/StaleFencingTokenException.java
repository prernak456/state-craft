package com.statecraft.controlplane.deployment.exception;

import java.util.UUID;

/**
 * Thrown when {@link com.statecraft.controlplane.deployment.repository.DeploymentRepository#applyFencedTransition} updates zero rows: this leader's
 * fencing token was not greater than the token already recorded, meaning a newer leader has already
 * advanced the deployment since this one acquired its lock. This is the exact scenario a fencing
 * token exists to catch — a delayed/zombie leader applying a stale write is rejected, not silently
 * accepted.
 */
public class StaleFencingTokenException extends RuntimeException {

    public StaleFencingTokenException(UUID deploymentId, long fencingToken) {
        super("Fencing token " + fencingToken + " for deployment '" + deploymentId
                + "' is stale; a newer leader has already advanced this deployment");
    }
}
