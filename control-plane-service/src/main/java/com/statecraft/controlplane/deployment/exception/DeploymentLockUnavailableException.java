package com.statecraft.controlplane.deployment.exception;

/** Thrown when the per-deployment leader lock couldn't be acquired within the given wait time. */
public class DeploymentLockUnavailableException extends RuntimeException {

    public DeploymentLockUnavailableException(String deploymentId) {
        super("Could not acquire the leader lock for deployment '" + deploymentId + "' in time");
    }
}
