package com.statecraft.controlplane.deployment.exception;

import java.util.UUID;

public class DeploymentNotFoundException extends RuntimeException {

    public DeploymentNotFoundException(UUID deploymentId) {
        super("Deployment '" + deploymentId + "' not found");
    }
}
