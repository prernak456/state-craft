package com.statecraft.controlplane.deployment;

import java.util.UUID;

public class DeploymentNotFoundException extends RuntimeException {

    public DeploymentNotFoundException(UUID deploymentId) {
        super("Deployment '" + deploymentId + "' not found");
    }
}
