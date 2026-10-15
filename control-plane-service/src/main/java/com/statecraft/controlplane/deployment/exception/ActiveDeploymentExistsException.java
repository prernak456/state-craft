package com.statecraft.controlplane.deployment.exception;

/** Thrown when starting a deployment for a service that already has one in a non-terminal state. */
public class ActiveDeploymentExistsException extends RuntimeException {

    public ActiveDeploymentExistsException(String serviceId) {
        super("An active deployment already exists for service '" + serviceId + "'");
    }
}
