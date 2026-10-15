package com.statecraft.controlplane.deployment.exception;

import com.statecraft.controlplane.deployment.domain.DeploymentState;

/** Thrown when code asks for a transition the state machine doesn't allow. Never ignored silently. */
public class IllegalStateTransitionException extends RuntimeException {

    public IllegalStateTransitionException(DeploymentState from, DeploymentState to) {
        super("Cannot transition deployment from " + from + " to " + to);
    }
}
