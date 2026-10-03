package com.statecraft.controlplane.deployment;

/** Thrown when code asks for a transition the state machine doesn't allow. Never ignored silently. */
public class IllegalStateTransitionException extends RuntimeException {

    public IllegalStateTransitionException(DeploymentState from, DeploymentState to) {
        super("Cannot transition deployment from " + from + " to " + to);
    }
}
