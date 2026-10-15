package com.statecraft.controlplane.deployment.domain;

/**
 * Lifecycle of a single deployment. {@link #COMPLETE} and {@link #ROLLED_BACK} are terminal: no
 * transition leaves them. {@code ROLLED_BACK} is not part of the originally specified state list
 * but is required to give {@link #ROLLING_BACK} a terminal destination of its own — the active-
 * deployment uniqueness guard (see the Flyway migration) explicitly excludes it alongside
 * {@code COMPLETE}, so a service can start a new deployment once a previous one has finished
 * rolling back.
 */
public enum DeploymentState {
    INIT,
    EXPANDING,
    CANARY_ROUTING,
    PROMOTING,
    CONTRACTING,
    COMPLETE,
    ROLLING_BACK,
    ROLLED_BACK
}
