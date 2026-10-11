package com.statecraft.controlplane.deployment.statemachine;

import com.statecraft.controlplane.deployment.domain.DeploymentState;
import com.statecraft.controlplane.deployment.exception.IllegalStateTransitionException;
import java.util.EnumMap;
import java.util.EnumSet;
import java.util.Map;
import java.util.Set;

import static com.statecraft.controlplane.deployment.domain.DeploymentState.CANARY_ROUTING;
import static com.statecraft.controlplane.deployment.domain.DeploymentState.COMPLETE;
import static com.statecraft.controlplane.deployment.domain.DeploymentState.CONTRACTING;
import static com.statecraft.controlplane.deployment.domain.DeploymentState.EXPANDING;
import static com.statecraft.controlplane.deployment.domain.DeploymentState.INIT;
import static com.statecraft.controlplane.deployment.domain.DeploymentState.PROMOTING;
import static com.statecraft.controlplane.deployment.domain.DeploymentState.ROLLED_BACK;
import static com.statecraft.controlplane.deployment.domain.DeploymentState.ROLLING_BACK;

/**
 * The deployment lifecycle's transition table, kept as pure logic with no Spring or persistence
 * dependency so it can be exhaustively unit tested on its own. {@link #validateTransition} is the
 * single gate every state change must pass through — nothing else in this codebase is allowed to
 * mutate a deployment's state without going through it first.
 */
public final class DeploymentStateMachine {

    private static final Map<DeploymentState, Set<DeploymentState>> ALLOWED_TRANSITIONS = buildTransitionTable();

    /**
     * @throws IllegalStateTransitionException if {@code to} is not a legal transition from {@code from}
     */
    public static void validateTransition(DeploymentState from, DeploymentState to) {
        if (!isAllowed(from, to)) {
            throw new IllegalStateTransitionException(from, to);
        }
    }

    public static boolean isAllowed(DeploymentState from, DeploymentState to) {
        return ALLOWED_TRANSITIONS.getOrDefault(from, Set.of()).contains(to);
    }

    public static Set<DeploymentState> allowedNextStates(DeploymentState from) {
        return ALLOWED_TRANSITIONS.getOrDefault(from, Set.of());
    }

    private static Map<DeploymentState, Set<DeploymentState>> buildTransitionTable() {
        Map<DeploymentState, Set<DeploymentState>> table = new EnumMap<>(DeploymentState.class);
        table.put(INIT, EnumSet.of(EXPANDING, ROLLING_BACK));
        table.put(EXPANDING, EnumSet.of(CANARY_ROUTING, ROLLING_BACK));
        table.put(CANARY_ROUTING, EnumSet.of(PROMOTING, ROLLING_BACK));
        table.put(PROMOTING, EnumSet.of(CONTRACTING, ROLLING_BACK));
        table.put(CONTRACTING, EnumSet.of(COMPLETE, ROLLING_BACK));
        table.put(COMPLETE, EnumSet.noneOf(DeploymentState.class));
        table.put(ROLLING_BACK, EnumSet.of(ROLLED_BACK));
        table.put(ROLLED_BACK, EnumSet.noneOf(DeploymentState.class));
        return Map.copyOf(table);
    }

    private DeploymentStateMachine() {
    }
}
