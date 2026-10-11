package com.statecraft.controlplane.deployment.statemachine;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.statecraft.controlplane.deployment.domain.DeploymentState;
import com.statecraft.controlplane.deployment.exception.IllegalStateTransitionException;
import java.util.EnumMap;
import java.util.EnumSet;
import java.util.Map;
import java.util.Set;
import java.util.stream.Stream;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

/**
 * Exercises every (from, to) pair over all eight {@link DeploymentState} values — 64 combinations —
 * asserting the state machine allows exactly the transitions the spec calls for and rejects every
 * other one with a clear exception, never silently.
 * <p>
 * The expected table below is written independently of {@link DeploymentStateMachine}'s own table,
 * so this test verifies behavior, not the implementation's internal data structure.
 */
class DeploymentStateMachineTest {

    private static final Map<DeploymentState, Set<DeploymentState>> EXPECTED = expectedTransitionTable();

    @ParameterizedTest(name = "{0} -> {1}")
    @MethodSource("allStatePairs")
    void matchesExpectedTransitionTable(DeploymentState from, DeploymentState to) {
        boolean shouldBeAllowed = EXPECTED.getOrDefault(from, Set.of()).contains(to);

        if (shouldBeAllowed) {
            assertThatCode(() -> DeploymentStateMachine.validateTransition(from, to)).doesNotThrowAnyException();
            assertThat(DeploymentStateMachine.isAllowed(from, to)).isTrue();
        } else {
            assertThatThrownBy(() -> DeploymentStateMachine.validateTransition(from, to))
                    .isInstanceOf(IllegalStateTransitionException.class)
                    .hasMessageContaining(from.name())
                    .hasMessageContaining(to.name());
            assertThat(DeploymentStateMachine.isAllowed(from, to)).isFalse();
        }
    }

    @Test
    void terminalStatesHaveNoOutgoingTransitions() {
        assertThat(DeploymentStateMachine.allowedNextStates(DeploymentState.COMPLETE)).isEmpty();
        assertThat(DeploymentStateMachine.allowedNextStates(DeploymentState.ROLLED_BACK)).isEmpty();
    }

    @Test
    void everyNonTerminalStateCanReachRollingBack() {
        for (DeploymentState state : DeploymentState.values()) {
            if (state == DeploymentState.COMPLETE || state == DeploymentState.ROLLED_BACK || state == DeploymentState.ROLLING_BACK) {
                continue;
            }
            assertThat(DeploymentStateMachine.isAllowed(state, DeploymentState.ROLLING_BACK))
                    .as("%s should be abortable", state)
                    .isTrue();
        }
    }

    static Stream<Arguments> allStatePairs() {
        Stream.Builder<Arguments> builder = Stream.builder();
        for (DeploymentState from : DeploymentState.values()) {
            for (DeploymentState to : DeploymentState.values()) {
                builder.add(Arguments.of(from, to));
            }
        }
        return builder.build();
    }

    private static Map<DeploymentState, Set<DeploymentState>> expectedTransitionTable() {
        Map<DeploymentState, Set<DeploymentState>> table = new EnumMap<>(DeploymentState.class);
        table.put(DeploymentState.INIT, EnumSet.of(DeploymentState.EXPANDING, DeploymentState.ROLLING_BACK));
        table.put(DeploymentState.EXPANDING, EnumSet.of(DeploymentState.CANARY_ROUTING, DeploymentState.ROLLING_BACK));
        table.put(DeploymentState.CANARY_ROUTING, EnumSet.of(DeploymentState.PROMOTING, DeploymentState.ROLLING_BACK));
        table.put(DeploymentState.PROMOTING, EnumSet.of(DeploymentState.CONTRACTING, DeploymentState.ROLLING_BACK));
        table.put(DeploymentState.CONTRACTING, EnumSet.of(DeploymentState.COMPLETE, DeploymentState.ROLLING_BACK));
        table.put(DeploymentState.COMPLETE, EnumSet.noneOf(DeploymentState.class));
        table.put(DeploymentState.ROLLING_BACK, EnumSet.of(DeploymentState.ROLLED_BACK));
        table.put(DeploymentState.ROLLED_BACK, EnumSet.noneOf(DeploymentState.class));
        return table;
    }
}
