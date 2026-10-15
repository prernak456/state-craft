package com.statecraft.gateway.routing;

import static org.assertj.core.api.Assertions.assertThat;

import java.util.UUID;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.Test;

class RoutingDeciderTest {

    private static final RoutingDecider FORBIDDEN_RANDOM = new RoutingDecider(() -> {
        throw new AssertionError("random draw must not be used when an identity is present");
    });

    @Test
    void zeroPercentNeverSelectsTheCanary() {
        RoutingDecider decider = new RoutingDecider(() -> 0);
        assertThat(decider.decide(0, null)).isEqualTo(RoutingTarget.STABLE);
        for (int i = 0; i < 1_000; i++) {
            assertThat(FORBIDDEN_RANDOM.decide(0, "user-" + i)).isEqualTo(RoutingTarget.STABLE);
        }
    }

    @Test
    void hundredPercentAlwaysSelectsTheCanary() {
        RoutingDecider decider = new RoutingDecider(() -> 99);
        assertThat(decider.decide(100, null)).isEqualTo(RoutingTarget.CANARY);
        for (int i = 0; i < 1_000; i++) {
            assertThat(FORBIDDEN_RANDOM.decide(100, "user-" + i)).isEqualTo(RoutingTarget.CANARY);
        }
    }

    @Test
    void theDrawIsStrictlyBelowThePercent() {
        AtomicInteger draw = new AtomicInteger();
        RoutingDecider decider = new RoutingDecider(draw::get);

        draw.set(9);
        assertThat(decider.decide(10, null)).isEqualTo(RoutingTarget.CANARY);
        draw.set(10);
        assertThat(decider.decide(10, null)).isEqualTo(RoutingTarget.STABLE);
    }

    @Test
    void withoutAnIdentityItUsesTheRandomDrawEachTime() {
        AtomicInteger calls = new AtomicInteger();
        RoutingDecider decider = new RoutingDecider(() -> calls.incrementAndGet() % 2 == 0 ? 5 : 95);

        assertThat(decider.decide(50, null)).isEqualTo(RoutingTarget.STABLE);
        assertThat(decider.decide(50, null)).isEqualTo(RoutingTarget.CANARY);
        assertThat(calls).hasValue(2);
    }

    @Test
    void anIdentityPinsAUserToOneSideUntilTheWeightCrossesTheirBucket() {
        String user = "alice";
        int bucket = StickyBucket.of(user);

        assertThat(FORBIDDEN_RANDOM.decide(bucket, user)).isEqualTo(RoutingTarget.STABLE);
        assertThat(FORBIDDEN_RANDOM.decide(bucket + 1, user)).isEqualTo(RoutingTarget.CANARY);
    }

    @Test
    void raisingTheWeightOnlyEverMovesUsersTowardsTheCanary() {
        for (int i = 0; i < 2_000; i++) {
            String user = UUID.randomUUID().toString();
            boolean wasCanary = false;
            for (int percent = 0; percent <= 100; percent++) {
                boolean isCanary = FORBIDDEN_RANDOM.decide(percent, user) == RoutingTarget.CANARY;
                assertThat(!wasCanary || isCanary).as("user %s flipped back to stable at %d%%", user, percent).isTrue();
                wasCanary = isCanary;
            }
        }
    }

    @Test
    void theShareOfUsersOnTheCanaryTracksTheWeight() {
        for (int percent : new int[] {5, 25, 50, 75}) {
            int canary = 0;
            int n = 20_000;
            for (int i = 0; i < n; i++) {
                if (FORBIDDEN_RANDOM.decide(percent, "user-" + i) == RoutingTarget.CANARY) {
                    canary++;
                }
            }
            assertThat(canary / (double) n * 100).as("weight %d%%", percent).isBetween(percent - 1.5, percent + 1.5);
        }
    }
}
