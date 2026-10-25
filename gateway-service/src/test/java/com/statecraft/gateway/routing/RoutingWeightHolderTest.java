package com.statecraft.gateway.routing;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

class RoutingWeightHolderTest {

    private SimpleMeterRegistry registry;
    private RoutingWeightHolder holder;

    @BeforeEach
    void setUp() {
        registry = new SimpleMeterRegistry();
        holder = new RoutingWeightHolder(registry, "test-deployment");
    }

    private static RoutingWeight weight(int percent, long version) {
        return new RoutingWeight(percent, version, Instant.now(), "test");
    }

    private double count(String result) {
        return registry.get("statecraft.gateway.weight.updates").tag("result", result).counter().count();
    }

    @Test
    void startsAtZeroPercentAndVersionZero() {
        assertThat(holder.current()).isEqualTo(RoutingWeight.INITIAL);
        assertThat(holder.current().canaryPercent()).isZero();
        assertThat(holder.current().version()).isZero();
    }

    @Test
    void installsANewerVersion() {
        assertThat(holder.offer(weight(25, 1))).isTrue();
        assertThat(holder.offer(weight(50, 2))).isTrue();

        assertThat(holder.current().canaryPercent()).isEqualTo(50);
        assertThat(count("applied")).isEqualTo(2);
    }

    @Test
    void ignoresAnOlderVersionEvenIfItArrivesLast() {
        holder.offer(weight(100, 5));

        assertThat(holder.offer(weight(0, 4))).isFalse();

        assertThat(holder.current().canaryPercent()).isEqualTo(100);
        assertThat(count("stale")).isEqualTo(1);
    }

    @Test
    void ignoresADuplicateOfTheVersionAlreadyHeld() {
        holder.offer(weight(40, 3));

        assertThat(holder.offer(weight(40, 3))).isFalse();
        assertThat(holder.offer(weight(99, 3))).isFalse();

        assertThat(holder.current().canaryPercent()).isEqualTo(40);
    }

    @Test
    void aMessageWithoutAVersionIsNeverAccepted() {
        assertThat(holder.offer(weight(50, 0))).isFalse();
        assertThat(holder.current()).isEqualTo(RoutingWeight.INITIAL);
    }

    @Test
    void rejectsAnOutOfRangePercent() {
        assertThatThrownBy(() -> weight(101, 1)).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> weight(-1, 1)).isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void exposesTheLiveWeightAsAGauge() {
        holder.offer(weight(35, 9));

        assertThat(registry.get("statecraft.gateway.canary.weight.percent").gauge().value()).isEqualTo(35);
        assertThat(registry.get("statecraft.gateway.canary.weight.version").gauge().value()).isEqualTo(9);
    }

    @Test
    void metricsAndTheHolderItselfAreTaggedWithItsOwnDeploymentId() {
        assertThat(holder.deploymentId()).isEqualTo("test-deployment");
        assertThat(registry.get("statecraft.gateway.canary.weight.percent").tag("deployment", "test-deployment").gauge()).isNotNull();

        RoutingWeightHolder other = new RoutingWeightHolder(new SimpleMeterRegistry(), "other-deployment");
        assertThat(other.deploymentId()).isEqualTo("other-deployment");
    }

    @Test
    void concurrentOffersInAnyOrderConvergeOnTheHighestVersion() throws Exception {
        int updates = 2_000;
        List<RoutingWeight> shuffled = new ArrayList<>();
        for (int v = 1; v <= updates; v++) {
            shuffled.add(weight(v % 101, v));
        }
        Collections.shuffle(shuffled);

        int threads = 8;
        ExecutorService pool = Executors.newFixedThreadPool(threads);
        CountDownLatch start = new CountDownLatch(1);
        try {
            for (int t = 0; t < threads; t++) {
                int from = t * (updates / threads);
                List<RoutingWeight> slice = shuffled.subList(from, from + updates / threads);
                pool.submit(() -> {
                    start.await();
                    slice.forEach(holder::offer);
                    return null;
                });
            }
            start.countDown();
            pool.shutdown();
            assertThat(pool.awaitTermination(30, TimeUnit.SECONDS)).isTrue();
        } finally {
            pool.shutdownNow();
        }

        assertThat(holder.current().version()).isEqualTo(updates);
        assertThat(holder.current().canaryPercent()).isEqualTo(updates % 101);
        assertThat(count("applied") + count("stale")).isEqualTo(updates);
    }
}
