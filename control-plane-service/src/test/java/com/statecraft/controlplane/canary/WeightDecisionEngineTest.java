package com.statecraft.controlplane.canary;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.anyDouble;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

import com.statecraft.common.messaging.CanaryWeightUpdate;
import com.statecraft.controlplane.canary.leader.LeaderElectionService;
import com.statecraft.controlplane.canary.metrics.MetricSample;
import com.statecraft.controlplane.canary.metrics.PromQueries;
import com.statecraft.controlplane.canary.metrics.PrometheusClient;
import com.statecraft.controlplane.canary.saga.RollbackSagaOrchestrator;
import com.statecraft.controlplane.canary.weight.WeightPublisher;
import java.time.Instant;
import java.util.Optional;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/** Target 50%, step 10, P99 limit 500ms, error-rate limit 5%. */
class WeightDecisionEngineTest {

    private static final String DEPLOYMENT_ID = "workload-service";
    private static final MetricSample.Value HEALTHY_P99 = new MetricSample.Value(120);
    private static final MetricSample.Value HEALTHY_ERRORS = new MetricSample.Value(0.001);

    private LeaderElectionService leader;
    private PrometheusClient prometheus;
    private WeightPublisher publisher;
    private RollbackSagaOrchestrator saga;
    private WeightDecisionEngine engine;

    @BeforeEach
    void setUp() {
        leader = mock(LeaderElectionService.class);
        prometheus = mock(PrometheusClient.class);
        publisher = mock(WeightPublisher.class);
        saga = mock(RollbackSagaOrchestrator.class);
        when(leader.isLeader()).thenReturn(true);
        engine = new WeightDecisionEngine(leader, prometheus, publisher, saga, DEPLOYMENT_ID, 50, 10, 500, 0.05);
    }

    private void metrics(MetricSample p99, MetricSample errors) {
        when(prometheus.query(PromQueries.canaryP99LatencyMs(DEPLOYMENT_ID))).thenReturn(p99);
        when(prometheus.query(PromQueries.canaryErrorRate(DEPLOYMENT_ID))).thenReturn(errors);
    }

    @Test
    void doesNothingWhenNotLeader() {
        when(leader.isLeader()).thenReturn(false);

        engine.evaluate();

        verifyNoInteractions(prometheus, publisher, saga);
    }

    @Test
    void advancesOneStepWhenHealthy() {
        metrics(HEALTHY_P99, HEALTHY_ERRORS);

        engine.evaluate();

        verify(publisher).publish(DEPLOYMENT_ID, 10, "progressive-rollout");
        assertThat(engine.currentWeightPercent()).isEqualTo(10);
    }

    @Test
    void rampsToTargetThenStops() {
        metrics(HEALTHY_P99, HEALTHY_ERRORS);

        for (int i = 0; i < 10; i++) {
            engine.evaluate();
        }

        for (int weight = 10; weight <= 50; weight += 10) {
            verify(publisher).publish(DEPLOYMENT_ID, weight, "progressive-rollout");
        }
        verify(publisher, org.mockito.Mockito.times(5)).publish(anyString(), anyInt(), anyString());
        assertThat(engine.currentWeightPercent()).isEqualTo(50);
    }

    @Test
    void keepsWatchingAtTheTargetWeightAndRollsBackOnABreachThere() {
        metrics(HEALTHY_P99, HEALTHY_ERRORS);
        for (int i = 0; i < 6; i++) {
            engine.evaluate();
        }
        assertThat(engine.currentWeightPercent()).isEqualTo(50);
        verifyNoInteractions(saga);

        metrics(new MetricSample.Value(900), HEALTHY_ERRORS);
        engine.evaluate();

        verify(saga).rollback(DEPLOYMENT_ID, "p99_latency_ms", 900, 0L);
        assertThat(engine.currentWeightPercent()).isZero();
        assertThat(engine.isHalted()).isTrue();
    }

    @Test
    void sittingHealthyAtTheTargetPublishesNothingFurther() {
        metrics(HEALTHY_P99, HEALTHY_ERRORS);
        for (int i = 0; i < 5; i++) {
            engine.evaluate();
        }
        org.mockito.Mockito.clearInvocations(publisher);

        engine.evaluate();
        engine.evaluate();

        verify(publisher, never()).publish(anyString(), anyInt(), anyString());
        assertThat(engine.currentWeightPercent()).isEqualTo(50);
    }

    @Test
    void holdsWhenPrometheusIsUnavailableEvenAtZeroWeight() {
        metrics(new MetricSample.Unavailable("connection refused"), new MetricSample.Unavailable("connection refused"));

        engine.evaluate();

        verify(publisher, never()).publish(anyString(), anyInt(), anyString());
        assertThat(engine.currentWeightPercent()).isZero();
    }

    @Test
    void holdsWhenOnlyOneMetricIsUnavailable() {
        metrics(HEALTHY_P99, new MetricSample.Unavailable("timeout"));

        engine.evaluate();

        verify(publisher, never()).publish(anyString(), anyInt(), anyString());
    }

    @Test
    void noDataAtZeroWeightStillAllowsTheFirstStep() {
        metrics(new MetricSample.NoData(), new MetricSample.NoData());

        engine.evaluate();

        verify(publisher).publish(DEPLOYMENT_ID, 10, "progressive-rollout");
    }

    @Test
    void noDataOnceTheCanaryIsReceivingTrafficHolds() {
        metrics(new MetricSample.NoData(), new MetricSample.NoData());
        engine.evaluate();
        assertThat(engine.currentWeightPercent()).isEqualTo(10);

        engine.evaluate();
        engine.evaluate();

        verify(publisher, org.mockito.Mockito.times(1)).publish(anyString(), anyInt(), anyString());
        assertThat(engine.currentWeightPercent()).isEqualTo(10);
    }

    @Test
    void latencyBreachRollsBackAndHalts() {
        metrics(HEALTHY_P99, HEALTHY_ERRORS);
        engine.evaluate();
        metrics(new MetricSample.Value(900), HEALTHY_ERRORS);

        engine.evaluate();

        verify(saga).rollback(DEPLOYMENT_ID, "p99_latency_ms", 900, 0L);
        assertThat(engine.currentWeightPercent()).isZero();
        assertThat(engine.isHalted()).isTrue();
    }

    @Test
    void errorRateBreachRollsBackAndHalts() {
        metrics(HEALTHY_P99, new MetricSample.Value(0.2));

        engine.evaluate();

        verify(saga).rollback(DEPLOYMENT_ID, "5xx_rate", 0.2, 0L);
        assertThat(engine.isHalted()).isTrue();
        verify(publisher, never()).publish(anyString(), anyInt(), anyString());
    }

    @Test
    void staysHaltedAfterRollbackEvenWhenMetricsLookHealthyAgain() {
        metrics(new MetricSample.Value(900), HEALTHY_ERRORS);
        engine.evaluate();
        metrics(new MetricSample.NoData(), new MetricSample.NoData());

        engine.evaluate();
        engine.evaluate();

        verify(saga).rollback(eq(DEPLOYMENT_ID), anyString(), anyDouble(), anyLong());
        verify(publisher, never()).publish(anyString(), anyInt(), anyString());
        assertThat(engine.currentWeightPercent()).isZero();
    }

    @Test
    void resumeLetsTheRampStartAgain() {
        metrics(new MetricSample.Value(900), HEALTHY_ERRORS);
        engine.evaluate();
        engine.resume();
        metrics(HEALTHY_P99, HEALTHY_ERRORS);

        engine.evaluate();

        assertThat(engine.isHalted()).isFalse();
        verify(publisher).publish(DEPLOYMENT_ID, 10, "progressive-rollout");
    }

    @Test
    void failedRollbackIsNotHaltedAndIsRetriedOnTheNextTick() {
        metrics(HEALTHY_P99, HEALTHY_ERRORS);
        engine.evaluate();
        metrics(new MetricSample.Value(900), HEALTHY_ERRORS);
        doThrow(new IllegalStateException("database down")).doNothing()
                .when(saga).rollback(eq(DEPLOYMENT_ID), eq("p99_latency_ms"), anyDouble(), anyLong());

        assertThatThrownBy(() -> engine.evaluate()).isInstanceOf(IllegalStateException.class);
        assertThat(engine.isHalted()).isFalse();
        assertThat(engine.currentWeightPercent()).isEqualTo(10);

        engine.evaluate();

        assertThat(engine.isHalted()).isTrue();
        assertThat(engine.currentWeightPercent()).isZero();
        verify(saga, org.mockito.Mockito.times(2)).rollback(DEPLOYMENT_ID, "p99_latency_ms", 900, 0L);
    }

    @Test
    void rollbackIsTriggeredWithTheVersionPublishedWhenTheBreachWasObserved() {
        // "published(...)" below stamps the update with version 5 — a different leader instance
        // independently detecting the same still-unresolved breach would read this same value from
        // Redis and compute the same key, which is what lets OutboxWriter recognize a retry from a
        // different instance as a duplicate instead of a new breach.
        when(publisher.current(DEPLOYMENT_ID)).thenReturn(Optional.of(published(40, "progressive-rollout")));
        metrics(new MetricSample.Value(900), HEALTHY_ERRORS);

        engine.evaluate();

        verify(saga).rollback(DEPLOYMENT_ID, "p99_latency_ms", 900, 5L);
    }

    // ------------------------------------------------------------ taking over published state

    private static CanaryWeightUpdate published(int percent, String reason) {
        return new CanaryWeightUpdate(DEPLOYMENT_ID, percent, reason, Instant.now(), 5);
    }

    @Test
    void aNewLeaderContinuesFromTheWeightAlreadyPublishedInsteadOfRestartingAtZero() {
        when(publisher.current(DEPLOYMENT_ID)).thenReturn(Optional.of(published(30, "progressive-rollout")));
        metrics(HEALTHY_P99, HEALTHY_ERRORS);

        engine.evaluate();

        verify(publisher).publish(DEPLOYMENT_ID, 40, "progressive-rollout");
        verify(publisher, never()).publish(DEPLOYMENT_ID, 10, "progressive-rollout");
        assertThat(engine.currentWeightPercent()).isEqualTo(40);
    }

    @Test
    void aNewLeaderStaysHaltedWhenTheLastPublishedWeightWasARollback() {
        when(publisher.current(DEPLOYMENT_ID)).thenReturn(Optional.of(published(0, "rollback:p99_latency_ms")));
        metrics(HEALTHY_P99, HEALTHY_ERRORS);

        engine.evaluate();
        engine.evaluate();

        assertThat(engine.isHalted()).isTrue();
        verify(publisher, never()).publish(anyString(), anyInt(), anyString());
        verifyNoInteractions(saga);
    }

    @Test
    void leadershipLostAndRegainedReadsThePublishedStateAgain() {
        metrics(HEALTHY_P99, HEALTHY_ERRORS);
        when(publisher.current(DEPLOYMENT_ID)).thenReturn(Optional.of(published(20, "progressive-rollout")));
        engine.evaluate();
        verify(publisher).publish(DEPLOYMENT_ID, 30, "progressive-rollout");

        when(leader.isLeader()).thenReturn(false);
        engine.evaluate();
        when(leader.isLeader()).thenReturn(true);
        when(publisher.current(DEPLOYMENT_ID)).thenReturn(Optional.of(published(35, "progressive-rollout"))); // another leader moved it meanwhile
        engine.evaluate();

        verify(publisher).publish(DEPLOYMENT_ID, 45, "progressive-rollout");
    }

    @Test
    void holdsUntilThePublishedStateCanBeReadThenCarriesOn() {
        metrics(HEALTHY_P99, HEALTHY_ERRORS);
        when(publisher.current(DEPLOYMENT_ID)).thenThrow(new IllegalStateException("redis down")).thenReturn(Optional.empty());

        engine.evaluate();
        verify(publisher, never()).publish(anyString(), anyInt(), anyString());
        verifyNoInteractions(prometheus);

        engine.evaluate();
        verify(publisher).publish(DEPLOYMENT_ID, 10, "progressive-rollout");
    }
}
