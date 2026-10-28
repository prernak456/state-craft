package com.statecraft.controlplane.canary.evaluator;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

import com.statecraft.common.messaging.CanaryWeightUpdate;
import com.statecraft.controlplane.canary.metrics.MetricSample;
import com.statecraft.controlplane.canary.metrics.PromQueries;
import com.statecraft.controlplane.canary.metrics.PrometheusClient;
import com.statecraft.controlplane.canary.saga.RollbackSagaOrchestrator;
import com.statecraft.controlplane.canary.weight.WeightPublisher;
import com.statecraft.controlplane.deployment.domain.Deployment;
import com.statecraft.controlplane.deployment.domain.DeploymentState;
import com.statecraft.controlplane.deployment.lock.DeploymentLeaderElector;
import com.statecraft.controlplane.deployment.repository.DeploymentRepository;
import com.statecraft.controlplane.deployment.service.FencedTransitionWriter;
import java.time.Instant;
import java.util.List;
import java.util.Optional;
import java.util.UUID;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.redisson.api.RFencedLock;

/**
 * Target weight 50%, step 10, minimum sample size 20, 2 consecutive breaches required.
 * {@link FencedTransitionWriter} is mocked here as a true/false black box; its own internal
 * re-check/staleness logic is covered by {@code FencedTransitionWriterIntegrationTest} against a
 * real database instead.
 */
class CanaryEvaluatorTest {

    private static final MetricSample.Value HEALTHY_P99 = new MetricSample.Value(120);
    private static final MetricSample.Value HEALTHY_ERRORS = new MetricSample.Value(0.001);
    private static final MetricSample.Value PLENTY_OF_SAMPLES = new MetricSample.Value(500);

    private DeploymentRepository deploymentRepository;
    private FencedTransitionWriter fencedTransitionWriter;
    private DeploymentLeaderElector leaderElector;
    private PrometheusClient prometheus;
    private WeightPublisher weightPublisher;
    private RollbackSagaOrchestrator saga;
    private CanaryEvaluator evaluator;

    @BeforeEach
    void setUp() {
        deploymentRepository = mock(DeploymentRepository.class);
        fencedTransitionWriter = mock(FencedTransitionWriter.class);
        leaderElector = mock(DeploymentLeaderElector.class);
        prometheus = mock(PrometheusClient.class);
        weightPublisher = mock(WeightPublisher.class);
        saga = mock(RollbackSagaOrchestrator.class);
        evaluator = new CanaryEvaluator(deploymentRepository, fencedTransitionWriter, leaderElector, prometheus,
                weightPublisher, saga, 50, 10, 20, 2);
        // Default: the fenced write succeeds unless a test explicitly overrides this.
        when(fencedTransitionWriter.applyFencedTransition(any(), any(), any(), anyLong(), any())).thenReturn(true);
    }

    private static Deployment deployment(String serviceId) {
        return new Deployment(UUID.randomUUID(), serviceId, DeploymentState.CANARY_ROUTING, Instant.now());
    }

    private void metrics(String serviceId, MetricSample p99, MetricSample errors, MetricSample requestCount) {
        when(prometheus.query(PromQueries.canaryP99LatencyMs(serviceId))).thenReturn(p99);
        when(prometheus.query(PromQueries.canaryErrorRate(serviceId))).thenReturn(errors);
        when(prometheus.query(PromQueries.canaryRequestCount(serviceId))).thenReturn(requestCount);
    }

    private void publishedWeight(String serviceId, int percent, long version) {
        when(weightPublisher.current(serviceId)).thenReturn(Optional.of(
                new CanaryWeightUpdate(serviceId, percent, "test", Instant.now(), version)));
    }

    private DeploymentLeaderElector.FencedLease lease(long token) {
        return new DeploymentLeaderElector.FencedLease(mock(RFencedLock.class), token);
    }

    @Test
    void noDeploymentIsSpecialCasedAnymoreNotEvenWorkloadService() {
        // Step 6 retired the global-leader-gated engine that used to own this one id exclusively;
        // the evaluator now treats every deployment, including this one, identically.
        Deployment d = deployment("workload-service");
        when(deploymentRepository.findByState(DeploymentState.CANARY_ROUTING)).thenReturn(List.of(d));
        metrics("workload-service", HEALTHY_P99, HEALTHY_ERRORS, PLENTY_OF_SAMPLES);
        publishedWeight("workload-service", 0, 1);
        when(leaderElector.acquire(eq(d.getId().toString()), any(), any())).thenReturn(lease(1));
        when(deploymentRepository.findById(d.getId())).thenReturn(Optional.of(d));

        evaluator.evaluateAll();

        verify(weightPublisher).publish("workload-service", 10, "progressive-rollout");
    }

    @Test
    void evaluatesEveryActiveDeploymentAgainstItsOwnServiceScopedQueries() {
        Deployment checkout = deployment("checkout-service");
        Deployment search = deployment("search-service");
        when(deploymentRepository.findByState(DeploymentState.CANARY_ROUTING)).thenReturn(List.of(checkout, search));
        metrics("checkout-service", HEALTHY_P99, HEALTHY_ERRORS, PLENTY_OF_SAMPLES);
        metrics("search-service", HEALTHY_P99, HEALTHY_ERRORS, PLENTY_OF_SAMPLES);
        publishedWeight("checkout-service", 0, 1);
        publishedWeight("search-service", 0, 1);
        when(leaderElector.acquire(eq(checkout.getId().toString()), any(), any())).thenReturn(lease(1));
        when(leaderElector.acquire(eq(search.getId().toString()), any(), any())).thenReturn(lease(1));
        when(deploymentRepository.findById(checkout.getId())).thenReturn(Optional.of(checkout));
        when(deploymentRepository.findById(search.getId())).thenReturn(Optional.of(search));

        evaluator.evaluateAll();

        verify(weightPublisher).publish("checkout-service", 10, "progressive-rollout");
        verify(weightPublisher).publish("search-service", 10, "progressive-rollout");
    }

    @Test
    void holdsWhenPrometheusIsUnavailable() {
        Deployment d = deployment("checkout-service");
        when(deploymentRepository.findByState(DeploymentState.CANARY_ROUTING)).thenReturn(List.of(d));
        metrics("checkout-service", new MetricSample.Unavailable("timeout"), HEALTHY_ERRORS, PLENTY_OF_SAMPLES);

        evaluator.evaluateAll();

        verifyNoInteractions(leaderElector, weightPublisher, saga, fencedTransitionWriter);
    }

    @Test
    void advancesWithNoSamplesAtZeroWeightSinceThereIsNothingToMeasureYet() {
        Deployment d = deployment("checkout-service");
        when(deploymentRepository.findByState(DeploymentState.CANARY_ROUTING)).thenReturn(List.of(d));
        metrics("checkout-service", HEALTHY_P99, HEALTHY_ERRORS, new MetricSample.NoData());
        publishedWeight("checkout-service", 0, 1);
        when(leaderElector.acquire(eq(d.getId().toString()), any(), any())).thenReturn(lease(1));
        when(deploymentRepository.findById(d.getId())).thenReturn(Optional.of(d));

        evaluator.evaluateAll();

        verify(weightPublisher).publish("checkout-service", 10, "progressive-rollout");
    }

    @Test
    void holdsWhenReceivingTrafficButBelowTheMinimumSampleSize() {
        Deployment d = deployment("checkout-service");
        when(deploymentRepository.findByState(DeploymentState.CANARY_ROUTING)).thenReturn(List.of(d));
        metrics("checkout-service", HEALTHY_P99, HEALTHY_ERRORS, new MetricSample.Value(5)); // below 20
        publishedWeight("checkout-service", 10, 2); // already receiving traffic

        evaluator.evaluateAll();

        verifyNoInteractions(leaderElector, saga, fencedTransitionWriter);
        verify(weightPublisher, never()).publish(any(), any(Integer.class), any());
    }

    @Test
    void aSingleBreachingWindowHoldsUntilItRepeatsEnoughTimes() {
        Deployment d = deployment("checkout-service");
        when(deploymentRepository.findByState(DeploymentState.CANARY_ROUTING)).thenReturn(List.of(d));
        metrics("checkout-service", new MetricSample.Value(900), HEALTHY_ERRORS, PLENTY_OF_SAMPLES);
        publishedWeight("checkout-service", 20, 3);

        evaluator.evaluateAll(); // 1st consecutive breach: held, not yet 2

        verifyNoInteractions(leaderElector, saga, fencedTransitionWriter);

        when(leaderElector.acquire(eq(d.getId().toString()), any(), any())).thenReturn(lease(1));
        evaluator.evaluateAll(); // 2nd consecutive breach: triggers

        verify(fencedTransitionWriter).applyFencedTransition(
                d.getId(), DeploymentState.CANARY_ROUTING, DeploymentState.ROLLING_BACK, 1L, "slo-breach:p99_latency_ms");
        verify(saga).rollback(eq("checkout-service"), eq("p99_latency_ms"), eq(900.0), anyLong());
    }

    @Test
    void aCleanWindowResetsTheBreachStreak() {
        Deployment d = deployment("checkout-service");
        when(deploymentRepository.findByState(DeploymentState.CANARY_ROUTING)).thenReturn(List.of(d));
        publishedWeight("checkout-service", 20, 3);
        // The clean window below target legitimately tries to advance, which takes the lock — stub it
        // so that succeeds quietly; this test is about the breach streak, not about suppressing advances.
        when(deploymentRepository.findById(d.getId())).thenReturn(Optional.of(d));
        when(leaderElector.acquire(eq(d.getId().toString()), any(), any())).thenReturn(lease(1));

        metrics("checkout-service", new MetricSample.Value(900), HEALTHY_ERRORS, PLENTY_OF_SAMPLES);
        evaluator.evaluateAll(); // breach 1/2 — below the 2-breach threshold, no lock taken

        metrics("checkout-service", HEALTHY_P99, HEALTHY_ERRORS, PLENTY_OF_SAMPLES);
        evaluator.evaluateAll(); // clean: resets the streak, and advances since it's healthy and below target

        metrics("checkout-service", new MetricSample.Value(900), HEALTHY_ERRORS, PLENTY_OF_SAMPLES);
        evaluator.evaluateAll(); // breach 1/2 again (streak reset by the clean window), not 2/2

        verifyNoInteractions(saga);
        verify(weightPublisher).publish("checkout-service", 30, "progressive-rollout"); // the one clean-window advance, 20 -> 30
    }

    @Test
    void rollbackSkipsTheSagaWhenTheFencedWriteDidNotApply() {
        Deployment d = deployment("checkout-service");
        when(deploymentRepository.findByState(DeploymentState.CANARY_ROUTING)).thenReturn(List.of(d));
        metrics("checkout-service", new MetricSample.Value(900), HEALTHY_ERRORS, PLENTY_OF_SAMPLES);
        publishedWeight("checkout-service", 20, 3);
        evaluator.evaluateAll(); // streak 1/2, no lock taken yet

        when(leaderElector.acquire(eq(d.getId().toString()), any(), any())).thenReturn(lease(1));
        // Simulates either "already moved on" or "stale fencing token" — both are FencedTransitionWriter's
        // own concern (see its own test); from the evaluator's side, both just mean "don't run the saga".
        when(fencedTransitionWriter.applyFencedTransition(any(), any(), any(), anyLong(), any())).thenReturn(false);

        evaluator.evaluateAll(); // streak 2/2, triggers the write attempt, which reports it didn't apply

        verifyNoInteractions(saga);
    }

    @Test
    void advanceRecomputesFromTheFreshlyReadPublishedWeightUnderTheLock() {
        Deployment d = deployment("checkout-service");
        when(deploymentRepository.findByState(DeploymentState.CANARY_ROUTING)).thenReturn(List.of(d));
        metrics("checkout-service", HEALTHY_P99, HEALTHY_ERRORS, PLENTY_OF_SAMPLES);
        // Unlocked poll sees 10%, but by the time the lock is held another instance already pushed it to 30%.
        when(weightPublisher.current("checkout-service"))
                .thenReturn(Optional.of(new CanaryWeightUpdate("checkout-service", 10, "test", Instant.now(), 2)))
                .thenReturn(Optional.of(new CanaryWeightUpdate("checkout-service", 30, "test", Instant.now(), 3)));
        when(leaderElector.acquire(eq(d.getId().toString()), any(), any())).thenReturn(lease(1));
        when(deploymentRepository.findById(d.getId())).thenReturn(Optional.of(d));

        evaluator.evaluateAll();

        verify(weightPublisher).publish("checkout-service", 40, "progressive-rollout");
        verify(weightPublisher, never()).publish("checkout-service", 20, "progressive-rollout");
    }

    @Test
    void atTargetWeightDoesNotAdvanceButStillChecksForBreaches() {
        Deployment d = deployment("checkout-service");
        when(deploymentRepository.findByState(DeploymentState.CANARY_ROUTING)).thenReturn(List.of(d));
        publishedWeight("checkout-service", 50, 5);
        metrics("checkout-service", HEALTHY_P99, HEALTHY_ERRORS, PLENTY_OF_SAMPLES);

        evaluator.evaluateAll();
        verify(weightPublisher, never()).publish(eq("checkout-service"), any(Integer.class), any());

        metrics("checkout-service", new MetricSample.Value(900), HEALTHY_ERRORS, PLENTY_OF_SAMPLES);
        when(leaderElector.acquire(eq(d.getId().toString()), any(), any())).thenReturn(lease(1));
        evaluator.evaluateAll();
        evaluator.evaluateAll(); // 2nd consecutive breach

        verify(saga).rollback(eq("checkout-service"), eq("p99_latency_ms"), eq(900.0), anyLong());
    }

    @Test
    void aLockThatCannotBeAcquiredForOneDeploymentDoesNotStopAnother() {
        Deployment stuck = deployment("checkout-service");
        Deployment fine = deployment("search-service");
        when(deploymentRepository.findByState(DeploymentState.CANARY_ROUTING)).thenReturn(List.of(stuck, fine));
        metrics("checkout-service", new MetricSample.Value(900), HEALTHY_ERRORS, PLENTY_OF_SAMPLES);
        metrics("search-service", HEALTHY_P99, HEALTHY_ERRORS, PLENTY_OF_SAMPLES);
        publishedWeight("checkout-service", 20, 3);
        publishedWeight("search-service", 0, 1);
        // First breach tick for "stuck": no lock needed yet (streak 1/2). Force the streak to 2 first.
        evaluator.evaluateAll();
        when(leaderElector.acquire(eq(stuck.getId().toString()), any(), any()))
                .thenThrow(new com.statecraft.controlplane.deployment.exception.DeploymentLockUnavailableException(stuck.getId().toString()));
        when(leaderElector.acquire(eq(fine.getId().toString()), any(), any())).thenReturn(lease(1));
        when(deploymentRepository.findById(fine.getId())).thenReturn(Optional.of(fine));

        evaluator.evaluateAll();

        verify(weightPublisher).publish("search-service", 10, "progressive-rollout");
        verifyNoInteractions(saga);
    }
}
