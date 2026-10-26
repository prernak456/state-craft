package com.statecraft.controlplane.canary.evaluator;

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
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

/**
 * The per-deployment canary evaluator (Phase 3 steps 3-4): polls every active deployment on every
 * control-plane instance with no lock at all, and takes a lock — {@link DeploymentLeaderElector},
 * the exact per-deployment {@code RFencedLock} Phase 1 already proved under a crash — only for the
 * instant of an actual decision. Unrelated deployments never serialize behind each other, and two
 * instances racing to decide the same deployment at the same moment resolve the same way a
 * REST-triggered transition race already does: one wins the lock, the other's attempt fails fast and
 * is simply skipped for this tick, not retried in a loop.
 * <p>
 * Deliberately excludes {@code legacyDeploymentId} (default {@code "workload-service"}): that one
 * deployment is still driven by the old global-leader-gated {@code WeightDecisionEngine} during the
 * Phase 3 transition, and evaluating it here too would mean two systems racing to publish
 * conflicting weights for the same deployment. Retiring {@code WeightDecisionEngine} (step 6) is
 * what lets this exclusion go away.
 * <p>
 * Fails closed exactly like the engine it generalizes: Prometheus unreachable holds, and now there
 * are two more reasons to hold rather than act — too few samples to trust the ratio, and (new here)
 * a single breaching window that hasn't yet repeated enough times to trust as real rather than noise.
 */
@Component
public class CanaryEvaluator {

    private static final Logger log = LoggerFactory.getLogger(CanaryEvaluator.class);
    private static final Duration LOCK_WAIT = Duration.ofSeconds(5);
    private static final Duration LOCK_LEASE = Duration.ofSeconds(10);

    private final DeploymentRepository deploymentRepository;
    private final FencedTransitionWriter fencedTransitionWriter;
    private final DeploymentLeaderElector leaderElector;
    private final PrometheusClient prometheusClient;
    private final WeightPublisher weightPublisher;
    private final RollbackSagaOrchestrator rollbackSagaOrchestrator;

    private final String legacyDeploymentId;
    private final int targetWeightPercent;
    private final int stepPercent;
    private final double minimumSampleSize;
    private final int consecutiveBreachesRequired;

    /**
     * Per-deployment breach streak, kept only in this instance's memory. Not shared across
     * instances and not durable — restarting an instance resets its own count to zero, but other
     * instances polling the same deployment keep their own counts progressing, so the system as a
     * whole doesn't lose all accumulated evidence just because one poller restarted.
     */
    private final Map<UUID, Integer> consecutiveBreaches = new ConcurrentHashMap<>();

    public CanaryEvaluator(
            DeploymentRepository deploymentRepository,
            FencedTransitionWriter fencedTransitionWriter,
            DeploymentLeaderElector leaderElector,
            PrometheusClient prometheusClient,
            WeightPublisher weightPublisher,
            RollbackSagaOrchestrator rollbackSagaOrchestrator,
            @Value("${statecraft.canary.deployment-id:workload-service}") String legacyDeploymentId,
            @Value("${statecraft.canary.target-weight-percent:50}") int targetWeightPercent,
            @Value("${statecraft.canary.step-percent:10}") int stepPercent,
            @Value("${statecraft.canary.minimum-sample-size:20}") double minimumSampleSize,
            @Value("${statecraft.canary.consecutive-breaches-required:2}") int consecutiveBreachesRequired) {
        this.deploymentRepository = deploymentRepository;
        this.fencedTransitionWriter = fencedTransitionWriter;
        this.leaderElector = leaderElector;
        this.prometheusClient = prometheusClient;
        this.weightPublisher = weightPublisher;
        this.rollbackSagaOrchestrator = rollbackSagaOrchestrator;
        this.legacyDeploymentId = legacyDeploymentId;
        this.targetWeightPercent = targetWeightPercent;
        this.stepPercent = stepPercent;
        this.minimumSampleSize = minimumSampleSize;
        this.consecutiveBreachesRequired = consecutiveBreachesRequired;
    }

    @Scheduled(fixedDelayString = "${statecraft.canary.evaluation-interval-ms:10000}")
    public void evaluateAll() {
        List<Deployment> active = deploymentRepository.findByState(DeploymentState.CANARY_ROUTING);
        for (Deployment deployment : active) {
            if (deployment.getServiceId().equals(legacyDeploymentId)) {
                continue;
            }
            try {
                evaluateOne(deployment);
            } catch (RuntimeException e) {
                // Covers a busy lock (another instance is deciding this same deployment right now)
                // exactly as much as a genuine failure: either way, this tick's attempt is abandoned
                // and the next tick tries fresh, the same retry posture WeightDecisionEngine uses.
                log.warn("Evaluation failed for deployment {} ({}); will retry next tick", deployment.getId(), deployment.getServiceId(), e);
            }
        }
    }

    private void evaluateOne(Deployment deployment) {
        String serviceId = deployment.getServiceId();

        MetricSample p99 = prometheusClient.query(PromQueries.canaryP99LatencyMs(serviceId));
        MetricSample errorRate = prometheusClient.query(PromQueries.canaryErrorRate(serviceId));
        MetricSample requestCount = prometheusClient.query(PromQueries.canaryRequestCount(serviceId));

        if (p99 instanceof MetricSample.Unavailable u) {
            log.warn("Holding {}: Prometheus unavailable for P99 ({})", serviceId, u.reason());
            return;
        }
        if (errorRate instanceof MetricSample.Unavailable u) {
            log.warn("Holding {}: Prometheus unavailable for 5xx rate ({})", serviceId, u.reason());
            return;
        }

        int publishedWeight = weightPublisher.current(serviceId).map(CanaryWeightUpdate::canaryWeightPercent).orElse(0);
        double samples = requestCount instanceof MetricSample.Value v ? v.value() : 0;
        boolean enoughSamples = samples >= minimumSampleSize;
        boolean receivingTraffic = publishedWeight > 0;

        if (receivingTraffic && !enoughSamples) {
            log.warn("Holding {} at {}%: only {} canary requests in the last window, below the minimum sample size of {}",
                    serviceId, publishedWeight, samples, minimumSampleSize);
            return;
        }

        if (enoughSamples) {
            if (p99 instanceof MetricSample.Value v && v.value() > deployment.getP99ThresholdMs()) {
                handleBreach(deployment, "p99_latency_ms", v.value());
                return;
            }
            if (errorRate instanceof MetricSample.Value v && v.value() > deployment.getErrorRateThreshold()) {
                handleBreach(deployment, "5xx_rate", v.value());
                return;
            }
        }
        consecutiveBreaches.remove(deployment.getId());

        if (publishedWeight >= targetWeightPercent) {
            return; // at target: nothing to advance, but the breach checks above keep watching
        }
        advanceWeight(deployment);
    }

    private void handleBreach(Deployment deployment, String breachedMetric, double observedValue) {
        int streak = consecutiveBreaches.merge(deployment.getId(), 1, Integer::sum);
        if (streak < consecutiveBreachesRequired) {
            log.warn("{} breached {} ({}): {}/{} consecutive windows, holding",
                    deployment.getServiceId(), breachedMetric, observedValue, streak, consecutiveBreachesRequired);
            return;
        }
        log.warn("{} breached {} ({}) for {} consecutive windows; rolling back",
                deployment.getServiceId(), breachedMetric, observedValue, streak);
        consecutiveBreaches.remove(deployment.getId());
        triggerRollback(deployment, breachedMetric, observedValue);
    }

    /**
     * Acquires this one deployment's fenced lock, transitions it to {@code ROLLING_BACK} via
     * {@link FencedTransitionWriter} (its own transactional unit — see that class for why this can't
     * just be a {@code @Transactional} method here), then runs the existing (idempotency-keyed)
     * rollback saga — all under the one lock hold, so nothing else can act on this deployment in
     * between the state change and the weight cut.
     */
    private void triggerRollback(Deployment deployment, String breachedMetric, double observedValue) {
        String serviceId = deployment.getServiceId();
        try (DeploymentLeaderElector.FencedLease lease = leaderElector.acquire(deployment.getId().toString(), LOCK_WAIT, LOCK_LEASE)) {
            boolean applied = fencedTransitionWriter.applyFencedTransition(
                    deployment.getId(), DeploymentState.CANARY_ROUTING, DeploymentState.ROLLING_BACK,
                    lease.fencingToken(), "slo-breach:" + breachedMetric);
            if (!applied) {
                log.info("{}: already moved on, or a newer leader already won this write; nothing to do", serviceId);
                return;
            }
            long triggeredAtVersion = weightPublisher.current(serviceId).map(CanaryWeightUpdate::version).orElse(0L);
            rollbackSagaOrchestrator.rollback(serviceId, breachedMetric, observedValue, triggeredAtVersion);
        }
    }

    /**
     * Acquires the lock, re-reads both the deployment's state and its published weight fresh (a
     * concurrent rollback or another instance's own advance may have landed since the unlocked poll),
     * and only then computes and publishes the next step — so two instances racing to advance the
     * same deployment converge on one correct step instead of double-advancing.
     */
    private void advanceWeight(Deployment deployment) {
        String serviceId = deployment.getServiceId();
        try (DeploymentLeaderElector.FencedLease lease = leaderElector.acquire(deployment.getId().toString(), LOCK_WAIT, LOCK_LEASE)) {
            Deployment fresh = deploymentRepository.findById(deployment.getId()).orElse(null);
            if (fresh == null || fresh.getState() != DeploymentState.CANARY_ROUTING) {
                return;
            }
            int current = weightPublisher.current(serviceId).map(CanaryWeightUpdate::canaryWeightPercent).orElse(0);
            if (current >= targetWeightPercent) {
                return;
            }
            int next = Math.min(targetWeightPercent, current + stepPercent);
            weightPublisher.publish(serviceId, next, "progressive-rollout");
            log.info("{} canary weight advanced to {}% (target {}%)", serviceId, next, targetWeightPercent);
        }
    }
}
