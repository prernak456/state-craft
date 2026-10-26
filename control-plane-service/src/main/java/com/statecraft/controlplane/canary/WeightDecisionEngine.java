package com.statecraft.controlplane.canary;

import com.statecraft.common.messaging.CanaryWeightUpdate;
import com.statecraft.controlplane.canary.leader.LeaderElectionService;
import com.statecraft.controlplane.canary.metrics.MetricSample;
import com.statecraft.controlplane.canary.metrics.PromQueries;
import com.statecraft.controlplane.canary.metrics.PrometheusClient;
import com.statecraft.controlplane.canary.saga.RollbackSagaOrchestrator;
import com.statecraft.controlplane.canary.weight.WeightPublisher;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

/**
 * The control loop: only runs its decision logic on the elected leader, so multiple
 * control-plane-service instances never race to publish conflicting weights. Each tick it does
 * exactly one of: roll back (SLO breach), advance one step, or hold. The SLO checks run for as long
 * as the canary takes traffic, including after it has reached its target weight.
 * <p>
 * It fails closed. It only advances on evidence the canary is healthy, never on the absence of
 * evidence:
 * <ul>
 *   <li>Prometheus unreachable or unintelligible: hold.</li>
 *   <li>No data for the canary while it is already receiving traffic (weight above 0): hold.</li>
 *   <li>No data at weight 0: advance. Nothing is routed to the canary yet, so there is nothing to
 *       measure; this is the one case where waiting for data would wait forever.</li>
 * </ul>
 * After a rollback the engine stays halted until {@link #resume()} is called, so a rolled-back
 * canary is not silently ramped up again on the next tick (at weight 0 there is no data, which would
 * otherwise read as "safe to start").
 * <p>
 * The engine's own memory dies with the process, but the published weight does not: every time this
 * instance becomes leader (first start, a restart, or a failover from another instance) it adopts the
 * latest published weight, and stays halted if that was a rollback. Without that, a new leader would
 * believe the weight is 0%, publish 10%, and drag a canary at 40% backwards, or quietly re-ramp one
 * that had been rolled back.
 */
@Component
public class WeightDecisionEngine {

    private static final Logger log = LoggerFactory.getLogger(WeightDecisionEngine.class);

    private final LeaderElectionService leaderElectionService;
    private final PrometheusClient prometheusClient;
    private final WeightPublisher weightPublisher;
    private final RollbackSagaOrchestrator rollbackSagaOrchestrator;

    private final String deploymentId;
    private final int targetWeightPercent;
    private final int stepPercent;
    private final double p99ThresholdMs;
    private final double errorRateThreshold;

    private final AtomicInteger currentWeightPercent = new AtomicInteger(0);
    private final AtomicBoolean halted = new AtomicBoolean(false);
    private final AtomicBoolean adoptedPublishedState = new AtomicBoolean(false);

    /**
     * {@code deploymentId} is a single configured value for now (default: {@code "workload-service"},
     * matching the one deployment this loop has always managed) rather than something the engine
     * discovers dynamically. Phase 3's per-deployment evaluator (not yet built) replaces this whole
     * class with one that watches every active deployment; this field only carries the weight
     * protocol's new per-deployment scoping through today's still-single-deployment loop.
     */
    public WeightDecisionEngine(
            LeaderElectionService leaderElectionService,
            PrometheusClient prometheusClient,
            WeightPublisher weightPublisher,
            RollbackSagaOrchestrator rollbackSagaOrchestrator,
            @Value("${statecraft.canary.deployment-id:workload-service}") String deploymentId,
            @Value("${statecraft.canary.target-weight-percent:50}") int targetWeightPercent,
            @Value("${statecraft.canary.step-percent:10}") int stepPercent,
            @Value("${statecraft.canary.p99-threshold-ms:500}") double p99ThresholdMs,
            @Value("${statecraft.canary.error-rate-threshold:0.05}") double errorRateThreshold) {
        this.leaderElectionService = leaderElectionService;
        this.prometheusClient = prometheusClient;
        this.weightPublisher = weightPublisher;
        this.rollbackSagaOrchestrator = rollbackSagaOrchestrator;
        this.deploymentId = deploymentId;
        this.targetWeightPercent = targetWeightPercent;
        this.stepPercent = stepPercent;
        this.p99ThresholdMs = p99ThresholdMs;
        this.errorRateThreshold = errorRateThreshold;
    }

    @Scheduled(fixedDelayString = "${statecraft.canary.evaluation-interval-ms:10000}")
    public void evaluate() {
        if (!leaderElectionService.isLeader()) {
            adoptedPublishedState.set(false); // whoever leads meanwhile may change the weight
            return;
        }
        if (!adoptedPublishedState.get() && !adoptPublishedState()) {
            return;
        }
        if (halted.get()) {
            return;
        }
        int current = currentWeightPercent.get();

        MetricSample p99 = prometheusClient.query(PromQueries.canaryP99LatencyMs(deploymentId));
        MetricSample errorRate = prometheusClient.query(PromQueries.canaryErrorRate(deploymentId));

        if (p99 instanceof MetricSample.Unavailable u) {
            log.warn("Holding canary at {}%: Prometheus unavailable for P99 ({})", current, u.reason());
            return;
        }
        if (errorRate instanceof MetricSample.Unavailable u) {
            log.warn("Holding canary at {}%: Prometheus unavailable for 5xx rate ({})", current, u.reason());
            return;
        }

        if (p99 instanceof MetricSample.Value v && v.value() > p99ThresholdMs) {
            triggerRollback("p99_latency_ms", v.value());
            return;
        }
        if (errorRate instanceof MetricSample.Value v && v.value() > errorRateThreshold) {
            triggerRollback("5xx_rate", v.value());
            return;
        }

        if (current >= targetWeightPercent) {
            return; // at target: nothing to advance, but the checks above keep watching the canary
        }

        boolean canaryReceivingTraffic = current > 0;
        if (canaryReceivingTraffic && (p99 instanceof MetricSample.NoData || errorRate instanceof MetricSample.NoData)) {
            log.warn("Holding canary at {}%: it is receiving traffic but Prometheus has no data for it yet", current);
            return;
        }

        int next = Math.min(targetWeightPercent, current + stepPercent);
        currentWeightPercent.set(next);
        weightPublisher.publish(deploymentId, next, "progressive-rollout");
        log.info("Canary weight advanced to {}% (target {}%)", next, targetWeightPercent);
    }

    private boolean adoptPublishedState() {
        try {
            weightPublisher.current(deploymentId).ifPresent(published -> {
                currentWeightPercent.set(published.canaryWeightPercent());
                boolean rolledBack = published.reason() != null && published.reason().startsWith("rollback");
                halted.set(rolledBack);
                log.info("Took over the canary at {}% (version {}, reason={}){}", published.canaryWeightPercent(),
                        published.version(), published.reason(), rolledBack ? "; halted because it was rolled back" : "");
            });
            adoptedPublishedState.set(true);
            return true;
        } catch (RuntimeException e) {
            log.warn("Holding: could not read the published canary weight, so the current state is unknown", e);
            return false;
        }
    }

    /** Clears the post-rollback halt so the next tick may start ramping again from 0%. */
    public void resume() {
        halted.set(false);
        log.info("Canary decision loop resumed");
    }

    public boolean isHalted() {
        return halted.get();
    }

    public int currentWeightPercent() {
        return currentWeightPercent.get();
    }

    private void triggerRollback(String breachedMetric, double observedValue) {
        log.warn("Canary breached {} ({}); rolling back", breachedMetric, observedValue);
        // The version in force right now is read fresh (not from this instance's own local state)
        // because it must be the one fact a dead leader's retry and this instance would agree on:
        // see OutboxWriter#recordRollbackDecision for why that makes a cross-instance retry safe.
        long triggeredAtVersion = weightPublisher.current(deploymentId).map(CanaryWeightUpdate::version).orElse(0L);
        // If the saga throws (e.g. the database is down), state is left untouched and the next tick
        // sees the same breach and retries; halting first would strand the gateway at the old weight.
        rollbackSagaOrchestrator.rollback(deploymentId, breachedMetric, observedValue, triggeredAtVersion);
        currentWeightPercent.set(0);
        halted.set(true);
        log.warn("Rollback recorded; decision loop halted until resume()");
    }
}
