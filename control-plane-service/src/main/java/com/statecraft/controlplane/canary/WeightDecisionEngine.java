package com.statecraft.controlplane.canary;

import com.statecraft.controlplane.canary.leader.LeaderElectionService;
import com.statecraft.controlplane.canary.metrics.PromQueries;
import com.statecraft.controlplane.canary.metrics.PrometheusClient;
import com.statecraft.controlplane.canary.saga.RollbackSagaOrchestrator;
import com.statecraft.controlplane.canary.weight.WeightPublisher;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicInteger;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

/**
 * The control loop: only runs its decision logic on the elected leader, so multiple
 * control-plane-service instances never race to publish conflicting weights. Each tick, it either
 * rolls the canary back (SLO breach), advances it a step closer to its target (healthy), or does
 * nothing (already at target).
 */
@Component
public class WeightDecisionEngine {

    private static final Logger log = LoggerFactory.getLogger(WeightDecisionEngine.class);

    private final LeaderElectionService leaderElectionService;
    private final PrometheusClient prometheusClient;
    private final WeightPublisher weightPublisher;
    private final RollbackSagaOrchestrator rollbackSagaOrchestrator;

    private final AtomicInteger currentWeightPercent = new AtomicInteger(0);

    @Value("${statecraft.canary.target-weight-percent:50}")
    private int targetWeightPercent;

    @Value("${statecraft.canary.step-percent:10}")
    private int stepPercent;

    @Value("${statecraft.canary.p99-threshold-ms:500}")
    private double p99ThresholdMs;

    @Value("${statecraft.canary.error-rate-threshold:0.05}")
    private double errorRateThreshold;

    public WeightDecisionEngine(
            LeaderElectionService leaderElectionService,
            PrometheusClient prometheusClient,
            WeightPublisher weightPublisher,
            RollbackSagaOrchestrator rollbackSagaOrchestrator) {
        this.leaderElectionService = leaderElectionService;
        this.prometheusClient = prometheusClient;
        this.weightPublisher = weightPublisher;
        this.rollbackSagaOrchestrator = rollbackSagaOrchestrator;
    }

    @Scheduled(fixedDelayString = "${statecraft.canary.evaluation-interval-ms:10000}")
    public void evaluate() {
        if (!leaderElectionService.isLeader()) {
            return;
        }
        if (currentWeightPercent.get() >= targetWeightPercent) {
            return;
        }

        Optional<Double> p99Ms = prometheusClient.queryScalar(PromQueries.canaryP99LatencyMs());
        if (p99Ms.isPresent() && p99Ms.get() > p99ThresholdMs) {
            triggerRollback("p99_latency_ms", p99Ms.get());
            return;
        }

        Optional<Double> errorRate = prometheusClient.queryScalar(PromQueries.canaryErrorRate());
        if (errorRate.isPresent() && errorRate.get() > errorRateThreshold) {
            triggerRollback("5xx_rate", errorRate.get());
            return;
        }

        int next = Math.min(targetWeightPercent, currentWeightPercent.get() + stepPercent);
        if (next != currentWeightPercent.get()) {
            currentWeightPercent.set(next);
            weightPublisher.publish(next, "progressive-rollout");
            log.info("Canary weight advanced to {}% (target {}%)", next, targetWeightPercent);
        }
    }

    private void triggerRollback(String breachedMetric, double observedValue) {
        currentWeightPercent.set(0);
        rollbackSagaOrchestrator.rollback(breachedMetric, observedValue);
    }
}
