package com.statecraft.controlplane.canary.saga;

import com.statecraft.controlplane.canary.outbox.OutboxWriter;
import com.statecraft.controlplane.canary.weight.WeightPublisher;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;

/**
 * The rollback saga has exactly two steps: durably record the decision (so the Kafka rollback
 * event can never be lost, even if this process dies right after), then immediately publish the
 * weight-cut on Redis Pub/Sub so gateway-service stops sending traffic to the canary in real time.
 * The two steps deliberately have different reliability guarantees: the first must survive a
 * crash, the second is a best-effort fast path since the next scheduled evaluation would re-issue
 * it anyway.
 */
@Component
public class RollbackSagaOrchestrator {

    private static final Logger log = LoggerFactory.getLogger(RollbackSagaOrchestrator.class);
    private static final String DEPLOYMENT_ID = "workload-service";

    private final OutboxWriter outboxWriter;
    private final WeightPublisher weightPublisher;

    public RollbackSagaOrchestrator(OutboxWriter outboxWriter, WeightPublisher weightPublisher) {
        this.outboxWriter = outboxWriter;
        this.weightPublisher = weightPublisher;
    }

    /**
     * @param triggeredAtVersion the weight version in force when the breach was first observed —
     *                           see {@link OutboxWriter#recordRollbackDecision} for why this is
     *                           the key that makes a retry from a different instance safe.
     */
    public void rollback(String breachedMetric, double observedValue, long triggeredAtVersion) {
        log.warn("Rolling back canary: {}={}", breachedMetric, observedValue);
        outboxWriter.recordRollbackDecision(DEPLOYMENT_ID, breachedMetric, observedValue, triggeredAtVersion);
        weightPublisher.publish(0, "rollback:" + breachedMetric);
    }
}
