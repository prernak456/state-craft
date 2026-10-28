package com.statecraft.controlplane.canary.outbox;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.statecraft.common.messaging.DeploymentRollbackEvent;
import com.statecraft.controlplane.canary.weight.WeightHistory;
import com.statecraft.controlplane.canary.weight.WeightHistoryRepository;
import java.time.Instant;
import java.util.UUID;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

/**
 * Persists a canary rollback decision. The audit row (weight_history) and the outbox row that will
 * eventually become a Kafka event are written in one transaction, so a crash right after this
 * method returns can never leave one without the other — the rollback event is guaranteed to reach
 * Kafka (via outbox-relay-service's polling publisher) exactly because it was durably recorded here
 * first.
 * <p>
 * {@code deploymentId} + {@code triggeredAtVersion} together guard against recording the same
 * rollback twice: if the leader that called this dies before it can also publish the weight cut, a
 * standby that takes over will not see a rollback in the published state, so it independently
 * re-detects the same still-unresolved breach and calls this again. Both compute the same version
 * for that deployment (the one in force when the breach was first observed), so the second caller's
 * attempt is recognized here as a duplicate and skipped — at most one audit row and one outbox event
 * is written per breach, however many instances retry it. The pairing has to include {@code
 * deploymentId}: each deployment has its own independent version counter, so two different
 * deployments reaching the same version number is not a duplicate of anything.
 */
@Service
public class OutboxWriter {

    private static final Logger log = LoggerFactory.getLogger(OutboxWriter.class);

    private final WeightHistoryRepository weightHistoryRepository;
    private final OutboxEventRepository outboxEventRepository;
    private final ObjectMapper objectMapper;

    public OutboxWriter(
            WeightHistoryRepository weightHistoryRepository,
            OutboxEventRepository outboxEventRepository,
            ObjectMapper objectMapper) {
        this.weightHistoryRepository = weightHistoryRepository;
        this.outboxEventRepository = outboxEventRepository;
        this.objectMapper = objectMapper;
    }

    @Transactional
    public void recordRollbackDecision(String deploymentId, String breachedMetric, double observedValue, long triggeredAtVersion) {
        if (weightHistoryRepository.existsByDeploymentIdAndTriggeredAtVersion(deploymentId, triggeredAtVersion)) {
            log.info("{}: rollback triggered at weight version {} was already recorded (likely by a prior leader); not duplicating it", deploymentId, triggeredAtVersion);
            return;
        }
        weightHistoryRepository.save(new WeightHistory(0, "rollback:" + breachedMetric, Instant.now(), deploymentId, triggeredAtVersion));

        UUID eventId = UUID.randomUUID();
        var event = new DeploymentRollbackEvent(eventId, deploymentId, breachedMetric, observedValue, Instant.now());
        try {
            String payload = objectMapper.writeValueAsString(event);
            outboxEventRepository.save(new OutboxEvent(eventId, "DEPLOYMENT_ROLLBACK", payload, Instant.now()));
        } catch (JsonProcessingException e) {
            throw new IllegalStateException("Failed to serialize rollback event", e);
        }
    }
}
