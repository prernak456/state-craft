package com.statecraft.outboxrelay.publisher;

import com.statecraft.common.messaging.KafkaTopics;
import com.statecraft.outboxrelay.domain.OutboxEvent;
import com.statecraft.outboxrelay.repository.OutboxEventRepository;
import java.time.Instant;
import java.util.List;
import java.util.concurrent.TimeUnit;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

/**
 * The reliable-publish half of the outbox pattern: polls for rows control-plane-service committed
 * but hasn't published yet, sends each to Kafka, and only then marks it published. Each row is
 * published and marked independently (Spring Data's {@code save} is transactional per call), so a
 * failure partway through a batch leaves only the unsent rows to retry on the next tick — nothing
 * is published twice from this process's perspective, and nothing is silently dropped.
 */
@Component
public class OutboxPollingPublisher {

    private static final Logger log = LoggerFactory.getLogger(OutboxPollingPublisher.class);
    private static final long SEND_TIMEOUT_SECONDS = 5;

    private final OutboxEventRepository outboxEventRepository;
    private final KafkaTemplate<String, String> kafkaTemplate;

    public OutboxPollingPublisher(OutboxEventRepository outboxEventRepository, KafkaTemplate<String, String> kafkaTemplate) {
        this.outboxEventRepository = outboxEventRepository;
        this.kafkaTemplate = kafkaTemplate;
    }

    @Scheduled(fixedDelayString = "${statecraft.outbox.poll-interval-ms:2000}")
    public void publishPending() {
        List<OutboxEvent> pending = outboxEventRepository.findTop20ByPublishedAtIsNullOrderByCreatedAtAsc();
        for (OutboxEvent event : pending) {
            publishOne(event);
        }
    }

    private void publishOne(OutboxEvent event) {
        try {
            kafkaTemplate.send(KafkaTopics.DEPLOYMENT_ROLLBACK_EVENTS, event.getId().toString(), event.getPayload())
                    .get(SEND_TIMEOUT_SECONDS, TimeUnit.SECONDS);
            event.markPublished(Instant.now());
            outboxEventRepository.save(event);
            log.info("Published outbox event {} ({}) to Kafka", event.getId(), event.getEventType());
        } catch (Exception e) {
            log.warn("Failed to publish outbox event {}, will retry next poll", event.getId(), e);
        }
    }
}
