package com.statecraft.common.messaging;

/** Kafka topic names shared between the outbox publisher and its consumers. */
public final class KafkaTopics {

    public static final String DEPLOYMENT_ROLLBACK_EVENTS = "statecraft.deployment.rollback-events";

    private KafkaTopics() {
    }
}
