package com.statecraft.outboxrelay.publisher;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

import com.statecraft.outboxrelay.domain.OutboxEvent;
import com.statecraft.outboxrelay.repository.OutboxEventRepository;
import java.time.Duration;
import java.util.UUID;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.testcontainers.containers.KafkaContainer;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.utility.DockerImageName;

/**
 * Proves the relay actually delivers: a row inserted directly into outbox_event (standing in for
 * control-plane-service's write) gets published to a real Kafka broker and marked published_at,
 * against real Postgres and Kafka containers.
 */
@Testcontainers
@SpringBootTest
class OutboxPollingPublisherIntegrationTest {

    @Container
    static final PostgreSQLContainer<?> POSTGRES = new PostgreSQLContainer<>(DockerImageName.parse("postgres:16-alpine"));

    @Container
    static final KafkaContainer KAFKA = new KafkaContainer(DockerImageName.parse("confluentinc/cp-kafka:7.6.1"));

    @DynamicPropertySource
    static void properties(DynamicPropertyRegistry registry) {
        registry.add("spring.datasource.url", POSTGRES::getJdbcUrl);
        registry.add("spring.datasource.username", POSTGRES::getUsername);
        registry.add("spring.datasource.password", POSTGRES::getPassword);
        // No Flyway here (this service doesn't own the table) — let Hibernate create it for the
        // test only, from the same entity mapping used against the real, migration-created table.
        registry.add("spring.jpa.hibernate.ddl-auto", () -> "create-drop");
        registry.add("spring.kafka.bootstrap-servers", KAFKA::getBootstrapServers);
    }

    @Autowired
    private JdbcTemplate jdbcTemplate;

    @Autowired
    private OutboxPollingPublisher outboxPollingPublisher;

    @Autowired
    private OutboxEventRepository outboxEventRepository;

    @Test
    void publishesPendingRowAndMarksItPublished() {
        UUID id = UUID.randomUUID();
        jdbcTemplate.update(
                "INSERT INTO outbox_event (id, event_type, payload, created_at) VALUES (?, ?, ?, now())",
                id, "DEPLOYMENT_ROLLBACK", "{\"hello\":\"world\"}");

        outboxPollingPublisher.publishPending();

        await().atMost(Duration.ofSeconds(10)).untilAsserted(() -> {
            OutboxEvent event = outboxEventRepository.findById(id).orElseThrow();
            assertThat(event.getPublishedAt()).isNotNull();
        });
    }
}
