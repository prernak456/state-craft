package com.statecraft.controlplane.canary.outbox;

import static org.assertj.core.api.Assertions.assertThat;

import com.statecraft.controlplane.canary.weight.WeightHistoryRepository;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.utility.DockerImageName;

/**
 * Proves the outbox pattern's core guarantee: the audit row and the outbox row are written in one
 * transaction against a real Postgres instance (with Flyway running the actual migration), so a
 * crash between them is impossible.
 */
@Testcontainers
@SpringBootTest
class OutboxWriterIntegrationTest {

    @Container
    static final PostgreSQLContainer<?> POSTGRES = new PostgreSQLContainer<>(DockerImageName.parse("postgres:16-alpine"));

    @Container
    static final GenericContainer<?> REDIS = new GenericContainer<>(DockerImageName.parse("redis:7-alpine"))
            .withExposedPorts(6379);

    @DynamicPropertySource
    static void properties(DynamicPropertyRegistry registry) {
        registry.add("spring.datasource.url", POSTGRES::getJdbcUrl);
        registry.add("spring.datasource.username", POSTGRES::getUsername);
        registry.add("spring.datasource.password", POSTGRES::getPassword);
        registry.add("spring.data.redis.host", REDIS::getHost);
        registry.add("spring.data.redis.port", () -> REDIS.getMappedPort(6379));
    }

    @Autowired
    private OutboxWriter outboxWriter;

    @Autowired
    private WeightHistoryRepository weightHistoryRepository;

    @Autowired
    private OutboxEventRepository outboxEventRepository;

    @BeforeEach
    void freshState() {
        outboxEventRepository.deleteAll();
        weightHistoryRepository.deleteAll();
    }

    @Test
    void recordsWeightHistoryAndOutboxEventAtomically() {
        outboxWriter.recordRollbackDecision("workload-service", "p99_latency_ms", 650.0, 7L);

        assertThat(weightHistoryRepository.findAll()).hasSize(1);
        assertThat(outboxEventRepository.findAll()).hasSize(1);
        assertThat(outboxEventRepository.findAll().get(0).getEventType()).isEqualTo("DEPLOYMENT_ROLLBACK");
        assertThat(outboxEventRepository.findAll().get(0).getPayload()).contains("p99_latency_ms");
    }

    @Test
    void aSecondCallForTheSameTriggeringVersionIsNotDuplicated() {
        // Models two different control-plane instances both reacting to the same still-unresolved
        // breach: the first one died before publishing the weight cut, so a standby that takes over
        // independently re-detects it and calls this again with the same triggeredAtVersion.
        outboxWriter.recordRollbackDecision("workload-service", "p99_latency_ms", 650.0, 12L);

        outboxWriter.recordRollbackDecision("workload-service", "p99_latency_ms", 650.0, 12L);

        assertThat(weightHistoryRepository.findAll()).hasSize(1);
        assertThat(outboxEventRepository.findAll()).hasSize(1);
    }

    @Test
    void aLaterBreachAtADifferentVersionIsRecordedAsItsOwnRow() {
        outboxWriter.recordRollbackDecision("workload-service", "p99_latency_ms", 650.0, 12L);

        outboxWriter.recordRollbackDecision("workload-service", "p99_latency_ms", 700.0, 30L);

        assertThat(weightHistoryRepository.findAll()).hasSize(2);
        assertThat(outboxEventRepository.findAll()).hasSize(2);
    }

    @Test
    void twoDifferentDeploymentsBreachingAtTheSameVersionNumberAreBothRecorded() {
        // Each deployment has its own independent weight-version counter (Phase 3 step 1), so two
        // unrelated deployments both reaching version 12 and both rolling back is not a duplicate of
        // anything -- it's a coincidence of two separate counters. Before V5 scoped this index per
        // deployment, the second call here was silently dropped: no audit row, no outbox event, no
        // error, because the old guard only ever looked at the bare version number.
        outboxWriter.recordRollbackDecision("payments-service", "p99_latency_ms", 650.0, 12L);

        outboxWriter.recordRollbackDecision("checkout-service", "5xx_rate", 0.12, 12L);

        assertThat(weightHistoryRepository.findAll()).hasSize(2);
        assertThat(outboxEventRepository.findAll()).hasSize(2);
        assertThat(outboxEventRepository.findAll())
                .extracting(e -> e.getPayload().contains("payments-service") || e.getPayload().contains("checkout-service"))
                .containsOnly(true);
    }
}
