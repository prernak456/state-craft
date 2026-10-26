package com.statecraft.controlplane.deployment.service;

import static org.assertj.core.api.Assertions.assertThat;

import com.statecraft.controlplane.deployment.domain.Deployment;
import com.statecraft.controlplane.deployment.domain.DeploymentState;
import com.statecraft.controlplane.deployment.repository.DeploymentRepository;
import com.statecraft.controlplane.deployment.repository.DeploymentTransitionRepository;
import java.time.Instant;
import java.util.UUID;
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
 * Real Postgres, real transaction boundary — proves what {@link CanaryEvaluatorTest} can't, since it
 * mocks this class entirely: that {@code applyFencedTransition} is actually transactional (the bug
 * this class exists to fix: {@code DeploymentRepository.applyFencedTransition} is a JPA
 * {@code @Modifying} query, which throws {@code TransactionRequiredException} without one — caught
 * live, not by any unit test, when this didn't yet exist and the evaluator called the repository
 * method directly with no surrounding transaction at all).
 * <p>
 * Each test uses its own unique {@code service_id}: this class shares one Testcontainers Postgres
 * across all test methods (no per-test rollback), and the partial unique index allows only one
 * non-terminal deployment per service at a time.
 */
@Testcontainers
@SpringBootTest
class FencedTransitionWriterIntegrationTest {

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
    private FencedTransitionWriter writer;
    @Autowired
    private DeploymentRepository deploymentRepository;
    @Autowired
    private DeploymentTransitionRepository transitionRepository;

    private static String uniqueServiceId() {
        return "checkout-service-" + UUID.randomUUID();
    }

    /** Seeds a deployment directly in {@code state}, with the default fencing token (0). */
    private Deployment seedDeployment(DeploymentState state) {
        Deployment deployment = new Deployment(UUID.randomUUID(), uniqueServiceId(), state, Instant.now());
        deploymentRepository.saveAndFlush(deployment);
        return deployment;
    }

    @Test
    void appliesTheTransitionAndRecordsItsHistoryInOneTransaction() {
        Deployment deployment = seedDeployment(DeploymentState.CANARY_ROUTING);

        boolean applied = writer.applyFencedTransition(
                deployment.getId(), DeploymentState.CANARY_ROUTING, DeploymentState.ROLLING_BACK, 1, "slo-breach:p99_latency_ms");

        assertThat(applied).isTrue();
        Deployment reloaded = deploymentRepository.findById(deployment.getId()).orElseThrow();
        assertThat(reloaded.getState()).isEqualTo(DeploymentState.ROLLING_BACK);
        assertThat(reloaded.getLastFencingToken()).isEqualTo(1);
        assertThat(transitionRepository.findByDeploymentIdOrderByOccurredAtAsc(deployment.getId()))
                .anySatisfy(t -> {
                    assertThat(t.getFromState()).isEqualTo(DeploymentState.CANARY_ROUTING);
                    assertThat(t.getToState()).isEqualTo(DeploymentState.ROLLING_BACK);
                    assertThat(t.getFencingToken()).isEqualTo(1);
                    assertThat(t.getReason()).isEqualTo("slo-breach:p99_latency_ms");
                });
    }

    @Test
    void returnsFalseWithoutWritingAnythingWhenTheDeploymentIsNoLongerInTheExpectedState() {
        Deployment deployment = seedDeployment(DeploymentState.ROLLING_BACK); // already moved on

        boolean applied = writer.applyFencedTransition(
                deployment.getId(), DeploymentState.CANARY_ROUTING, DeploymentState.ROLLING_BACK, 1, "slo-breach:p99_latency_ms");

        assertThat(applied).isFalse();
        assertThat(deploymentRepository.findById(deployment.getId()).orElseThrow().getLastFencingToken()).isZero();
        assertThat(transitionRepository.findByDeploymentIdOrderByOccurredAtAsc(deployment.getId())).isEmpty();
    }

    @Test
    void returnsFalseWithoutWritingAnythingWhenTheFencingTokenIsStale() {
        Deployment deployment = seedDeployment(DeploymentState.EXPANDING);
        // A legitimate prior write bumps the token to 5 before the "late" attempt below arrives.
        boolean seeded = writer.applyFencedTransition(
                deployment.getId(), DeploymentState.EXPANDING, DeploymentState.CANARY_ROUTING, 5, "seed");
        assertThat(seeded).isTrue();

        boolean applied = writer.applyFencedTransition(
                deployment.getId(), DeploymentState.CANARY_ROUTING, DeploymentState.ROLLING_BACK, 3, "slo-breach:p99_latency_ms");

        assertThat(applied).isFalse();
        Deployment reloaded = deploymentRepository.findById(deployment.getId()).orElseThrow();
        assertThat(reloaded.getState()).isEqualTo(DeploymentState.CANARY_ROUTING);
        assertThat(reloaded.getLastFencingToken()).isEqualTo(5);
        // Only the seed transition was recorded; the stale attempt wrote nothing.
        assertThat(transitionRepository.findByDeploymentIdOrderByOccurredAtAsc(deployment.getId())).hasSize(1);
    }

    @Test
    void returnsFalseForAnIllegalTransitionWithoutWritingAnything() {
        Deployment deployment = seedDeployment(DeploymentState.COMPLETE); // terminal, nothing leaves it

        boolean applied = writer.applyFencedTransition(
                deployment.getId(), DeploymentState.COMPLETE, DeploymentState.ROLLING_BACK, 1, "slo-breach:p99_latency_ms");

        assertThat(applied).isFalse();
        assertThat(deploymentRepository.findById(deployment.getId()).orElseThrow().getState()).isEqualTo(DeploymentState.COMPLETE);
    }

    @Test
    void returnsFalseForAnUnknownDeployment() {
        boolean applied = writer.applyFencedTransition(
                UUID.randomUUID(), DeploymentState.CANARY_ROUTING, DeploymentState.ROLLING_BACK, 1, "slo-breach:p99_latency_ms");

        assertThat(applied).isFalse();
    }
}
