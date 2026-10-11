package com.statecraft.controlplane.deployment.lock;

import static org.assertj.core.api.Assertions.assertThat;

import com.statecraft.controlplane.deployment.exception.DeploymentLockUnavailableException;
import java.time.Duration;
import java.util.UUID;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.AfterEach;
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
 * Simulates a leader dying mid-transition: it acquires the per-deployment lock and never releases
 * it (no unlock, no renewal), standing in for a crashed process. Against a real Redis, this proves
 * a follower is locked out while the lease is live, then cleanly takes over once it expires — with
 * a strictly higher fencing token, so any write the dead leader still had in flight would be
 * rejected by {@link com.statecraft.controlplane.deployment.repository.DeploymentRepository#applyFencedTransition}.
 * <p>
 * The "leader" and "follower" acquisitions deliberately run on different threads. Redisson's
 * locks are reentrant per (client id, thread id): calling {@code acquire} twice from the same
 * thread would just re-enter the same hold and prove nothing. A separate thread against the same
 * {@code RedissonClient} is genuinely treated as a different holder, which is what actually
 * represents a second control-plane-service instance here.
 * <p>
 * control-plane-service is a JPA + Flyway app, so {@code @SpringBootTest} needs a real datasource
 * to even start (Postgres here) even though this test only exercises the Redis-backed lock.
 */
@Testcontainers
@SpringBootTest
class DeploymentLeaderElectorFailoverTest {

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
    private DeploymentLeaderElector deploymentLeaderElector;

    // Single-threaded so every "follower" action below (contend, take over, release) runs on the
    // same thread — i.e. as one consistent competing instance, distinct from the main test thread
    // that plays the dead leader.
    private final ExecutorService followerExecutor = Executors.newSingleThreadExecutor();

    @AfterEach
    void shutdownExecutor() {
        followerExecutor.shutdownNow();
    }

    @Test
    void followerTakesOverWithHigherTokenOnceDeadLeadersLeaseExpires() throws Exception {
        String deploymentId = UUID.randomUUID().toString();

        DeploymentLeaderElector.FencedLease deadLeaderLease =
                deploymentLeaderElector.acquire(deploymentId, Duration.ofSeconds(2), Duration.ofSeconds(2));
        long deadLeaderToken = deadLeaderLease.fencingToken();
        // Deliberately not closed: this is the "leader crashes mid-transition" case — no unlock,
        // no renewal, the lease is left to expire on its own.

        boolean followerBlockedWhileLeaderAlive = followerExecutor.submit(() -> {
            try {
                deploymentLeaderElector.acquire(deploymentId, Duration.ofMillis(300), Duration.ofSeconds(2));
                return false;
            } catch (DeploymentLockUnavailableException e) {
                return true;
            }
        }).get(5, TimeUnit.SECONDS);
        assertThat(followerBlockedWhileLeaderAlive)
                .as("a live leader's lock must not be acquirable by a different instance")
                .isTrue();

        DeploymentLeaderElector.FencedLease followerLease = followerExecutor.submit(() ->
                deploymentLeaderElector.acquire(deploymentId, Duration.ofSeconds(5), Duration.ofSeconds(5))
        ).get(10, TimeUnit.SECONDS);

        assertThat(followerLease.fencingToken())
                .as("follower's token must be strictly greater so the dead leader's stale writes are rejected")
                .isGreaterThan(deadLeaderToken);

        // Release from the same (follower) thread that acquired it — Redisson ties hold state to
        // thread id, so unlocking from the test's main thread would be a no-op.
        followerExecutor.submit(followerLease::close).get(5, TimeUnit.SECONDS);
    }
}
