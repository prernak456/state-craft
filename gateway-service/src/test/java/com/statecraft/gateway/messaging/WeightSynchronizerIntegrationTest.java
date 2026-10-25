package com.statecraft.gateway.messaging;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

import com.statecraft.common.messaging.RedisChannels;
import com.statecraft.gateway.routing.RoutingWeightHolder;
import java.time.Duration;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.MethodOrderer;
import org.junit.jupiter.api.Order;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestMethodOrder;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.utility.DockerImageName;

/**
 * The gateway must know the current weight without waiting for the next publish. Redis is seeded
 * BEFORE the gateway's context starts (JUnit runs {@code @BeforeAll} before Spring builds the
 * context), so the first test is exactly "a gateway that restarts after the control plane has
 * already published". Tests run in order because they share one gateway and one Redis.
 * <p>
 * The configured route ({@code application.yml}) uses {@code deployment-id: workload-service}, so
 * that's the key seeded and the holder looked up here — {@link WeightedRoutingGatewayFilterFactory}
 * registers it with {@link WeightSynchronizer} at route-build time, which is what actually triggers
 * the first resync read this test relies on.
 */
@Testcontainers
@SpringBootTest
@TestMethodOrder(MethodOrderer.OrderAnnotation.class)
class WeightSynchronizerIntegrationTest {

    private static final String DEPLOYMENT_ID = "workload-service";

    @Container
    static final GenericContainer<?> REDIS = new GenericContainer<>(DockerImageName.parse("redis:7-alpine"))
            .withExposedPorts(6379);

    @DynamicPropertySource
    static void properties(DynamicPropertyRegistry registry) {
        registry.add("spring.data.redis.host", REDIS::getHost);
        registry.add("spring.data.redis.port", () -> REDIS.getMappedPort(6379));
        registry.add("statecraft.weight.resync-interval-ms", () -> "300");
    }

    @BeforeAll
    static void seedRedisBeforeTheGatewayStarts() throws Exception {
        setCurrent(40, 7);
    }

    @Autowired
    WeightSynchronizer weightSynchronizer;

    private RoutingWeightHolder holder() {
        return weightSynchronizer.holderFor(DEPLOYMENT_ID)
                .orElseThrow(() -> new AssertionError("No holder registered for " + DEPLOYMENT_ID));
    }

    private static void setCurrent(int percent, long version) throws Exception {
        String json = "{\"deploymentId\":\"" + DEPLOYMENT_ID + "\",\"canaryWeightPercent\":" + percent
                + ",\"reason\":\"seed\",\"issuedAt\":\"2026-10-12T00:00:00Z\",\"version\":" + version + "}";
        REDIS.execInContainer("redis-cli", "SET", RedisChannels.canaryWeightCurrentKey(DEPLOYMENT_ID), json);
    }

    @Test
    @Order(1)
    void aGatewayThatStartsAfterAPublishPicksUpTheCurrentWeightImmediately() {
        assertThat(holder().current().canaryPercent()).isEqualTo(40);
        assertThat(holder().current().version()).isEqualTo(7);
    }

    @Test
    @Order(2)
    void aMissedPubSubMessageIsRecoveredByThePeriodicResync() throws Exception {
        setCurrent(15, 8); // stored but never published: what a missed message looks like

        await().atMost(Duration.ofSeconds(5)).until(() -> holder().current().version() == 8);

        assertThat(holder().current().canaryPercent()).isEqualTo(15);
    }

    @Test
    @Order(3)
    void anOlderValueInTheKeyNeverMovesTheWeightBackwards() throws Exception {
        setCurrent(99, 3);
        Thread.sleep(1_000); // several resync cycles

        assertThat(holder().current().version()).isEqualTo(8);
        assertThat(holder().current().canaryPercent()).isEqualTo(15);
    }

    @Test
    @Order(4)
    void garbageInTheKeyIsIgnoredAndTheHeldWeightSurvives() throws Exception {
        REDIS.execInContainer("redis-cli", "SET", RedisChannels.canaryWeightCurrentKey(DEPLOYMENT_ID), "not json at all");
        Thread.sleep(1_000);

        assertThat(holder().current().version()).isEqualTo(8);
        assertThat(holder().current().canaryPercent()).isEqualTo(15);

        setCurrent(60, 9);
        await().atMost(Duration.ofSeconds(5)).until(() -> holder().current().version() == 9);
        assertThat(holder().current().canaryPercent()).isEqualTo(60);
    }
}
