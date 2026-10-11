package com.statecraft.gateway.messaging;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.statecraft.common.messaging.CanaryWeightUpdate;
import com.statecraft.common.messaging.RedisChannels;
import com.statecraft.gateway.routing.CanaryWeightHolder;
import java.time.Duration;
import java.time.Instant;
import org.junit.jupiter.api.Test;
import org.redisson.api.RedissonClient;
import org.redisson.client.codec.StringCodec;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.utility.DockerImageName;

/**
 * Proves the gateway's runtime routing weight actually changes in response to a message published
 * on Redis Pub/Sub, without any gateway restart — the mechanism the traffic router relies on.
 */
@Testcontainers
@SpringBootTest
class WeightSubscriberIntegrationTest {

    @Container
    static final GenericContainer<?> REDIS = new GenericContainer<>(DockerImageName.parse("redis:7-alpine"))
            .withExposedPorts(6379);

    @DynamicPropertySource
    static void redisProperties(DynamicPropertyRegistry registry) {
        registry.add("spring.data.redis.host", REDIS::getHost);
        registry.add("spring.data.redis.port", () -> REDIS.getMappedPort(6379));
    }

    @Autowired
    private RedissonClient redissonClient;

    @Autowired
    private CanaryWeightHolder weightHolder;

    @Autowired
    private ObjectMapper objectMapper;

    @Test
    void appliesWeightPublishedOnRedisChannel() throws Exception {
        assertThat(weightHolder.getWeight()).isZero();

        var update = new CanaryWeightUpdate(42, "test", Instant.now());
        redissonClient.getTopic(RedisChannels.CANARY_WEIGHT_UPDATES, StringCodec.INSTANCE)
                .publish(objectMapper.writeValueAsString(update));

        await().atMost(Duration.ofSeconds(5))
                .untilAsserted(() -> assertThat(weightHolder.getWeight()).isEqualTo(42));
    }
}
