package com.statecraft.controlplane.canary.weight;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.awaitility.Awaitility.await;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.statecraft.common.messaging.CanaryWeightUpdate;
import com.statecraft.common.messaging.RedisChannels;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.redisson.Redisson;
import org.redisson.api.RedissonClient;
import org.redisson.client.codec.StringCodec;
import org.redisson.config.Config;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.utility.DockerImageName;

/** Only Redis is needed, so the publisher is built by hand instead of booting the whole service. */
@Testcontainers
class WeightPublisherIntegrationTest {

    private static final String DEPLOYMENT_ID = "checkout-service";
    private static final String OTHER_DEPLOYMENT_ID = "search-service";

    @Container
    static final GenericContainer<?> REDIS = new GenericContainer<>(DockerImageName.parse("redis:7-alpine"))
            .withExposedPorts(6379);

    private static RedissonClient redisson;
    private static final ObjectMapper MAPPER = new ObjectMapper().findAndRegisterModules();
    private WeightPublisher publisher;

    @BeforeAll
    static void connect() {
        Config config = new Config();
        config.useSingleServer().setAddress("redis://" + REDIS.getHost() + ":" + REDIS.getMappedPort(6379));
        redisson = Redisson.create(config);
    }

    @AfterAll
    static void disconnect() {
        redisson.shutdown();
    }

    @BeforeEach
    void freshState() {
        redisson.getKeys().flushall();
        publisher = new WeightPublisher(redisson, MAPPER);
    }

    private CanaryWeightUpdate storedCurrent(String deploymentId) throws Exception {
        String json = redisson.<String>getBucket(RedisChannels.canaryWeightCurrentKey(deploymentId), StringCodec.INSTANCE).get();
        return MAPPER.readValue(json, CanaryWeightUpdate.class);
    }

    @Test
    void versionsIncreaseByOneAndTheCurrentKeyHoldsTheLatestUpdate() throws Exception {
        CanaryWeightUpdate first = publisher.publish(DEPLOYMENT_ID, 10, "progressive-rollout");
        CanaryWeightUpdate second = publisher.publish(DEPLOYMENT_ID, 20, "progressive-rollout");
        CanaryWeightUpdate third = publisher.publish(DEPLOYMENT_ID, 0, "rollback:p99_latency_ms");

        assertThat(List.of(first.version(), second.version(), third.version())).containsExactly(1L, 2L, 3L);
        assertThat(storedCurrent(DEPLOYMENT_ID)).isEqualTo(third);
        assertThat(third.deploymentId()).isEqualTo(DEPLOYMENT_ID);
        assertThat(third.canaryWeightPercent()).isZero();
        assertThat(third.reason()).isEqualTo("rollback:p99_latency_ms");
        assertThat(third.issuedAt()).isNotNull();
    }

    @Test
    void subscribersReceiveEveryUpdateInVersionOrder() {
        List<CanaryWeightUpdate> received = new CopyOnWriteArrayList<>();
        redisson.getTopic(RedisChannels.canaryWeightUpdatesChannel(DEPLOYMENT_ID), StringCodec.INSTANCE).addListener(String.class, (channel, json) -> {
            try {
                received.add(MAPPER.readValue(json, CanaryWeightUpdate.class));
            } catch (Exception e) {
                throw new IllegalStateException(e);
            }
        });

        publisher.publish(DEPLOYMENT_ID, 10, "a");
        publisher.publish(DEPLOYMENT_ID, 25, "b");
        publisher.publish(DEPLOYMENT_ID, 50, "c");

        await().atMost(Duration.ofSeconds(5)).until(() -> received.size() == 3);
        assertThat(received).extracting(CanaryWeightUpdate::version).containsExactly(1L, 2L, 3L);
        assertThat(received).extracting(CanaryWeightUpdate::canaryWeightPercent).containsExactly(10, 25, 50);
    }

    @Test
    void currentIsEmptyBeforeAnyPublishThenReturnsTheLatestUpdate() {
        assertThat(publisher.current(DEPLOYMENT_ID)).isEmpty();

        publisher.publish(DEPLOYMENT_ID, 10, "first");
        CanaryWeightUpdate latest = publisher.publish(DEPLOYMENT_ID, 30, "second");

        assertThat(publisher.current(DEPLOYMENT_ID)).contains(latest);
    }

    @Test
    void twoDeploymentsHaveIndependentVersionsAndNeitherSeesTheOthersUpdates() {
        publisher.publish(DEPLOYMENT_ID, 10, "a");
        publisher.publish(DEPLOYMENT_ID, 20, "b");
        CanaryWeightUpdate otherFirst = publisher.publish(OTHER_DEPLOYMENT_ID, 50, "c");

        // The other deployment's own version counter starts fresh at 1, unaffected by DEPLOYMENT_ID's two prior publishes.
        assertThat(otherFirst.version()).isEqualTo(1L);
        assertThat(publisher.current(DEPLOYMENT_ID)).get().extracting(CanaryWeightUpdate::canaryWeightPercent).isEqualTo(20);
        assertThat(publisher.current(OTHER_DEPLOYMENT_ID)).get().extracting(CanaryWeightUpdate::canaryWeightPercent).isEqualTo(50);
    }

    @Test
    void anUnreadableStoredWeightIsReportedNotSilentlyTreatedAsEmpty() {
        redisson.<String>getBucket(RedisChannels.canaryWeightCurrentKey(DEPLOYMENT_ID), StringCodec.INSTANCE).set("garbage");

        assertThatThrownBy(() -> publisher.current(DEPLOYMENT_ID)).isInstanceOf(IllegalStateException.class);
    }

    @Test
    void anOutOfRangeWeightIsRejectedBeforeRedisIsTouched() {
        assertThatThrownBy(() -> publisher.publish(DEPLOYMENT_ID, 101, "bad")).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> publisher.publish(DEPLOYMENT_ID, -1, "bad")).isInstanceOf(IllegalArgumentException.class);

        assertThat(redisson.getKeys().countExists(
                RedisChannels.canaryWeightVersionKey(DEPLOYMENT_ID), RedisChannels.canaryWeightCurrentKey(DEPLOYMENT_ID))).isZero();
        assertThat(publisher.publish(DEPLOYMENT_ID, 5, "ok").version()).isEqualTo(1L);
    }

    @Test
    void concurrentPublishersNeverShareOrSkipAVersionAndTheCurrentKeyEndsOnTheNewest() throws Exception {
        int threads = 8;
        int perThread = 25;
        ExecutorService pool = Executors.newFixedThreadPool(threads);
        try {
            List<Future<List<Long>>> futures = new ArrayList<>();
            for (int t = 0; t < threads; t++) {
                int weight = t * 10;
                futures.add(pool.submit(() -> {
                    List<Long> versions = new ArrayList<>();
                    for (int i = 0; i < perThread; i++) {
                        versions.add(publisher.publish(DEPLOYMENT_ID, weight, "load").version());
                    }
                    return versions;
                }));
            }
            List<Long> all = new ArrayList<>();
            for (Future<List<Long>> future : futures) {
                all.addAll(future.get(30, TimeUnit.SECONDS));
            }

            assertThat(all).hasSize(threads * perThread);
            assertThat(all.stream().sorted().collect(Collectors.toList()))
                    .containsExactlyElementsOf(java.util.stream.LongStream.rangeClosed(1, threads * perThread).boxed().toList());
            assertThat(storedCurrent(DEPLOYMENT_ID).version()).isEqualTo((long) threads * perThread);
        } finally {
            pool.shutdownNow();
        }
    }
}
