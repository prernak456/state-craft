package com.statecraft.gateway.routing;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.statecraft.common.messaging.CanaryWeightScripts;
import com.statecraft.common.messaging.RedisChannels;
import com.statecraft.gateway.messaging.WeightSynchronizer;
import com.sun.net.httpserver.HttpServer;
import io.micrometer.core.instrument.MeterRegistry;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.Test;
import org.redisson.api.RScript;
import org.redisson.api.RedissonClient;
import org.redisson.client.codec.StringCodec;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.actuate.observability.AutoConfigureObservability;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.web.server.LocalServerPort;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.springframework.test.web.reactive.server.EntityExchangeResult;
import org.springframework.test.web.reactive.server.WebTestClient;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.utility.DockerImageName;

/**
 * The real gateway (production route config, real Spring Cloud Gateway filter chain) in front of two
 * real HTTP backends, with real Redis carrying the weight updates through the same Lua script the
 * control plane uses.
 */
@Testcontainers
@AutoConfigureObservability
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
class GatewayRoutingIntegrationTest {

    private static final String DEPLOYMENT_ID = "workload-service"; // matches application.yml's configured route

    @Container
    static final GenericContainer<?> REDIS = new GenericContainer<>(DockerImageName.parse("redis:7-alpine"))
            .withExposedPorts(6379);

    static final Backend STABLE = new Backend("stable");
    static final Backend CANARY = new Backend("canary");

    @DynamicPropertySource
    static void properties(DynamicPropertyRegistry registry) {
        registry.add("spring.data.redis.host", REDIS::getHost);
        registry.add("spring.data.redis.port", () -> REDIS.getMappedPort(6379));
        registry.add("statecraft.workload.stable-uri", () -> "http://localhost:" + STABLE.port());
        registry.add("statecraft.workload.canary-uri", () -> "http://localhost:" + CANARY.port());
        registry.add("statecraft.weight.resync-interval-ms", () -> "3600000"); // keep resync out of these tests
    }

    @LocalServerPort
    int port;

    @Autowired
    WebTestClient webTestClient;
    @Autowired
    RedissonClient redisson;
    @Autowired
    WeightSynchronizer weightSynchronizer;
    @Autowired
    MeterRegistry registry;

    private final ObjectMapper mapper = new ObjectMapper();

    // ---------------------------------------------------------------- helpers

    private RoutingWeightHolder holder() {
        return weightSynchronizer.holderFor(DEPLOYMENT_ID)
                .orElseThrow(() -> new AssertionError("No holder registered for " + DEPLOYMENT_ID));
    }

    /** Publishes through the same atomic script WeightPublisher uses, then waits until this gateway has it. */
    private long setWeight(int percent) {
        String message = redisson.getScript(StringCodec.INSTANCE).eval(
                RScript.Mode.READ_WRITE, CanaryWeightScripts.publish(), RScript.ReturnType.VALUE,
                List.of(RedisChannels.canaryWeightVersionKey(DEPLOYMENT_ID), RedisChannels.canaryWeightCurrentKey(DEPLOYMENT_ID)),
                DEPLOYMENT_ID, String.valueOf(percent), "test", Instant.now().toString(), RedisChannels.canaryWeightUpdatesChannel(DEPLOYMENT_ID));
        try {
            long version = mapper.readTree(message).get("version").asLong();
            await().atMost(Duration.ofSeconds(5)).until(() -> holder().current().version() >= version);
            return version;
        } catch (IOException e) {
            throw new IllegalStateException(e);
        }
    }

    private record Hit(String target, String backendSaid, String stickyCookie) {
    }

    private Hit get(String userId, String cookie) {
        EntityExchangeResult<String> result = webTestClient.get().uri("/workload/version")
                .headers(h -> {
                    if (userId != null) {
                        h.set("X-User-Id", userId);
                    }
                    if (cookie != null) {
                        h.set("Cookie", "statecraft_sticky=" + cookie);
                    }
                })
                .exchange().expectStatus().isOk().expectBody(String.class).returnResult();
        String body = result.getResponseBody();
        String said = body.replaceAll(".*\"workloadVersion\":\"([a-z]+)\".*", "$1");
        var sticky = result.getResponseCookies().getFirst("statecraft_sticky");
        return new Hit(result.getResponseHeaders().getFirst("X-Statecraft-Routed-To"), said, sticky == null ? null : sticky.getValue());
    }

    private Hit get() {
        return get(null, null);
    }

    // ---------------------------------------------------------------- routing by weight

    @Test
    void allTrafficGoesToStableAtZeroAndToCanaryAtOneHundred() {
        setWeight(0);
        for (int i = 0; i < 40; i++) {
            assertThat(get().target()).isEqualTo("stable");
        }
        setWeight(100);
        for (int i = 0; i < 40; i++) {
            assertThat(get().target()).isEqualTo("canary");
        }
    }

    @Test
    void theHeaderAlwaysMatchesTheBackendThatActuallyAnswered() {
        setWeight(50);
        for (int i = 0; i < 100; i++) {
            Hit hit = get();
            assertThat(hit.backendSaid()).isEqualTo(hit.target());
        }
    }

    @Test
    void theSplitFollowsTheWeight() {
        setWeight(50);
        int canary = 0;
        int n = 400;
        for (int i = 0; i < n; i++) {
            if (get().target().equals("canary")) {
                canary++;
            }
        }
        assertThat(canary).as("canary hits out of %d at 50%%", n).isBetween(120, 280);
    }

    @Test
    void pathAndQueryReachTheBackendUnchanged() throws Exception {
        setWeight(100);
        HttpResponse<String> response = HttpClient.newHttpClient().send(
                HttpRequest.newBuilder(URI.create("http://localhost:" + port + "/workload/echo/a/b?x=1&y=a%20b")).build(),
                HttpResponse.BodyHandlers.ofString());

        assertThat(response.statusCode()).isEqualTo(200);
        assertThat(response.body()).contains("\"path\":\"/echo/a/b\"").contains("\"query\":\"x=1&y=a%20b\"").contains("\"backend\":\"canary\"");
    }

    // ---------------------------------------------------------------- sticky routing

    @Test
    void aUserIdHeaderKeepsEachUserOnOneBackendWhileTheWeightHolds() {
        setWeight(50);
        Set<String> sidesSeen = new HashSet<>();
        for (int u = 0; u < 25; u++) {
            String user = "user-" + UUID.randomUUID();
            Set<String> targets = new HashSet<>();
            for (int i = 0; i < 12; i++) {
                targets.add(get(user, null).target());
            }
            assertThat(targets).as("user %s flipped", user).hasSize(1);
            sidesSeen.addAll(targets);
        }
        assertThat(sidesSeen).as("both backends serve some users").containsExactlyInAnyOrder("stable", "canary");
    }

    @Test
    void anAnonymousClientIsHandedACookieThatPinsItToOneBackend() {
        setWeight(50);
        Hit first = get();
        assertThat(first.stickyCookie()).as("session cookie assigned to a client with no identity").isNotBlank();

        for (int i = 0; i < 20; i++) {
            Hit again = get(null, first.stickyCookie());
            assertThat(again.target()).isEqualTo(first.target());
            assertThat(again.stickyCookie()).as("no new cookie once one is presented").isNull();
        }
    }

    @Test
    void raisingTheWeightOnlyMovesUsersFromStableToCanary() {
        List<String> users = new ArrayList<>();
        for (int i = 0; i < 60; i++) {
            users.add("user-" + UUID.randomUUID());
        }
        setWeight(30);
        Set<String> canaryAt30 = new HashSet<>();
        users.forEach(u -> {
            if (get(u, null).target().equals("canary")) {
                canaryAt30.add(u);
            }
        });

        setWeight(70);
        Set<String> canaryAt70 = new HashSet<>();
        users.forEach(u -> {
            if (get(u, null).target().equals("canary")) {
                canaryAt70.add(u);
            }
        });

        assertThat(canaryAt70).containsAll(canaryAt30);
        assertThat(canaryAt70.size()).isGreaterThan(canaryAt30.size());
    }

    // ---------------------------------------------------------------- ordering and metrics

    @Test
    void anOlderVersionArrivingLateCannotMoveTheWeightBackwards() {
        long version = setWeight(100);
        double staleBefore = registry.get("statecraft.gateway.weight.updates").tag("result", "stale").counter().count();

        redisson.getTopic(RedisChannels.canaryWeightUpdatesChannel(DEPLOYMENT_ID), StringCodec.INSTANCE).publish(
                "{\"deploymentId\":\"" + DEPLOYMENT_ID + "\",\"canaryWeightPercent\":0,\"reason\":\"late\",\"issuedAt\":\"2020-01-01T00:00:00Z\",\"version\":" + (version - 1) + "}");

        await().atMost(Duration.ofSeconds(5)).until(
                () -> registry.get("statecraft.gateway.weight.updates").tag("result", "stale").counter().count() > staleBefore);
        assertThat(holder().current().canaryPercent()).isEqualTo(100);
        assertThat(get().target()).isEqualTo("canary");
    }

    @Test
    void aMalformedMessageIsDiscardedAndRoutingKeepsWorking() {
        setWeight(100);

        redisson.getTopic(RedisChannels.canaryWeightUpdatesChannel(DEPLOYMENT_ID), StringCodec.INSTANCE).publish("this is not json");

        assertThat(get().target()).isEqualTo("canary");
        assertThat(holder().current().canaryPercent()).isEqualTo(100);
    }

    @Test
    void healthAndPrometheusEndpointsAreExposedWithTheSplitMetrics() {
        setWeight(50);
        get();

        webTestClient.get().uri("/actuator/health").exchange().expectStatus().isOk()
                .expectBody().jsonPath("$.status").isEqualTo("UP");

        String metrics = webTestClient.get().uri("/actuator/prometheus").exchange().expectStatus().isOk()
                .expectBody(String.class).returnResult().getResponseBody();
        assertThat(metrics)
                .contains("statecraft_gateway_routed_total{")
                .contains("target=\"canary\"")
                .contains("target=\"stable\"")
                .contains("statecraft_gateway_canary_weight_percent")
                .contains("statecraft_gateway_canary_weight_version")
                .contains("statecraft_gateway_weight_updates_total{");
    }

    // ---------------------------------------------------------------- the definition of done

    @Test
    void aWeightChangeTakesEffectWithinMillisecondsOfThePublish() {
        setWeight(0);
        List<Long> millis = new ArrayList<>();
        for (int i = 0; i < 10; i++) {
            boolean toCanary = i % 2 == 0;
            String expected = toCanary ? "canary" : "stable";
            long start = System.nanoTime();
            publishWithoutWaiting(toCanary ? 100 : 0);
            while (!get().target().equals(expected)) {
                assertThat(System.nanoTime() - start).as("took too long to switch to %s", expected).isLessThan(TimeUnit.SECONDS.toNanos(2));
            }
            millis.add(TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - start));
        }
        assertThat(millis).as("publish-to-first-routed-request, ms").allSatisfy(ms -> assertThat(ms).isLessThan(500));
    }

    @Test
    void flippingTheWeightUnderConcurrentLoadDropsNoRequests() throws Exception {
        setWeight(0);
        HttpClient client = HttpClient.newHttpClient();
        AtomicBoolean running = new AtomicBoolean(true);
        AtomicInteger total = new AtomicInteger();
        List<String> failures = java.util.Collections.synchronizedList(new ArrayList<>());
        Map<String, AtomicInteger> byTarget = new HashMap<>(Map.of("stable", new AtomicInteger(), "canary", new AtomicInteger()));

        int threads = 8;
        ExecutorService pool = Executors.newFixedThreadPool(threads);
        for (int t = 0; t < threads; t++) {
            pool.submit(() -> {
                HttpRequest request = HttpRequest.newBuilder(URI.create("http://localhost:" + port + "/workload/version")).build();
                while (running.get()) {
                    try {
                        HttpResponse<String> response = client.send(request, HttpResponse.BodyHandlers.ofString());
                        total.incrementAndGet();
                        String target = response.headers().firstValue("X-Statecraft-Routed-To").orElse("none");
                        if (response.statusCode() != 200 || !byTarget.containsKey(target)) {
                            failures.add("status=" + response.statusCode() + " target=" + target);
                        } else {
                            byTarget.get(target).incrementAndGet();
                        }
                    } catch (Exception e) {
                        failures.add(e.toString());
                    }
                }
            });
        }

        int[] sequence = {100, 0, 50, 0, 100, 25, 0, 75, 0, 100};
        for (int round = 0; round < 3; round++) {
            for (int weight : sequence) {
                setWeight(weight);
                Thread.sleep(40);
            }
        }
        running.set(false);
        pool.shutdown();
        assertThat(pool.awaitTermination(15, TimeUnit.SECONDS)).isTrue();

        assertThat(failures).as("failed requests during 30 weight flips").isEmpty();
        assertThat(total.get()).as("requests sent while flipping").isGreaterThan(200);
        assertThat(byTarget.get("stable").get()).isPositive();
        assertThat(byTarget.get("canary").get()).isPositive();
    }

    private void publishWithoutWaiting(int percent) {
        redisson.getScript(StringCodec.INSTANCE).eval(
                RScript.Mode.READ_WRITE, CanaryWeightScripts.publish(), RScript.ReturnType.VALUE,
                List.of(RedisChannels.canaryWeightVersionKey(DEPLOYMENT_ID), RedisChannels.canaryWeightCurrentKey(DEPLOYMENT_ID)),
                DEPLOYMENT_ID, String.valueOf(percent), "test", Instant.now().toString(), RedisChannels.canaryWeightUpdatesChannel(DEPLOYMENT_ID));
    }

    // ---------------------------------------------------------------- stub backend

    /** A tiny real HTTP server standing in for one workload-service instance. */
    static final class Backend {
        private final HttpServer server;

        Backend(String name) {
            try {
                server = HttpServer.create(new InetSocketAddress("localhost", 0), 0);
            } catch (IOException e) {
                throw new IllegalStateException(e);
            }
            server.setExecutor(Executors.newFixedThreadPool(8));
            server.createContext("/", exchange -> {
                String path = exchange.getRequestURI().getRawPath();
                String body = path.equals("/version")
                        ? "{\"workloadVersion\":\"" + name + "\"}"
                        : "{\"backend\":\"" + name + "\",\"path\":\"" + path + "\",\"query\":\"" + exchange.getRequestURI().getRawQuery() + "\"}";
                byte[] bytes = body.getBytes(StandardCharsets.UTF_8);
                exchange.getResponseHeaders().add("Content-Type", "application/json");
                exchange.sendResponseHeaders(200, bytes.length);
                exchange.getResponseBody().write(bytes);
                exchange.close();
            });
            server.start();
        }

        int port() {
            return server.getAddress().getPort();
        }
    }
}
