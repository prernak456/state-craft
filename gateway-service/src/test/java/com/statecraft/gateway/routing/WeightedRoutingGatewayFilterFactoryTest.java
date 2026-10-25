package com.statecraft.gateway.routing;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.Mockito.atLeastOnce;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.springframework.cloud.gateway.support.ServerWebExchangeUtils.GATEWAY_REQUEST_URL_ATTR;

import com.statecraft.gateway.messaging.WeightSynchronizer;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import java.net.URI;
import java.time.Instant;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.springframework.cloud.gateway.filter.GatewayFilter;
import org.springframework.cloud.gateway.filter.OrderedGatewayFilter;
import org.springframework.http.ResponseCookie;
import org.springframework.mock.http.server.reactive.MockServerHttpRequest;
import org.springframework.mock.web.server.MockServerWebExchange;
import reactor.core.publisher.Mono;

class WeightedRoutingGatewayFilterFactoryTest {

    private static final URI STABLE = URI.create("http://stable.test:9001");
    private static final URI CANARY = URI.create("http://canary.test:9002");
    private static final String DEPLOYMENT_ID = "test-deployment";

    private SimpleMeterRegistry registry;
    private WeightSynchronizer weightSynchronizer;
    private AtomicInteger randomDraw;
    private WeightedRoutingGatewayFilterFactory factory;
    private RoutingWeightHolder holder;
    private GatewayFilter defaultFilter;
    private long version;

    @BeforeEach
    void setUp() {
        registry = new SimpleMeterRegistry();
        weightSynchronizer = mock(WeightSynchronizer.class);
        randomDraw = new AtomicInteger(50);
        factory = new WeightedRoutingGatewayFilterFactory(new RoutingDecider(randomDraw::get), registry, weightSynchronizer);
        defaultFilter = buildFilter(config());
    }

    private void setWeight(int percent) {
        holder.offer(new RoutingWeight(percent, ++version, Instant.now(), "test"));
    }

    private WeightedRoutingGatewayFilterFactory.Config config() {
        var config = new WeightedRoutingGatewayFilterFactory.Config();
        config.setStableUri(STABLE);
        config.setCanaryUri(CANARY);
        config.setDeploymentId(DEPLOYMENT_ID);
        return config;
    }

    /**
     * {@code apply} creates its own {@link RoutingWeightHolder} and hands it to
     * {@link WeightSynchronizer#register}, which is mocked here — so the only way a test can drive
     * the weight this filter actually reads is to capture that same instance off the registration
     * call, exactly like the real {@code WeightSynchronizer} would use it, just without a real Redis
     * subscription behind it.
     */
    private GatewayFilter buildFilter(WeightedRoutingGatewayFilterFactory.Config config) {
        GatewayFilter filter = factory.apply(config);
        ArgumentCaptor<RoutingWeightHolder> captor = ArgumentCaptor.forClass(RoutingWeightHolder.class);
        verify(weightSynchronizer, atLeastOnce()).register(captor.capture());
        holder = captor.getValue();
        return filter;
    }

    private MockServerWebExchange run(GatewayFilter filter, MockServerHttpRequest.BaseBuilder<?> request) {
        MockServerWebExchange exchange = MockServerWebExchange.from(request.build());
        exchange.getAttributes().put(GATEWAY_REQUEST_URL_ATTR, URI.create("http://placeholder.invalid:1" + exchange.getRequest().getURI().getRawPath()
                + (exchange.getRequest().getURI().getRawQuery() != null ? "?" + exchange.getRequest().getURI().getRawQuery() : "")));
        filter.filter(exchange, e -> Mono.empty()).block();
        return exchange;
    }

    private static URI target(MockServerWebExchange exchange) {
        return exchange.getAttribute(GATEWAY_REQUEST_URL_ATTR);
    }

    private static String routedTo(MockServerWebExchange exchange) {
        return exchange.getResponse().getHeaders().getFirst(WeightedRoutingGatewayFilterFactory.ROUTED_TO_HEADER);
    }

    /** Two ids whose buckets are far enough apart to put a weight between them. */
    private record Pair(String low, String high) {
    }

    private static Pair usersWithBucketsAround() {
        String low = null;
        String high = null;
        while (low == null || high == null) {
            String id = UUID.randomUUID().toString();
            int bucket = StickyBucket.of(id);
            if (bucket < 30 && low == null) {
                low = id;
            }
            if (bucket > 70 && high == null) {
                high = id;
            }
        }
        return new Pair(low, high);
    }

    @Test
    void runsAfterRouteToRequestUrlFilterSoItsRewriteWins() {
        assertThat(defaultFilter).isInstanceOf(OrderedGatewayFilter.class);
        assertThat(((OrderedGatewayFilter) defaultFilter).getOrder()).isEqualTo(10_001);
    }

    @Test
    void eachRouteGetsItsOwnHolderRegisteredWithItsOwnDeploymentId() {
        assertThat(holder.deploymentId()).isEqualTo(DEPLOYMENT_ID);
    }

    @Test
    void rewritesHostAndPortToCanaryKeepingPathAndQuery() {
        setWeight(100);

        MockServerWebExchange exchange = run(defaultFilter, MockServerHttpRequest.get("/items/7?expand=true&q={q}", "a b").header("X-User-Id", "u1"));

        assertThat(target(exchange)).hasToString("http://canary.test:9002/items/7?expand=true&q=a%20b");
        assertThat(routedTo(exchange)).isEqualTo("canary");
    }

    @Test
    void rewritesToStableAtZeroPercent() {
        setWeight(0);

        MockServerWebExchange exchange = run(defaultFilter, MockServerHttpRequest.get("/items").header("X-User-Id", "u1"));

        assertThat(target(exchange)).hasToString("http://stable.test:9001/items");
        assertThat(routedTo(exchange)).isEqualTo("stable");
    }

    @Test
    void usesStableBeforeAnyWeightHasArrived() {
        MockServerWebExchange exchange = run(defaultFilter, MockServerHttpRequest.get("/items").header("X-User-Id", "u1"));

        assertThat(routedTo(exchange)).isEqualTo("stable");
    }

    @Test
    void theStickyHeaderWinsOverTheCookie() {
        Pair users = usersWithBucketsAround();
        setWeight(50); // low-bucket user is on the canary, high-bucket user is on stable

        MockServerWebExchange headerWins = run(defaultFilter, MockServerHttpRequest.get("/x")
                .header("X-User-Id", users.low()).cookie(new org.springframework.http.HttpCookie("statecraft_sticky", users.high())));
        MockServerWebExchange cookieAlone = run(defaultFilter, MockServerHttpRequest.get("/x")
                .cookie(new org.springframework.http.HttpCookie("statecraft_sticky", users.high())));

        assertThat(routedTo(headerWins)).isEqualTo("canary");
        assertThat(routedTo(cookieAlone)).isEqualTo("stable");
    }

    @Test
    void aKnownIdentityNeverGetsANewCookie() {
        setWeight(50);

        MockServerWebExchange viaHeader = run(defaultFilter, MockServerHttpRequest.get("/x").header("X-User-Id", "u1"));
        MockServerWebExchange viaCookie = run(defaultFilter, MockServerHttpRequest.get("/x")
                .cookie(new org.springframework.http.HttpCookie("statecraft_sticky", "known")));

        assertThat(viaHeader.getResponse().getCookies()).isEmpty();
        assertThat(viaCookie.getResponse().getCookies()).isEmpty();
    }

    @Test
    void anonymousRequestsAreAssignedASessionCookieAndRoutedByIt() {
        setWeight(50);

        MockServerWebExchange first = run(defaultFilter, MockServerHttpRequest.get("/x"));

        ResponseCookie cookie = first.getResponse().getCookies().getFirst("statecraft_sticky");
        assertThat(cookie).isNotNull();
        assertThat(cookie.getValue()).isNotBlank();
        assertThat(cookie.isHttpOnly()).isTrue();
        assertThat(cookie.getPath()).isEqualTo("/");
        assertThat(cookie.getMaxAge().isNegative()).as("a session cookie has no max-age").isTrue();
        String expected = StickyBucket.of(cookie.getValue()) < 50 ? "canary" : "stable";
        assertThat(routedTo(first)).isEqualTo(expected);

        for (int i = 0; i < 20; i++) {
            MockServerWebExchange again = run(defaultFilter, MockServerHttpRequest.get("/x")
                    .cookie(new org.springframework.http.HttpCookie("statecraft_sticky", cookie.getValue())));
            assertThat(routedTo(again)).isEqualTo(expected);
        }
    }

    @Test
    void withCookieAssignmentOffAnAnonymousRequestUsesTheRandomDraw() {
        var config = config();
        config.setAssignStickyCookie(false);
        GatewayFilter filter = buildFilter(config);
        setWeight(10);

        randomDraw.set(3);
        MockServerWebExchange canary = run(filter, MockServerHttpRequest.get("/x"));
        randomDraw.set(40);
        MockServerWebExchange stable = run(filter, MockServerHttpRequest.get("/x"));

        assertThat(routedTo(canary)).isEqualTo("canary");
        assertThat(routedTo(stable)).isEqualTo("stable");
        assertThat(canary.getResponse().getCookies()).isEmpty();
    }

    @Test
    void blankStickySettingsTurnStickinessOffEntirely() {
        var config = config();
        config.setStickyHeader("");
        config.setStickyCookie("");
        GatewayFilter filter = buildFilter(config);
        setWeight(10);

        randomDraw.set(2);
        MockServerWebExchange first = run(filter, MockServerHttpRequest.get("/x").header("X-User-Id", "u1"));
        randomDraw.set(90);
        MockServerWebExchange second = run(filter, MockServerHttpRequest.get("/x").header("X-User-Id", "u1"));

        assertThat(routedTo(first)).isEqualTo("canary");
        assertThat(routedTo(second)).isEqualTo("stable");
        assertThat(first.getResponse().getCookies()).isEmpty();
    }

    @Test
    void countsEveryRoutingDecisionByTarget() {
        setWeight(0);
        run(defaultFilter, MockServerHttpRequest.get("/x").header("X-User-Id", "a"));
        run(defaultFilter, MockServerHttpRequest.get("/x").header("X-User-Id", "b"));
        setWeight(100);
        run(defaultFilter, MockServerHttpRequest.get("/x").header("X-User-Id", "c"));

        assertThat(registry.get("statecraft.gateway.routed").tag("target", "stable").counter().count()).isEqualTo(2);
        assertThat(registry.get("statecraft.gateway.routed").tag("target", "canary").counter().count()).isEqualTo(1);
    }

    @Test
    void aRouteMissingABackendUriFailsAtStartupNotPerRequest() {
        var noCanary = new WeightedRoutingGatewayFilterFactory.Config();
        noCanary.setStableUri(STABLE);
        noCanary.setDeploymentId(DEPLOYMENT_ID);

        assertThatThrownBy(() -> factory.apply(noCanary)).isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("stable-uri and canary-uri");
    }

    @Test
    void aRouteMissingADeploymentIdFailsAtStartupNotPerRequest() {
        var noDeploymentId = new WeightedRoutingGatewayFilterFactory.Config();
        noDeploymentId.setStableUri(STABLE);
        noDeploymentId.setCanaryUri(CANARY);

        assertThatThrownBy(() -> factory.apply(noDeploymentId)).isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("deployment-id");
    }
}
