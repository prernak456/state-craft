package com.statecraft.gateway.routing;

import static org.springframework.cloud.gateway.support.ServerWebExchangeUtils.GATEWAY_REQUEST_URL_ATTR;

import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import java.net.URI;
import java.util.List;
import java.util.UUID;
import org.springframework.cloud.gateway.filter.GatewayFilter;
import org.springframework.cloud.gateway.filter.OrderedGatewayFilter;
import org.springframework.cloud.gateway.filter.RouteToRequestUrlFilter;
import org.springframework.cloud.gateway.filter.factory.AbstractGatewayFilterFactory;
import org.springframework.http.HttpCookie;
import org.springframework.http.ResponseCookie;
import org.springframework.stereotype.Component;
import org.springframework.util.StringUtils;
import org.springframework.web.server.ServerWebExchange;
import org.springframework.web.util.UriComponentsBuilder;

/**
 * Sends each request to the stable or the canary backend according to the live weight in
 * {@link RoutingWeightHolder}. Used on a route as {@code WeightedRouting} with {@code stable-uri},
 * {@code canary-uri} and optional sticky settings.
 * <p>
 * Spring Cloud Gateway resolves a route's target URL in {@link RouteToRequestUrlFilter} (order
 * 10000) and consumes it in the Netty routing filter. This filter runs one step after the former
 * and overwrites the resolved host and port, keeping the path and query, so changing the weight
 * never needs a route reload or a restart.
 * <p>
 * Stickiness: the identity is the {@code sticky-header} value if present, else the
 * {@code sticky-cookie} value. A request with neither gets a freshly generated id, which is set as a
 * session cookie so the browser (or any client with a cookie jar) stays on one side. Identities map
 * to a bucket (see {@link StickyBucket}), so a user only moves when the weight crosses their bucket.
 * Both settings can be blank to turn that mechanism off; with no identity at all the choice is a
 * fresh random draw per request. The header is client-supplied, so it is a stickiness hint, not a
 * security boundary: a client can pick its own side by varying it.
 */
@Component
public class WeightedRoutingGatewayFilterFactory
        extends AbstractGatewayFilterFactory<WeightedRoutingGatewayFilterFactory.Config> {

    public static final int ORDER = RouteToRequestUrlFilter.ROUTE_TO_URL_FILTER_ORDER + 1;
    public static final String ROUTED_TO_HEADER = "X-Statecraft-Routed-To";

    private final RoutingWeightHolder weightHolder;
    private final RoutingDecider decider;
    private final Counter routedStable;
    private final Counter routedCanary;

    public WeightedRoutingGatewayFilterFactory(RoutingWeightHolder weightHolder, RoutingDecider decider, MeterRegistry registry) {
        super(Config.class);
        this.weightHolder = weightHolder;
        this.decider = decider;
        this.routedStable = Counter.builder("statecraft.gateway.routed").tag("target", "stable")
                .description("Requests routed, by chosen backend").register(registry);
        this.routedCanary = Counter.builder("statecraft.gateway.routed").tag("target", "canary")
                .description("Requests routed, by chosen backend").register(registry);
    }

    @Override
    public List<String> shortcutFieldOrder() {
        return List.of("stableUri", "canaryUri");
    }

    @Override
    public GatewayFilter apply(Config config) {
        if (config.getStableUri() == null || config.getCanaryUri() == null) {
            throw new IllegalArgumentException("WeightedRouting requires both stable-uri and canary-uri");
        }
        return new OrderedGatewayFilter((exchange, chain) -> {
            Identity identity = identify(exchange, config);
            RoutingTarget target = decider.decide(weightHolder.current().canaryPercent(), identity.key());

            URI backend = target == RoutingTarget.CANARY ? config.getCanaryUri() : config.getStableUri();
            URI resolved = exchange.getAttribute(GATEWAY_REQUEST_URL_ATTR);
            URI rewritten = UriComponentsBuilder.fromUri(resolved != null ? resolved : backend)
                    .scheme(backend.getScheme())
                    .host(backend.getHost())
                    .port(backend.getPort())
                    .build(true)
                    .toUri();
            exchange.getAttributes().put(GATEWAY_REQUEST_URL_ATTR, rewritten);

            exchange.getResponse().getHeaders().set(ROUTED_TO_HEADER, target.label());
            if (identity.assigned()) {
                exchange.getResponse().addCookie(ResponseCookie.from(config.getStickyCookie(), identity.key())
                        .path("/").httpOnly(true).sameSite("Lax").build());
            }
            (target == RoutingTarget.CANARY ? routedCanary : routedStable).increment();

            return chain.filter(exchange);
        }, ORDER);
    }

    private static Identity identify(ServerWebExchange exchange, Config config) {
        if (StringUtils.hasText(config.getStickyHeader())) {
            String value = exchange.getRequest().getHeaders().getFirst(config.getStickyHeader());
            if (StringUtils.hasText(value)) {
                return new Identity(value, false);
            }
        }
        if (StringUtils.hasText(config.getStickyCookie())) {
            HttpCookie cookie = exchange.getRequest().getCookies().getFirst(config.getStickyCookie());
            if (cookie != null && StringUtils.hasText(cookie.getValue())) {
                return new Identity(cookie.getValue(), false);
            }
            if (config.isAssignStickyCookie()) {
                return new Identity(UUID.randomUUID().toString(), true);
            }
        }
        return new Identity(null, false);
    }

    private record Identity(String key, boolean assigned) {
    }

    public static class Config {

        private URI stableUri;
        private URI canaryUri;
        private String stickyHeader = "X-User-Id";
        private String stickyCookie = "statecraft_sticky";
        private boolean assignStickyCookie = true;

        public URI getStableUri() {
            return stableUri;
        }

        public void setStableUri(URI stableUri) {
            this.stableUri = stableUri;
        }

        public URI getCanaryUri() {
            return canaryUri;
        }

        public void setCanaryUri(URI canaryUri) {
            this.canaryUri = canaryUri;
        }

        public String getStickyHeader() {
            return stickyHeader;
        }

        public void setStickyHeader(String stickyHeader) {
            this.stickyHeader = stickyHeader;
        }

        public String getStickyCookie() {
            return stickyCookie;
        }

        public void setStickyCookie(String stickyCookie) {
            this.stickyCookie = stickyCookie;
        }

        public boolean isAssignStickyCookie() {
            return assignStickyCookie;
        }

        public void setAssignStickyCookie(boolean assignStickyCookie) {
            this.assignStickyCookie = assignStickyCookie;
        }
    }
}
