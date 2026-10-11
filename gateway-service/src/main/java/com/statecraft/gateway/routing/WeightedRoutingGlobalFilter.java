package com.statecraft.gateway.routing;

import java.net.URI;
import java.util.concurrent.ThreadLocalRandom;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.cloud.gateway.filter.GatewayFilterChain;
import org.springframework.cloud.gateway.filter.GlobalFilter;
import org.springframework.cloud.gateway.route.Route;
import org.springframework.core.Ordered;
import org.springframework.stereotype.Component;
import org.springframework.web.server.ServerWebExchange;
import org.springframework.web.util.UriComponentsBuilder;
import reactor.core.publisher.Mono;

import static org.springframework.cloud.gateway.support.ServerWebExchangeUtils.GATEWAY_REQUEST_URL_ATTR;
import static org.springframework.cloud.gateway.support.ServerWebExchangeUtils.GATEWAY_ROUTE_ATTR;

/**
 * Dynamically rewrites the upstream target for the "workload-weighted" route on every request.
 * <p>
 * Spring Cloud Gateway resolves a route's target URL in {@code RouteToRequestUrlFilter} (order
 * 10000) and consumes it in {@code NettyRoutingFilter} (order {@code Integer.MAX_VALUE}). This
 * filter runs in between (order 10001), reads the live canary weight from
 * {@link CanaryWeightHolder} — which is only ever mutated by a Redis Pub/Sub subscriber, never by
 * a request thread — and overwrites the resolved URL's host/port with either the stable or the
 * canary workload target. No route reload or gateway restart is needed when the weight changes.
 */
@Component
public class WeightedRoutingGlobalFilter implements GlobalFilter, Ordered {

    private static final Logger log = LoggerFactory.getLogger(WeightedRoutingGlobalFilter.class);
    private static final String TARGET_ROUTE_ID = "workload-weighted";

    private final CanaryWeightHolder weightHolder;
    private final URI stableUri;
    private final URI canaryUri;

    public WeightedRoutingGlobalFilter(
            CanaryWeightHolder weightHolder,
            @Value("${statecraft.workload.stable-uri}") URI stableUri,
            @Value("${statecraft.workload.canary-uri}") URI canaryUri) {
        this.weightHolder = weightHolder;
        this.stableUri = stableUri;
        this.canaryUri = canaryUri;
    }

    @Override
    public Mono<Void> filter(ServerWebExchange exchange, GatewayFilterChain chain) {
        Route route = exchange.getAttribute(GATEWAY_ROUTE_ATTR);
        if (route == null || !TARGET_ROUTE_ID.equals(route.getId())) {
            return chain.filter(exchange);
        }

        int weightPercent = weightHolder.getWeight();
        boolean sendToCanary = ThreadLocalRandom.current().nextInt(100) < weightPercent;
        URI target = sendToCanary ? canaryUri : stableUri;

        URI resolvedRequestUrl = exchange.getAttribute(GATEWAY_REQUEST_URL_ATTR);
        URI rewritten = UriComponentsBuilder.fromUri(resolvedRequestUrl != null ? resolvedRequestUrl : target)
                .scheme(target.getScheme())
                .host(target.getHost())
                .port(target.getPort())
                .build(true)
                .toUri();

        exchange.getAttributes().put(GATEWAY_REQUEST_URL_ATTR, rewritten);
        exchange.getResponse().getHeaders().add("X-Statecraft-Routed-To", sendToCanary ? "canary" : "stable");

        log.debug("weight={}% -> routed to {} ({})", weightPercent, sendToCanary ? "canary" : "stable", rewritten);
        return chain.filter(exchange);
    }

    @Override
    public int getOrder() {
        return 10_001;
    }
}
