package com.statecraft.gateway.routing;

import java.util.concurrent.ThreadLocalRandom;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

@Configuration
public class RoutingConfig {

    @Bean
    public RoutingDecider routingDecider() {
        return new RoutingDecider(() -> ThreadLocalRandom.current().nextInt(100));
    }
}
