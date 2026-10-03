package com.statecraft.outboxrelay;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.scheduling.annotation.EnableScheduling;

@SpringBootApplication
@EnableScheduling
public class OutboxRelayServiceApplication {

    public static void main(String[] args) {
        SpringApplication.run(OutboxRelayServiceApplication.class, args);
    }
}
