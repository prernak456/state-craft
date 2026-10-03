package com.statecraft.controlplane;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.scheduling.annotation.EnableScheduling;

@SpringBootApplication
@EnableScheduling
public class ControlPlaneServiceApplication {

    public static void main(String[] args) {
        SpringApplication.run(ControlPlaneServiceApplication.class, args);
    }
}
