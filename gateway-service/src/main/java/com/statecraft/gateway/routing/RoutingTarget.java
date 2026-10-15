package com.statecraft.gateway.routing;

public enum RoutingTarget {
    STABLE,
    CANARY;

    public String label() {
        return name().toLowerCase();
    }
}
