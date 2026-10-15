package com.statecraft.common.messaging;

import java.io.IOException;
import java.io.InputStream;
import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;

/** Loads the Lua script that publishes a canary weight update atomically. */
public final class CanaryWeightScripts {

    private static final String PUBLISH_RESOURCE = "/redis/publish-canary-weight.lua";

    /** Keys: {version counter, current weight}. Args: {percent, reason, issuedAt, channel}. */
    public static String publish() {
        try (InputStream in = CanaryWeightScripts.class.getResourceAsStream(PUBLISH_RESOURCE)) {
            if (in == null) {
                throw new IllegalStateException("Missing classpath resource " + PUBLISH_RESOURCE);
            }
            return new String(in.readAllBytes(), StandardCharsets.UTF_8);
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    private CanaryWeightScripts() {
    }
}
