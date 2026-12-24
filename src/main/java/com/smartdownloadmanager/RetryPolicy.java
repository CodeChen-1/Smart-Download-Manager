package com.smartdownloadmanager;

import java.time.Duration;
import java.util.Objects;

public record RetryPolicy(int maxRetries, Duration initialDelay, double backoffMultiplier) {
    private static final Duration MAX_DELAY = Duration.ofMillis(Long.MAX_VALUE);

    public RetryPolicy {
        if (maxRetries < 0) {
            throw new IllegalArgumentException("Max retries must be non-negative");
        }
        Objects.requireNonNull(initialDelay, "Initial delay must not be null");
        if (initialDelay.isNegative()) {
            throw new IllegalArgumentException("Initial delay must not be negative");
        }
        if (!Double.isFinite(backoffMultiplier) || backoffMultiplier < 1.0) {
            throw new IllegalArgumentException("Backoff multiplier must be finite and at least 1.0");
        }
    }

    public static RetryPolicy defaultPolicy() {
        return new RetryPolicy(3, Duration.ofMillis(250), 2.0);
    }

    public static RetryPolicy noRetry() {
        return new RetryPolicy(0, Duration.ZERO, 1.0);
    }

    public Duration delayForAttempt(int retryAttempt) {
        if (retryAttempt < 1) {
            throw new IllegalArgumentException("Retry attempt must be at least 1");
        }
        if (initialDelay.isZero()) {
            return Duration.ZERO;
        }
        double factor = Math.pow(backoffMultiplier, retryAttempt - 1);
        if (!Double.isFinite(factor)) {
            return MAX_DELAY;
        }
        double baseMillis = initialDelay.getSeconds() * 1000.0 + initialDelay.getNano() / 1_000_000.0;
        double scaledMillis = baseMillis * factor;
        if (!Double.isFinite(scaledMillis) || scaledMillis >= Long.MAX_VALUE) {
            return MAX_DELAY;
        }
        return Duration.ofMillis(Math.round(scaledMillis));
    }

    public boolean isRetryableStatus(int statusCode) {
        return statusCode == 408 || statusCode == 429 || (statusCode >= 500 && statusCode < 600);
    }
}
