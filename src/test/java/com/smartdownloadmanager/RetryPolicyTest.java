package com.smartdownloadmanager;

import java.time.Duration;

public final class RetryPolicyTest {
    public static void main(String[] args) {
        testFactories();
        testExponentialBackoff();
        testOverflowSafety();
        testRetryableStatusCodes();
        testValidation();
        System.out.println("PASS: All RetryPolicy tests passed");
    }

    private static void testFactories() {
        RetryPolicy defaultPolicy = RetryPolicy.defaultPolicy();
        assertEquals(3, defaultPolicy.maxRetries(), "defaultPolicy maxRetries");
        assertEquals(Duration.ofMillis(250), defaultPolicy.initialDelay(), "defaultPolicy initialDelay");
        assertEquals(2.0, defaultPolicy.backoffMultiplier(), "defaultPolicy backoffMultiplier");

        RetryPolicy noRetry = RetryPolicy.noRetry();
        assertEquals(0, noRetry.maxRetries(), "noRetry maxRetries");
        assertEquals(Duration.ZERO, noRetry.initialDelay(), "noRetry initialDelay");
        assertEquals(1.0, noRetry.backoffMultiplier(), "noRetry backoffMultiplier");
        System.out.println("PASS: factories");
    }

    private static void testExponentialBackoff() {
        RetryPolicy policy = RetryPolicy.defaultPolicy();
        assertEquals(Duration.ofMillis(250), policy.delayForAttempt(1), "attempt 1 delay");
        assertEquals(Duration.ofMillis(500), policy.delayForAttempt(2), "attempt 2 delay");
        assertEquals(Duration.ofMillis(1000), policy.delayForAttempt(3), "attempt 3 delay");

        assertThrows(IllegalArgumentException.class, () -> policy.delayForAttempt(0), "attempt 0");
        assertThrows(IllegalArgumentException.class, () -> policy.delayForAttempt(-1), "negative attempt");

        RetryPolicy noRetry = RetryPolicy.noRetry();
        assertEquals(Duration.ZERO, noRetry.delayForAttempt(1), "noRetry delay");
        System.out.println("PASS: exponential backoff");
    }

    private static void testOverflowSafety() {
        RetryPolicy policy = RetryPolicy.defaultPolicy();
        Duration hugeDelay = policy.delayForAttempt(1000);
        assertTrue(!hugeDelay.isNegative(), "delayForAttempt(1000) must not be negative");
        assertTrue(hugeDelay.compareTo(Duration.ofMillis(1000)) > 0, "delayForAttempt(1000) must exceed 1000ms");

        Duration maxIntDelay = policy.delayForAttempt(Integer.MAX_VALUE);
        assertTrue(!maxIntDelay.isNegative(), "delayForAttempt(MAX_VALUE) must not be negative");
        System.out.println("PASS: overflow safety");
    }

    private static void testRetryableStatusCodes() {
        RetryPolicy policy = RetryPolicy.defaultPolicy();
        for (int code : new int[] { 408, 429, 500, 502, 503, 504 }) {
            assertTrue(policy.isRetryableStatus(code), "status " + code + " should be retryable");
        }
        for (int code : new int[] { 200, 206, 400, 401, 403, 404, 416 }) {
            assertTrue(!policy.isRetryableStatus(code), "status " + code + " should not be retryable");
        }
        System.out.println("PASS: retryable status codes");
    }

    private static void testValidation() {
        assertThrows(IllegalArgumentException.class,
                () -> new RetryPolicy(-1, Duration.ofMillis(100), 2.0), "negative maxRetries");
        assertThrows(NullPointerException.class,
                () -> new RetryPolicy(1, null, 2.0), "null initialDelay");
        assertThrows(IllegalArgumentException.class,
                () -> new RetryPolicy(1, Duration.ofMillis(-1), 2.0), "negative initialDelay");
        assertThrows(IllegalArgumentException.class,
                () -> new RetryPolicy(1, Duration.ofMillis(100), 0.5), "backoffMultiplier < 1.0");
        assertThrows(IllegalArgumentException.class,
                () -> new RetryPolicy(1, Duration.ofMillis(100), Double.NaN), "backoffMultiplier NaN");
        assertThrows(IllegalArgumentException.class,
                () -> new RetryPolicy(1, Duration.ofMillis(100), Double.POSITIVE_INFINITY), "backoffMultiplier Infinity");
        assertThrows(IllegalArgumentException.class,
                () -> new RetryPolicy(1, Duration.ofMillis(100), Double.NEGATIVE_INFINITY), "backoffMultiplier -Infinity");
        System.out.println("PASS: constructor validation");
    }

    private static void assertTrue(boolean condition, String message) {
        if (!condition) {
            throw new AssertionError("Assertion failed: " + message);
        }
    }

    private static void assertEquals(Object expected, Object actual, String message) {
        if (!expected.equals(actual)) {
            throw new AssertionError(message + " expected=" + expected + " actual=" + actual);
        }
    }

    private static void assertThrows(Class<? extends Throwable> expectedType, Runnable action, String message) {
        try {
            action.run();
        } catch (Throwable ex) {
            if (expectedType.isInstance(ex)) {
                return;
            }
            throw new AssertionError(message + " expected=" + expectedType.getName() + " actual=" + ex.getClass().getName(), ex);
        }
        throw new AssertionError(message + " expected exception " + expectedType.getName() + " but nothing was thrown");
    }
}
