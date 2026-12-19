package com.bookmyshow.gateway.ratelimit;

/**
 * Outcome of one token-bucket acquisition attempt.
 */
public record RateLimitDecision(
        boolean allowed,
        long limit,
        long remaining,
        long retryAfterSeconds) {

    public static RateLimitDecision allow(long limit, long remaining) {
        long boundedRemaining = Math.max(0, Math.min(limit, remaining));
        return new RateLimitDecision(true, limit, boundedRemaining, 0);
    }

    public static RateLimitDecision deny(long limit, long retryAfterSeconds) {
        return new RateLimitDecision(false, limit, 0, Math.max(1, retryAfterSeconds));
    }
}
