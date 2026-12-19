package com.bookmyshow.gateway.ratelimit;

import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import org.springframework.stereotype.Component;
import reactor.core.publisher.Mono;

/**
 * Local token-bucket fallback used only while Redis is unavailable (or when
 * Redis rate limiting is explicitly disabled in non-production profiles).
 * Counters are per Gateway instance, so the cluster-wide limit is approximate
 * during a Redis incident.
 */
@Component
public class InMemoryTokenBucketRateLimiter implements TokenBucketRateLimiter {

    private static final int CLEANUP_SCAN_INTERVAL = 2048;
    private static final int CLEANUP_THRESHOLD = 10_000;
    private static final long MIN_IDLE_RETENTION_NANOS = TimeUnit.SECONDS.toNanos(60);

    private final ConcurrentHashMap<String, Bucket> buckets = new ConcurrentHashMap<>();
    private final AtomicLong operations = new AtomicLong();

    @Override
    public Mono<RateLimitDecision> tryAcquire(String key, int limit, long windowSeconds) {
        long windowNanos = Math.max(1L, TimeUnit.SECONDS.toNanos(windowSeconds));
        long now = System.nanoTime();
        boolean[] allowed = new boolean[1];
        long[] retryAfterSeconds = new long[1];
        long[] remaining = new long[1];

        buckets.compute(key, (ignored, existing) -> {
            Bucket current = existing != null ? existing : new Bucket(limit, now);
            current.refill(now, limit, windowNanos);
            current.lastAccessNanos = now;
            if (current.tokens >= 1.0d) {
                current.tokens -= 1.0d;
                allowed[0] = true;
            } else {
                double deficit = 1.0d - current.tokens;
                double refillPerNano = (double) limit / (double) windowNanos;
                long retryNanos = (long) Math.ceil(deficit / refillPerNano);
                retryAfterSeconds[0] = Math.max(1L, (retryNanos + 999_999_999L) / 1_000_000_000L);
            }
            remaining[0] = Math.max(0L, (long) Math.floor(current.tokens));
            return current;
        });

        cleanupIfNeeded(now, windowNanos);
        if (allowed[0]) {
            return Mono.just(RateLimitDecision.allow(limit, remaining[0]));
        }
        return Mono.just(RateLimitDecision.deny(limit, retryAfterSeconds[0]));
    }

    private void cleanupIfNeeded(long now, long windowNanos) {
        if (buckets.size() <= CLEANUP_THRESHOLD
                || operations.incrementAndGet() % CLEANUP_SCAN_INTERVAL != 0) {
            return;
        }
        long idleRetentionNanos = Math.max(windowNanos * 2L, MIN_IDLE_RETENTION_NANOS);
        buckets.entrySet().removeIf(entry -> now - entry.getValue().lastAccessNanos > idleRetentionNanos);
    }

    private static final class Bucket {
        private double tokens;
        private long lastRefillNanos;
        private long lastAccessNanos;

        private Bucket(int capacity, long now) {
            this.tokens = capacity;
            this.lastRefillNanos = now;
            this.lastAccessNanos = now;
        }

        private void refill(long now, int capacity, long windowNanos) {
            if (now <= lastRefillNanos) {
                return;
            }
            long elapsed = now - lastRefillNanos;
            double refillPerNano = (double) capacity / (double) windowNanos;
            tokens = Math.min(capacity, tokens + elapsed * refillPerNano);
            lastRefillNanos = now;
        }
    }
}
