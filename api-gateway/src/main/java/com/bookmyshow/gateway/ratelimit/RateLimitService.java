package com.bookmyshow.gateway.ratelimit;

import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Service;
import reactor.core.publisher.Mono;

/**
 * Chooses the Redis-backed token bucket and degrades to the per-instance
 * in-memory bucket when Redis fails. If the fallback is disabled, requests are
 * allowed through (fail-open) so a rate-limit store outage does not take the
 * public API down; this mode is intended only for explicitly chosen profiles.
 */
@Service
public class RateLimitService {

    private static final Logger LOGGER = LoggerFactory.getLogger(RateLimitService.class);
    private static final long WARNING_INTERVAL_NANOS = TimeUnit.SECONDS.toNanos(30);

    private final RedisTokenBucketRateLimiter redisRateLimiter;
    private final InMemoryTokenBucketRateLimiter inMemoryRateLimiter;
    private final RateLimitProperties properties;
    private final AtomicLong lastWarningNanos = new AtomicLong(0);

    public RateLimitService(
            RedisTokenBucketRateLimiter redisRateLimiter,
            InMemoryTokenBucketRateLimiter inMemoryRateLimiter,
            RateLimitProperties properties) {
        this.redisRateLimiter = redisRateLimiter;
        this.inMemoryRateLimiter = inMemoryRateLimiter;
        this.properties = properties;
    }

    public Mono<RateLimitDecision> tryAcquire(RateLimitProperties.Rule rule, String bucketKey) {
        if (!properties.isEnabled()) {
            return Mono.just(RateLimitDecision.allow(rule.limit(), rule.limit() - 1L));
        }
        return redisRateLimiter.tryAcquire(bucketKey, rule.limit(), rule.windowSeconds())
                .switchIfEmpty(Mono.error(new IllegalStateException("Rate limiter returned no decision")))
                .onErrorResume(error -> fallback(rule, bucketKey, error));
    }

    private Mono<RateLimitDecision> fallback(
            RateLimitProperties.Rule rule, String bucketKey, Throwable error) {
        logThrottled(rule, error);
        if (!properties.isFallbackEnabled()) {
            return Mono.just(RateLimitDecision.allow(rule.limit(), 0));
        }
        return inMemoryRateLimiter.tryAcquire(bucketKey, rule.limit(), rule.windowSeconds())
                .onErrorResume(fallbackError -> Mono.just(RateLimitDecision.allow(rule.limit(), 0)));
    }

    private void logThrottled(RateLimitProperties.Rule rule, Throwable error) {
        long now = System.nanoTime();
        long previous = lastWarningNanos.get();
        if (now - previous >= WARNING_INTERVAL_NANOS && lastWarningNanos.compareAndSet(previous, now)) {
            LOGGER.warn("Redis rate limiter unavailable; using fallback policy rule={} fallbackEnabled={} error={}",
                    rule.id(), properties.isFallbackEnabled(), error.getClass().getSimpleName());
        }
    }
}
