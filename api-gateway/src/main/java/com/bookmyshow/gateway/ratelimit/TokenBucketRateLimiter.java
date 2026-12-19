package com.bookmyshow.gateway.ratelimit;

import reactor.core.publisher.Mono;

/**
 * A distributed or local token bucket. One token is consumed per request.
 */
public interface TokenBucketRateLimiter {

    Mono<RateLimitDecision> tryAcquire(String key, int limit, long windowSeconds);
}
