package com.bookmyshow.gateway.ratelimit;

import static org.assertj.core.api.Assertions.assertThat;

import org.junit.jupiter.api.Test;

class InMemoryTokenBucketRateLimiterTest {

    private final InMemoryTokenBucketRateLimiter rateLimiter = new InMemoryTokenBucketRateLimiter();

    @Test
    void allowsBurstUpToLimitThenDeniesUntilRefill() throws InterruptedException {
        RateLimitDecision first = rateLimiter.tryAcquire("rule:client-a", 2, 1).block();
        RateLimitDecision second = rateLimiter.tryAcquire("rule:client-a", 2, 1).block();
        RateLimitDecision third = rateLimiter.tryAcquire("rule:client-a", 2, 1).block();

        assertThat(first).isNotNull();
        assertThat(first.allowed()).isTrue();
        assertThat(first.remaining()).isEqualTo(1);
        assertThat(second).isNotNull();
        assertThat(second.allowed()).isTrue();
        assertThat(second.remaining()).isZero();
        assertThat(third).isNotNull();
        assertThat(third.allowed()).isFalse();
        assertThat(third.remaining()).isZero();
        assertThat(third.retryAfterSeconds()).isBetween(1L, 1L);

        Thread.sleep(1_100L);
        RateLimitDecision afterRefill = rateLimiter.tryAcquire("rule:client-a", 2, 1).block();
        assertThat(afterRefill).isNotNull();
        assertThat(afterRefill.allowed()).isTrue();
    }

    @Test
    void keysAreIndependent() {
        assertThat(rateLimiter.tryAcquire("rule:client-a", 1, 60).block().allowed()).isTrue();
        assertThat(rateLimiter.tryAcquire("rule:client-a", 1, 60).block().allowed()).isFalse();
        assertThat(rateLimiter.tryAcquire("rule:client-b", 1, 60).block().allowed()).isTrue();
    }
}
