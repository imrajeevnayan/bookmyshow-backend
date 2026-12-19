package com.bookmyshow.gateway.ratelimit;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.util.List;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import reactor.core.publisher.Mono;

@ExtendWith(MockitoExtension.class)
class RateLimitServiceTest {

    @Mock
    private RedisTokenBucketRateLimiter redisRateLimiter;

    @Mock
    private InMemoryTokenBucketRateLimiter inMemoryRateLimiter;

    private RateLimitProperties properties;
    private RateLimitService service;
    private RateLimitProperties.Rule rule;

    @BeforeEach
    void setUp() {
        properties = new RateLimitProperties();
        properties.setEnabled(true);
        properties.setFallbackEnabled(true);
        service = new RateLimitService(redisRateLimiter, inMemoryRateLimiter, properties);
        rule = new RateLimitProperties.Rule(
                "booking", List.of("*"), "/api/v1/bookings/**", 30, 60,
                RateLimitProperties.KeyScope.AUTO);
    }

    @Test
    void usesRedisDecisionWhenAvailable() {
        when(redisRateLimiter.tryAcquire("ratelimit:booking:user-1", 30, 60))
                .thenReturn(Mono.just(RateLimitDecision.allow(30, 29)));

        RateLimitDecision decision = service.tryAcquire(rule, "ratelimit:booking:user-1").block();

        assertThat(decision).isNotNull();
        assertThat(decision.allowed()).isTrue();
        assertThat(decision.remaining()).isEqualTo(29);
        verify(inMemoryRateLimiter, never()).tryAcquire("ratelimit:booking:user-1", 30, 60);
    }

    @Test
    void fallsBackToInMemoryBucketWhenRedisFails() {
        when(redisRateLimiter.tryAcquire("ratelimit:booking:user-1", 30, 60))
                .thenReturn(Mono.error(new IllegalStateException("redis down")));
        when(inMemoryRateLimiter.tryAcquire("ratelimit:booking:user-1", 30, 60))
                .thenReturn(Mono.just(RateLimitDecision.deny(30, 7)));

        RateLimitDecision decision = service.tryAcquire(rule, "ratelimit:booking:user-1").block();

        assertThat(decision).isNotNull();
        assertThat(decision.allowed()).isFalse();
        assertThat(decision.retryAfterSeconds()).isEqualTo(7);
        verify(inMemoryRateLimiter).tryAcquire("ratelimit:booking:user-1", 30, 60);
    }

    @Test
    void failsOpenWhenRedisFailsAndFallbackIsDisabled() {
        properties.setFallbackEnabled(false);
        when(redisRateLimiter.tryAcquire("ratelimit:booking:user-1", 30, 60))
                .thenReturn(Mono.error(new IllegalStateException("redis down")));

        RateLimitDecision decision = service.tryAcquire(rule, "ratelimit:booking:user-1").block();

        assertThat(decision).isNotNull();
        assertThat(decision.allowed()).isTrue();
        verify(inMemoryRateLimiter, never()).tryAcquire("ratelimit:booking:user-1", 30, 60);
    }
}
