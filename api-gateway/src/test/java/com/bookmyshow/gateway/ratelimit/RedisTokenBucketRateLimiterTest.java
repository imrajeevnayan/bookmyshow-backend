package com.bookmyshow.gateway.ratelimit;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.util.List;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.data.redis.core.ReactiveStringRedisTemplate;
import org.springframework.data.redis.core.script.RedisScript;
import reactor.core.publisher.Flux;

class RedisTokenBucketRateLimiterTest {

    private static final String KEY = "ratelimit:auth-login:203.0.113.10";
    private static final List<String> KEYS = List.of(KEY);
    private static final List<String> ARGS = List.of("5", "0.000083333333", "61000");

    private ReactiveStringRedisTemplate redisTemplate;
    private RedisTokenBucketRateLimiter rateLimiter;

    @BeforeEach
    void setUp() {
        redisTemplate = mock(ReactiveStringRedisTemplate.class);
        rateLimiter = new RedisTokenBucketRateLimiter(redisTemplate);
    }

    @Test
    void parsesAllowedScriptResultAndPassesExpectedBucketArguments() {
        List<?> scriptResult = List.of("1", "4", "0");
        when(redisTemplate.execute(anyScript(), eq(KEYS), eq(ARGS))).thenReturn(Flux.just(scriptResult));

        RateLimitDecision decision = rateLimiter.tryAcquire(KEY, 5, 60).block();

        assertThat(decision).isNotNull();
        assertThat(decision.allowed()).isTrue();
        assertThat(decision.limit()).isEqualTo(5);
        assertThat(decision.remaining()).isEqualTo(4);
        assertThat(decision.retryAfterSeconds()).isZero();
        verify(redisTemplate).execute(anyScript(), eq(KEYS), eq(ARGS));
    }

    @Test
    void parsesDeniedScriptResultAndRoundsRetryAfterUpToSeconds() {
        when(redisTemplate.execute(anyScript(), eq(KEYS), eq(ARGS)))
                .thenReturn(Flux.just(List.of(0L, 0L, 2001L)));

        RateLimitDecision decision = rateLimiter.tryAcquire(KEY, 5, 60).block();

        assertThat(decision).isNotNull();
        assertThat(decision.allowed()).isFalse();
        assertThat(decision.remaining()).isZero();
        assertThat(decision.retryAfterSeconds()).isEqualTo(3);
    }

    @Test
    void emptyRedisResponseIsAnErrorSoServiceCanFallBack() {
        when(redisTemplate.execute(anyScript(), eq(KEYS), eq(ARGS))).thenReturn(Flux.empty());

        org.assertj.core.api.Assertions.assertThatThrownBy(
                        () -> rateLimiter.tryAcquire(KEY, 5, 60).block())
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("Empty rate limiter script result");
    }

    @SuppressWarnings("unchecked")
    private static RedisScript<List> anyScript() {
        return any(RedisScript.class);
    }
}
