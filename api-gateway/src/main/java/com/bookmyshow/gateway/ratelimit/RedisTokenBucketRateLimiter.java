package com.bookmyshow.gateway.ratelimit;

import java.util.List;
import java.util.Locale;
import org.springframework.data.redis.core.ReactiveStringRedisTemplate;
import org.springframework.data.redis.core.script.DefaultRedisScript;
import org.springframework.stereotype.Component;
import reactor.core.publisher.Mono;

/**
 * Atomic token bucket evaluated inside Redis so all Gateway instances share
 * the same counters and use Redis server time instead of local clocks.
 *
 * <p>KEYS[1] bucket key. ARGV: capacity, refill tokens per millisecond, TTL ms.
 * Returns {allowed (1/0), remaining tokens, retry-after milliseconds}.</p>
 */
@Component
public class RedisTokenBucketRateLimiter implements TokenBucketRateLimiter {

    private static final String SCRIPT = """
            local key = KEYS[1]
            local capacity = tonumber(ARGV[1])
            local refill_per_ms = tonumber(ARGV[2])
            local ttl_ms = tonumber(ARGV[3])

            local redis_time = redis.call('TIME')
            local now_ms = tonumber(redis_time[1]) * 1000 + math.floor(tonumber(redis_time[2]) / 1000)

            local state = redis.call('HMGET', key, 'tokens', 'ts')
            local tokens = tonumber(state[1])
            local last_ms = tonumber(state[2])
            if tokens == nil or last_ms == nil then
              tokens = capacity
              last_ms = now_ms
            end
            if now_ms > last_ms then
              tokens = math.min(capacity, tokens + (now_ms - last_ms) * refill_per_ms)
            end
            last_ms = now_ms

            local allowed = 0
            if tokens >= 1 then
              tokens = tokens - 1
              allowed = 1
            end

            local retry_ms = 0
            if allowed == 0 then
              retry_ms = math.ceil((1 - tokens) / refill_per_ms)
            end

            local remaining = math.floor(tokens)
            if remaining < 0 then
              remaining = 0
            end

            redis.call('HSET', key, 'tokens', tostring(tokens), 'ts', tostring(last_ms))
            redis.call('PEXPIRE', key, ttl_ms)
            return {allowed, remaining, retry_ms}
            """;

    private static final DefaultRedisScript<List> REDIS_SCRIPT =
            new DefaultRedisScript<>(SCRIPT, List.class);

    private final ReactiveStringRedisTemplate redisTemplate;

    public RedisTokenBucketRateLimiter(ReactiveStringRedisTemplate redisTemplate) {
        this.redisTemplate = redisTemplate;
    }

    @Override
    public Mono<RateLimitDecision> tryAcquire(String key, int limit, long windowSeconds) {
        long windowMillis = Math.max(1L, windowSeconds * 1000L);
        double refillPerMillis = (double) limit / (double) windowMillis;
        long ttlMillis = Math.max(1000L, windowMillis + 1000L);

        List<String> keys = List.of(key);
        List<String> args = List.of(
                Integer.toString(limit),
                String.format(Locale.ROOT, "%.12f", refillPerMillis),
                Long.toString(ttlMillis));

        return redisTemplate.execute(REDIS_SCRIPT, keys, args)
                .next()
                .map(values -> toDecision(values, limit))
                .switchIfEmpty(Mono.error(new IllegalStateException("Empty rate limiter script result")));
    }

    private static RateLimitDecision toDecision(List<?> values, int limit) {
        if (values == null || values.size() < 3) {
            throw new IllegalStateException("Unexpected rate limiter script result");
        }
        boolean allowed = asLong(values.get(0)) == 1L;
        long remaining = Math.max(0L, asLong(values.get(1)));
        long retryMillis = Math.max(0L, asLong(values.get(2)));
        if (allowed) {
            return RateLimitDecision.allow(limit, remaining);
        }
        long retrySeconds = Math.max(1L, (retryMillis + 999L) / 1000L);
        return RateLimitDecision.deny(limit, retrySeconds);
    }

    private static long asLong(Object value) {
        if (value instanceof Number number) {
            return number.longValue();
        }
        if (value instanceof byte[] bytes) {
            return Long.parseLong(new String(bytes, java.nio.charset.StandardCharsets.UTF_8));
        }
        return Long.parseLong(value.toString());
    }
}
