package com.bookmyshow.gateway;

import org.junit.jupiter.api.Test;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.web.server.LocalServerPort;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.test.web.reactive.server.WebTestClient;

/**
 * Verifies route-specific login throttling end-to-end through real HTTP with
 * Redis deliberately unavailable, exercising the in-memory fallback limiter.
 */
@SpringBootTest(
        webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT,
        properties = {
                "eureka.client.enabled=false",
                "spring.cloud.discovery.enabled=false",
                "management.tracing.enabled=false",
                "management.health.redis.enabled=false",
                "spring.data.redis.host=127.0.0.1",
                "spring.data.redis.port=1",
                "spring.data.redis.timeout=100ms",
                "spring.data.redis.connect-timeout=100ms",
                "app.rate-limit.enabled=true",
                "app.rate-limit.fallback-enabled=true"
        })
class GatewayRateLimitIntegrationTest {

    @LocalServerPort
    private int port;

    @Test
    void loginIsLimitedToFiveRequestsPerMinutePerIpUsingFallbackWhenRedisIsDown() {
        WebTestClient client = WebTestClient.bindToServer()
                .baseUrl("http://localhost:" + port)
                .build();

        for (int attempt = 1; attempt <= 5; attempt++) {
            client.post().uri("/api/v1/users/login")
                    .contentType(MediaType.APPLICATION_JSON)
                    .bodyValue("{}")
                    .exchange()
                    .expectStatus().isEqualTo(HttpStatus.SERVICE_UNAVAILABLE)
                    .expectHeader().valueEquals("X-RateLimit-Limit", "5")
                    .expectHeader().valueEquals("X-RateLimit-Remaining", Integer.toString(5 - attempt));
        }

        client.post().uri("/api/v1/users/login")
                .contentType(MediaType.APPLICATION_JSON)
                .bodyValue("{}")
                .exchange()
                .expectStatus().isEqualTo(HttpStatus.TOO_MANY_REQUESTS)
                .expectHeader().exists("Retry-After")
                .expectHeader().valueEquals("X-RateLimit-Limit", "5")
                .expectHeader().valueEquals("X-RateLimit-Remaining", "0")
                .expectHeader().valueEquals("RateLimit-Policy", "5;w=60")
                .expectBody()
                .jsonPath("$.status").isEqualTo(429)
                .jsonPath("$.code").isEqualTo("RATE_LIMIT_EXCEEDED")
                .jsonPath("$.path").isEqualTo("/api/v1/users/login")
                .jsonPath("$.correlationId").isNotEmpty();

        // Other routes use independent buckets (the general rule still allows the request through).
        client.get().uri("/api/v1/movies")
                .exchange()
                .expectStatus().isEqualTo(HttpStatus.SERVICE_UNAVAILABLE)
                .expectHeader().valueEquals("X-RateLimit-Limit", "300");
    }
}
