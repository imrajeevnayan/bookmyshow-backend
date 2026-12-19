package com.bookmyshow.gateway.filter;

import static org.assertj.core.api.Assertions.assertThat;

import com.bookmyshow.gateway.config.GatewayProperties;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.jupiter.api.Test;
import org.springframework.http.HttpHeaders;
import org.springframework.mock.http.server.reactive.MockServerHttpRequest;
import org.springframework.mock.web.server.MockServerWebExchange;
import org.springframework.web.server.ServerWebExchange;
import org.springframework.web.server.WebFilterChain;
import reactor.core.publisher.Mono;

class IdentityHeaderSanitizingFilterTest {

    @Test
    void stripsSpoofedIdentityInternalForwardingAndHopByHopHeadersByDefault() {
        MockServerHttpRequest request = MockServerHttpRequest.post("/api/v1/bookings")
                .header("Authorization", "Bearer token")
                .header("X-Correlation-Id", "b0e7d5a1-1c2d-4e3f-9a8b-7c6d5e4f3a2b")
                .header("X-User-Id", "forged-user")
                .header("X-Actor-Id", "forged-actor")
                .header("X-Internal-Token", "forged")
                .header("X-Forwarded-For", "198.51.100.7")
                .header("Forwarded", "for=198.51.100.7")
                .header("X-Real-IP", "198.51.100.7")
                .header("Connection", "keep-alive")
                .header("X-Custom", "kept")
                .build();
        AtomicReference<ServerWebExchange> forwarded = new AtomicReference<>();
        WebFilterChain chain = exchange -> {
            forwarded.set(exchange);
            return Mono.empty();
        };

        new IdentityHeaderSanitizingFilter(new GatewayProperties(false))
                .filter(MockServerWebExchange.from(request), chain)
                .block();

        HttpHeaders headers = forwarded.get().getRequest().getHeaders();
        assertThat(headers.getFirst("Authorization")).isEqualTo("Bearer token");
        assertThat(headers.getFirst("X-Correlation-Id")).isEqualTo("b0e7d5a1-1c2d-4e3f-9a8b-7c6d5e4f3a2b");
        assertThat(headers.getFirst("X-Custom")).isEqualTo("kept");
        assertThat(headers.containsKey("X-User-Id")).isFalse();
        assertThat(headers.containsKey("X-Actor-Id")).isFalse();
        assertThat(headers.containsKey("X-Internal-Token")).isFalse();
        assertThat(headers.containsKey("X-Forwarded-For")).isFalse();
        assertThat(headers.containsKey("Forwarded")).isFalse();
        assertThat(headers.containsKey("X-Real-IP")).isFalse();
        assertThat(headers.containsKey("Connection")).isFalse();
    }

    @Test
    void keepsForwardingHeadersOnlyWhenIngressIsExplicitlyTrusted() {
        MockServerHttpRequest request = MockServerHttpRequest.get("/api/v1/movies")
                .header("X-Forwarded-For", "198.51.100.7")
                .header("Forwarded", "for=198.51.100.7")
                .header("X-User-Id", "forged-user")
                .header("X-Forwarded-User", "forged-user")
                .build();
        AtomicReference<ServerWebExchange> forwarded = new AtomicReference<>();
        WebFilterChain chain = exchange -> {
            forwarded.set(exchange);
            return Mono.empty();
        };

        new IdentityHeaderSanitizingFilter(new GatewayProperties(true))
                .filter(MockServerWebExchange.from(request), chain)
                .block();

        HttpHeaders headers = forwarded.get().getRequest().getHeaders();
        assertThat(headers.getFirst("X-Forwarded-For")).isEqualTo("198.51.100.7");
        assertThat(headers.getFirst("Forwarded")).isEqualTo("for=198.51.100.7");
        assertThat(headers.containsKey("X-User-Id")).isFalse();
        assertThat(headers.containsKey("X-Forwarded-User")).isFalse();
    }
}
