package com.bookmyshow.gateway.ratelimit;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import com.bookmyshow.gateway.config.GatewayProperties;
import com.bookmyshow.gateway.error.ApiErrorWriter;
import com.bookmyshow.gateway.filter.CorrelationIdFilter;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.net.InetSocketAddress;
import java.util.List;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.cloud.gateway.filter.GatewayFilterChain;
import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpStatus;
import org.springframework.mock.http.server.reactive.MockServerHttpRequest;
import org.springframework.mock.web.server.MockServerWebExchange;
import org.springframework.security.authentication.UsernamePasswordAuthenticationToken;
import org.springframework.security.core.authority.SimpleGrantedAuthority;
import org.springframework.security.core.context.ReactiveSecurityContextHolder;
import reactor.core.publisher.Mono;

class RateLimitFilterTest {

    private static final String CORRELATION_ID = "b0e7d5a1-1c2d-4e3f-9a8b-7c6d5e4f3a2b";

    private RateLimitProperties properties;
    private RateLimitProperties.Rule loginRule;
    private RateLimitProperties.Rule bookingRule;
    private RateLimitService rateLimitService;
    private ApiErrorWriter errorWriter;

    @BeforeEach
    void setUp() {
        properties = new RateLimitProperties();
        loginRule = new RateLimitProperties.Rule(
                "auth-login", List.of("POST"), "/api/v1/users/login", 5, 60,
                RateLimitProperties.KeyScope.IP);
        bookingRule = new RateLimitProperties.Rule(
                "booking", List.of("*"), "/api/v1/bookings/**", 30, 60,
                RateLimitProperties.KeyScope.AUTO);
        properties.setRules(List.of(loginRule, bookingRule));
        rateLimitService = mock(RateLimitService.class);
        errorWriter = new ApiErrorWriter(new ObjectMapper().findAndRegisterModules());
    }

    @Test
    void deniedRequestReturns429EnvelopeAndRateLimitHeaders() {
        when(rateLimitService.tryAcquire(eq(loginRule), anyString()))
                .thenReturn(Mono.just(RateLimitDecision.deny(5, 12)));
        RateLimitFilter filter = filter(false);

        MockServerWebExchange exchange = MockServerWebExchange.from(
                MockServerHttpRequest.post("/api/v1/users/login")
                        .remoteAddress(new InetSocketAddress("203.0.113.10", 40000))
                        .header("X-Forwarded-For", "198.51.100.7")
                        .build());
        exchange.getAttributes().put(CorrelationIdFilter.CORRELATION_ID_ATTR, CORRELATION_ID);
        AtomicBoolean chainCalled = new AtomicBoolean(false);
        GatewayFilterChain chain = ignored -> {
            chainCalled.set(true);
            return Mono.empty();
        };

        filter.filter(exchange, chain).block();

        assertThat(chainCalled).isFalse();
        assertThat(exchange.getResponse().getStatusCode()).isEqualTo(HttpStatus.TOO_MANY_REQUESTS);
        HttpHeaders headers = exchange.getResponse().getHeaders();
        assertThat(headers.getFirst(HttpHeaders.RETRY_AFTER)).isEqualTo("12");
        assertThat(headers.getFirst("X-RateLimit-Limit")).isEqualTo("5");
        assertThat(headers.getFirst("X-RateLimit-Remaining")).isEqualTo("0");
        assertThat(headers.getFirst("RateLimit-Policy")).isEqualTo("5;w=60");
        assertThat(headers.getFirst("X-RateLimit-Reset")).isNotBlank();
        String body = exchange.getResponse().getBodyAsString().block();
        assertThat(body)
                .contains("\"status\":429")
                .contains("\"code\":\"RATE_LIMIT_EXCEEDED\"")
                .contains("\"correlationId\":\"" + CORRELATION_ID + "\"")
                .contains("\"path\":\"/api/v1/users/login\"");
        // Untrusted X-Forwarded-For must not influence the IP-scoped bucket key.
        verify(rateLimitService).tryAcquire(loginRule, "ratelimit:auth-login:203.0.113.10");
    }

    @Test
    void allowedRequestContinuesWithRemainingHeaders() {
        when(rateLimitService.tryAcquire(eq(loginRule), anyString()))
                .thenReturn(Mono.just(RateLimitDecision.allow(5, 3)));
        RateLimitFilter filter = filter(false);

        MockServerWebExchange exchange = MockServerWebExchange.from(
                MockServerHttpRequest.post("/api/v1/users/login")
                        .remoteAddress(new InetSocketAddress("203.0.113.10", 40000))
                        .build());
        AtomicBoolean chainCalled = new AtomicBoolean(false);
        GatewayFilterChain chain = ignored -> {
            chainCalled.set(true);
            return Mono.empty();
        };

        filter.filter(exchange, chain).block();

        assertThat(chainCalled).isTrue();
        assertThat(exchange.getResponse().getHeaders().getFirst("X-RateLimit-Limit")).isEqualTo("5");
        assertThat(exchange.getResponse().getHeaders().getFirst("X-RateLimit-Remaining")).isEqualTo("3");
        assertThat(exchange.getResponse().getHeaders().getFirst(HttpHeaders.RETRY_AFTER)).isNull();
    }

    @Test
    void autoScopeUsesAuthenticatedSubjectInsteadOfClientIp() {
        AtomicReference<String> bucketKey = new AtomicReference<>();
        when(rateLimitService.tryAcquire(eq(bookingRule), anyString()))
                .thenAnswer(invocation -> {
                    bucketKey.set(invocation.getArgument(1));
                    return Mono.just(RateLimitDecision.allow(30, 29));
                });
        RateLimitFilter filter = filter(false);
        MockServerWebExchange exchange = MockServerWebExchange.from(
                MockServerHttpRequest.post("/api/v1/bookings")
                        .remoteAddress(new InetSocketAddress("203.0.113.10", 40000))
                        .build());
        UsernamePasswordAuthenticationToken authentication = new UsernamePasswordAuthenticationToken(
                "user-123", "n/a", List.of(new SimpleGrantedAuthority("ROLE_CUSTOMER")));

        filter.filter(exchange, ignored -> Mono.empty())
                .contextWrite(ReactiveSecurityContextHolder.withAuthentication(authentication))
                .block();

        assertThat(bucketKey.get()).isEqualTo("ratelimit:booking:user-123");
    }

    @Test
    void trustedForwardedHeaderIsUsedForAnonymousIpScope() {
        AtomicReference<String> bucketKey = new AtomicReference<>();
        when(rateLimitService.tryAcquire(eq(loginRule), anyString()))
                .thenAnswer(invocation -> {
                    bucketKey.set(invocation.getArgument(1));
                    return Mono.just(RateLimitDecision.allow(5, 4));
                });
        RateLimitFilter filter = filter(true);
        MockServerWebExchange exchange = MockServerWebExchange.from(
                MockServerHttpRequest.post("/api/v1/users/login")
                        .remoteAddress(new InetSocketAddress("10.0.0.5", 40000))
                        .header("X-Forwarded-For", "198.51.100.7, 10.0.0.5")
                        .build());

        filter.filter(exchange, ignored -> Mono.empty()).block();

        assertThat(bucketKey.get()).isEqualTo("ratelimit:auth-login:198.51.100.7");
    }

    @Test
    void preflightAndActuatorRequestsBypassRateLimiting() {
        RateLimitFilter filter = filter(false);
        AtomicBoolean chainCalled = new AtomicBoolean(false);
        GatewayFilterChain chain = ignored -> {
            chainCalled.set(true);
            return Mono.empty();
        };

        filter.filter(MockServerWebExchange.from(
                MockServerHttpRequest.options("/api/v1/users/login").build()), chain).block();
        filter.filter(MockServerWebExchange.from(
                MockServerHttpRequest.get("/actuator/health").build()), chain).block();

        assertThat(chainCalled).isTrue();
    }

    private RateLimitFilter filter(boolean trustForwardedHeaders) {
        return new RateLimitFilter(
                properties, rateLimitService, new GatewayProperties(trustForwardedHeaders), errorWriter);
    }
}
