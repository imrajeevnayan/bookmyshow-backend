package com.bookmyshow.gateway;

import static org.assertj.core.api.Assertions.assertThat;

import com.bookmyshow.gateway.config.CorsProperties;
import com.bookmyshow.gateway.config.GatewayProperties;
import java.time.Instant;
import java.util.List;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.context.TestConfiguration;
import org.springframework.boot.test.web.server.LocalServerPort;
import org.springframework.cloud.gateway.route.Route;
import org.springframework.cloud.gateway.route.RouteLocator;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Import;
import org.springframework.context.annotation.Primary;
import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.security.oauth2.jwt.Jwt;
import org.springframework.security.oauth2.jwt.ReactiveJwtDecoder;
import org.springframework.security.oauth2.server.resource.InvalidBearerTokenException;
import org.springframework.test.web.reactive.server.WebTestClient;
import reactor.core.publisher.Mono;

@SpringBootTest(
        webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT,
        properties = {
                "eureka.client.enabled=false",
                "spring.cloud.discovery.enabled=false",
                "app.rate-limit.enabled=false",
                "management.tracing.enabled=false",
                "management.health.redis.enabled=false"
        })
@Import(GatewaySecurityIntegrationTest.StubJwtDecoderConfiguration.class)
class GatewaySecurityIntegrationTest {

    private static final String CORRELATION_ID = "b0e7d5a1-1c2d-4e3f-9a8b-7c6d5e4f3a2b";

    @LocalServerPort
    private int port;

    private WebTestClient webTestClient;

    @Autowired
    private CorsProperties corsProperties;

    @Autowired
    private GatewayProperties gatewayProperties;

    @Autowired
    private RouteLocator routeLocator;

    @BeforeEach
    void setUp() {
        // Real HTTP through the embedded Netty server so filters, CORS and error
        // handling behave exactly as they do outside the test harness.
        webTestClient = WebTestClient.bindToServer()
                .baseUrl("http://localhost:" + port)
                .build();
    }

    @Test
    void corsAndGatewayPropertiesAreBoundFromConfiguration() {
        assertThat(corsProperties.allowedOrigins())
                .containsExactly("http://localhost:3000", "http://localhost:5173");
        assertThat(corsProperties.allowedMethods()).contains("GET", "POST", "OPTIONS");
        assertThat(gatewayProperties.trustForwardedHeaders()).isFalse();
    }

    @Test
    void healthEndpointIsPublic() {
        webTestClient.get().uri("/actuator/health")
                .exchange()
                .expectStatus().isOk()
                .expectBody()
                .jsonPath("$.status").isEqualTo("UP");
    }

    @Test
    void protectedEndpointWithoutTokenReturnsStandard401Envelope() {
        webTestClient.get().uri("/api/v1/users/me")
                .header("X-Correlation-Id", CORRELATION_ID)
                .exchange()
                .expectStatus().isUnauthorized()
                .expectHeader().valueEquals(HttpHeaders.WWW_AUTHENTICATE, "Bearer")
                .expectHeader().valueEquals("X-Correlation-Id", CORRELATION_ID)
                .expectBody()
                .jsonPath("$.status").isEqualTo(401)
                .jsonPath("$.code").isEqualTo("UNAUTHENTICATED")
                .jsonPath("$.correlationId").isEqualTo(CORRELATION_ID)
                .jsonPath("$.path").isEqualTo("/api/v1/users/me")
                .jsonPath("$.timestamp").exists();
    }

    @Test
    void invalidBearerTokenReturnsStandard401EnvelopeWithGeneratedCorrelationId() {
        webTestClient.get().uri("/api/v1/bookings")
                .header(HttpHeaders.AUTHORIZATION, "Bearer invalid-token")
                .exchange()
                .expectStatus().isUnauthorized()
                .expectHeader().exists("X-Correlation-Id")
                .expectBody()
                .jsonPath("$.status").isEqualTo(401)
                .jsonPath("$.code").isEqualTo("UNAUTHENTICATED");
    }

    @Test
    void logoutRequiresAuthentication() {
        webTestClient.post().uri("/api/v1/users/logout")
                .exchange()
                .expectStatus().isUnauthorized()
                .expectBody()
                .jsonPath("$.code").isEqualTo("UNAUTHENTICATED");
    }

    @Test
    void customerRoleCannotCallAdminWriteRoute() {
        webTestClient.post().uri("/api/v1/movies")
                .header(HttpHeaders.AUTHORIZATION, "Bearer customer-token")
                .contentType(MediaType.APPLICATION_JSON)
                .bodyValue("{}")
                .exchange()
                .expectStatus().isForbidden()
                .expectBody()
                .jsonPath("$.status").isEqualTo(403)
                .jsonPath("$.code").isEqualTo("ACCESS_DENIED")
                .jsonPath("$.path").isEqualTo("/api/v1/movies");
    }

    @Test
    void adminRoleIsAllowedPastSecurityButUnavailableDownstreamReturns503Envelope() {
        webTestClient.post().uri("/api/v1/movies")
                .header(HttpHeaders.AUTHORIZATION, "Bearer admin-token")
                .contentType(MediaType.APPLICATION_JSON)
                .bodyValue("{}")
                .exchange()
                .expectStatus().isEqualTo(HttpStatus.SERVICE_UNAVAILABLE)
                .expectBody()
                .jsonPath("$.status").isEqualTo(503)
                .jsonPath("$.code").isEqualTo("DEPENDENCY_UNAVAILABLE");
    }

    @Test
    void publicReadEndpointDoesNotRequireAuthentication() {
        webTestClient.get().uri("/api/v1/movies")
                .exchange()
                .expectStatus().isEqualTo(HttpStatus.SERVICE_UNAVAILABLE)
                .expectBody()
                .jsonPath("$.code").isEqualTo("DEPENDENCY_UNAVAILABLE");
    }

    @Test
    void publicLoginEndpointDoesNotRequireAuthentication() {
        webTestClient.post().uri("/api/v1/users/login")
                .contentType(MediaType.APPLICATION_JSON)
                .bodyValue("{}")
                .exchange()
                .expectStatus().isEqualTo(HttpStatus.SERVICE_UNAVAILABLE)
                .expectBody()
                .jsonPath("$.code").isEqualTo("DEPENDENCY_UNAVAILABLE");
    }

    @Test
    void internalPathsAreDeniedEvenForAdminToken() {
        webTestClient.get().uri("/internal/v1/users/user-1/contact")
                .header(HttpHeaders.AUTHORIZATION, "Bearer admin-token")
                .exchange()
                .expectStatus().isForbidden()
                .expectBody()
                .jsonPath("$.status").isEqualTo(403)
                .jsonPath("$.code").isEqualTo("ACCESS_DENIED");
    }

    @Test
    void nonHealthActuatorEndpointsAreNotPublic() {
        webTestClient.get().uri("/actuator/gateway/routes")
                .header(HttpHeaders.AUTHORIZATION, "Bearer admin-token")
                .exchange()
                .expectStatus().isForbidden()
                .expectBody()
                .jsonPath("$.code").isEqualTo("ACCESS_DENIED");
    }

    @Test
    void corsPreflightFromConfiguredOriginIsAllowedWithoutJwt() {
        webTestClient.options().uri("/api/v1/movies")
                .header(HttpHeaders.ORIGIN, "http://localhost:3000")
                .header(HttpHeaders.ACCESS_CONTROL_REQUEST_METHOD, "GET")
                .exchange()
                .expectStatus().isOk()
                .expectHeader().valueEquals(HttpHeaders.ACCESS_CONTROL_ALLOW_ORIGIN, "http://localhost:3000");
    }

    @Test
    void paymentWebhookIsPublicAndRoutedToPaymentService() {
        assertThat(webTestClient.post().uri("/api/v1/payments/webhooks")
                .contentType(MediaType.APPLICATION_JSON)
                .bodyValue("{}")
                .exchange()
                .returnResult(String.class)
                .getStatus())
                .isEqualTo(HttpStatus.SERVICE_UNAVAILABLE);
    }

    @Test
    void configuredRoutesTargetServicesViaLoadBalancingAndNeverInternalPaths() {
        List<Route> routes = routeLocator.getRoutes().collectList().block();

        assertThat(routes).isNotNull();
        assertThat(routes)
                .extracting(Route::getId)
                .containsExactlyInAnyOrder(
                        "inventory-seat-map",
                        "inventory-seat-locks",
                        "movie-service",
                        "theatre-service",
                        "show-service",
                        "search-service",
                        "user-service",
                        "booking-service",
                        "payment-service");
        assertThat(routes).allSatisfy(route -> {
            assertThat(route.getUri().getScheme()).isEqualTo("lb");
            assertThat(route.getUri().toString()).doesNotContain("internal");
        });
    }

    @TestConfiguration
    static class StubJwtDecoderConfiguration {

        @Bean
        @Primary
        ReactiveJwtDecoder testReactiveJwtDecoder() {
            return token -> switch (token) {
                case "customer-token" -> Mono.just(jwt(token, "customer-1", List.of("CUSTOMER")));
                case "admin-token" -> Mono.just(jwt(token, "admin-1", List.of("ADMIN")));
                default -> Mono.error(new InvalidBearerTokenException("Invalid test token"));
            };
        }

        private static Jwt jwt(String token, String subject, List<String> roles) {
            Instant now = Instant.now();
            return Jwt.withTokenValue(token)
                    .header("alg", "none")
                    .subject(subject)
                    .claim("roles", roles)
                    .claim("iss", "test-issuer")
                    .claim("aud", List.of("bookmyshow-api"))
                    .issuedAt(now)
                    .expiresAt(now.plusSeconds(900))
                    .build();
        }
    }
}
