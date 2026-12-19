package com.bookmyshow.gateway.config;

import org.springframework.cloud.gateway.route.RouteLocator;
import org.springframework.cloud.gateway.route.builder.RouteLocatorBuilder;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.http.HttpMethod;

/**
 * Edge routes to public APIs only. Internal /internal/** paths are never routed.
 * Downstream controllers use the same public path shapes, so no path rewriting
 * is needed and the API contract remains explicit.
 */
@Configuration
public class RouteConfiguration {

    @Bean
    RouteLocator gatewayRoutes(RouteLocatorBuilder builder) {
        return builder.routes()
                // More specific inventory seat-map route must precede /api/v1/shows/**
                .route("inventory-seat-map", route -> route
                        .path("/api/v1/shows/*/seats")
                        .and()
                        .method(HttpMethod.GET)
                        .uri("lb://inventory-service"))
                .route("inventory-seat-locks", route -> route
                        .path("/api/v1/seat-locks", "/api/v1/seat-locks/**")
                        .uri("lb://inventory-service"))
                .route("movie-service", route -> route
                        .path("/api/v1/movies", "/api/v1/movies/**")
                        .uri("lb://movie-service"))
                .route("theatre-service", route -> route
                        .path("/api/v1/theatres", "/api/v1/theatres/**",
                                "/api/v1/screens", "/api/v1/screens/**")
                        .uri("lb://theatre-service"))
                .route("show-service", route -> route
                        .path("/api/v1/shows", "/api/v1/shows/**")
                        .uri("lb://show-service"))
                .route("search-service", route -> route
                        .path("/api/v1/search/**")
                        .uri("lb://search-service"))
                .route("user-service", route -> route
                        .path("/.well-known/jwks.json", "/api/v1/users", "/api/v1/users/**")
                        .uri("lb://user-service"))
                .route("booking-service", route -> route
                        .path("/api/v1/bookings", "/api/v1/bookings/**")
                        .uri("lb://booking-service"))
                .route("payment-service", route -> route
                        .path("/api/v1/payments", "/api/v1/payments/**")
                        .uri("lb://payment-service"))
                .build();
    }
}
