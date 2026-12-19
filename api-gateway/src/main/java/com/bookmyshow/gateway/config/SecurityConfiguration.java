package com.bookmyshow.gateway.config;

import com.bookmyshow.gateway.error.ApiErrorWriter;
import java.util.ArrayList;
import java.util.Collection;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Set;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.core.convert.converter.Converter;
import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpMethod;
import org.springframework.http.HttpStatus;
import org.springframework.security.authentication.AbstractAuthenticationToken;
import org.springframework.security.config.annotation.web.reactive.EnableWebFluxSecurity;
import org.springframework.security.config.web.server.ServerHttpSecurity;
import org.springframework.security.core.GrantedAuthority;
import org.springframework.security.core.authority.SimpleGrantedAuthority;
import org.springframework.security.oauth2.core.DelegatingOAuth2TokenValidator;
import org.springframework.security.oauth2.core.OAuth2Error;
import org.springframework.security.oauth2.core.OAuth2TokenValidator;
import org.springframework.security.oauth2.core.OAuth2TokenValidatorResult;
import org.springframework.security.oauth2.jwt.Jwt;
import org.springframework.security.oauth2.jwt.JwtValidators;
import org.springframework.security.oauth2.jwt.NimbusReactiveJwtDecoder;
import org.springframework.security.oauth2.jwt.ReactiveJwtDecoder;
import org.springframework.security.oauth2.server.resource.authentication.JwtAuthenticationToken;
import org.springframework.security.web.server.SecurityWebFilterChain;
import org.springframework.security.web.server.ServerAuthenticationEntryPoint;
import org.springframework.security.web.server.authorization.ServerAccessDeniedHandler;
import org.springframework.security.web.server.context.NoOpServerSecurityContextRepository;
import org.springframework.util.StringUtils;
import org.springframework.web.cors.CorsConfiguration;
import org.springframework.web.cors.reactive.CorsConfigurationSource;
import org.springframework.web.cors.reactive.UrlBasedCorsConfigurationSource;
import reactor.core.publisher.Mono;

/**
 * Edge security: stateless RS256 JWT validation, coarse-grained RBAC and the
 * standard JSON error envelope for authentication/authorization failures.
 * Ownership checks remain in the owning services.
 */
@Configuration
@EnableWebFluxSecurity
public class SecurityConfiguration {

    private static final String ROLE_CLAIM = "roles";
    private static final String ROLE_PREFIX = "ROLE_";

    @Bean
    SecurityWebFilterChain springSecurityFilterChain(
            ServerHttpSecurity http,
            ReactiveJwtDecoder jwtDecoder,
            CorsConfigurationSource corsConfigurationSource,
            Converter<Jwt, Mono<AbstractAuthenticationToken>> jwtAuthenticationConverter,
            ServerAuthenticationEntryPoint authenticationEntryPoint,
            ServerAccessDeniedHandler accessDeniedHandler) {
        return http
                .csrf(ServerHttpSecurity.CsrfSpec::disable)
                .httpBasic(ServerHttpSecurity.HttpBasicSpec::disable)
                .formLogin(ServerHttpSecurity.FormLoginSpec::disable)
                .logout(ServerHttpSecurity.LogoutSpec::disable)
                .cors(cors -> cors.configurationSource(corsConfigurationSource))
                .securityContextRepository(NoOpServerSecurityContextRepository.getInstance())
                .authorizeExchange(exchanges -> exchanges
                        // Internal service APIs are never reachable through the public edge.
                        .pathMatchers("/internal/**").denyAll()

                        // Operational endpoints needed by probes and the local Prometheus scraper.
                        .pathMatchers("/actuator/health", "/actuator/health/**", "/actuator/info").permitAll()
                        .pathMatchers(HttpMethod.GET, "/actuator/prometheus").permitAll()

                        // Public authentication and verification-key endpoints.
                        .pathMatchers("/.well-known/jwks.json").permitAll()
                        .pathMatchers(HttpMethod.POST,
                                "/api/v1/users/register",
                                "/api/v1/users/login",
                                "/api/v1/users/refresh").permitAll()

                        // Payment provider webhooks are authenticated by provider signature, not JWT.
                        .pathMatchers(HttpMethod.POST, "/api/v1/payments/webhooks").permitAll()

                        // Public discovery/read APIs.
                        .pathMatchers(HttpMethod.GET,
                                "/api/v1/movies", "/api/v1/movies/**",
                                "/api/v1/theatres", "/api/v1/theatres/**",
                                "/api/v1/shows", "/api/v1/shows/**",
                                "/api/v1/search/**").permitAll()

                        // Coarse-grained ADMIN write rules from the authorization matrix.
                        .pathMatchers(HttpMethod.POST,
                                "/api/v1/movies",
                                "/api/v1/theatres",
                                "/api/v1/theatres/*/screens",
                                "/api/v1/shows").hasRole("ADMIN")
                        .pathMatchers(HttpMethod.PUT,
                                "/api/v1/movies/*",
                                "/api/v1/screens/*/layout").hasRole("ADMIN")
                        .pathMatchers(HttpMethod.POST, "/api/v1/payments/*/refunds").hasRole("ADMIN")

                        // Every other public API requires an authenticated CUSTOMER or ADMIN token.
                        .pathMatchers("/api/v1/**").authenticated()

                        // Nothing else is exposed: actuator admin endpoints, unmatched paths, etc.
                        .anyExchange().denyAll())
                .oauth2ResourceServer(oauth2 -> oauth2
                        // Resource-server failures use the same envelope as entry-point/access-denied failures.
                        .authenticationEntryPoint(authenticationEntryPoint)
                        .accessDeniedHandler(accessDeniedHandler)
                        .jwt(jwt -> jwt
                                .jwtDecoder(jwtDecoder)
                                .jwtAuthenticationConverter(jwtAuthenticationConverter)))
                .exceptionHandling(exceptions -> exceptions
                        .authenticationEntryPoint(authenticationEntryPoint)
                        .accessDeniedHandler(accessDeniedHandler))
                .build();
    }

    @Bean
    ServerAuthenticationEntryPoint apiAuthenticationEntryPoint(ApiErrorWriter errorWriter) {
        return (exchange, exception) -> {
            if (exchange.getResponse().isCommitted()) {
                return Mono.empty();
            }
            exchange.getResponse().getHeaders().set(HttpHeaders.WWW_AUTHENTICATE, "Bearer");
            return errorWriter.write(exchange, HttpStatus.UNAUTHORIZED, "UNAUTHENTICATED",
                    "Authentication is required or the access token is invalid.");
        };
    }

    @Bean
    ServerAccessDeniedHandler apiAccessDeniedHandler(ApiErrorWriter errorWriter) {
        return (exchange, exception) -> {
            if (exchange.getResponse().isCommitted()) {
                return Mono.empty();
            }
            return errorWriter.write(exchange, HttpStatus.FORBIDDEN, "ACCESS_DENIED",
                    "You do not have permission to access this resource.");
        };
    }

    @Bean
    ReactiveJwtDecoder reactiveJwtDecoder(SecurityProperties securityProperties) {
        requireText(securityProperties.jwksUri(), "app.security.jwks-uri");
        requireText(securityProperties.issuer(), "app.security.issuer");
        requireText(securityProperties.audience(), "app.security.audience");

        NimbusReactiveJwtDecoder decoder = NimbusReactiveJwtDecoder
                .withJwkSetUri(securityProperties.jwksUri())
                .build();
        OAuth2TokenValidator<Jwt> audienceValidator = jwt -> {
            List<String> audiences = jwt.getAudience();
            if (audiences != null && audiences.contains(securityProperties.audience())) {
                return OAuth2TokenValidatorResult.success();
            }
            return OAuth2TokenValidatorResult.failure(new OAuth2Error(
                    "invalid_token", "The required audience is missing.", null));
        };
        decoder.setJwtValidator(new DelegatingOAuth2TokenValidator<>(
                JwtValidators.createDefaultWithIssuer(securityProperties.issuer()),
                audienceValidator));
        return decoder;
    }

    @Bean
    Converter<Jwt, Mono<AbstractAuthenticationToken>> jwtAuthenticationConverter() {
        return jwt -> {
            Set<GrantedAuthority> authorities = new LinkedHashSet<>();
            Object rolesClaim = jwt.getClaim(ROLE_CLAIM);
            if (rolesClaim instanceof Collection<?> roles) {
                for (Object role : roles) {
                    addRoleAuthority(authorities, role);
                }
            } else {
                addRoleAuthority(authorities, rolesClaim);
            }
            return Mono.just(new JwtAuthenticationToken(jwt, new ArrayList<>(authorities), jwt.getSubject()));
        };
    }

    private static void addRoleAuthority(Set<GrantedAuthority> authorities, Object roleValue) {
        if (roleValue == null) {
            return;
        }
        String role = roleValue.toString().trim().toUpperCase(Locale.ROOT);
        if (role.isEmpty()) {
            return;
        }
        if (!role.startsWith(ROLE_PREFIX)) {
            role = ROLE_PREFIX + role;
        }
        authorities.add(new SimpleGrantedAuthority(role));
    }

    @Bean
    CorsConfigurationSource corsConfigurationSource(CorsProperties corsProperties) {
        CorsConfiguration configuration = new CorsConfiguration();
        configuration.setAllowedOrigins(nullSafe(corsProperties.allowedOrigins()));
        configuration.setAllowedMethods(nullSafe(corsProperties.allowedMethods()));
        configuration.setAllowedHeaders(nullSafe(corsProperties.allowedHeaders()));
        configuration.setExposedHeaders(nullSafe(corsProperties.exposedHeaders()));
        configuration.setAllowCredentials(false);
        configuration.setMaxAge(corsProperties.maxAge());
        UrlBasedCorsConfigurationSource source = new UrlBasedCorsConfigurationSource();
        source.registerCorsConfiguration("/**", configuration);
        return source;
    }

    private static List<String> nullSafe(List<String> values) {
        return values == null ? List.of() : List.copyOf(values);
    }

    private static void requireText(String value, String propertyName) {
        if (!StringUtils.hasText(value)) {
            throw new IllegalStateException("Required property is not configured: " + propertyName);
        }
    }
}
