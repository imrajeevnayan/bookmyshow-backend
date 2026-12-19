package com.bookmyshow.user.config;

import com.bookmyshow.user.api.error.ApiErrorWriter;
import com.bookmyshow.user.infrastructure.security.JwtAuthenticationConverter;
import com.bookmyshow.user.infrastructure.security.JwtKeyProvider;
import java.util.List;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpStatus;
import org.springframework.security.config.annotation.method.configuration.EnableMethodSecurity;
import org.springframework.security.config.annotation.web.builders.HttpSecurity;
import org.springframework.security.config.annotation.web.configuration.EnableWebSecurity;
import org.springframework.security.config.annotation.web.configurers.AbstractHttpConfigurer;
import org.springframework.security.config.http.SessionCreationPolicy;
import org.springframework.security.authorization.AuthorizationDecision;
import org.springframework.security.crypto.bcrypt.BCryptPasswordEncoder;
import org.springframework.security.crypto.password.PasswordEncoder;
import org.springframework.security.oauth2.core.DelegatingOAuth2TokenValidator;
import org.springframework.security.oauth2.core.OAuth2Error;
import org.springframework.security.oauth2.core.OAuth2TokenValidator;
import org.springframework.security.oauth2.core.OAuth2TokenValidatorResult;
import org.springframework.security.oauth2.jwt.Jwt;
import org.springframework.security.oauth2.jwt.JwtDecoder;
import org.springframework.security.oauth2.jwt.JwtValidators;
import org.springframework.security.oauth2.jwt.NimbusJwtDecoder;
import org.springframework.security.web.AuthenticationEntryPoint;
import org.springframework.security.web.SecurityFilterChain;
import org.springframework.security.web.access.AccessDeniedHandler;

@Configuration
@EnableWebSecurity
@EnableMethodSecurity
public class SecurityConfiguration {

    @Bean
    SecurityFilterChain securityFilterChain(
            HttpSecurity http,
            JwtDecoder jwtDecoder,
            JwtAuthenticationConverter jwtAuthenticationConverter,
            AuthenticationEntryPoint authenticationEntryPoint,
            AccessDeniedHandler accessDeniedHandler,
            JwtProperties jwtProperties) throws Exception {

        String apiAudience = "AUD_" + jwtProperties.audience();
        String serviceAudience = "AUD_" + jwtProperties.serviceAudience();

        http
                .csrf(AbstractHttpConfigurer::disable)
                .sessionManagement(session -> session.sessionCreationPolicy(SessionCreationPolicy.STATELESS))
                .authorizeHttpRequests(auth -> auth
                        .requestMatchers(
                                "/.well-known/jwks.json",
                                "/oauth2/token",
                                "/api/v1/users/register",
                                "/api/v1/users/login",
                                "/api/v1/users/refresh",
                                "/actuator/health",
                                "/actuator/health/**",
                                "/actuator/info",
                                "/actuator/prometheus",
                                "/v3/api-docs/**",
                                "/swagger-ui/**",
                                "/swagger-ui.html",
                                "/error")
                        .permitAll()
                        .requestMatchers("/internal/**")
                        .access((authentication, context) -> {
                            var current = authentication.get();
                            if (current == null) {
                                return new AuthorizationDecision(false);
                            }
                            boolean hasAudience = current.getAuthorities().stream()
                                    .anyMatch(authority -> authority.getAuthority().equals(serviceAudience));
                            boolean hasScope = current.getAuthorities().stream()
                                    .anyMatch(authority -> authority.getAuthority()
                                            .equals("SCOPE_user:contact:read"));
                            return new AuthorizationDecision(hasAudience && hasScope);
                        })
                        .requestMatchers("/api/v1/**")
                        .hasAuthority(apiAudience)
                        .anyRequest()
                        .denyAll())
                .oauth2ResourceServer(oauth2 -> oauth2
                        .jwt(jwt -> jwt
                                .decoder(jwtDecoder)
                                .jwtAuthenticationConverter(jwtAuthenticationConverter))
                        .authenticationEntryPoint(authenticationEntryPoint)
                        .accessDeniedHandler(accessDeniedHandler))
                .exceptionHandling(exceptions -> exceptions
                        .authenticationEntryPoint(authenticationEntryPoint)
                        .accessDeniedHandler(accessDeniedHandler));

        return http.build();
    }

    @Bean
    JwtDecoder jwtDecoder(JwtKeyProvider keyProvider, JwtProperties properties) {
        NimbusJwtDecoder decoder = NimbusJwtDecoder.withPublicKey(keyProvider.publicKey()).build();

        OAuth2TokenValidator<Jwt> audienceValidator = jwt -> {
            List<String> audiences = jwt.getAudience();
            boolean accepted = audiences != null && audiences.stream()
                    .anyMatch(audience -> audience.equals(properties.audience())
                            || audience.equals(properties.serviceAudience()));
            return accepted
                    ? OAuth2TokenValidatorResult.success()
                    : OAuth2TokenValidatorResult.failure(new OAuth2Error(
                            "invalid_token", "The required audience is missing.", null));
        };

        decoder.setJwtValidator(new DelegatingOAuth2TokenValidator<>(
                JwtValidators.createDefaultWithIssuer(properties.issuer()), audienceValidator));
        return decoder;
    }

    @Bean
    PasswordEncoder passwordEncoder(AuthProperties properties) {
        return new BCryptPasswordEncoder(properties.bcryptStrength());
    }

    @Bean
    AuthenticationEntryPoint apiAuthenticationEntryPoint(ApiErrorWriter errorWriter) {
        return (request, response, exception) -> {
            response.setHeader(HttpHeaders.WWW_AUTHENTICATE, "Bearer");
            errorWriter.write(request, response, HttpStatus.UNAUTHORIZED, "UNAUTHENTICATED",
                    "Authentication is required or the access token is invalid.");
        };
    }

    @Bean
    AccessDeniedHandler apiAccessDeniedHandler(ApiErrorWriter errorWriter) {
        return (request, response, exception) -> errorWriter.write(
                request, response, HttpStatus.FORBIDDEN, "ACCESS_DENIED",
                "You do not have permission to access this resource.");
    }
}
