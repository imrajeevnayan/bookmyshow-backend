package com.bookmyshow.user.application.service;

import com.bookmyshow.user.api.dto.ServiceTokenResponse;
import com.bookmyshow.user.config.JwtProperties;
import com.bookmyshow.user.config.ServiceClientProperties;
import com.bookmyshow.user.domain.exception.InvalidClientException;
import com.bookmyshow.user.domain.exception.InvalidScopeException;
import com.bookmyshow.user.domain.exception.InvalidTargetException;
import com.bookmyshow.user.domain.exception.UnsupportedGrantTypeException;
import com.bookmyshow.user.infrastructure.security.JwtIssuer;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.util.Arrays;
import java.util.LinkedHashSet;
import java.util.Set;
import org.springframework.stereotype.Service;

@Service
public class ServiceTokenService {

    private static final String CLIENT_CREDENTIALS = "client_credentials";

    private final ServiceClientProperties clientProperties;
    private final JwtIssuer jwtIssuer;
    private final JwtProperties jwtProperties;

    public ServiceTokenService(ServiceClientProperties clientProperties, JwtIssuer jwtIssuer,
            JwtProperties jwtProperties) {
        this.clientProperties = clientProperties;
        this.jwtIssuer = jwtIssuer;
        this.jwtProperties = jwtProperties;
    }

    public ServiceTokenResponse issue(String clientId, String clientSecret, String grantType,
            String requestedScope, String requestedAudience) {
        if (!CLIENT_CREDENTIALS.equals(grantType)) {
            throw new UnsupportedGrantTypeException();
        }

        ServiceClientProperties.Client client = clientId == null
                ? null
                : clientProperties.find(clientId).orElse(null);
        if (client == null || !constantTimeEquals(client.secret(), clientSecret)) {
            throw new InvalidClientException();
        }

        Set<String> scopes = parseScopes(requestedScope);
        if (scopes.isEmpty()) {
            scopes = client.scopes();
        }
        if (!client.scopes().containsAll(scopes)) {
            throw new InvalidScopeException();
        }

        String audience = resolveAudience(client, requestedAudience);
        String token = jwtIssuer.issueServiceToken(clientId, audience, scopes);
        return new ServiceTokenResponse(
                token,
                "Bearer",
                jwtProperties.serviceTokenTtl().toSeconds(),
                String.join(" ", scopes.stream().sorted().toList()));
    }

    private String resolveAudience(ServiceClientProperties.Client client, String requestedAudience) {
        if (requestedAudience == null || requestedAudience.isBlank()) {
            if (client.audiences().size() == 1) {
                return client.audiences().iterator().next();
            }
            throw new InvalidTargetException();
        }
        if (!client.audiences().contains(requestedAudience)) {
            throw new InvalidTargetException();
        }
        return requestedAudience;
    }

    private Set<String> parseScopes(String scope) {
        if (scope == null || scope.isBlank()) {
            return Set.of();
        }
        return Arrays.stream(scope.trim().split("\\s+"))
                .filter(value -> !value.isBlank())
                .collect(java.util.stream.Collectors.toCollection(LinkedHashSet::new));
    }

    private boolean constantTimeEquals(String expected, String provided) {
        if (expected == null || provided == null) {
            return false;
        }
        return MessageDigest.isEqual(
                expected.getBytes(StandardCharsets.UTF_8),
                provided.getBytes(StandardCharsets.UTF_8));
    }
}
