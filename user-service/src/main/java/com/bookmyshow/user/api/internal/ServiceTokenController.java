package com.bookmyshow.user.api.internal;

import com.bookmyshow.user.api.dto.ServiceTokenResponse;
import com.bookmyshow.user.application.service.ServiceTokenService;
import com.bookmyshow.user.domain.exception.InvalidClientException;
import java.nio.charset.StandardCharsets;
import java.util.Base64;
import org.springframework.http.CacheControl;
import org.springframework.http.HttpHeaders;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestHeader;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

/**
 * Internal OAuth2 client-credentials endpoint. It is never routed by the
 * public gateway; callers are services inside the cluster.
 */
@RestController
public class ServiceTokenController {

    private static final String BASIC_PREFIX = "Basic ";

    private final ServiceTokenService serviceTokenService;

    public ServiceTokenController(ServiceTokenService serviceTokenService) {
        this.serviceTokenService = serviceTokenService;
    }

    @PostMapping(
            path = "/oauth2/token",
            consumes = MediaType.APPLICATION_FORM_URLENCODED_VALUE,
            produces = MediaType.APPLICATION_JSON_VALUE)
    public ResponseEntity<ServiceTokenResponse> token(
            @RequestHeader(value = HttpHeaders.AUTHORIZATION, required = false) String authorization,
            @RequestParam(value = "grant_type", required = false) String grantType,
            @RequestParam(value = "scope", required = false) String scope,
            @RequestParam(value = "audience", required = false) String audience) {

        ClientCredentials credentials = parseBasic(authorization);
        ServiceTokenResponse response = serviceTokenService.issue(
                credentials.clientId(), credentials.clientSecret(), grantType, scope, audience);

        return ResponseEntity.ok()
                .cacheControl(CacheControl.noStore())
                .header(HttpHeaders.PRAGMA, "no-cache")
                .body(response);
    }

    private ClientCredentials parseBasic(String authorization) {
        if (authorization == null
                || !authorization.regionMatches(true, 0, BASIC_PREFIX, 0, BASIC_PREFIX.length())) {
            throw new InvalidClientException();
        }
        String decoded;
        try {
            decoded = new String(
                    Base64.getDecoder().decode(authorization.substring(BASIC_PREFIX.length()).trim()),
                    StandardCharsets.UTF_8);
        } catch (IllegalArgumentException ex) {
            throw new InvalidClientException();
        }
        int separator = decoded.indexOf(':');
        if (separator <= 0) {
            throw new InvalidClientException();
        }
        return new ClientCredentials(decoded.substring(0, separator), decoded.substring(separator + 1));
    }

    private record ClientCredentials(String clientId, String clientSecret) {
    }
}
