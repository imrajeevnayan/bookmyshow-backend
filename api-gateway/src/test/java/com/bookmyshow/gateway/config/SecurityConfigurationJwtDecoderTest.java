package com.bookmyshow.gateway.config;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.nimbusds.jose.JWSAlgorithm;
import com.nimbusds.jose.JWSHeader;
import com.nimbusds.jose.crypto.RSASSASigner;
import com.nimbusds.jose.jwk.JWKSet;
import com.nimbusds.jose.jwk.KeyUse;
import com.nimbusds.jose.jwk.RSAKey;
import com.nimbusds.jwt.JWTClaimsSet;
import com.nimbusds.jwt.SignedJWT;
import java.security.KeyPair;
import java.security.KeyPairGenerator;
import java.security.interfaces.RSAPublicKey;
import java.time.Instant;
import java.util.Date;
import java.util.List;
import java.util.UUID;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.springframework.security.oauth2.jwt.Jwt;
import org.springframework.security.oauth2.jwt.JwtException;
import org.springframework.security.oauth2.jwt.ReactiveJwtDecoder;
import reactor.core.publisher.Mono;
import reactor.netty.DisposableServer;
import reactor.netty.http.server.HttpServer;

/**
 * Exercises the real Nimbus decoder against an in-process JWKS endpoint so
 * signature, issuer, audience and expiry checks are verified without a running
 * user-service.
 */
class SecurityConfigurationJwtDecoderTest {

    private static final String ISSUER = "https://user-service.bookmyshow.local";
    private static final String AUDIENCE = "bookmyshow-api";
    private static final String KEY_ID = "test-key";

    private static KeyPair signingKeyPair;
    private static KeyPair otherKeyPair;
    private static DisposableServer jwksServer;
    private static ReactiveJwtDecoder decoder;

    @BeforeAll
    static void startJwksServer() throws Exception {
        KeyPairGenerator generator = KeyPairGenerator.getInstance("RSA");
        generator.initialize(2048);
        signingKeyPair = generator.generateKeyPair();
        otherKeyPair = generator.generateKeyPair();

        RSAKey publicJwk = new RSAKey.Builder((RSAPublicKey) signingKeyPair.getPublic())
                .keyID(KEY_ID)
                .keyUse(KeyUse.SIGNATURE)
                .algorithm(JWSAlgorithm.RS256)
                .build();
        String jwksJson = new JWKSet(publicJwk).toString();

        jwksServer = HttpServer.create()
                .host("127.0.0.1")
                .port(0)
                .handle((request, response) -> response
                        .header("Content-Type", "application/json")
                        .sendString(Mono.just(jwksJson)))
                .bindNow();
        int port = jwksServer.port();

        SecurityProperties properties = new SecurityProperties(
                "http://127.0.0.1:" + port + "/.well-known/jwks.json", ISSUER, AUDIENCE);
        decoder = new SecurityConfiguration().reactiveJwtDecoder(properties);
    }

    @AfterAll
    static void stopJwksServer() {
        if (jwksServer != null) {
            jwksServer.disposeNow();
        }
    }

    @Test
    void acceptsValidlySignedTokenWithExpectedIssuerAudienceAndClaims() throws Exception {
        String token = signedToken(ISSUER, AUDIENCE, Instant.now().plusSeconds(300), signingKeyPair);

        Jwt jwt = decoder.decode(token).block();

        assertThat(jwt).isNotNull();
        assertThat(jwt.getSubject()).isEqualTo("user-1");
        assertThat(jwt.getIssuer().toString()).isEqualTo(ISSUER);
        assertThat(jwt.getAudience()).contains(AUDIENCE);
        assertThat(jwt.getClaimAsStringList("roles")).containsExactly("CUSTOMER");
    }

    @Test
    void rejectsTokenWithWrongAudience() throws Exception {
        String token = signedToken(ISSUER, "some-other-api", Instant.now().plusSeconds(300), signingKeyPair);

        assertThatThrownBy(() -> decoder.decode(token).block()).isInstanceOf(JwtException.class);
    }

    @Test
    void rejectsTokenWithWrongIssuer() throws Exception {
        String token = signedToken("untrusted-issuer", AUDIENCE, Instant.now().plusSeconds(300), signingKeyPair);

        assertThatThrownBy(() -> decoder.decode(token).block()).isInstanceOf(JwtException.class);
    }

    @Test
    void rejectsExpiredToken() throws Exception {
        String token = signedToken(ISSUER, AUDIENCE, Instant.now().minusSeconds(60), signingKeyPair);

        assertThatThrownBy(() -> decoder.decode(token).block()).isInstanceOf(JwtException.class);
    }

    @Test
    void rejectsTokenSignedByDifferentKey() throws Exception {
        String token = signedToken(ISSUER, AUDIENCE, Instant.now().plusSeconds(300), otherKeyPair);

        assertThatThrownBy(() -> decoder.decode(token).block()).isInstanceOf(JwtException.class);
    }

    @Test
    void rejectsMalformedTokenWithoutCallingJwksEndpoint() {
        assertThatThrownBy(() -> decoder.decode("not-a-jwt").block()).isInstanceOf(JwtException.class);
    }

    @Test
    void failsFastWhenRequiredSecurityPropertiesAreMissing() {
        SecurityConfiguration configuration = new SecurityConfiguration();

        assertThatThrownBy(() -> configuration.reactiveJwtDecoder(new SecurityProperties("", ISSUER, AUDIENCE)))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("app.security.jwks-uri");
        assertThatThrownBy(() -> configuration.reactiveJwtDecoder(
                new SecurityProperties("http://localhost/jwks", "", AUDIENCE)))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("app.security.issuer");
        assertThatThrownBy(() -> configuration.reactiveJwtDecoder(
                new SecurityProperties("http://localhost/jwks", ISSUER, "")))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("app.security.audience");
    }

    private static String signedToken(String issuer, String audience, Instant expiresAt, KeyPair keyPair)
            throws Exception {
        Instant now = Instant.now();
        JWTClaimsSet claims = new JWTClaimsSet.Builder()
                .subject("user-1")
                .issuer(issuer)
                .audience(audience)
                .claim("roles", List.of("CUSTOMER"))
                .issueTime(Date.from(now.minusSeconds(60)))
                .expirationTime(Date.from(expiresAt))
                .jwtID(UUID.randomUUID().toString())
                .build();
        SignedJWT signedJwt = new SignedJWT(
                new JWSHeader.Builder(JWSAlgorithm.RS256).keyID(KEY_ID).build(), claims);
        signedJwt.sign(new RSASSASigner(keyPair.getPrivate()));
        return signedJwt.serialize();
    }
}
