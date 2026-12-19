package com.bookmyshow.user.infrastructure.security;

import com.bookmyshow.user.config.JwtProperties;
import com.nimbusds.jose.JWSAlgorithm;
import com.nimbusds.jose.jwk.JWKSet;
import com.nimbusds.jose.jwk.KeyUse;
import com.nimbusds.jose.jwk.RSAKey;
import java.security.KeyFactory;
import java.security.KeyPair;
import java.security.KeyPairGenerator;
import java.security.interfaces.RSAPrivateKey;
import java.security.interfaces.RSAPublicKey;
import java.security.spec.PKCS8EncodedKeySpec;
import java.util.Base64;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;

/**
 * Holds the RSA signing key used by this service. In non-local environments the
 * PKCS#8 key is supplied through JWT_PRIVATE_KEY. For local development an
 * ephemeral key is generated so no private key is ever committed.
 */
@Component
public class JwtKeyProvider {

    private static final Logger log = LoggerFactory.getLogger(JwtKeyProvider.class);

    private final RSAKey rsaKey;
    private final String keyId;

    public JwtKeyProvider(JwtProperties properties) {
        this.keyId = properties.keyId();
        this.rsaKey = buildKey(properties.privateKey(), keyId);
    }

    public RSAKey rsaKey() {
        return rsaKey;
    }

    public RSAPublicKey publicKey() {
        try {
            return rsaKey.toRSAPublicKey();
        } catch (Exception ex) {
            throw new IllegalStateException("Unable to expose the RSA public key", ex);
        }
    }

    public String keyId() {
        return keyId;
    }

    public String jwksJson() {
        return new JWKSet(rsaKey.toPublicJWK()).toString();
    }

    private static RSAKey buildKey(String configuredPrivateKey, String keyId) {
        try {
            if (configuredPrivateKey == null || configuredPrivateKey.isBlank()) {
                log.warn("JWT_PRIVATE_KEY is not configured; generating an ephemeral RSA key. "
                        + "Tokens will be invalid after restart and this must not be used in production.");
                KeyPairGenerator generator = KeyPairGenerator.getInstance("RSA");
                generator.initialize(2048);
                KeyPair keyPair = generator.generateKeyPair();
                return toRsaKey((RSAPublicKey) keyPair.getPublic(),
                        (RSAPrivateKey) keyPair.getPrivate(), keyId);
            }
            KeyFactory keyFactory = KeyFactory.getInstance("RSA");
            RSAPrivateKey privateKey = (RSAPrivateKey) keyFactory.generatePrivate(
                    new PKCS8EncodedKeySpec(decodePem(configuredPrivateKey)));
            RSAPublicKey publicKey = derivePublicKey(privateKey, keyFactory);
            return toRsaKey(publicKey, privateKey, keyId);
        } catch (Exception ex) {
            throw new IllegalStateException("Unable to initialise the JWT signing key. "
                    + "JWT_PRIVATE_KEY must be a base64 PKCS#8 RSA private key.", ex);
        }
    }

    private static RSAKey toRsaKey(RSAPublicKey publicKey, RSAPrivateKey privateKey, String keyId) {
        return new RSAKey.Builder(publicKey)
                .privateKey(privateKey)
                .keyID(keyId)
                .keyUse(KeyUse.SIGNATURE)
                .algorithm(JWSAlgorithm.RS256)
                .build();
    }

    private static RSAPublicKey derivePublicKey(RSAPrivateKey privateKey, KeyFactory keyFactory) throws Exception {
        if (!(privateKey instanceof java.security.interfaces.RSAPrivateCrtKey crtKey)) {
            throw new IllegalStateException("JWT_PRIVATE_KEY must be an RSA CRT private key");
        }
        return (RSAPublicKey) keyFactory.generatePublic(
                new java.security.spec.RSAPublicKeySpec(crtKey.getModulus(), crtKey.getPublicExponent()));
    }

    private static byte[] decodePem(String value) {
        String normalized = value.replace("\\n", "\n").trim();
        normalized = normalized
                .replace("-----BEGIN PRIVATE KEY-----", "")
                .replace("-----END PRIVATE KEY-----", "")
                .replaceAll("\\s", "");
        return Base64.getDecoder().decode(normalized);
    }
}
