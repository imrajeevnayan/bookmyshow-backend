package com.bookmyshow.user.application.service;

import com.bookmyshow.user.config.JwtProperties;
import com.bookmyshow.user.infrastructure.persistence.entity.RefreshToken;
import com.bookmyshow.user.infrastructure.persistence.entity.User;
import com.bookmyshow.user.infrastructure.persistence.repository.RefreshTokenRepository;
import com.bookmyshow.user.infrastructure.security.JwtIssuer;
import com.bookmyshow.user.infrastructure.security.RefreshTokenGenerator;
import java.time.Instant;
import java.util.UUID;
import org.springframework.stereotype.Service;

@Service
public class TokenService {

    private final JwtIssuer jwtIssuer;
    private final RefreshTokenGenerator refreshTokenGenerator;
    private final RefreshTokenRepository refreshTokenRepository;
    private final JwtProperties jwtProperties;

    public TokenService(JwtIssuer jwtIssuer, RefreshTokenGenerator refreshTokenGenerator,
            RefreshTokenRepository refreshTokenRepository, JwtProperties jwtProperties) {
        this.jwtIssuer = jwtIssuer;
        this.refreshTokenGenerator = refreshTokenGenerator;
        this.refreshTokenRepository = refreshTokenRepository;
        this.jwtProperties = jwtProperties;
    }

    /**
     * Starts a new refresh-token family. Called inside the login transaction.
     */
    public IssuedTokens issueForLogin(User user) {
        Instant now = Instant.now();
        String rawToken = refreshTokenGenerator.generateRawToken();
        RefreshToken token = new RefreshToken(
                user,
                refreshTokenGenerator.hash(rawToken),
                UUID.randomUUID(),
                now.plus(jwtProperties.refreshTokenTtl()),
                now);
        refreshTokenRepository.save(token);
        return new IssuedTokens(jwtIssuer.issueAccessToken(user), rawToken);
    }

    /**
     * Rotates an active refresh token within its existing family. Called inside
     * the refresh transaction; the current row is already pessimistically locked.
     */
    public IssuedTokens rotate(RefreshToken current, User user) {
        Instant now = Instant.now();
        String rawToken = refreshTokenGenerator.generateRawToken();
        RefreshToken next = new RefreshToken(
                user,
                refreshTokenGenerator.hash(rawToken),
                current.getFamilyId(),
                now.plus(jwtProperties.refreshTokenTtl()),
                now);
        refreshTokenRepository.save(next);
        current.markReplacedBy(next.getId(), now);
        return new IssuedTokens(jwtIssuer.issueAccessToken(user), rawToken);
    }

    public record IssuedTokens(String accessToken, String refreshToken) {
    }
}
