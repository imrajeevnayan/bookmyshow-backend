package com.bookmyshow.user.application.service;

import com.bookmyshow.user.api.dto.LogoutRequest;
import com.bookmyshow.user.infrastructure.persistence.entity.RefreshToken;
import com.bookmyshow.user.infrastructure.persistence.repository.RefreshTokenRepository;
import com.bookmyshow.user.infrastructure.security.RefreshTokenGenerator;
import java.time.Instant;
import java.util.UUID;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

@Service
public class LogoutService {

    private final RefreshTokenRepository refreshTokenRepository;
    private final RefreshTokenGenerator refreshTokenGenerator;

    public LogoutService(RefreshTokenRepository refreshTokenRepository,
            RefreshTokenGenerator refreshTokenGenerator) {
        this.refreshTokenRepository = refreshTokenRepository;
        this.refreshTokenGenerator = refreshTokenGenerator;
    }

    /**
     * Idempotent: unknown or already-revoked tokens return successfully, but a
     * token belonging to another user is never revoked.
     */
    @Transactional
    public void logout(UUID authenticatedUserId, LogoutRequest request) {
        String tokenHash = refreshTokenGenerator.hash(request.refreshToken());
        RefreshToken token = refreshTokenRepository.findByTokenHash(tokenHash).orElse(null);
        if (token == null || !token.getUser().getId().equals(authenticatedUserId)) {
            return;
        }
        refreshTokenRepository.revokeFamily(token.getFamilyId(), Instant.now());
    }
}
