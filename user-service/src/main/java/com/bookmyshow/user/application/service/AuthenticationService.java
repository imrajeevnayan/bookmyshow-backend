package com.bookmyshow.user.application.service;

import com.bookmyshow.user.api.dto.LoginRequest;
import com.bookmyshow.user.api.dto.RefreshRequest;
import com.bookmyshow.user.api.dto.TokenResponse;
import com.bookmyshow.user.api.mapper.UserMapper;
import com.bookmyshow.user.config.AuthProperties;
import com.bookmyshow.user.config.JwtProperties;
import com.bookmyshow.user.domain.exception.AccountDisabledException;
import com.bookmyshow.user.domain.exception.AccountLockedException;
import com.bookmyshow.user.domain.exception.InvalidCredentialsException;
import com.bookmyshow.user.domain.exception.InvalidRefreshTokenException;
import com.bookmyshow.user.infrastructure.persistence.entity.RefreshToken;
import com.bookmyshow.user.infrastructure.persistence.entity.User;
import com.bookmyshow.user.infrastructure.persistence.repository.RefreshTokenRepository;
import com.bookmyshow.user.infrastructure.persistence.repository.UserRepository;
import com.bookmyshow.user.infrastructure.security.RefreshTokenGenerator;
import java.time.Instant;
import java.util.Locale;
import org.springframework.security.crypto.password.PasswordEncoder;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

@Service
public class AuthenticationService {

    private final UserRepository userRepository;
    private final RefreshTokenRepository refreshTokenRepository;
    private final PasswordEncoder passwordEncoder;
    private final LoginAttemptService loginAttemptService;
    private final TokenService tokenService;
    private final RefreshTokenGenerator refreshTokenGenerator;
    private final AuthProperties authProperties;
    private final JwtProperties jwtProperties;
    private final UserMapper userMapper;
    private final String dummyPasswordHash;

    public AuthenticationService(UserRepository userRepository,
            RefreshTokenRepository refreshTokenRepository,
            PasswordEncoder passwordEncoder,
            LoginAttemptService loginAttemptService,
            TokenService tokenService,
            RefreshTokenGenerator refreshTokenGenerator,
            AuthProperties authProperties,
            JwtProperties jwtProperties,
            UserMapper userMapper) {
        this.userRepository = userRepository;
        this.refreshTokenRepository = refreshTokenRepository;
        this.passwordEncoder = passwordEncoder;
        this.loginAttemptService = loginAttemptService;
        this.tokenService = tokenService;
        this.refreshTokenGenerator = refreshTokenGenerator;
        this.authProperties = authProperties;
        this.jwtProperties = jwtProperties;
        this.userMapper = userMapper;
        // Verifying a dummy hash for unknown emails keeps the response timing
        // closer to a real password check and reduces account enumeration.
        this.dummyPasswordHash = passwordEncoder.encode("timing-equalisation-password-42");
    }

    @Transactional
    public TokenResponse login(LoginRequest request) {
        String email = request.email().trim().toLowerCase(Locale.ROOT);
        User user = userRepository.findByEmailIgnoreCase(email).orElse(null);

        if (user == null) {
            passwordEncoder.matches(request.password(), dummyPasswordHash);
            throw new InvalidCredentialsException();
        }

        Instant now = Instant.now();
        user.unlockIfExpired(now);

        if (user.isDisabled()) {
            throw new AccountDisabledException();
        }
        if (user.isLocked(now)) {
            throw new AccountLockedException(user.lockRemainingSeconds(now));
        }

        if (!passwordEncoder.matches(request.password(), user.getPasswordHash())) {
            boolean nowLocked = loginAttemptService.recordFailure(user.getId());
            if (nowLocked) {
                throw new AccountLockedException(authProperties.lockDuration().toSeconds());
            }
            throw new InvalidCredentialsException();
        }

        user.recordSuccessfulLogin(now);
        TokenService.IssuedTokens tokens = tokenService.issueForLogin(user);
        return tokenResponse(tokens, user);
    }

    /**
     * Reuse of an already-rotated refresh token revokes the whole family. That
     * revocation must commit even though the request fails, hence noRollbackFor.
     */
    @Transactional(noRollbackFor = InvalidRefreshTokenException.class)
    public TokenResponse refresh(RefreshRequest request) {
        String tokenHash = refreshTokenGenerator.hash(request.refreshToken());
        RefreshToken token = refreshTokenRepository.findByTokenHash(tokenHash)
                .orElseThrow(InvalidRefreshTokenException::new);

        Instant now = Instant.now();
        if (token.getRevokedAt() != null) {
            refreshTokenRepository.revokeFamily(token.getFamilyId(), now);
            throw new InvalidRefreshTokenException();
        }
        if (!token.getExpiresAt().isAfter(now)) {
            token.revoke(now);
            throw new InvalidRefreshTokenException();
        }

        User user = token.getUser();
        user.unlockIfExpired(now);
        if (user.isDisabled()) {
            throw new AccountDisabledException();
        }

        TokenService.IssuedTokens tokens = tokenService.rotate(token, user);
        return tokenResponse(tokens, user);
    }

    private TokenResponse tokenResponse(TokenService.IssuedTokens tokens, User user) {
        return new TokenResponse(
                tokens.accessToken(),
                "Bearer",
                jwtProperties.accessTokenTtl().toSeconds(),
                tokens.refreshToken(),
                jwtProperties.refreshTokenTtl().toSeconds(),
                userMapper.toResponse(user));
    }
}
