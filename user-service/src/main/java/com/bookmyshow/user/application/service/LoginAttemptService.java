package com.bookmyshow.user.application.service;

import com.bookmyshow.user.config.AuthProperties;
import com.bookmyshow.user.domain.AccountStatus;
import com.bookmyshow.user.infrastructure.persistence.entity.User;
import com.bookmyshow.user.infrastructure.persistence.repository.UserRepository;
import java.time.Instant;
import java.util.UUID;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Propagation;
import org.springframework.transaction.annotation.Transactional;

/**
 * Failure recording must survive the caller's login transaction rolling back,
 * so it runs in its own transaction.
 */
@Service
public class LoginAttemptService {

    private final UserRepository userRepository;
    private final AuthProperties authProperties;

    public LoginAttemptService(UserRepository userRepository, AuthProperties authProperties) {
        this.userRepository = userRepository;
        this.authProperties = authProperties;
    }

    @Transactional(propagation = Propagation.REQUIRES_NEW)
    public boolean recordFailure(UUID userId) {
        User user = userRepository.findById(userId).orElse(null);
        if (user == null || user.getStatus() == AccountStatus.DISABLED) {
            return false;
        }
        Instant now = Instant.now();
        user.unlockIfExpired(now);
        return user.recordFailedLogin(authProperties.maxFailedAttempts(), authProperties.lockDuration(), now);
    }
}
