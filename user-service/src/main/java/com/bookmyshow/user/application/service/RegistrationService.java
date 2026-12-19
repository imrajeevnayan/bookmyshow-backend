package com.bookmyshow.user.application.service;

import com.bookmyshow.user.api.dto.RegisterRequest;
import com.bookmyshow.user.api.dto.UserResponse;
import com.bookmyshow.user.api.mapper.UserMapper;
import com.bookmyshow.user.domain.exception.EmailAlreadyRegisteredException;
import com.bookmyshow.user.domain.exception.PhoneAlreadyRegisteredException;
import com.bookmyshow.user.infrastructure.persistence.entity.Role;
import com.bookmyshow.user.infrastructure.persistence.entity.User;
import com.bookmyshow.user.infrastructure.persistence.repository.RoleRepository;
import com.bookmyshow.user.infrastructure.persistence.repository.UserRepository;
import java.util.Locale;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.security.crypto.password.PasswordEncoder;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

@Service
public class RegistrationService {

    private static final String CUSTOMER_ROLE = "CUSTOMER";

    private final UserRepository userRepository;
    private final RoleRepository roleRepository;
    private final PasswordEncoder passwordEncoder;
    private final UserMapper userMapper;

    public RegistrationService(UserRepository userRepository, RoleRepository roleRepository,
            PasswordEncoder passwordEncoder, UserMapper userMapper) {
        this.userRepository = userRepository;
        this.roleRepository = roleRepository;
        this.passwordEncoder = passwordEncoder;
        this.userMapper = userMapper;
    }

    @Transactional
    public UserResponse register(RegisterRequest request) {
        String email = normalizeEmail(request.email());
        String phone = normalizePhone(request.phone());

        if (userRepository.existsByEmailIgnoreCase(email)) {
            throw new EmailAlreadyRegisteredException();
        }
        if (phone != null && userRepository.existsByPhone(phone)) {
            throw new PhoneAlreadyRegisteredException();
        }

        Role customerRole = roleRepository.findByName(CUSTOMER_ROLE)
                .orElseThrow(() -> new IllegalStateException(
                        "CUSTOMER role is missing; ensure Flyway migrations have run."));

        User user = new User(
                email,
                phone,
                passwordEncoder.encode(request.password()),
                request.fullName().trim());
        user.addRole(customerRole);

        try {
            User saved = userRepository.saveAndFlush(user);
            return userMapper.toResponse(saved);
        } catch (DataIntegrityViolationException ex) {
            throw mapConstraintViolation(ex);
        }
    }

    private RuntimeException mapConstraintViolation(DataIntegrityViolationException ex) {
        String message = ex.getMostSpecificCause() == null ? "" : ex.getMostSpecificCause().getMessage();
        if (message != null && message.contains("uq_users_email_lower")) {
            return new EmailAlreadyRegisteredException();
        }
        if (message != null && message.contains("uq_users_phone")) {
            return new PhoneAlreadyRegisteredException();
        }
        return ex;
    }

    private String normalizeEmail(String email) {
        return email.trim().toLowerCase(Locale.ROOT);
    }

    private String normalizePhone(String phone) {
        if (phone == null) {
            return null;
        }
        String trimmed = phone.trim();
        return trimmed.isEmpty() ? null : trimmed;
    }
}
