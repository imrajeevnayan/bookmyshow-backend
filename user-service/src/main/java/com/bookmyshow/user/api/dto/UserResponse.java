package com.bookmyshow.user.api.dto;

import java.time.Instant;
import java.util.List;
import java.util.UUID;

public record UserResponse(
        UUID id,
        String email,
        String fullName,
        String phone,
        List<String> roles,
        String status,
        boolean emailVerified,
        Instant createdAt,
        Instant lastLoginAt) {
}
