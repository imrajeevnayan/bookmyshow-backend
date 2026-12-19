package com.bookmyshow.user.api.dto;

import java.util.UUID;

public record ContactResponse(
        UUID userId,
        String email,
        String phone,
        String fullName) {
}
