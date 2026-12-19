package com.bookmyshow.user.api.dto;

public record ServiceTokenResponse(
        String accessToken,
        String tokenType,
        long expiresIn,
        String scope) {
}
