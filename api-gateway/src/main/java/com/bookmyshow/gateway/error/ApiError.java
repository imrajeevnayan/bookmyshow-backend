package com.bookmyshow.gateway.error;

import java.time.Instant;

public record ApiError(
        Instant timestamp,
        int status,
        String code,
        String message,
        String correlationId,
        String path) {
}
