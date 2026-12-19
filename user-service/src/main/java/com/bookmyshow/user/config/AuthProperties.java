package com.bookmyshow.user.config;

import jakarta.validation.constraints.Max;
import jakarta.validation.constraints.Min;
import jakarta.validation.constraints.NotNull;
import java.time.Duration;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.validation.annotation.Validated;

@Validated
@ConfigurationProperties(prefix = "app.auth")
public record AuthProperties(
        @Min(1) @Max(20) int maxFailedAttempts,
        @NotNull Duration lockDuration,
        @Min(10) @Max(16) int bcryptStrength) {
}
