package com.bookmyshow.user.api.error;

import com.fasterxml.jackson.annotation.JsonInclude;
import java.time.Instant;
import java.util.List;
import java.util.Map;

@JsonInclude(JsonInclude.Include.NON_NULL)
public record ApiError(
        Instant timestamp,
        int status,
        String code,
        String message,
        String correlationId,
        String path,
        List<FieldErrorItem> fieldErrors,
        Map<String, Object> details) {
}
