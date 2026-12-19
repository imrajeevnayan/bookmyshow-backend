package com.bookmyshow.user.api.error;

import com.bookmyshow.user.infrastructure.web.CorrelationIdFilter;
import jakarta.servlet.http.HttpServletRequest;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import org.slf4j.MDC;
import org.springframework.http.HttpStatus;
import org.springframework.stereotype.Component;

@Component
public class ApiErrorFactory {

    public ApiError create(HttpServletRequest request, HttpStatus status, String code, String message) {
        return create(request, status, code, message, null, null);
    }

    public ApiError create(HttpServletRequest request, HttpStatus status, String code, String message,
            List<FieldErrorItem> fieldErrors, Map<String, Object> details) {
        return new ApiError(
                Instant.now(),
                status.value(),
                code,
                message,
                correlationId(request),
                request.getRequestURI(),
                fieldErrors == null || fieldErrors.isEmpty() ? null : List.copyOf(fieldErrors),
                details == null || details.isEmpty() ? null : Map.copyOf(details));
    }

    private String correlationId(HttpServletRequest request) {
        Object attribute = request.getAttribute(CorrelationIdFilter.CORRELATION_ID_ATTRIBUTE);
        if (attribute instanceof String correlationId && !correlationId.isBlank()) {
            return correlationId;
        }
        String fromMdc = MDC.get(CorrelationIdFilter.MDC_KEY);
        return fromMdc == null || fromMdc.isBlank() ? UUID.randomUUID().toString() : fromMdc;
    }
}
