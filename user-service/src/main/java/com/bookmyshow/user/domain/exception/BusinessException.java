package com.bookmyshow.user.domain.exception;

import java.util.Map;
import org.springframework.http.HttpStatus;

public abstract class BusinessException extends RuntimeException {

    private final HttpStatus status;
    private final String code;
    private final Map<String, Object> details;
    private final Long retryAfterSeconds;

    protected BusinessException(HttpStatus status, String code, String message) {
        this(status, code, message, Map.of(), null);
    }

    protected BusinessException(HttpStatus status, String code, String message,
            Map<String, Object> details, Long retryAfterSeconds) {
        super(message);
        this.status = status;
        this.code = code;
        this.details = details == null ? Map.of() : Map.copyOf(details);
        this.retryAfterSeconds = retryAfterSeconds;
    }

    public HttpStatus getStatus() {
        return status;
    }

    public String getCode() {
        return code;
    }

    public Map<String, Object> getDetails() {
        return details;
    }

    public Long getRetryAfterSeconds() {
        return retryAfterSeconds;
    }
}
