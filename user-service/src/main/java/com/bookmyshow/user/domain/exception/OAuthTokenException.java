package com.bookmyshow.user.domain.exception;

import org.springframework.http.HttpStatus;

/**
 * OAuth2-style error raised by the internal client-credentials endpoint.
 * These are intentionally not wrapped in the public API error envelope.
 */
public class OAuthTokenException extends RuntimeException {

    private final HttpStatus status;
    private final String error;
    private final String errorDescription;

    public OAuthTokenException(HttpStatus status, String error, String errorDescription) {
        super(errorDescription);
        this.status = status;
        this.error = error;
        this.errorDescription = errorDescription;
    }

    public HttpStatus getStatus() {
        return status;
    }

    public String getError() {
        return error;
    }

    public String getErrorDescription() {
        return errorDescription;
    }
}
