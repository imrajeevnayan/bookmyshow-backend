package com.bookmyshow.user.domain.exception;

import org.springframework.http.HttpStatus;

public class InvalidClientException extends OAuthTokenException {

    public InvalidClientException() {
        super(HttpStatus.UNAUTHORIZED, "invalid_client", "Client authentication failed.");
    }
}
