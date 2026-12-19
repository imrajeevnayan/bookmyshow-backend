package com.bookmyshow.user.domain.exception;

import org.springframework.http.HttpStatus;

public class InvalidTargetException extends OAuthTokenException {

    public InvalidTargetException() {
        super(HttpStatus.BAD_REQUEST, "invalid_target", "The requested audience is not allowed for this client.");
    }
}
