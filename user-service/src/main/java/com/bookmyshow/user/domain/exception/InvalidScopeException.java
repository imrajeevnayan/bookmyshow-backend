package com.bookmyshow.user.domain.exception;

import org.springframework.http.HttpStatus;

public class InvalidScopeException extends OAuthTokenException {

    public InvalidScopeException() {
        super(HttpStatus.BAD_REQUEST, "invalid_scope", "One or more requested scopes are not allowed for this client.");
    }
}
