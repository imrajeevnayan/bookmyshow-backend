package com.bookmyshow.user.domain.exception;

import org.springframework.http.HttpStatus;

public class UnsupportedGrantTypeException extends OAuthTokenException {

    public UnsupportedGrantTypeException() {
        super(HttpStatus.BAD_REQUEST, "unsupported_grant_type", "Only the client_credentials grant is supported.");
    }
}
