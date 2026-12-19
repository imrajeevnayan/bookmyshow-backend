package com.bookmyshow.user.domain.exception;

import org.springframework.http.HttpStatus;

public class PhoneAlreadyRegisteredException extends BusinessException {

    public PhoneAlreadyRegisteredException() {
        super(HttpStatus.CONFLICT, "PHONE_ALREADY_REGISTERED", "An account with this phone number already exists.");
    }
}
