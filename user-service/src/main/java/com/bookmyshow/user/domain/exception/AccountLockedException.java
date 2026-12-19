package com.bookmyshow.user.domain.exception;

import org.springframework.http.HttpStatus;

public class AccountLockedException extends BusinessException {

    public AccountLockedException(long retryAfterSeconds) {
        super(HttpStatus.LOCKED, "ACCOUNT_LOCKED",
                "This account is temporarily locked after repeated failed login attempts.",
                null, retryAfterSeconds);
    }
}
