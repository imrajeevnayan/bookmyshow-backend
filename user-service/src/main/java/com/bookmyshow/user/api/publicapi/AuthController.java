package com.bookmyshow.user.api.publicapi;

import com.bookmyshow.user.api.dto.LoginRequest;
import com.bookmyshow.user.api.dto.LogoutRequest;
import com.bookmyshow.user.api.dto.RefreshRequest;
import com.bookmyshow.user.api.dto.RegisterRequest;
import com.bookmyshow.user.api.dto.TokenResponse;
import com.bookmyshow.user.api.dto.UserResponse;
import com.bookmyshow.user.application.service.AuthenticationService;
import com.bookmyshow.user.application.service.LogoutService;
import com.bookmyshow.user.application.service.RegistrationService;
import jakarta.validation.Valid;
import java.util.UUID;
import org.springframework.http.HttpStatus;
import org.springframework.security.core.annotation.AuthenticationPrincipal;
import org.springframework.security.oauth2.jwt.Jwt;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.ResponseStatus;
import org.springframework.web.bind.annotation.RestController;

@RestController
@RequestMapping("/api/v1/users")
public class AuthController {

    private final RegistrationService registrationService;
    private final AuthenticationService authenticationService;
    private final LogoutService logoutService;

    public AuthController(RegistrationService registrationService,
            AuthenticationService authenticationService,
            LogoutService logoutService) {
        this.registrationService = registrationService;
        this.authenticationService = authenticationService;
        this.logoutService = logoutService;
    }

    @PostMapping("/register")
    @ResponseStatus(HttpStatus.CREATED)
    public UserResponse register(@Valid @RequestBody RegisterRequest request) {
        return registrationService.register(request);
    }

    @PostMapping("/login")
    public TokenResponse login(@Valid @RequestBody LoginRequest request) {
        return authenticationService.login(request);
    }

    @PostMapping("/refresh")
    public TokenResponse refresh(@Valid @RequestBody RefreshRequest request) {
        return authenticationService.refresh(request);
    }

    @PostMapping("/logout")
    @ResponseStatus(HttpStatus.NO_CONTENT)
    public void logout(@AuthenticationPrincipal Jwt jwt, @Valid @RequestBody LogoutRequest request) {
        logoutService.logout(UUID.fromString(jwt.getSubject()), request);
    }
}
