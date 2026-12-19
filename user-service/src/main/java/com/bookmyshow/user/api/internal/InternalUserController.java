package com.bookmyshow.user.api.internal;

import com.bookmyshow.user.api.dto.ContactResponse;
import com.bookmyshow.user.application.service.UserContactService;
import java.util.UUID;
import org.springframework.http.CacheControl;
import org.springframework.http.ResponseEntity;
import org.springframework.security.access.prepost.PreAuthorize;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

@RestController
@RequestMapping("/internal/v1/users")
public class InternalUserController {

    private final UserContactService userContactService;

    public InternalUserController(UserContactService userContactService) {
        this.userContactService = userContactService;
    }

    @GetMapping("/{userId}/contact")
    @PreAuthorize("hasAuthority('SCOPE_user:contact:read')")
    public ResponseEntity<ContactResponse> contact(@PathVariable UUID userId) {
        return ResponseEntity.ok()
                .cacheControl(CacheControl.noStore())
                .body(userContactService.contact(userId));
    }
}
