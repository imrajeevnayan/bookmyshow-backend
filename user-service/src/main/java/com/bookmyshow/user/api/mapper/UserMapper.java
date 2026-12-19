package com.bookmyshow.user.api.mapper;

import com.bookmyshow.user.api.dto.ContactResponse;
import com.bookmyshow.user.api.dto.UserResponse;
import com.bookmyshow.user.infrastructure.persistence.entity.User;
import org.springframework.stereotype.Component;

@Component
public class UserMapper {

    public UserResponse toResponse(User user) {
        return new UserResponse(
                user.getId(),
                user.getEmail(),
                user.getFullName(),
                user.getPhone(),
                user.roleNames(),
                user.getStatus().name(),
                user.isEmailVerified(),
                user.getCreatedAt(),
                user.getLastLoginAt());
    }

    public ContactResponse toContact(User user) {
        return new ContactResponse(user.getId(), user.getEmail(), user.getPhone(), user.getFullName());
    }
}
