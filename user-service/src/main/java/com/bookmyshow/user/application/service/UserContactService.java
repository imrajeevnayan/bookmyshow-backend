package com.bookmyshow.user.application.service;

import com.bookmyshow.user.api.dto.ContactResponse;
import com.bookmyshow.user.api.mapper.UserMapper;
import com.bookmyshow.user.domain.exception.ResourceNotFoundException;
import com.bookmyshow.user.infrastructure.persistence.entity.User;
import com.bookmyshow.user.infrastructure.persistence.repository.UserRepository;
import java.util.UUID;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

@Service
public class UserContactService {

    private final UserRepository userRepository;
    private final UserMapper userMapper;

    public UserContactService(UserRepository userRepository, UserMapper userMapper) {
        this.userRepository = userRepository;
        this.userMapper = userMapper;
    }

    @Transactional(readOnly = true)
    public ContactResponse contact(UUID userId) {
        User user = userRepository.findById(userId).orElseThrow(ResourceNotFoundException::new);
        return userMapper.toContact(user);
    }
}
