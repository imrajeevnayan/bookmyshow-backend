package com.bookmyshow.gateway.config;

import static org.assertj.core.api.Assertions.assertThat;

import java.util.List;
import org.junit.jupiter.api.Test;
import org.springframework.security.authentication.AbstractAuthenticationToken;
import org.springframework.security.core.GrantedAuthority;
import org.springframework.security.oauth2.jwt.Jwt;

class SecurityConfigurationTest {

    private final SecurityConfiguration configuration = new SecurityConfiguration();

    @Test
    void mapsRolesClaimCollectionToRoleAuthorities() {
        Jwt jwt = Jwt.withTokenValue("token")
                .header("alg", "RS256")
                .claim("sub", "user-1")
                .claim("roles", List.of("ADMIN", "customer"))
                .build();

        AbstractAuthenticationToken authentication = configuration.jwtAuthenticationConverter().convert(jwt).block();

        assertThat(authentication).isNotNull();
        assertThat(authentication.getName()).isEqualTo("user-1");
        assertThat(authentication.getAuthorities())
                .extracting(GrantedAuthority::getAuthority)
                .containsExactlyInAnyOrder("ROLE_ADMIN", "ROLE_CUSTOMER");
    }

    @Test
    void handlesSingleRoleStringAndMissingRolesClaim() {
        Jwt singleRole = Jwt.withTokenValue("token")
                .header("alg", "RS256")
                .claim("sub", "user-2")
                .claim("roles", "ADMIN")
                .build();
        Jwt noRoles = Jwt.withTokenValue("token")
                .header("alg", "RS256")
                .claim("sub", "user-3")
                .build();

        AbstractAuthenticationToken withRole = configuration.jwtAuthenticationConverter().convert(singleRole).block();
        AbstractAuthenticationToken withoutRole = configuration.jwtAuthenticationConverter().convert(noRoles).block();

        assertThat(withRole).isNotNull();
        assertThat(withRole.getAuthorities())
                .extracting(GrantedAuthority::getAuthority)
                .containsExactly("ROLE_ADMIN");
        assertThat(withoutRole).isNotNull();
        assertThat(withoutRole.getAuthorities()).isEmpty();
    }
}
