package com.bookmyshow.user.infrastructure.security;

import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import org.springframework.core.convert.converter.Converter;
import org.springframework.security.authentication.AbstractAuthenticationToken;
import org.springframework.security.core.GrantedAuthority;
import org.springframework.security.core.authority.SimpleGrantedAuthority;
import org.springframework.security.oauth2.jwt.Jwt;
import org.springframework.security.oauth2.server.resource.authentication.JwtAuthenticationToken;
import org.springframework.stereotype.Component;

/**
 * Maps JWT claims to authorities used by the endpoint rules:
 * roles -> ROLE_*, scopes -> SCOPE_*, audiences -> AUD_*.
 */
@Component
public class JwtAuthenticationConverter implements Converter<Jwt, AbstractAuthenticationToken> {

    @Override
    public AbstractAuthenticationToken convert(Jwt jwt) {
        List<GrantedAuthority> authorities = new ArrayList<>();
        addPrefixedValues(jwt, "roles", "ROLE_", authorities);
        addScopes(jwt, "scope", authorities);
        addScopes(jwt, "scp", authorities);
        jwt.getAudience().forEach(audience -> authorities.add(new SimpleGrantedAuthority("AUD_" + audience)));
        if (jwt.hasClaim("client_id")) {
            authorities.add(new SimpleGrantedAuthority("ROLE_SERVICE"));
        }
        return new JwtAuthenticationToken(jwt, authorities, jwt.getSubject());
    }

    private static void addScopes(Jwt jwt, String claimName, List<GrantedAuthority> authorities) {
        Object value = jwt.getClaims().get(claimName);
        if (value instanceof String scopes) {
            for (String scope : scopes.split("\\s+")) {
                if (!scope.isBlank()) {
                    authorities.add(new SimpleGrantedAuthority("SCOPE_" + scope));
                }
            }
        } else if (value instanceof Collection<?> collection) {
            for (Object scope : collection) {
                if (scope != null && !scope.toString().isBlank()) {
                    authorities.add(new SimpleGrantedAuthority("SCOPE_" + scope));
                }
            }
        }
    }

    private static void addPrefixedValues(Jwt jwt, String claimName, String prefix,
            List<GrantedAuthority> authorities) {
        Object value = jwt.getClaims().get(claimName);
        if (value instanceof String single) {
            for (String item : single.split(",")) {
                if (!item.isBlank()) {
                    authorities.add(new SimpleGrantedAuthority(prefix + item.trim()));
                }
            }
        } else if (value instanceof Collection<?> collection) {
            for (Object item : collection) {
                if (item != null && !item.toString().isBlank()) {
                    authorities.add(new SimpleGrantedAuthority(prefix + item));
                }
            }
        }
    }
}
