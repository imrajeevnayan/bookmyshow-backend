package com.bookmyshow.user.config;

import jakarta.validation.Valid;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotEmpty;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.validation.annotation.Validated;

@Validated
@ConfigurationProperties(prefix = "app.security")
public record ServiceClientProperties(@Valid Map<String, Client> serviceClients) {

    public ServiceClientProperties {
        serviceClients = serviceClients == null ? Map.of() : Map.copyOf(serviceClients);
    }

    public Optional<Client> find(String clientId) {
        return Optional.ofNullable(serviceClients.get(clientId));
    }

    public record Client(
            @NotBlank String secret,
            @NotEmpty Set<String> scopes,
            @NotEmpty Set<String> audiences) {

        public Client {
            scopes = scopes == null ? Set.of() : Set.copyOf(scopes);
            audiences = audiences == null ? Set.of() : Set.copyOf(audiences);
        }
    }
}
