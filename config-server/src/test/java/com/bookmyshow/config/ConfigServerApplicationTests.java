package com.bookmyshow.config;

import static org.assertj.core.api.Assertions.assertThat;

import java.util.List;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.cloud.config.environment.Environment;
import org.springframework.cloud.config.environment.PropertySource;
import org.springframework.cloud.config.server.environment.EnvironmentRepository;

@SpringBootTest(properties = {
        "eureka.client.register-with-eureka=false",
        "eureka.client.fetch-registry=false",
        "management.tracing.enabled=false",
        "management.otlp.tracing.endpoint=http://localhost:4317"
})
class ConfigServerApplicationTests {

    @Autowired
    private EnvironmentRepository environmentRepository;

    @Test
    void contextLoads() {
        // Verifies the native Config Server starts with the packaged repository.
    }

    @Test
    void servesSharedAndGatewaySpecificNativeConfiguration() {
        Environment environment = environmentRepository.findOne("api-gateway", "default", null);

        List<PropertySource> sources = environment.getPropertySources();
        assertThat(sources).isNotEmpty();
        assertThat(sources)
                .anySatisfy(source -> assertThat(source.getSource()
                        .containsKey("management.endpoints.web.exposure.include"))
                        .isTrue());
        Object gatewayTrustProperty = sources.stream()
                .map(PropertySource::getSource)
                .map(source -> source.get("app.gateway.trust-forwarded-headers"))
                .filter(value -> value != null)
                .findFirst()
                .orElse(null);
        assertThat(gatewayTrustProperty).isNotNull();
        assertThat(gatewayTrustProperty.toString()).isEqualTo("false");
    }

    @Test
    void unknownApplicationReturnsOnlySharedDefaults() {
        Environment environment = environmentRepository.findOne("no-such-service", "default", null);

        assertThat(environment.getPropertySources())
                .noneSatisfy(source -> assertThat(source.getSource()
                        .containsKey("app.gateway.trust-forwarded-headers"))
                        .isTrue());
    }
}
