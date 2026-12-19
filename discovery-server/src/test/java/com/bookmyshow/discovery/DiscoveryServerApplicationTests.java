package com.bookmyshow.discovery;

import org.junit.jupiter.api.Test;
import org.springframework.boot.test.context.SpringBootTest;

@SpringBootTest(
        webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT,
        properties = {
                "eureka.client.register-with-eureka=false",
                "eureka.client.fetch-registry=false",
                "management.tracing.enabled=false",
                "management.otlp.tracing.endpoint=http://localhost:4317"
        })
class DiscoveryServerApplicationTests {

    @Test
    void contextLoads() {
        // Verifies the Eureka server application context starts with local defaults.
    }
}
