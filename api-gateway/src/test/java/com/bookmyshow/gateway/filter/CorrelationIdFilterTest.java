package com.bookmyshow.gateway.filter;

import static org.assertj.core.api.Assertions.assertThat;

import java.util.UUID;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.jupiter.api.Test;
import org.springframework.mock.http.server.reactive.MockServerHttpRequest;
import org.springframework.mock.web.server.MockServerWebExchange;
import org.springframework.web.server.ServerWebExchange;
import org.springframework.web.server.WebFilterChain;
import reactor.core.publisher.Mono;

class CorrelationIdFilterTest {

    private final CorrelationIdFilter filter = new CorrelationIdFilter();

    @Test
    void preservesValidIncomingCorrelationId() {
        String correlationId = UUID.randomUUID().toString();
        MockServerWebExchange exchange = MockServerWebExchange.from(
                MockServerHttpRequest.get("/api/v1/movies")
                        .header(CorrelationIdFilter.HEADER, correlationId)
                        .build());
        AtomicReference<ServerWebExchange> forwarded = new AtomicReference<>();
        WebFilterChain chain = mutated -> {
            forwarded.set(mutated);
            return Mono.empty();
        };

        filter.filter(exchange, chain).block();

        assertThat(forwarded.get().getRequest().getHeaders().getFirst(CorrelationIdFilter.HEADER))
                .isEqualTo(correlationId);
        assertThat(exchange.getResponse().getHeaders().getFirst(CorrelationIdFilter.HEADER))
                .isEqualTo(correlationId);
        String forwardedCorrelationId =
                forwarded.get().getAttribute(CorrelationIdFilter.CORRELATION_ID_ATTR);
        assertThat(forwardedCorrelationId).isEqualTo(correlationId);
    }

    @Test
    void replacesMissingOrInvalidCorrelationIdWithUuid() {
        for (String invalid : new String[] {null, "not-a-uuid", "123"}) {
            MockServerHttpRequest.BaseBuilder<?> requestBuilder = MockServerHttpRequest.get("/api/v1/movies");
            if (invalid != null) {
                requestBuilder.header(CorrelationIdFilter.HEADER, invalid);
            }
            MockServerWebExchange exchange = MockServerWebExchange.from(requestBuilder.build());
            AtomicReference<ServerWebExchange> forwarded = new AtomicReference<>();
            WebFilterChain chain = mutated -> {
                forwarded.set(mutated);
                return Mono.empty();
            };

            filter.filter(exchange, chain).block();

            String generated = exchange.getResponse().getHeaders().getFirst(CorrelationIdFilter.HEADER);
            assertThat(generated).isNotNull();
            assertThat(UUID.fromString(generated).toString()).isEqualTo(generated);
            assertThat(forwarded.get().getRequest().getHeaders().getFirst(CorrelationIdFilter.HEADER))
                    .isEqualTo(generated);
        }
    }
}
