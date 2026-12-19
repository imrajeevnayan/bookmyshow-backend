package com.bookmyshow.gateway.error;

import com.bookmyshow.gateway.filter.CorrelationIdFilter;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.UUID;
import org.springframework.core.io.buffer.DataBuffer;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.http.server.reactive.ServerHttpResponse;
import org.springframework.stereotype.Component;
import org.springframework.web.server.ServerWebExchange;
import reactor.core.publisher.Mono;

@Component
public class ApiErrorWriter {

    private final ObjectMapper objectMapper;

    public ApiErrorWriter(ObjectMapper objectMapper) {
        this.objectMapper = objectMapper;
    }

    public Mono<Void> write(ServerWebExchange exchange, HttpStatus status, String code, String message) {
        ServerHttpResponse response = exchange.getResponse();
        if (response.isCommitted()) {
            return Mono.empty();
        }
        response.setStatusCode(status);
        response.getHeaders().setContentType(MediaType.APPLICATION_JSON);
        String correlationId = exchange.getAttribute(CorrelationIdFilter.CORRELATION_ID_ATTR);
        if (correlationId == null) {
            correlationId = exchange.getRequest().getHeaders().getFirst(CorrelationIdFilter.HEADER);
        }
        if (correlationId == null) {
            correlationId = UUID.randomUUID().toString();
        }
        ApiError error = new ApiError(
                Instant.now(),
                status.value(),
                code,
                message,
                correlationId,
                exchange.getRequest().getPath().value());
        byte[] body = serialize(error);
        DataBuffer buffer = response.bufferFactory().wrap(body);
        return response.writeWith(Mono.just(buffer));
    }

    private byte[] serialize(ApiError error) {
        try {
            return objectMapper.writeValueAsBytes(error);
        } catch (JsonProcessingException ex) {
            String fallback = "{\"timestamp\":\"" + error.timestamp()
                    + "\",\"status\":" + error.status()
                    + ",\"code\":\"" + error.code()
                    + "\",\"message\":\"" + error.message()
                    + "\",\"correlationId\":\"" + error.correlationId()
                    + "\",\"path\":\"" + error.path() + "\"}";
            return fallback.getBytes(StandardCharsets.UTF_8);
        }
    }
}
