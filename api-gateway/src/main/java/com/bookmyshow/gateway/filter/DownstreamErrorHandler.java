package com.bookmyshow.gateway.filter;

import com.bookmyshow.gateway.error.ApiErrorWriter;
import java.net.ConnectException;
import java.net.NoRouteToHostException;
import java.net.UnknownHostException;
import java.util.concurrent.TimeoutException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.cloud.gateway.filter.GatewayFilterChain;
import org.springframework.cloud.gateway.filter.GlobalFilter;
import org.springframework.cloud.gateway.support.NotFoundException;
import org.springframework.core.Ordered;
import org.springframework.http.HttpStatus;
import org.springframework.stereotype.Component;
import org.springframework.web.reactive.function.client.WebClientRequestException;
import org.springframework.web.server.ServerWebExchange;
import reactor.core.publisher.Mono;

/**
 * Converts routing/connection failures into the standard JSON error envelope
 * instead of leaking container default error pages. Non-2xx responses produced
 * by downstream services are passed through unchanged by the gateway.
 */
@Component
public class DownstreamErrorHandler implements GlobalFilter, Ordered {

    private static final Logger LOGGER = LoggerFactory.getLogger(DownstreamErrorHandler.class);

    private final ApiErrorWriter errorWriter;

    public DownstreamErrorHandler(ApiErrorWriter errorWriter) {
        this.errorWriter = errorWriter;
    }

    @Override
    public Mono<Void> filter(ServerWebExchange exchange, GatewayFilterChain chain) {
        return chain.filter(exchange).onErrorResume(error -> {
            if (exchange.getResponse().isCommitted()) {
                return Mono.error(error);
            }
            Throwable root = rootCause(error);
            String correlationId = exchange.getAttribute(CorrelationIdFilter.CORRELATION_ID_ATTR);
            String path = exchange.getRequest().getPath().value();
            if (isTimeout(root)) {
                LOGGER.warn("Downstream timeout correlationId={} path={} error={}",
                        correlationId, path, error.getClass().getSimpleName());
                return errorWriter.write(exchange, HttpStatus.GATEWAY_TIMEOUT,
                        "GATEWAY_TIMEOUT", "The upstream service timed out.");
            }
            if (isConnectivityFailure(error, root)) {
                LOGGER.warn("Downstream unavailable correlationId={} path={} error={}",
                        correlationId, path, error.getClass().getSimpleName());
                return errorWriter.write(exchange, HttpStatus.SERVICE_UNAVAILABLE,
                        "DEPENDENCY_UNAVAILABLE", "The service is temporarily unavailable. Please retry.");
            }
            return Mono.error(error);
        });
    }

    private boolean isConnectivityFailure(Throwable error, Throwable root) {
        return error instanceof NotFoundException
                || error instanceof WebClientRequestException
                || root instanceof ConnectException
                || root instanceof UnknownHostException
                || root instanceof NoRouteToHostException;
    }

    private boolean isTimeout(Throwable root) {
        return root instanceof TimeoutException
                || root.getClass().getSimpleName().contains("Timeout");
    }

    private Throwable rootCause(Throwable error) {
        Throwable current = error;
        int depth = 0;
        while (current.getCause() != null && current.getCause() != current && depth++ < 10) {
            current = current.getCause();
        }
        return current;
    }

    @Override
    public int getOrder() {
        return Ordered.HIGHEST_PRECEDENCE + 5;
    }
}
