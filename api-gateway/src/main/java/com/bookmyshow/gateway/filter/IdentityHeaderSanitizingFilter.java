package com.bookmyshow.gateway.filter;

import com.bookmyshow.gateway.config.GatewayProperties;
import java.util.Locale;
import java.util.Set;
import org.springframework.core.Ordered;
import org.springframework.stereotype.Component;
import org.springframework.web.server.ServerWebExchange;
import org.springframework.web.server.WebFilter;
import org.springframework.web.server.WebFilterChain;
import reactor.core.publisher.Mono;

/**
 * Removes identity, internal and hop-by-hop headers supplied by clients.
 * Callers can only authenticate with a valid JWT; identity claims are derived
 * from the validated token by downstream services. Forwarding headers are only
 * kept when the deployment explicitly trusts its ingress/load balancer.
 */
@Component
public class IdentityHeaderSanitizingFilter implements WebFilter, Ordered {

    private static final Set<String> HOP_BY_HOP_HEADERS = Set.of(
            "connection",
            "keep-alive",
            "proxy-authenticate",
            "proxy-authorization",
            "te",
            "trailer",
            "transfer-encoding",
            "upgrade");

    private final GatewayProperties gatewayProperties;

    public IdentityHeaderSanitizingFilter(GatewayProperties gatewayProperties) {
        this.gatewayProperties = gatewayProperties;
    }

    @Override
    public Mono<Void> filter(ServerWebExchange exchange, WebFilterChain chain) {
        boolean trustForwarded = gatewayProperties.trustForwardedHeaders();
        ServerWebExchange mutated = exchange.mutate()
                .request(exchange.getRequest().mutate()
                        .headers(headers -> headers.keySet()
                                .removeIf(name -> isUntrustedHeader(name, trustForwarded)))
                        .build())
                .build();
        return chain.filter(mutated);
    }

    static boolean isUntrustedHeader(String headerName, boolean trustForwardedHeaders) {
        String lower = headerName.toLowerCase(Locale.ROOT);
        if (HOP_BY_HOP_HEADERS.contains(lower)) {
            return true;
        }
        if (lower.equals("x-user-id")
                || lower.equals("x-acting-user-id")
                || lower.equals("x-forwarded-user")
                || lower.equals("x-remote-user")
                || lower.startsWith("x-actor-")
                || lower.startsWith("x-internal-")) {
            return true;
        }
        if (!trustForwardedHeaders) {
            return lower.equals("forwarded")
                    || lower.equals("x-real-ip")
                    || lower.startsWith("x-forwarded-");
        }
        return false;
    }

    @Override
    public int getOrder() {
        return Ordered.HIGHEST_PRECEDENCE + 20;
    }
}
