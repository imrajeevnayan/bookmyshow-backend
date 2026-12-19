package com.bookmyshow.gateway.ratelimit;

import com.bookmyshow.gateway.config.GatewayProperties;
import com.bookmyshow.gateway.error.ApiErrorWriter;
import java.net.InetSocketAddress;
import java.time.Instant;
import java.util.Locale;
import java.util.regex.Pattern;
import org.springframework.cloud.gateway.filter.GatewayFilterChain;
import org.springframework.cloud.gateway.filter.GlobalFilter;
import org.springframework.core.Ordered;
import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpMethod;
import org.springframework.http.HttpStatus;
import org.springframework.security.authentication.AnonymousAuthenticationToken;
import org.springframework.security.core.Authentication;
import org.springframework.security.core.context.ReactiveSecurityContextHolder;
import org.springframework.security.core.context.SecurityContext;
import org.springframework.stereotype.Component;
import org.springframework.util.AntPathMatcher;
import org.springframework.util.StringUtils;
import org.springframework.web.server.ServerWebExchange;
import reactor.core.publisher.Mono;

/**
 * Applies the first matching route-specific token-bucket rule. Keying is by
 * client IP (always for IP-scoped rules, otherwise for anonymous callers) or
 * by the authenticated JWT subject. Exceeding a limit returns 429 with the
 * standard JSON envelope and Retry-After/X-RateLimit-* headers.
 */
@Component
public class RateLimitFilter implements GlobalFilter, Ordered {

    private static final Pattern SAFE_FORWARDED_IP = Pattern.compile("^[0-9A-Fa-f:.]{2,64}$");

    private final RateLimitProperties properties;
    private final RateLimitService rateLimitService;
    private final GatewayProperties gatewayProperties;
    private final ApiErrorWriter errorWriter;
    private final AntPathMatcher pathMatcher = new AntPathMatcher();

    public RateLimitFilter(
            RateLimitProperties properties,
            RateLimitService rateLimitService,
            GatewayProperties gatewayProperties,
            ApiErrorWriter errorWriter) {
        this.properties = properties;
        this.rateLimitService = rateLimitService;
        this.gatewayProperties = gatewayProperties;
        this.errorWriter = errorWriter;
    }

    @Override
    public Mono<Void> filter(ServerWebExchange exchange, GatewayFilterChain chain) {
        if (!properties.isEnabled()) {
            return chain.filter(exchange);
        }
        HttpMethod method = exchange.getRequest().getMethod();
        String path = exchange.getRequest().getPath().pathWithinApplication().value();
        if (method == null || method == HttpMethod.OPTIONS || path.startsWith("/actuator")) {
            return chain.filter(exchange);
        }
        RateLimitProperties.Rule rule = findRule(method, path);
        if (rule == null) {
            return chain.filter(exchange);
        }

        return resolveSubject(exchange, rule.scope())
                .flatMap(subject -> rateLimitService.tryAcquire(
                        rule, "ratelimit:" + rule.id() + ":" + subject))
                .flatMap(decision -> applyDecision(exchange, chain, rule, decision));
    }

    private Mono<Void> applyDecision(
            ServerWebExchange exchange,
            GatewayFilterChain chain,
            RateLimitProperties.Rule rule,
            RateLimitDecision decision) {
        HttpHeaders headers = exchange.getResponse().getHeaders();
        headers.set("X-RateLimit-Limit", Long.toString(decision.limit()));
        headers.set("X-RateLimit-Remaining", Long.toString(decision.remaining()));
        headers.set("RateLimit-Policy", rule.limit() + ";w=" + rule.windowSeconds());
        long resetEpochSeconds = Instant.now().getEpochSecond()
                + (decision.allowed() ? rule.windowSeconds() : decision.retryAfterSeconds());
        headers.set("X-RateLimit-Reset", Long.toString(resetEpochSeconds));

        if (decision.allowed()) {
            return chain.filter(exchange);
        }
        headers.set(HttpHeaders.RETRY_AFTER, Long.toString(decision.retryAfterSeconds()));
        return errorWriter.write(exchange, HttpStatus.TOO_MANY_REQUESTS, "RATE_LIMIT_EXCEEDED",
                "Too many requests. Please retry later.");
    }

    private RateLimitProperties.Rule findRule(HttpMethod method, String path) {
        for (RateLimitProperties.Rule rule : properties.getRules()) {
            if (methodMatches(rule, method) && pathMatcher.match(rule.pathPattern(), path)) {
                return rule;
            }
        }
        return null;
    }

    private boolean methodMatches(RateLimitProperties.Rule rule, HttpMethod method) {
        for (String configured : rule.methods()) {
            if ("*".equals(configured) || method.matches(configured.toUpperCase(Locale.ROOT))) {
                return true;
            }
        }
        return false;
    }

    private Mono<String> resolveSubject(ServerWebExchange exchange, RateLimitProperties.KeyScope scope) {
        String clientIp = clientIp(exchange);
        if (scope == RateLimitProperties.KeyScope.IP) {
            return Mono.just(clientIp);
        }
        return ReactiveSecurityContextHolder.getContext()
                .map(SecurityContext::getAuthentication)
                .filter(RateLimitFilter::isEndUser)
                .map(Authentication::getName)
                .filter(StringUtils::hasText)
                .defaultIfEmpty(clientIp);
    }

    private static boolean isEndUser(Authentication authentication) {
        return authentication != null
                && authentication.isAuthenticated()
                && !(authentication instanceof AnonymousAuthenticationToken);
    }

    private String clientIp(ServerWebExchange exchange) {
        if (gatewayProperties.trustForwardedHeaders()) {
            String forwardedFor = exchange.getRequest().getHeaders().getFirst("X-Forwarded-For");
            if (StringUtils.hasText(forwardedFor)) {
                String first = forwardedFor.split(",", 2)[0].trim();
                if (SAFE_FORWARDED_IP.matcher(first).matches()) {
                    return first;
                }
            }
        }
        InetSocketAddress remoteAddress = exchange.getRequest().getRemoteAddress();
        if (remoteAddress == null) {
            return "unknown";
        }
        if (remoteAddress.getAddress() != null) {
            return remoteAddress.getAddress().getHostAddress();
        }
        return remoteAddress.getHostString() != null ? remoteAddress.getHostString() : "unknown";
    }

    @Override
    public int getOrder() {
        // Runs before routing filters, after correlation/identity WebFilters and security authentication.
        return Ordered.HIGHEST_PRECEDENCE + 100;
    }
}
