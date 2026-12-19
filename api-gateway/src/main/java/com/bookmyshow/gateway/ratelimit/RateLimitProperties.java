package com.bookmyshow.gateway.ratelimit;

import java.util.List;
import org.springframework.boot.context.properties.ConfigurationProperties;

@ConfigurationProperties(prefix = "app.rate-limit")
public class RateLimitProperties {

    private boolean enabled = true;
    private boolean fallbackEnabled = true;
    private List<Rule> rules = List.of();

    public boolean isEnabled() {
        return enabled;
    }

    public void setEnabled(boolean enabled) {
        this.enabled = enabled;
    }

    public boolean isFallbackEnabled() {
        return fallbackEnabled;
    }

    public void setFallbackEnabled(boolean fallbackEnabled) {
        this.fallbackEnabled = fallbackEnabled;
    }

    public List<Rule> getRules() {
        return rules;
    }

    public void setRules(List<Rule> rules) {
        this.rules = rules == null ? List.of() : List.copyOf(rules);
    }

    public enum KeyScope {
        /** Always key by client IP (used for login/register/webhooks). */
        IP,
        /** Key by authenticated user subject when present, otherwise client IP. */
        AUTO
    }

    public record Rule(
            String id,
            List<String> methods,
            String pathPattern,
            int limit,
            int windowSeconds,
            KeyScope scope) {

        public Rule {
            if (id == null || id.isBlank()) {
                throw new IllegalArgumentException("Rate limit rule id is required");
            }
            if (pathPattern == null || pathPattern.isBlank()) {
                throw new IllegalArgumentException("Rate limit rule pathPattern is required for " + id);
            }
            if (limit <= 0) {
                throw new IllegalArgumentException("Rate limit rule limit must be positive for " + id);
            }
            if (windowSeconds <= 0) {
                throw new IllegalArgumentException("Rate limit rule windowSeconds must be positive for " + id);
            }
            methods = methods == null ? List.of() : List.copyOf(methods);
            if (methods.isEmpty()) {
                throw new IllegalArgumentException("Rate limit rule methods are required for " + id);
            }
            scope = scope == null ? KeyScope.AUTO : scope;
        }
    }
}
