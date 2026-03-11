package com.internal.mykafka.auth;

import java.time.Duration;

/**
 * Provides authentication tokens for MyKafka connections.
 *
 * MyKafka uses token-based authentication through the internal auth service
 * (NOT SASL/SCRAM/SSL like Apache Kafka).
 *
 * Supported authentication methods:
 * 1. Service Account: for service-to-service communication (recommended)
 * 2. User Delegation: for user-context operations
 * 3. Static Token: for testing only (NOT for production)
 *
 * Service accounts must be registered with the Platform Team via ServiceNow.
 * See: https://wiki.internal.company.com/platform/mykafka/auth-setup
 *
 * Usage:
 * <pre>{@code
 *   // Production: use service account
 *   TokenProvider provider = TokenProvider.fromServiceAccount("order-service");
 *
 *   // With explicit auth service URL (non-default environment)
 *   TokenProvider provider = TokenProvider.fromServiceAccount(
 *       "order-service",
 *       "https://auth.staging.internal.company.com"
 *   );
 *
 *   // Testing only
 *   TokenProvider provider = TokenProvider.staticToken("test-token-123");
 * }</pre>
 *
 * Token refresh is handled automatically. Default refresh interval is 45 minutes
 * (tokens expire after 60 minutes).
 */
public interface TokenProvider {

    /**
     * Get a valid authentication token.
     * Implementations should handle caching and refresh internally.
     */
    String getToken();

    /**
     * Force a token refresh. Call this if you receive an AUTH_EXPIRED error.
     */
    void refreshToken();

    /**
     * Create a TokenProvider using a service account.
     * The service account credentials are read from the internal auth service.
     *
     * @param serviceAccountName the registered service account name
     * @return a TokenProvider instance
     */
    static TokenProvider fromServiceAccount(String serviceAccountName) {
        return fromServiceAccount(serviceAccountName, "https://auth.internal.company.com");
    }

    /**
     * Create a TokenProvider using a service account with explicit auth service URL.
     */
    static TokenProvider fromServiceAccount(String serviceAccountName, String authServiceUrl) {
        // Implementation connects to internal auth service
        throw new UnsupportedOperationException("Requires internal-auth-sdk dependency");
    }

    /**
     * Create a TokenProvider with a static token. FOR TESTING ONLY.
     * Static tokens cannot be refreshed and will eventually expire.
     */
    static TokenProvider staticToken(String token) {
        return new TokenProvider() {
            @Override
            public String getToken() { return token; }

            @Override
            public void refreshToken() {
                throw new UnsupportedOperationException("Static tokens cannot be refreshed");
            }
        };
    }
}
