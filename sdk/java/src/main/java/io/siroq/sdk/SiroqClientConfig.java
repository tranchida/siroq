package io.siroq.sdk;

import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.SerializationFeature;
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule;

import java.time.Duration;

/**
 * Configuration record for {@link SiroqClient}.
 */
public record SiroqClientConfig(
        String endpoint,
        String source,
        String apiKey,
        boolean plaintext,
        Duration nackDelay,
        Duration requestTimeout,
        ObjectMapper objectMapper
) {
    public static final Duration DEFAULT_NACK_DELAY = Duration.ofMillis(200);
    public static final Duration DEFAULT_REQUEST_TIMEOUT = Duration.ofSeconds(30);

    public SiroqClientConfig {
        if (endpoint == null || endpoint.isBlank()) {
            throw new SiroqValidationException("endpoint is required");
        }
        SiroqEnvelopeBuilder.validateSource(source);
        if (nackDelay == null) {
            nackDelay = DEFAULT_NACK_DELAY;
        }
        if (nackDelay.isNegative()) {
            throw new SiroqValidationException("nackDelay must be non-negative");
        }
        if (requestTimeout == null) {
            requestTimeout = DEFAULT_REQUEST_TIMEOUT;
        }
        if (requestTimeout.isNegative() || requestTimeout.isZero()) {
            throw new SiroqValidationException("requestTimeout must be positive");
        }
        if (objectMapper == null) {
            objectMapper = defaultObjectMapper();
        }
    }

    public static ObjectMapper defaultObjectMapper() {
        return new ObjectMapper()
                .registerModule(new JavaTimeModule())
                .disable(SerializationFeature.WRITE_DATES_AS_TIMESTAMPS)
                .disable(DeserializationFeature.FAIL_ON_UNKNOWN_PROPERTIES);
    }

    public static Builder builder() {
        return new Builder();
    }

    public static final class Builder {
        private String endpoint;
        private String source;
        private String apiKey;
        private boolean plaintext = true;
        private Duration nackDelay = DEFAULT_NACK_DELAY;
        private Duration requestTimeout = DEFAULT_REQUEST_TIMEOUT;
        private ObjectMapper objectMapper;

        private Builder() {
        }

        /**
         * Sets the Siroq gRPC Gateway {@code host:port} (e.g. {@code "127.0.0.1:9443"}).
         */
        public Builder endpoint(String endpoint) {
            this.endpoint = endpoint;
            return this;
        }

        /**
         * Sets the mandatory emitting application name ({@code X-Siroq-Source}).
         */
        public Builder source(String source) {
            this.source = source;
            return this;
        }

        /**
         * Sets the SDK API key ({@code srq_...}) sent via gRPC {@code x-api-key} metadata.
         */
        public Builder apiKey(String apiKey) {
            this.apiKey = apiKey;
            return this;
        }

        /**
         * Configures plaintext (insecure) gRPC transport (default {@code true} for local/dev parity).
         */
        public Builder plaintext(boolean plaintext) {
            this.plaintext = plaintext;
            return this;
        }

        /**
         * Enables TLS transport security on the gRPC channel.
         */
        public Builder useTls() {
            this.plaintext = false;
            return this;
        }

        /**
         * Sets the redelivery backoff delay sent on transient Nack retries (default 200ms).
         */
        public Builder nackDelay(Duration nackDelay) {
            this.nackDelay = nackDelay;
            return this;
        }

        /**
         * Sets the default synchronous request-reply deadline (default 30s).
         */
        public Builder requestTimeout(Duration requestTimeout) {
            this.requestTimeout = requestTimeout;
            return this;
        }

        /**
         * Sets a custom Jackson {@link ObjectMapper} for JSON serialization/deserialization.
         */
        public Builder objectMapper(ObjectMapper objectMapper) {
            this.objectMapper = objectMapper;
            return this;
        }

        public SiroqClientConfig build() {
            return new SiroqClientConfig(
                    endpoint,
                    source,
                    apiKey,
                    plaintext,
                    nackDelay,
                    requestTimeout,
                    objectMapper
            );
        }
    }
}
