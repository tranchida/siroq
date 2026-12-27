package io.siroq.sdk;

import java.time.Duration;
import java.util.LinkedHashMap;
import java.util.Map;

/**
 * Fluent immutable request model combining destination, event type, payload, and {@link PublishOptions}.
 *
 * @param <T> payload type
 */
public record PublishRequest<T>(
        String destination,
        String type,
        T payload,
        PublishOptions options
) {
    public PublishRequest {
        options = options == null ? PublishOptions.defaults() : options;
    }

    public static <T> Builder<T> builder() {
        return new Builder<>();
    }

    public static final class Builder<T> {
        private String destination;
        private String type;
        private T payload;
        private String correlationId;
        private String idempotencyKey;
        private String traceparent;
        private String tracestate;
        private String contentType;
        private Duration ttl;
        private String tenant;
        private int priority;
        private final Map<String, String> headers = new LinkedHashMap<>();

        private Builder() {
        }

        public Builder<T> destination(String destination) {
            this.destination = destination;
            return this;
        }

        public Builder<T> type(String type) {
            this.type = type;
            return this;
        }

        public Builder<T> payload(T payload) {
            this.payload = payload;
            return this;
        }

        public Builder<T> correlationId(String correlationId) {
            this.correlationId = correlationId;
            return this;
        }

        public Builder<T> idempotencyKey(String idempotencyKey) {
            this.idempotencyKey = idempotencyKey;
            return this;
        }

        public Builder<T> traceparent(String traceparent) {
            this.traceparent = traceparent;
            return this;
        }

        public Builder<T> tracestate(String tracestate) {
            this.tracestate = tracestate;
            return this;
        }

        public Builder<T> contentType(String contentType) {
            this.contentType = contentType;
            return this;
        }

        public Builder<T> ttl(Duration ttl) {
            this.ttl = ttl;
            return this;
        }

        public Builder<T> tenant(String tenant) {
            this.tenant = tenant;
            return this;
        }

        public Builder<T> priority(int priority) {
            this.priority = priority;
            return this;
        }

        public Builder<T> header(String key, String value) {
            this.headers.put(key, value);
            return this;
        }

        public Builder<T> headers(Map<String, String> headers) {
            if (headers != null) {
                this.headers.putAll(headers);
            }
            return this;
        }

        public PublishRequest<T> build() {
            PublishOptions opts = new PublishOptions(
                    correlationId,
                    idempotencyKey,
                    traceparent,
                    tracestate,
                    contentType,
                    ttl,
                    tenant,
                    priority,
                    headers
            );
            return new PublishRequest<>(destination, type, payload, opts);
        }
    }
}
