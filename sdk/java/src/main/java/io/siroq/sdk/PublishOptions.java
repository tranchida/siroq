package io.siroq.sdk;

import java.time.Duration;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.Map;

/**
 * Optional metadata and delivery parameters for outgoing Siroq envelopes.
 */
public record PublishOptions(
        String correlationId,
        String idempotencyKey,
        String traceparent,
        String tracestate,
        String contentType,
        Duration ttl,
        String tenant,
        int priority,
        Map<String, String> headers
) {
    private static final PublishOptions EMPTY = new PublishOptions(
            null, null, null, null, null, null, null, 0, Collections.emptyMap()
    );

    public PublishOptions {
        headers = headers == null
                ? Collections.emptyMap()
                : Collections.unmodifiableMap(new LinkedHashMap<>(headers));
    }

    public static PublishOptions defaults() {
        return EMPTY;
    }

    public static Builder builder() {
        return new Builder();
    }

    public PublishOptions withDefaultContentType(String defaultContentType) {
        if (this.contentType != null && !this.contentType.isBlank()) {
            return this;
        }
        return new PublishOptions(
                correlationId,
                idempotencyKey,
                traceparent,
                tracestate,
                defaultContentType,
                ttl,
                tenant,
                priority,
                headers
        );
    }

    public static final class Builder {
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

        public Builder correlationId(String correlationId) {
            this.correlationId = correlationId;
            return this;
        }

        public Builder idempotencyKey(String idempotencyKey) {
            this.idempotencyKey = idempotencyKey;
            return this;
        }

        public Builder traceparent(String traceparent) {
            this.traceparent = traceparent;
            return this;
        }

        public Builder tracestate(String tracestate) {
            this.tracestate = tracestate;
            return this;
        }

        public Builder contentType(String contentType) {
            this.contentType = contentType;
            return this;
        }

        public Builder ttl(Duration ttl) {
            this.ttl = ttl;
            return this;
        }

        public Builder tenant(String tenant) {
            this.tenant = tenant;
            return this;
        }

        public Builder priority(int priority) {
            this.priority = priority;
            return this;
        }

        public Builder header(String key, String value) {
            this.headers.put(key, value);
            return this;
        }

        public Builder headers(Map<String, String> headers) {
            if (headers != null) {
                this.headers.putAll(headers);
            }
            return this;
        }

        public PublishOptions build() {
            return new PublishOptions(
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
        }
    }
}
