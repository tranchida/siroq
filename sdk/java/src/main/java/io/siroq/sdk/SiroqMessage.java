package io.siroq.sdk;

import java.time.Instant;
import java.util.Arrays;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.Map;

/**
 * Decoded canonical Siroq message delivered to a subscriber or returned from a synchronous request.
 *
 * @param <T> deserialized payload type (or {@code byte[]} for raw messages)
 */
public record SiroqMessage<T>(
        String messageId,
        String correlationId,
        String source,
        String type,
        String destination,
        String contentType,
        Instant timestamp,
        String idempotencyKey,
        String traceparent,
        String tracestate,
        String tenant,
        int priority,
        int attempt,
        Map<String, String> headers,
        T body,
        byte[] rawBody,
        String payloadRef
) {
    public SiroqMessage {
        headers = headers == null
                ? Collections.emptyMap()
                : Collections.unmodifiableMap(new LinkedHashMap<>(headers));
        rawBody = rawBody == null ? new byte[0] : Arrays.copyOf(rawBody, rawBody.length);
    }

    @Override
    public byte[] rawBody() {
        return Arrays.copyOf(rawBody, rawBody.length);
    }

    /**
     * Convenience accessor for a custom business header (without the {@code X-Siroq-Meta-} wire prefix).
     */
    public String header(String key) {
        return headers.get(key);
    }

    /**
     * Returns a copy of this message with a newly decoded typed body.
     */
    public <U> SiroqMessage<U> withBody(U newBody) {
        return new SiroqMessage<>(
                messageId,
                correlationId,
                source,
                type,
                destination,
                contentType,
                timestamp,
                idempotencyKey,
                traceparent,
                tracestate,
                tenant,
                priority,
                attempt,
                headers,
                newBody,
                rawBody,
                payloadRef
        );
    }
}
