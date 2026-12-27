package io.siroq.sdk.testing;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.siroq.proto.v1.Envelope;
import io.siroq.sdk.PermanentProcessingException;
import io.siroq.sdk.PublishAck;
import io.siroq.sdk.PublishOptions;
import io.siroq.sdk.SiroqClientConfig;
import io.siroq.sdk.SiroqContext;
import io.siroq.sdk.SiroqEnvelopeBuilder;
import io.siroq.sdk.SiroqMessage;
import io.siroq.sdk.SiroqMessageHandler;
import io.siroq.sdk.SiroqOperations;
import io.siroq.sdk.SiroqValidationException;

import java.io.IOException;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.function.Function;

/**
 * In-memory Siroq SDK TestKit implementing {@link SiroqOperations} with zero network or server dependencies.
 * Enforces the exact same client-side canonical envelope validation as {@link io.siroq.sdk.SiroqClient},
 * supports idempotency deduplication, request-reply stubs, and simulated subscription deliveries.
 */
public class MockSiroqClient implements SiroqOperations {

    private static final String MOCK_STREAM = "SIROQ_MSG";

    private final String source;
    private final ObjectMapper objectMapper;

    private final Object publishLock = new Object();
    private long sequence = 0L;
    private final Map<String, Long> seenIdempotencyKeys = new ConcurrentHashMap<>();
    private final List<RecordedMessage> published = new ArrayList<>();

    private final Map<String, Function<SiroqMessage<byte[]>, SiroqMessage<byte[]>>> requestStubs =
            new ConcurrentHashMap<>();
    private final Map<String, SubscriptionEntry> subscriptions = new ConcurrentHashMap<>();

    public MockSiroqClient() {
        this("test-app");
    }

    public MockSiroqClient(String source) {
        this(source, SiroqClientConfig.defaultObjectMapper());
    }

    public MockSiroqClient(String source, ObjectMapper objectMapper) {
        SiroqEnvelopeBuilder.validateSource(source);
        this.source = source;
        this.objectMapper = objectMapper == null ? SiroqClientConfig.defaultObjectMapper() : objectMapper;
    }

    public String source() {
        return source;
    }

    @Override
    public PublishAck publishRaw(String destination, String type, byte[] body, PublishOptions options) {
        Envelope env = SiroqEnvelopeBuilder.buildEnvelope(source, destination, type, body, options);
        synchronized (publishLock) {
            if (!env.getIdempotencyKey().isEmpty()) {
                Long prevSeq = seenIdempotencyKeys.get(env.getIdempotencyKey());
                if (prevSeq != null) {
                    return new PublishAck(env.getMessageId(), MOCK_STREAM, prevSeq, true);
                }
            }
            long seq = ++sequence;
            if (!env.getIdempotencyKey().isEmpty()) {
                seenIdempotencyKeys.put(env.getIdempotencyKey(), seq);
            }
            SiroqMessage<byte[]> recorded = SiroqEnvelopeBuilder.fromProto(env, 1);
            published.add(new RecordedMessage(recorded, seq));
            return new PublishAck(env.getMessageId(), MOCK_STREAM, seq, false);
        }
    }

    @Override
    public PublishAck publishJson(String destination, String type, Object payload, PublishOptions options) {
        byte[] json = serializeJson(payload);
        PublishOptions effective = (options == null ? PublishOptions.defaults() : options)
                .withDefaultContentType(SiroqEnvelopeBuilder.CONTENT_TYPE_JSON);
        return publishRaw(destination, type, json, effective);
    }

    /**
     * Registers a raw responder stub for synchronous request-reply calls to {@code destination}.
     */
    public MockSiroqClient onRequest(
            String destination,
            Function<SiroqMessage<byte[]>, SiroqMessage<byte[]>> responder
    ) {
        SiroqEnvelopeBuilder.validateDestination(destination, false);
        if (responder == null) {
            throw new SiroqValidationException("responder is required");
        }
        requestStubs.put(SiroqEnvelopeBuilder.normalizeDestination(destination), responder);
        return this;
    }

    /**
     * Registers a typed JSON responder stub for synchronous {@code requestJson} calls to {@code destination}.
     */
    public <Req, Resp> MockSiroqClient onRequestJson(
            String destination,
            Class<Req> requestType,
            Function<SiroqMessage<Req>, Resp> responder
    ) {
        if (requestType == null) {
            throw new SiroqValidationException("requestType is required");
        }
        if (responder == null) {
            throw new SiroqValidationException("responder is required");
        }
        return onRequest(destination, rawReq -> {
            Req decodedReq;
            try {
                decodedReq = objectMapper.readValue(rawReq.rawBody(), requestType);
            } catch (IOException e) {
                throw new IllegalStateException("Failed to deserialize mock request into " + requestType.getName(), e);
            }
            Resp respPayload = responder.apply(rawReq.withBody(decodedReq));
            byte[] respBytes = serializeJson(respPayload);
            return new SiroqMessage<>(
                    SiroqEnvelopeBuilder.newUuidV7(),
                    rawReq.correlationId(),
                    "mock-responder",
                    rawReq.type() + ".reply",
                    rawReq.destination(),
                    SiroqEnvelopeBuilder.CONTENT_TYPE_JSON,
                    Instant.now(),
                    "",
                    rawReq.traceparent(),
                    rawReq.tracestate(),
                    rawReq.tenant(),
                    rawReq.priority(),
                    1,
                    rawReq.headers(),
                    respBytes,
                    respBytes,
                    ""
            );
        });
    }

    @Override
    public SiroqMessage<byte[]> requestRaw(String destination, String type, byte[] body, PublishOptions options) {
        Envelope env = SiroqEnvelopeBuilder.buildEnvelope(source, destination, type, body, options);
        String dest = env.getDestination();
        Function<SiroqMessage<byte[]>, SiroqMessage<byte[]>> stub = requestStubs.get(dest);
        if (stub == null) {
            throw new IllegalStateException("No request stub registered for destination \"" + dest + "\"");
        }
        SiroqMessage<byte[]> reqMsg = SiroqEnvelopeBuilder.fromProto(env, 1);
        SiroqMessage<byte[]> reply = stub.apply(reqMsg);
        if (reply == null) {
            throw new IllegalStateException("Request stub returned null for destination \"" + dest + "\"");
        }
        return reply;
    }

    @Override
    public <T> SiroqMessage<T> requestJson(
            String destination,
            String type,
            Object payload,
            Class<T> responseType,
            PublishOptions options
    ) {
        if (responseType == null) {
            throw new SiroqValidationException("responseType is required");
        }
        byte[] json = serializeJson(payload);
        PublishOptions effective = (options == null ? PublishOptions.defaults() : options)
                .withDefaultContentType(SiroqEnvelopeBuilder.CONTENT_TYPE_JSON);
        SiroqMessage<byte[]> rawReply = requestRaw(destination, type, json, effective);
        if (responseType == byte[].class) {
            @SuppressWarnings("unchecked")
            SiroqMessage<T> cast = (SiroqMessage<T>) rawReply;
            return cast;
        }
        try {
            T decoded = objectMapper.readValue(rawReply.rawBody(), responseType);
            return rawReply.withBody(decoded);
        } catch (IOException e) {
            throw new IllegalStateException("Failed to deserialize JSON response into " + responseType.getName(), e);
        }
    }

    @Override
    public AutoCloseable subscribeRaw(
            String destination,
            String consumerGroup,
            SiroqMessageHandler<byte[]> handler,
            int maxInFlight
    ) {
        SiroqEnvelopeBuilder.validateSubscription(destination, consumerGroup, handler, maxInFlight);
        int effectiveMaxInFlight = SiroqEnvelopeBuilder.normalizeMaxInFlight(maxInFlight);
        String normalized = SiroqEnvelopeBuilder.normalizeDestination(destination);
        SubscriptionEntry entry = new SubscriptionEntry(normalized, consumerGroup.trim(), effectiveMaxInFlight, handler);
        subscriptions.put(normalized, entry);
        return () -> subscriptions.remove(normalized, entry);
    }

    @Override
    public <T> AutoCloseable subscribeJson(
            String destination,
            String consumerGroup,
            Class<T> payloadType,
            SiroqMessageHandler<T> handler,
            int maxInFlight
    ) {
        if (payloadType == null) {
            throw new SiroqValidationException("payloadType is required");
        }
        SiroqEnvelopeBuilder.validateSubscription(destination, consumerGroup, handler, maxInFlight);
        return subscribeRaw(destination, consumerGroup, rawMessage -> {
            T decoded;
            if (payloadType == byte[].class) {
                @SuppressWarnings("unchecked")
                T rawBody = (T) rawMessage.rawBody();
                decoded = rawBody;
            } else {
                try {
                    decoded = objectMapper.readValue(rawMessage.rawBody(), payloadType);
                } catch (IOException e) {
                    throw new PermanentProcessingException("invalid JSON body: " + e.getMessage(), e);
                }
            }
            handler.handle(rawMessage.withBody(decoded));
        }, maxInFlight);
    }

    /**
     * Delivers a raw {@link SiroqMessage} to a matching subscriber and returns {@link Outcome#ACK},
     * {@link Outcome#NACK}, or {@link Outcome#DLQ}.
     */
    public Outcome deliver(String destination, SiroqMessage<byte[]> message) {
        String normalized = SiroqEnvelopeBuilder.normalizeDestination(destination);
        SubscriptionEntry entry = findSubscription(normalized);
        if (entry == null) {
            throw new IllegalStateException("No subscriber registered for destination \"" + normalized + "\"");
        }

        String msgId = (message.messageId() == null || message.messageId().isBlank())
                ? SiroqEnvelopeBuilder.newUuidV7()
                : message.messageId();
        String corrId = (message.correlationId() == null || message.correlationId().isBlank())
                ? SiroqEnvelopeBuilder.newUuidV7()
                : message.correlationId();
        String tp = (message.traceparent() == null || message.traceparent().isBlank())
                ? SiroqEnvelopeBuilder.newTraceparent()
                : message.traceparent();
        int attempt = message.attempt() <= 0 ? 1 : message.attempt();
        Instant ts = message.timestamp() == null ? Instant.now() : message.timestamp();
        String dest = (message.destination() == null || message.destination().isBlank())
                ? normalized
                : message.destination();
        String ct = (message.contentType() == null || message.contentType().isBlank())
                ? SiroqEnvelopeBuilder.CONTENT_TYPE_JSON
                : message.contentType();

        SiroqMessage<byte[]> effectiveMsg = new SiroqMessage<>(
                msgId,
                corrId,
                message.source() == null ? source : message.source(),
                message.type() == null ? "test.event.v1" : message.type(),
                dest,
                ct,
                ts,
                message.idempotencyKey() == null ? "" : message.idempotencyKey(),
                tp,
                message.tracestate() == null ? "" : message.tracestate(),
                message.tenant() == null ? "" : message.tenant(),
                message.priority(),
                attempt,
                message.headers(),
                message.rawBody(),
                message.rawBody(),
                message.payloadRef() == null ? "" : message.payloadRef()
        );

        try (SiroqContext.Scope ignored = SiroqContext.openScope(effectiveMsg.correlationId(), effectiveMsg.traceparent())) {
            entry.handler().handle(effectiveMsg);
            return Outcome.ACK;
        } catch (Throwable err) {
            if (PermanentProcessingException.isPermanent(err)) {
                return Outcome.DLQ;
            }
            return Outcome.NACK;
        }
    }

    /**
     * Convenience helper that serializes {@code payload} as JSON and delivers it to {@code destination}.
     */
    public Outcome deliverJson(String destination, Object payload) {
        return deliverJson(destination, "test.event.v1", payload);
    }

    /**
     * Convenience helper that serializes {@code payload} as JSON with a specific {@code type} and delivers it.
     */
    public Outcome deliverJson(String destination, String type, Object payload) {
        byte[] bytes = serializeJson(payload);
        return deliverRaw(destination, type, bytes, SiroqEnvelopeBuilder.CONTENT_TYPE_JSON, Map.of());
    }

    /**
     * Convenience helper that delivers raw bytes (useful for testing malformed JSON DLQ routing).
     */
    public Outcome deliverRaw(String destination, byte[] body) {
        return deliverRaw(destination, "test.event.v1", body, SiroqEnvelopeBuilder.CONTENT_TYPE_JSON, Map.of());
    }

    public Outcome deliverRaw(
            String destination,
            String type,
            byte[] body,
            String contentType,
            Map<String, String> headers
    ) {
        SiroqMessage<byte[]> msg = new SiroqMessage<>(
                SiroqEnvelopeBuilder.newUuidV7(),
                SiroqEnvelopeBuilder.newUuidV7(),
                source,
                type,
                SiroqEnvelopeBuilder.normalizeDestination(destination),
                contentType,
                Instant.now(),
                "",
                SiroqEnvelopeBuilder.newTraceparent(),
                "",
                "",
                0,
                1,
                headers,
                body,
                body,
                ""
        );
        return deliver(destination, msg);
    }

    /**
     * Returns an immutable snapshot of all messages published via this {@link MockSiroqClient}.
     */
    public List<RecordedMessage> published() {
        synchronized (publishLock) {
            return List.copyOf(published);
        }
    }

    /**
     * Clears recorded published messages and idempotency keys.
     */
    public void clearPublished() {
        synchronized (publishLock) {
            published.clear();
            seenIdempotencyKeys.clear();
            sequence = 0L;
        }
    }

    public int subscriptionCount() {
        return subscriptions.size();
    }

    @Override
    public void close() {
        subscriptions.clear();
        requestStubs.clear();
    }

    private byte[] serializeJson(Object payload) {
        if (payload == null) {
            throw new SiroqValidationException("payload must not be null");
        }
        try {
            return objectMapper.writeValueAsBytes(payload);
        } catch (JsonProcessingException e) {
            throw new SiroqValidationException("failed to serialize JSON payload: " + e.getMessage(), e);
        }
    }

    private SubscriptionEntry findSubscription(String destination) {
        SubscriptionEntry exact = subscriptions.get(destination);
        if (exact != null) {
            return exact;
        }
        for (SubscriptionEntry entry : subscriptions.values()) {
            if (matchesPattern(entry.destination(), destination)) {
                return entry;
            }
        }
        return null;
    }

    static boolean matchesPattern(String pattern, String destination) {
        String[] patTokens = pattern.split("\\.", -1);
        String[] destTokens = destination.split("\\.", -1);
        for (int i = 0; i < patTokens.length; i++) {
            String p = patTokens[i];
            if (">".equals(p)) {
                return i < destTokens.length;
            }
            if (i >= destTokens.length) {
                return false;
            }
            if (!"*".equals(p) && !p.equals(destTokens[i])) {
                return false;
            }
        }
        return patTokens.length == destTokens.length;
    }

    private record SubscriptionEntry(
            String destination,
            String consumerGroup,
            int maxInFlight,
            SiroqMessageHandler<byte[]> handler
    ) {
    }
}
