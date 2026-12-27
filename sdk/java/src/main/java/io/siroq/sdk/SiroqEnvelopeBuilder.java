package io.siroq.sdk;

import com.google.protobuf.ByteString;
import com.google.protobuf.Timestamp;
import io.siroq.proto.v1.Envelope;

import java.security.SecureRandom;
import java.time.Instant;
import java.util.HexFormat;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.UUID;
import java.util.regex.Pattern;

/**
 * Canonical Siroq envelope builder, client-side validator, UUIDv7 generator, and W3C Trace Context helper.
 * Mirrors the server-side validation contract in {@code internal/gateway/envelope.go}.
 */
public final class SiroqEnvelopeBuilder {

    public static final int DEFAULT_MAX_PAYLOAD_BYTES = 10 * 1024 * 1024; // 10 MiB
    public static final String CONTENT_TYPE_JSON = "application/json";
    public static final String CONTENT_TYPE_OCTET_STREAM = "application/octet-stream";

    private static final String SIROQ_MSG_PREFIX = "siroq.msg.";

    private static final Pattern SOURCE_PATTERN = Pattern.compile("^[a-zA-Z0-9][a-zA-Z0-9._-]{0,63}$");
    private static final Pattern TYPE_PATTERN = Pattern.compile("^[a-zA-Z0-9][a-zA-Z0-9._-]{1,127}$");
    private static final Pattern DEST_TOKEN_PATTERN = Pattern.compile("^[a-zA-Z0-9_-]+$");
    private static final Pattern TRACEPARENT_PATTERN = Pattern.compile("^00-[0-9a-f]{32}-[0-9a-f]{16}-[0-9a-f]{2}$");

    private static final SecureRandom RANDOM = new SecureRandom();
    private static final HexFormat HEX = HexFormat.of();

    private static long lastUuidMs = -1L;
    private static int lastUuidSeq = 0;

    private SiroqEnvelopeBuilder() {
    }

    /**
     * Generates a monotonically time-ordered RFC 9562 UUIDv7 string.
     */
    public static synchronized String newUuidV7() {
        long nowMs = System.currentTimeMillis();
        if (nowMs > lastUuidMs) {
            lastUuidMs = nowMs;
            lastUuidSeq = RANDOM.nextInt(1 << 11); // keep headroom for monotonicity within same ms
        } else {
            lastUuidSeq = (lastUuidSeq + 1) & 0x0FFF;
            if (lastUuidSeq == 0) {
                lastUuidMs++;
            }
            nowMs = lastUuidMs;
        }

        long msb = (nowMs << 16) | 0x7000L | (lastUuidSeq & 0x0FFFL);
        long lsb = (RANDOM.nextLong() & 0x3FFFFFFFFFFFFFFFL) | 0x8000000000000000L;
        return new UUID(msb, lsb).toString();
    }

    /**
     * Generates a valid W3C Trace Context {@code traceparent} ({@code 00-<32hex>-<16hex>-01}).
     */
    public static String newTraceparent() {
        byte[] traceId = new byte[16];
        byte[] spanId = new byte[8];
        do {
            RANDOM.nextBytes(traceId);
        } while (isAllZero(traceId));
        do {
            RANDOM.nextBytes(spanId);
        } while (isAllZero(spanId));
        return "00-" + HEX.formatHex(traceId) + "-" + HEX.formatHex(spanId) + "-01";
    }

    /**
     * Strips whitespace and an optional leading {@code siroq.msg.} prefix.
     */
    public static String normalizeDestination(String destination) {
        if (destination == null) {
            return "";
        }
        String trimmed = destination.trim();
        if (trimmed.startsWith(SIROQ_MSG_PREFIX)) {
            return trimmed.substring(SIROQ_MSG_PREFIX.length());
        }
        return trimmed;
    }

    public static void validateSource(String source) {
        if (source == null || !SOURCE_PATTERN.matcher(source).matches()) {
            throw new SiroqValidationException("invalid source \"" + source + "\"");
        }
    }

    public static void validateType(String type) {
        if (type == null || !TYPE_PATTERN.matcher(type).matches()) {
            throw new SiroqValidationException(
                    "invalid message type \"" + type + "\" (expected e.g. 'order.created.v1')");
        }
    }

    public static void validateDestination(String destination, boolean allowWildcard) {
        if (destination == null || destination.isBlank()) {
            throw new SiroqValidationException("destination is required");
        }
        String trimmed = destination.trim();
        if (trimmed.length() > 256) {
            throw new SiroqValidationException("destination exceeds 256 characters");
        }
        String normalized = normalizeDestination(trimmed);
        if (normalized.isEmpty()) {
            throw new SiroqValidationException("destination is required");
        }
        String[] tokens = normalized.split("\\.", -1);
        for (int i = 0; i < tokens.length; i++) {
            String token = tokens[i];
            if (token.isEmpty()) {
                throw new SiroqValidationException("empty token in destination \"" + destination + "\"");
            }
            if (allowWildcard && ("*".equals(token) || (">".equals(token) && i == tokens.length - 1))) {
                continue;
            }
            if (!DEST_TOKEN_PATTERN.matcher(token).matches()) {
                throw new SiroqValidationException(
                        "invalid token \"" + token + "\" in destination \"" + destination + "\"");
            }
        }
    }

    public static void validateSubscription(String destination, String consumerGroup, Object handler, int maxInFlight) {
        validateDestination(destination, true);
        if (consumerGroup == null || consumerGroup.isBlank()) {
            throw new SiroqValidationException("consumerGroup is required");
        }
        if (hasControlChars(consumerGroup)) {
            throw new SiroqValidationException("consumerGroup contains control characters");
        }
        if (handler == null) {
            throw new SiroqValidationException("handler is required");
        }
        if (maxInFlight < 0) {
            throw new SiroqValidationException("maxInFlight must be non-negative");
        }
    }

    public static int normalizeMaxInFlight(int maxInFlight) {
        if (maxInFlight < 0) {
            throw new SiroqValidationException("maxInFlight must be non-negative");
        }
        return maxInFlight == 0 ? SiroqOperations.DEFAULT_MAX_IN_FLIGHT : maxInFlight;
    }

    /**
     * Constructs and strictly validates a canonical Protobuf {@link Envelope} before network I/O.
     */
    public static Envelope buildEnvelope(
            String source,
            String destination,
            String type,
            byte[] body,
            PublishOptions options
    ) {
        PublishOptions opts = options == null ? PublishOptions.defaults() : options;

        validateSource(source);
        validateType(type);
        validateDestination(destination, false);

        if (body == null || body.length == 0) {
            throw new SiroqValidationException("body must not be empty");
        }
        if (body.length > DEFAULT_MAX_PAYLOAD_BYTES) {
            throw new SiroqValidationException(
                    "body size " + body.length + " exceeds max " + DEFAULT_MAX_PAYLOAD_BYTES + " bytes");
        }

        String contentType = (opts.contentType() == null || opts.contentType().isBlank())
                ? CONTENT_TYPE_OCTET_STREAM
                : opts.contentType();
        if (hasControlChars(contentType)) {
            throw new SiroqValidationException("contentType contains control characters");
        }

        String messageId = newUuidV7();

        String correlationId = opts.correlationId();
        if (correlationId == null || correlationId.isBlank()) {
            correlationId = SiroqContext.correlationId();
        }
        if (correlationId == null || correlationId.isBlank()) {
            correlationId = newUuidV7();
        }
        if (hasControlChars(correlationId)) {
            throw new SiroqValidationException("correlationId contains control characters");
        }

        String traceparent = opts.traceparent();
        if (traceparent == null || traceparent.isBlank()) {
            traceparent = SiroqContext.traceparent();
        }
        if (traceparent == null || traceparent.isBlank()) {
            traceparent = newTraceparent();
        }
        if (!TRACEPARENT_PATTERN.matcher(traceparent).matches()) {
            throw new SiroqValidationException("invalid W3C traceparent \"" + traceparent + "\"");
        }

        String tracestate = opts.tracestate() == null ? "" : opts.tracestate();
        if (!tracestate.isEmpty() && hasControlChars(tracestate)) {
            throw new SiroqValidationException("tracestate contains control characters");
        }

        String idempotencyKey = opts.idempotencyKey() == null ? "" : opts.idempotencyKey();
        if (!idempotencyKey.isEmpty() && hasControlChars(idempotencyKey)) {
            throw new SiroqValidationException("idempotencyKey contains control characters");
        }

        long ttlMs = 0L;
        if (opts.ttl() != null) {
            if (opts.ttl().isNegative()) {
                throw new SiroqValidationException("ttl must be non-negative");
            }
            ttlMs = opts.ttl().toMillis();
        }

        int priority = opts.priority();
        if (priority < 0 || priority > 9) {
            throw new SiroqValidationException("priority must be between 0 and 9");
        }

        String tenant = opts.tenant() == null ? "" : opts.tenant();
        if (!tenant.isEmpty() && hasControlChars(tenant)) {
            throw new SiroqValidationException("tenant contains control characters");
        }

        Map<String, String> headers = opts.headers();
        for (Map.Entry<String, String> entry : headers.entrySet()) {
            String key = entry.getKey();
            String value = entry.getValue();
            if (key == null || key.isBlank() || hasControlChars(key) || value == null || hasControlChars(value)) {
                throw new SiroqValidationException("invalid custom header \"" + key + "\"");
            }
        }

        Instant now = Instant.now();
        Timestamp ts = Timestamp.newBuilder()
                .setSeconds(now.getEpochSecond())
                .setNanos(now.getNano())
                .build();

        return Envelope.newBuilder()
                .setMessageId(messageId)
                .setCorrelationId(correlationId)
                .setSource(source)
                .setType(type)
                .setDestination(normalizeDestination(destination))
                .setContentType(contentType)
                .setTimestamp(ts)
                .setIdempotencyKey(idempotencyKey)
                .setTraceparent(traceparent)
                .setTracestate(tracestate)
                .setTtlMs(ttlMs)
                .setTenant(tenant)
                .setPriority(priority)
                .putAllHeaders(headers)
                .setBody(ByteString.copyFrom(body))
                .build();
    }

    /**
     * Converts a Protobuf {@link Envelope} into a raw {@link SiroqMessage}.
     */
    public static SiroqMessage<byte[]> fromProto(Envelope env, int attempt) {
        if (env == null) {
            return new SiroqMessage<>(
                    "", "", "", "", "", CONTENT_TYPE_OCTET_STREAM,
                    Instant.EPOCH, "", "", "", "", 0, attempt,
                    Map.of(), new byte[0], new byte[0], ""
            );
        }
        Instant timestamp = env.hasTimestamp()
                ? Instant.ofEpochSecond(env.getTimestamp().getSeconds(), env.getTimestamp().getNanos())
                : Instant.EPOCH;
        byte[] rawBytes = env.getBody().toByteArray();
        return new SiroqMessage<>(
                env.getMessageId(),
                env.getCorrelationId(),
                env.getSource(),
                env.getType(),
                env.getDestination(),
                env.getContentType(),
                timestamp,
                env.getIdempotencyKey(),
                env.getTraceparent(),
                env.getTracestate(),
                env.getTenant(),
                env.getPriority(),
                attempt,
                new LinkedHashMap<>(env.getHeadersMap()),
                rawBytes,
                rawBytes,
                env.getPayloadRef()
        );
    }

    public static boolean hasControlChars(String s) {
        for (int i = 0; i < s.length(); i++) {
            char c = s.charAt(i);
            if (c == '\r' || c == '\n' || c == '\0') {
                return true;
            }
        }
        return false;
    }

    private static boolean isAllZero(byte[] bytes) {
        for (byte b : bytes) {
            if (b != 0) {
                return false;
            }
        }
        return true;
    }
}
