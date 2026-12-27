package io.siroq.sdk;

/**
 * Thread-local context carrier for automatic end-to-end propagation of Siroq
 * {@code correlationId} and W3C {@code traceparent} across subscriber handlers and outgoing publishes.
 */
public final class SiroqContext {

    private static final ThreadLocal<String> CORRELATION_ID = new ThreadLocal<>();
    private static final ThreadLocal<String> TRACEPARENT = new ThreadLocal<>();

    private SiroqContext() {
    }

    public static String correlationId() {
        return CORRELATION_ID.get();
    }

    public static String traceparent() {
        return TRACEPARENT.get();
    }

    /**
     * Binds {@code correlationId} and {@code traceparent} for the current thread and returns an
     * {@link AutoCloseable} scope that restores previous values on close.
     */
    public static Scope openScope(String correlationId, String traceparent) {
        String prevCorr = CORRELATION_ID.get();
        String prevTp = TRACEPARENT.get();
        if (correlationId != null && !correlationId.isBlank()) {
            CORRELATION_ID.set(correlationId);
        }
        if (traceparent != null && !traceparent.isBlank()) {
            TRACEPARENT.set(traceparent);
        }
        return () -> {
            if (prevCorr == null) {
                CORRELATION_ID.remove();
            } else {
                CORRELATION_ID.set(prevCorr);
            }
            if (prevTp == null) {
                TRACEPARENT.remove();
            } else {
                TRACEPARENT.set(prevTp);
            }
        };
    }

    @FunctionalInterface
    public interface Scope extends AutoCloseable {
        @Override
        void close();
    }
}
