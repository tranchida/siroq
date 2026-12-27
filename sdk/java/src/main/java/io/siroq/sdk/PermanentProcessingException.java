package io.siroq.sdk;

/**
 * Thrown by a Siroq subscriber handler to indicate an unrecoverable processing error.
 * The SDK immediately sends {@code NackMessage{term=true}} so the gateway routes the message
 * directly to {@code SIROQ_DLQ} instead of retrying.
 */
public class PermanentProcessingException extends RuntimeException {

    public PermanentProcessingException(String message) {
        super(message);
    }

    public PermanentProcessingException(String message, Throwable cause) {
        super(message, cause);
    }

    /**
     * Checks whether {@code throwable} or any cause in its chain is a {@link PermanentProcessingException}.
     */
    public static boolean isPermanent(Throwable throwable) {
        Throwable current = throwable;
        while (current != null) {
            if (current instanceof PermanentProcessingException) {
                return true;
            }
            current = current.getCause();
        }
        return false;
    }
}
