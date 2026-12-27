package io.siroq.sdk;

/**
 * Thrown when a Siroq canonical envelope, configuration, or subscription parameter fails
 * client-side validation before any network I/O occurs.
 */
public class SiroqValidationException extends RuntimeException {

    public SiroqValidationException(String message) {
        super(message);
    }

    public SiroqValidationException(String message, Throwable cause) {
        super(message, cause);
    }
}
