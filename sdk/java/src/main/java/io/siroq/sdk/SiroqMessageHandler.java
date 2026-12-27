package io.siroq.sdk;

/**
 * Functional callback invoked for each message delivered by a Siroq subscription.
 * <ul>
 *   <li>Normal return: sends {@code AckMessage}</li>
 *   <li>Throwing {@link PermanentProcessingException}: sends {@code NackMessage{term=true}} (routes to {@code SIROQ_DLQ})</li>
 *   <li>Throwing any other exception: sends {@code NackMessage{term=false, delayMs=...}} for retry</li>
 * </ul>
 *
 * @param <T> deserialized payload type
 */
@FunctionalInterface
public interface SiroqMessageHandler<T> {
    void handle(SiroqMessage<T> message) throws Exception;
}
