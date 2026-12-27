package io.siroq.sdk.testing;

import io.siroq.sdk.SiroqMessage;

/**
 * Captures a canonical envelope published via {@link MockSiroqClient} alongside its assigned sequence.
 */
public record RecordedMessage(
        SiroqMessage<byte[]> message,
        long sequence
) {
}
