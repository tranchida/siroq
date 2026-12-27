package io.siroq.sdk.testing;

/**
 * Describes how a subscribed Siroq handler settled a simulated delivery in {@link MockSiroqClient}.
 */
public enum Outcome {
    ACK,
    NACK,
    DLQ
}
