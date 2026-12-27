package io.siroq.sdk;

/**
 * Common Siroq SDK operations implemented by both the live gRPC {@link SiroqClient}
 * and the in-memory {@link io.siroq.sdk.testing.MockSiroqClient} TestKit.
 */
public interface SiroqOperations extends AutoCloseable {

    int DEFAULT_MAX_IN_FLIGHT = 32;

    PublishAck publishRaw(String destination, String type, byte[] body, PublishOptions options);

    default PublishAck publishJson(String destination, String type, Object payload) {
        return publishJson(destination, type, payload, PublishOptions.defaults());
    }

    PublishAck publishJson(String destination, String type, Object payload, PublishOptions options);

    default PublishAck publish(PublishRequest<?> request) {
        if (request == null) {
            throw new SiroqValidationException("publish request is required");
        }
        if (request.payload() instanceof byte[] rawBytes) {
            return publishRaw(request.destination(), request.type(), rawBytes, request.options());
        }
        return publishJson(request.destination(), request.type(), request.payload(), request.options());
    }

    SiroqMessage<byte[]> requestRaw(String destination, String type, byte[] body, PublishOptions options);

    default <T> SiroqMessage<T> requestJson(String destination, String type, Object payload, Class<T> responseType) {
        return requestJson(destination, type, payload, responseType, PublishOptions.defaults());
    }

    <T> SiroqMessage<T> requestJson(String destination, String type, Object payload, Class<T> responseType, PublishOptions options);

    default <T> SiroqMessage<T> request(PublishRequest<?> request, Class<T> responseType) {
        if (request == null) {
            throw new SiroqValidationException("request is required");
        }
        return requestJson(request.destination(), request.type(), request.payload(), responseType, request.options());
    }

    default AutoCloseable subscribeRaw(String destination, String consumerGroup, SiroqMessageHandler<byte[]> handler) {
        return subscribeRaw(destination, consumerGroup, handler, DEFAULT_MAX_IN_FLIGHT);
    }

    AutoCloseable subscribeRaw(String destination, String consumerGroup, SiroqMessageHandler<byte[]> handler, int maxInFlight);

    default <T> AutoCloseable subscribeJson(String destination, String consumerGroup, Class<T> payloadType, SiroqMessageHandler<T> handler) {
        return subscribeJson(destination, consumerGroup, payloadType, handler, DEFAULT_MAX_IN_FLIGHT);
    }

    <T> AutoCloseable subscribeJson(String destination, String consumerGroup, Class<T> payloadType, SiroqMessageHandler<T> handler, int maxInFlight);

    @Override
    void close();
}
