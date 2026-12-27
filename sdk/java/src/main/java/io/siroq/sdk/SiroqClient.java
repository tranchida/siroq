package io.siroq.sdk;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.grpc.CallOptions;
import io.grpc.Channel;
import io.grpc.ClientCall;
import io.grpc.ClientInterceptor;
import io.grpc.ForwardingClientCall;
import io.grpc.ManagedChannel;
import io.grpc.ManagedChannelBuilder;
import io.grpc.Metadata;
import io.grpc.MethodDescriptor;
import io.grpc.stub.ClientCallStreamObserver;
import io.grpc.stub.ClientResponseObserver;
import io.siroq.proto.v1.AckMessage;
import io.siroq.proto.v1.Delivery;
import io.siroq.proto.v1.Envelope;
import io.siroq.proto.v1.GatewayServiceGrpc;
import io.siroq.proto.v1.NackMessage;
import io.siroq.proto.v1.SubscribeRequest;

import java.io.IOException;
import java.time.Duration;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;

/**
 * Official Java 21+ Siroq SDK client backed by gRPC {@code siroq.v1.GatewayService}.
 * Enforces the canonical Envelope contract client-side before any network I/O and attaches
 * {@code x-api-key} gRPC metadata when configured.
 */
public class SiroqClient implements SiroqOperations {

    private static final int MAX_GRPC_MESSAGE_BYTES = SiroqEnvelopeBuilder.DEFAULT_MAX_PAYLOAD_BYTES + (1 << 20);

    private final SiroqClientConfig config;
    private final ObjectMapper objectMapper;
    private final ManagedChannel channel;
    private final boolean ownsChannel;
    private final GatewayServiceGrpc.GatewayServiceBlockingStub blockingStub;
    private final GatewayServiceGrpc.GatewayServiceStub asyncStub;
    private final Set<AutoCloseable> activeSubscriptions = ConcurrentHashMap.newKeySet();

    public SiroqClient(SiroqClientConfig config) {
        if (config == null) {
            throw new SiroqValidationException("config is required");
        }
        this.config = config;
        this.objectMapper = config.objectMapper();
        ManagedChannelBuilder<?> builder = ManagedChannelBuilder.forTarget(config.endpoint())
                .maxInboundMessageSize(MAX_GRPC_MESSAGE_BYTES);
        if (config.plaintext()) {
            builder.usePlaintext();
        } else {
            builder.useTransportSecurity();
        }
        if (config.apiKey() != null && !config.apiKey().isBlank()) {
            builder.intercept(new ApiKeyClientInterceptor(config.apiKey()));
        }
        this.channel = builder.build();
        this.ownsChannel = true;
        this.blockingStub = GatewayServiceGrpc.newBlockingStub(channel);
        this.asyncStub = GatewayServiceGrpc.newStub(channel);
    }

    /**
     * Advanced constructor allowing callers (or tests) to supply a pre-configured {@link ManagedChannel}.
     */
    public SiroqClient(SiroqClientConfig config, ManagedChannel channel) {
        if (config == null) {
            throw new SiroqValidationException("config is required");
        }
        if (channel == null) {
            throw new SiroqValidationException("channel is required");
        }
        this.config = config;
        this.objectMapper = config.objectMapper();
        this.channel = channel;
        this.ownsChannel = false;
        if (config.apiKey() != null && !config.apiKey().isBlank()) {
            ApiKeyClientInterceptor interceptor = new ApiKeyClientInterceptor(config.apiKey());
            this.blockingStub = GatewayServiceGrpc.newBlockingStub(channel).withInterceptors(interceptor);
            this.asyncStub = GatewayServiceGrpc.newStub(channel).withInterceptors(interceptor);
        } else {
            this.blockingStub = GatewayServiceGrpc.newBlockingStub(channel);
            this.asyncStub = GatewayServiceGrpc.newStub(channel);
        }
    }

    public SiroqClientConfig config() {
        return config;
    }

    @Override
    public PublishAck publishRaw(String destination, String type, byte[] body, PublishOptions options) {
        Envelope envelope = SiroqEnvelopeBuilder.buildEnvelope(
                config.source(), destination, type, body, options
        );
        io.siroq.proto.v1.PublishAck ack = blockingStub.publish(envelope);
        return new PublishAck(
                ack.getMessageId(),
                ack.getStream(),
                ack.getSequence(),
                ack.getDuplicate()
        );
    }

    @Override
    public PublishAck publishJson(String destination, String type, Object payload, PublishOptions options) {
        byte[] json = serializeJson(payload);
        PublishOptions effective = (options == null ? PublishOptions.defaults() : options)
                .withDefaultContentType(SiroqEnvelopeBuilder.CONTENT_TYPE_JSON);
        return publishRaw(destination, type, json, effective);
    }

    @Override
    public SiroqMessage<byte[]> requestRaw(String destination, String type, byte[] body, PublishOptions options) {
        Envelope envelope = SiroqEnvelopeBuilder.buildEnvelope(
                config.source(), destination, type, body, options
        );
        Duration timeout = (options != null && options.ttl() != null && !options.ttl().isZero() && !options.ttl().isNegative())
                ? options.ttl()
                : config.requestTimeout();
        Envelope reply = blockingStub
                .withDeadlineAfter(timeout.toMillis(), TimeUnit.MILLISECONDS)
                .request(envelope);
        return SiroqEnvelopeBuilder.fromProto(reply, 1);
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
        String normalizedDest = SiroqEnvelopeBuilder.normalizeDestination(destination);

        SubscriptionHandle handle = new SubscriptionHandle(
                normalizedDest,
                consumerGroup.trim(),
                effectiveMaxInFlight,
                handler
        );
        activeSubscriptions.add(handle);
        handle.start();
        return handle;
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
                    // Malformed JSON routes straight to DLQ instead of infinite retry loops.
                    throw new PermanentProcessingException("invalid JSON body: " + e.getMessage(), e);
                }
            }
            handler.handle(rawMessage.withBody(decoded));
        }, maxInFlight);
    }

    @Override
    public void close() {
        for (AutoCloseable sub : activeSubscriptions) {
            try {
                sub.close();
            } catch (Exception ignored) {
                // best-effort shutdown of active subscriptions
            }
        }
        activeSubscriptions.clear();
        if (ownsChannel && !channel.isShutdown()) {
            channel.shutdown();
            try {
                if (!channel.awaitTermination(5, TimeUnit.SECONDS)) {
                    channel.shutdownNow();
                }
            } catch (InterruptedException e) {
                channel.shutdownNow();
                Thread.currentThread().interrupt();
            }
        }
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

    private final class SubscriptionHandle implements AutoCloseable {
        private final String destination;
        private final String consumerGroup;
        private final int maxInFlight;
        private final SiroqMessageHandler<byte[]> handler;
        private final ExecutorService executor = Executors.newVirtualThreadPerTaskExecutor();
        private final Semaphore inflightPermits;
        private final Object sendLock = new Object();
        private final AtomicBoolean closed = new AtomicBoolean(false);
        private final AtomicReference<ClientCallStreamObserver<SubscribeRequest>> requestStreamRef = new AtomicReference<>();

        SubscriptionHandle(
                String destination,
                String consumerGroup,
                int maxInFlight,
                SiroqMessageHandler<byte[]> handler
        ) {
            this.destination = destination;
            this.consumerGroup = consumerGroup;
            this.maxInFlight = maxInFlight;
            this.handler = handler;
            this.inflightPermits = new Semaphore(maxInFlight);
        }

        void start() {
            ClientResponseObserver<SubscribeRequest, Delivery> observer = new ClientResponseObserver<>() {
                @Override
                public void beforeStart(ClientCallStreamObserver<SubscribeRequest> requestStream) {
                    requestStreamRef.set(requestStream);
                }

                @Override
                public void onNext(Delivery delivery) {
                    if (closed.get()) {
                        return;
                    }
                    executor.execute(() -> dispatchDelivery(delivery));
                }

                @Override
                public void onError(Throwable t) {
                    closed.set(true);
                    activeSubscriptions.remove(SubscriptionHandle.this);
                    executor.shutdown();
                }

                @Override
                public void onCompleted() {
                    closed.set(true);
                    activeSubscriptions.remove(SubscriptionHandle.this);
                    executor.shutdown();
                }
            };

            asyncStub.subscribe(observer);
            SubscribeRequest startFrame = SubscribeRequest.newBuilder()
                    .setDestination(destination)
                    .setConsumerGroup(consumerGroup)
                    .setMaxInFlight(maxInFlight)
                    .setStart(true)
                    .build();
            sendFrame(startFrame);
        }

        private void dispatchDelivery(Delivery delivery) {
            boolean acquired = false;
            try {
                inflightPermits.acquire();
                acquired = true;
                if (closed.get()) {
                    return;
                }
                SiroqMessage<byte[]> msg = SiroqEnvelopeBuilder.fromProto(
                        delivery.getEnvelope(),
                        delivery.getAttempt()
                );
                try (SiroqContext.Scope ignored = SiroqContext.openScope(msg.correlationId(), msg.traceparent())) {
                    handler.handle(msg);
                }
                sendFrame(SubscribeRequest.newBuilder()
                        .setAck(AckMessage.newBuilder()
                                .setDeliveryId(delivery.getDeliveryId())
                                .build())
                        .build());
            } catch (InterruptedException ie) {
                Thread.currentThread().interrupt();
            } catch (Throwable err) {
                boolean permanent = PermanentProcessingException.isPermanent(err);
                String reason = err.getMessage() != null ? err.getMessage() : err.getClass().getSimpleName();
                NackMessage.Builder nack = NackMessage.newBuilder()
                        .setDeliveryId(delivery.getDeliveryId())
                        .setTerm(permanent)
                        .setReason(reason);
                if (!permanent && config.nackDelay().toMillis() > 0) {
                    nack.setDelayMs(config.nackDelay().toMillis());
                }
                sendFrame(SubscribeRequest.newBuilder()
                        .setNack(nack.build())
                        .build());
            } finally {
                if (acquired) {
                    inflightPermits.release();
                }
            }
        }

        private void sendFrame(SubscribeRequest frame) {
            synchronized (sendLock) {
                if (closed.get()) {
                    return;
                }
                ClientCallStreamObserver<SubscribeRequest> stream = requestStreamRef.get();
                if (stream != null) {
                    stream.onNext(frame);
                }
            }
        }

        @Override
        public void close() {
            if (!closed.compareAndSet(false, true)) {
                return;
            }
            activeSubscriptions.remove(this);
            synchronized (sendLock) {
                ClientCallStreamObserver<SubscribeRequest> stream = requestStreamRef.get();
                if (stream != null) {
                    try {
                        stream.onCompleted();
                    } catch (Exception ignored) {
                        stream.cancel("Subscription closed", null);
                    }
                }
            }
            executor.shutdown();
            try {
                if (!executor.awaitTermination(2, TimeUnit.SECONDS)) {
                    executor.shutdownNow();
                }
            } catch (InterruptedException e) {
                executor.shutdownNow();
                Thread.currentThread().interrupt();
            }
        }
    }

    /**
     * gRPC {@link ClientInterceptor} that injects the Siroq SDK API key in {@code x-api-key} metadata.
     */
    static final class ApiKeyClientInterceptor implements ClientInterceptor {

        static final Metadata.Key<String> API_KEY_METADATA_KEY =
                Metadata.Key.of("x-api-key", Metadata.ASCII_STRING_MARSHALLER);

        private final String apiKey;

        ApiKeyClientInterceptor(String apiKey) {
            this.apiKey = apiKey;
        }

        @Override
        public <ReqT, RespT> ClientCall<ReqT, RespT> interceptCall(
                MethodDescriptor<ReqT, RespT> method,
                CallOptions callOptions,
                Channel next
        ) {
            return new ForwardingClientCall.SimpleForwardingClientCall<>(next.newCall(method, callOptions)) {
                @Override
                public void start(Listener<RespT> responseListener, Metadata headers) {
                    headers.put(API_KEY_METADATA_KEY, apiKey);
                    super.start(responseListener, headers);
                }
            };
        }
    }
}
