package io.siroq.sdk;

import io.siroq.sdk.testing.MockSiroqClient;
import io.siroq.sdk.testing.Outcome;
import io.siroq.sdk.testing.RecordedMessage;
import org.junit.jupiter.api.Assumptions;
import org.junit.jupiter.api.Test;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.regex.Pattern;

import static org.junit.jupiter.api.Assertions.*;

class SiroqSdkTest {

    private static final Pattern W3C_TRACEPARENT_RE =
            Pattern.compile("^00-[0-9a-f]{32}-[0-9a-f]{16}-[0-9a-f]{2}$");

    record OrderEvent(String orderId, double amount) {
    }

    record QuoteReply(String orderId, double amount, String currency) {
    }

    static class OrderEventListenerBean {
        final List<SiroqMessage<OrderEvent>> fullMessages = new ArrayList<>();
        final List<OrderEvent> directPayloads = new ArrayList<>();

        @SiroqListener(destination = "orders.validated", consumerGroup = "order-workers", maxInFlight = 16)
        void onOrderValidated(SiroqMessage<OrderEvent> msg) {
            switch (msg.body().orderId()) {
                case "OK" -> fullMessages.add(msg);
                case "RETRY" -> throw new IllegalStateException("temporary downstream outage");
                default -> throw new PermanentProcessingException("invalid order: " + msg.body().orderId());
            }
        }

        @SiroqListener(destination = "orders.audit", consumerGroup = "audit-workers")
        void onOrderAudit(OrderEvent event) {
            directPayloads.add(event);
        }
    }

    @Test
    void clientSideValidationRejectsInvalidInputsBeforeNetworkIO() {
        // Point real SiroqClient to an unreachable port; validation MUST fail locally before any gRPC call.
        SiroqClientConfig cfg = SiroqClientConfig.builder()
                .endpoint("127.0.0.1:1")
                .source("erp-orders")
                .apiKey("srq_test_key")
                .build();

        try (SiroqClient client = new SiroqClient(cfg)) {
            // Invalid single-char type
            assertThrows(SiroqValidationException.class, () ->
                    client.publishJson("orders.ingest", "x", new OrderEvent("ORD-1", 10.0)));

            // Invalid destination (empty / trailing dot / wildcard on publish)
            assertThrows(SiroqValidationException.class, () ->
                    client.publishJson("", "order.created.v1", new OrderEvent("ORD-1", 10.0)));
            assertThrows(SiroqValidationException.class, () ->
                    client.publishJson("orders.", "order.created.v1", new OrderEvent("ORD-1", 10.0)));
            assertThrows(SiroqValidationException.class, () ->
                    client.publishJson("orders.*", "order.created.v1", new OrderEvent("ORD-1", 10.0)));

            // Invalid traceparent
            assertThrows(SiroqValidationException.class, () ->
                    client.publishJson("orders.ingest", "order.created.v1", new OrderEvent("ORD-1", 10.0),
                            PublishOptions.builder().traceparent("not-a-traceparent").build()));

            // Negative TTL
            assertThrows(SiroqValidationException.class, () ->
                    client.publishJson("orders.ingest", "order.created.v1", new OrderEvent("ORD-1", 10.0),
                            PublishOptions.builder().ttl(Duration.ofSeconds(-5)).build()));

            // Priority outside 0..9
            assertThrows(SiroqValidationException.class, () ->
                    client.publishJson("orders.ingest", "order.created.v1", new OrderEvent("ORD-1", 10.0),
                            PublishOptions.builder().priority(10).build()));

            // Control characters in header
            assertThrows(SiroqValidationException.class, () ->
                    client.publishJson("orders.ingest", "order.created.v1", new OrderEvent("ORD-1", 10.0),
                            PublishOptions.builder().header("region", "EU\r\nInjected").build()));

            // Null payload / empty raw body
            assertThrows(SiroqValidationException.class, () ->
                    client.publishJson("orders.ingest", "order.created.v1", null));
            assertThrows(SiroqValidationException.class, () ->
                    client.publishRaw("orders.ingest", "order.created.v1", new byte[0], PublishOptions.defaults()));

            // Invalid subscription parameters
            assertThrows(SiroqValidationException.class, () ->
                    client.subscribeJson("orders.>", "", OrderEvent.class, msg -> {}, 32));
            assertThrows(SiroqValidationException.class, () ->
                    client.subscribeJson("orders.>", "workers", OrderEvent.class, null, 32));
            assertThrows(SiroqValidationException.class, () ->
                    client.subscribeJson("orders.>", "workers", OrderEvent.class, msg -> {}, -1));
        }

        // Invalid client config source
        assertThrows(SiroqValidationException.class, () ->
                SiroqClientConfig.builder().endpoint("127.0.0.1:9443").source("bad source!").build());
    }

    @Test
    void uuidV7IsTimeOrderedAndTraceparentIsValidW3C() {
        String id1 = SiroqEnvelopeBuilder.newUuidV7();
        String id2 = SiroqEnvelopeBuilder.newUuidV7();
        String id3 = SiroqEnvelopeBuilder.newUuidV7();

        UUID u1 = UUID.fromString(id1);
        UUID u2 = UUID.fromString(id2);
        UUID u3 = UUID.fromString(id3);

        assertEquals(7, u1.version());
        assertEquals(7, u2.version());
        assertEquals(7, u3.version());
        assertEquals(2, u1.variant());
        assertTrue(id1.compareTo(id2) < 0, "UUIDv7 must be monotonically time-ordered");
        assertTrue(id2.compareTo(id3) < 0, "UUIDv7 must be monotonically time-ordered");

        String tp = SiroqEnvelopeBuilder.newTraceparent();
        assertTrue(W3C_TRACEPARENT_RE.matcher(tp).matches(), "Invalid W3C traceparent: " + tp);
        assertTrue(tp.endsWith("-01"));
    }

    @Test
    void fluentPublishRequestBuilderAndMockIdempotencyDedup() {
        try (MockSiroqClient mock = new MockSiroqClient("erp-orders")) {
            PublishRequest<OrderEvent> req1 = PublishRequest.<OrderEvent>builder()
                    .destination("siroq.msg.orders.ingest")
                    .type("order.created.v1")
                    .payload(new OrderEvent("ORD-1", 42.5))
                    .idempotencyKey("ord-1")
                    .tenant("acme-ch")
                    .priority(5)
                    .ttl(Duration.ofSeconds(60))
                    .header("region", "EU")
                    .build();

            PublishAck ack1 = mock.publish(req1);
            assertFalse(ack1.duplicate());
            assertEquals("SIROQ_MSG", ack1.stream());
            assertEquals(1L, ack1.sequence());
            assertEquals(7, UUID.fromString(ack1.messageId()).version());

            // Second publish with same idempotencyKey is deduplicated
            PublishAck ack2 = mock.publishJson(
                    "orders.ingest",
                    "order.created.v1",
                    new OrderEvent("ORD-1", 42.5),
                    PublishOptions.builder().idempotencyKey("ord-1").build()
            );
            assertTrue(ack2.duplicate());
            assertEquals(ack1.sequence(), ack2.sequence());

            List<RecordedMessage> recorded = mock.published();
            assertEquals(1, recorded.size());
            SiroqMessage<byte[]> msg = recorded.getFirst().message();
            assertEquals("erp-orders", msg.source());
            assertEquals("orders.ingest", msg.destination());
            assertEquals("order.created.v1", msg.type());
            assertEquals("application/json", msg.contentType());
            assertEquals("acme-ch", msg.tenant());
            assertEquals(5, msg.priority());
            assertEquals("EU", msg.header("region"));
            assertTrue(W3C_TRACEPARENT_RE.matcher(msg.traceparent()).matches());
            assertNotNull(msg.correlationId());
            assertFalse(msg.correlationId().isBlank());
            assertNotNull(msg.timestamp());
        }
    }

    @Test
    void mockRequestJsonStubAndContextPropagation() {
        try (MockSiroqClient mock = new MockSiroqClient("checkout-svc")) {
            mock.onRequestJson("pricing.quote", OrderEvent.class, req ->
                    new QuoteReply(req.body().orderId(), req.body().amount() * 1.1, "CHF"));

            String expectedTp = "00-11111111111111111111111111111111-2222222222222222-01";
            try (SiroqContext.Scope ignored = SiroqContext.openScope("corr-ctx-99", expectedTp)) {
                SiroqMessage<QuoteReply> reply = mock.requestJson(
                        "pricing.quote",
                        "pricing.quote.v1",
                        new OrderEvent("ORD-99", 100.0),
                        QuoteReply.class
                );

                assertEquals("ORD-99", reply.body().orderId());
                assertEquals(110.0, reply.body().amount(), 0.001);
                assertEquals("CHF", reply.body().currency());
                assertEquals("corr-ctx-99", reply.correlationId());
                assertEquals(expectedTp, reply.traceparent());
            }
        }
    }

    @Test
    void mockSubscribeAckNackDlqAndMalformedJson() throws Exception {
        try (MockSiroqClient mock = new MockSiroqClient("erp-orders")) {
            AutoCloseable sub = mock.subscribeJson(
                    "orders.validated",
                    "workers",
                    OrderEvent.class,
                    msg -> {
                        switch (msg.body().orderId()) {
                            case "OK" -> { /* ACK */ }
                            case "RETRY" -> throw new RuntimeException("temporary outage");
                            default -> throw new PermanentProcessingException("poison pill");
                        }
                    },
                    16
            );

            assertEquals(Outcome.ACK, mock.deliverJson("orders.validated", new OrderEvent("OK", 10.0)));
            assertEquals(Outcome.NACK, mock.deliverJson("orders.validated", new OrderEvent("RETRY", 10.0)));
            assertEquals(Outcome.DLQ, mock.deliverJson("orders.validated", new OrderEvent("POISON", 10.0)));

            // Malformed JSON routes immediately to DLQ instead of infinite retry loop
            assertEquals(Outcome.DLQ, mock.deliverRaw("orders.validated", "{not-json".getBytes(StandardCharsets.UTF_8)));

            sub.close();
            assertEquals(0, mock.subscriptionCount());
        }
    }

    @Test
    void declarativeSiroqListenerContainerBindsAndUnbindsBeans() {
        try (MockSiroqClient mock = new MockSiroqClient("erp-orders")) {
            OrderEventListenerBean listenerBean = new OrderEventListenerBean();
            try (SiroqListenerContainer container = SiroqListenerContainer.bind(mock, listenerBean)) {
                assertEquals(2, container.activeSubscriptionCount());

                assertEquals(Outcome.ACK, mock.deliverJson("orders.validated", new OrderEvent("OK", 55.0)));
                assertEquals(Outcome.NACK, mock.deliverJson("orders.validated", new OrderEvent("RETRY", 55.0)));
                assertEquals(Outcome.DLQ, mock.deliverJson("orders.validated", new OrderEvent("BAD", 55.0)));
                assertEquals(Outcome.ACK, mock.deliverJson("orders.audit", new OrderEvent("AUD-1", 12.0)));

                assertEquals(1, listenerBean.fullMessages.size());
                assertEquals("OK", listenerBean.fullMessages.getFirst().body().orderId());
                assertEquals(1, listenerBean.directPayloads.size());
                assertEquals("AUD-1", listenerBean.directPayloads.getFirst().orderId());
            }

            // Closing the container cleanly unregisters all listeners
            assertEquals(0, mock.subscriptionCount());
        }
    }

    @Test
    void ctkIntegrationAgainstLiveGateway() throws Exception {
        String grpcAddr = System.getenv("SIROQ_GRPC_ADDR");
        Assumptions.assumeTrue(
                grpcAddr != null && !grpcAddr.isBlank(),
                "SIROQ_GRPC_ADDR not set; skipping live Gateway CTK integration test"
        );

        String apiKey = System.getenv("SIROQ_API_KEY");
        String source = System.getenv("SIROQ_SOURCE");
        if (source == null || source.isBlank()) {
            source = "java-ctk-app";
        }

        SiroqClientConfig config = SiroqClientConfig.builder()
                .endpoint(grpcAddr)
                .source(source)
                .apiKey(apiKey)
                .nackDelay(Duration.ofMillis(50))
                .build();

        String runId = UUID.randomUUID().toString().substring(0, 8);
        String dest = "ctk.java." + runId;
        String group = "java-ctk-group-" + runId;
        String wantCorrId = "corr-java-ctk-" + runId;
        String wantTp = "00-11111111111111111111111111111111-3333333333333333-01";
        String idemKey = "java-ctk-idem-" + runId;

        try (SiroqClient client = new SiroqClient(config)) {
            PublishOptions opts = PublishOptions.builder()
                    .correlationId(wantCorrId)
                    .traceparent(wantTp)
                    .idempotencyKey(idemKey)
                    .header("region", "CH")
                    .build();

            PublishAck ack1 = client.publishJson(dest, "order.created.v1", new OrderEvent("JAVA-1", 99.5), opts);
            assertFalse(ack1.duplicate(), "First publish must not be duplicate");
            assertTrue(ack1.sequence() > 0, "Expected positive JetStream sequence");

            PublishAck ack2 = client.publishJson(dest, "order.created.v1", new OrderEvent("JAVA-1", 99.5), opts);
            assertTrue(ack2.duplicate(), "Second publish with same idempotencyKey must be duplicate");

            AtomicInteger attempts = new AtomicInteger(0);
            CompletableFuture<SiroqMessage<OrderEvent>> received = new CompletableFuture<>();

            try (AutoCloseable ignored = client.subscribeJson(dest, group, OrderEvent.class, msg -> {
                if (attempts.incrementAndGet() == 1) {
                    throw new RuntimeException("transient java ctk error");
                }
                received.complete(msg);
            }, 8)) {
                SiroqMessage<OrderEvent> delivered = received.get(10, TimeUnit.SECONDS);
                assertEquals("JAVA-1", delivered.body().orderId());
                assertEquals(99.5, delivered.body().amount(), 0.001);
                assertEquals(wantCorrId, delivered.correlationId());
                assertEquals(wantTp, delivered.traceparent());
                assertEquals("CH", delivered.header("region"));
                assertTrue(delivered.attempt() >= 2, "Expected attempt >= 2 after retry, got " + delivered.attempt());
            }
        }
    }
}
