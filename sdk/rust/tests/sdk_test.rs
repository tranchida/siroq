use std::sync::atomic::{AtomicU32, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use serde::{Deserialize, Serialize};
use siroq_client::validation::{validate_destination, validate_traceparent};
use siroq_client::{
    EnvelopeBuilder, HandlerError, MockSiroqClient, Outcome, PublishOptions, RawMessage,
    SiroqClient, SiroqConfig, SiroqError,
};
use tokio::sync::Notify;
use uuid::{Uuid, Version};

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
struct OrderEvent {
    #[serde(rename = "orderId")]
    order_id: String,
    amount: f64,
}

#[test]
fn type_state_envelope_builder_populates_canonical_defaults() {
    let payload = OrderEvent {
        order_id: "ORD-100".to_string(),
        amount: 42.5,
    };

    let env = EnvelopeBuilder::new()
        .source("erp-orders")
        .destination("siroq.msg.orders.ingest")
        .event_type("order.created.v1")
        .json_body(&payload)
        .expect("serialize json")
        .idempotency_key("ord-100")
        .meta("region", "EU")
        .priority(5)
        .ttl_ms(60_000)
        .tenant("acme")
        .build()
        .expect("build valid envelope");

    // UUIDv7 message_id
    let parsed_id = Uuid::parse_str(&env.message_id).expect("valid uuid");
    assert_eq!(parsed_id.get_version(), Some(Version::SortRand));

    // Non-empty correlation_id
    assert!(!env.correlation_id.is_empty());

    // Valid W3C traceparent
    assert!(validate_traceparent(&env.traceparent).is_ok());

    // Destination normalized without "siroq.msg." prefix
    assert_eq!(env.destination, "orders.ingest");
    assert_eq!(env.content_type, "application/json");
    assert_eq!(env.headers.get("region").map(String::as_str), Some("EU"));
    assert_eq!(env.priority, 5);
    assert_eq!(env.ttl_ms, 60_000);
    assert_eq!(env.tenant, "acme");
    assert!(env.timestamp.seconds > 0);

    let proto = env.to_proto("fallback-source").expect("valid proto");
    assert_eq!(proto.source, "erp-orders");
    assert_eq!(proto.r#type, "order.created.v1");
}

#[test]
fn client_side_validation_catches_contract_violations_before_network() {
    // Invalid event type (single char fails ^[a-zA-Z0-9][a-zA-Z0-9._-]{1,127}$)
    let err = EnvelopeBuilder::new()
        .destination("orders.ingest")
        .event_type("x")
        .body(b"{}".to_vec())
        .build()
        .unwrap_err();
    assert!(matches!(err, SiroqError::Validation(_)));

    // Empty body
    let err = EnvelopeBuilder::new()
        .destination("orders.ingest")
        .event_type("order.created.v1")
        .body(Vec::new())
        .build()
        .unwrap_err();
    assert!(matches!(err, SiroqError::Validation(_)));

    // Invalid traceparent
    let err = EnvelopeBuilder::new()
        .destination("orders.ingest")
        .event_type("order.created.v1")
        .body(b"hi".to_vec())
        .traceparent("not-a-traceparent")
        .build()
        .unwrap_err();
    assert!(matches!(err, SiroqError::Validation(_)));

    // Priority out of bounds
    let err = EnvelopeBuilder::new()
        .destination("orders.ingest")
        .event_type("order.created.v1")
        .body(b"hi".to_vec())
        .priority(10)
        .build()
        .unwrap_err();
    assert!(matches!(err, SiroqError::Validation(_)));

    // Negative TTL
    let err = EnvelopeBuilder::new()
        .destination("orders.ingest")
        .event_type("order.created.v1")
        .body(b"hi".to_vec())
        .ttl_ms(-1)
        .build()
        .unwrap_err();
    assert!(matches!(err, SiroqError::Validation(_)));

    // Wildcard destination rejected on publish, allowed on subscribe
    assert!(validate_destination("orders.>", false).is_err());
    assert!(validate_destination("orders.>", true).is_ok());
    assert!(validate_destination("orders.*.created", true).is_ok());

    // Control characters in custom header rejected
    let err = EnvelopeBuilder::new()
        .destination("orders.ingest")
        .event_type("order.created.v1")
        .body(b"hi".to_vec())
        .header("bad", "val\r\ninjected")
        .build()
        .unwrap_err();
    assert!(matches!(err, SiroqError::Validation(_)));
}

#[tokio::test]
async fn connect_rejects_invalid_config_before_network() {
    let err = SiroqClient::connect(SiroqConfig {
        endpoint: "127.0.0.1:9443".to_string(),
        source: "bad source!".to_string(),
        api_key: None,
        nack_delay_ms: 200,
    })
    .await
    .unwrap_err();
    assert!(matches!(err, SiroqError::Validation(_)));

    let err = SiroqClient::connect(SiroqConfig {
        endpoint: "   ".to_string(),
        source: "valid-app".to_string(),
        api_key: None,
        nack_delay_ms: 200,
    })
    .await
    .unwrap_err();
    assert!(matches!(err, SiroqError::Validation(_)));
}

#[tokio::test]
async fn mock_testkit_publish_dedup_request_and_deliver_outcomes() {
    let mock = MockSiroqClient::new("erp-orders");

    // Client-side validation rejects invalid type before recording.
    let err = mock
        .publish_json(
            "orders.ingest",
            "x",
            &OrderEvent {
                order_id: "1".to_string(),
                amount: 1.0,
            },
            PublishOptions::default(),
        )
        .unwrap_err();
    assert!(matches!(err, SiroqError::Validation(_)));

    // Publish + idempotency deduplication.
    let ack1 = mock
        .publish_json(
            "orders.ingest",
            "order.created.v1",
            &OrderEvent {
                order_id: "ORD-1".to_string(),
                amount: 42.5,
            },
            PublishOptions::new()
                .idempotency_key("ord-1")
                .meta("region", "EU"),
        )
        .expect("first publish");
    assert!(!ack1.duplicate);
    assert_eq!(ack1.sequence, 1);

    let ack2 = mock
        .publish_json(
            "orders.ingest",
            "order.created.v1",
            &OrderEvent {
                order_id: "ORD-1".to_string(),
                amount: 42.5,
            },
            PublishOptions::new().idempotency_key("ord-1"),
        )
        .expect("duplicate publish");
    assert!(ack2.duplicate);
    assert_eq!(ack2.sequence, ack1.sequence);

    let recorded = mock.published();
    assert_eq!(recorded.len(), 1);
    assert_eq!(recorded[0].message.source, "erp-orders");
    assert_eq!(
        recorded[0].message.headers.get("region").map(String::as_str),
        Some("EU")
    );
    assert!(validate_traceparent(&recorded[0].message.traceparent).is_ok());

    // Request-Reply stub.
    mock.on_request("orders.quote", |req| {
        let mut reply = RawMessage {
            correlation_id: req.correlation_id,
            traceparent: req.traceparent,
            content_type: "application/json".to_string(),
            body: br#"{"orderId":"QUOTE-1","amount":123.45}"#.to_vec(),
            ..RawMessage::default()
        };
        reply.event_type = "order.quote.v1.reply".to_string();
        Ok(reply)
    });

    let want_tp = "00-11111111111111111111111111111111-2222222222222222-01";
    let resp = mock
        .request_json::<OrderEvent, OrderEvent>(
            "orders.quote",
            "order.quote.v1",
            &OrderEvent {
                order_id: "REQ-1".to_string(),
                amount: 0.0,
            },
            PublishOptions::new()
                .correlation_id("corr-quote-1")
                .traceparent(want_tp),
        )
        .expect("request_json");
    assert_eq!(resp.body.order_id, "QUOTE-1");
    assert_eq!(resp.body.amount, 123.45);
    assert_eq!(resp.correlation_id, "corr-quote-1");
    assert_eq!(resp.traceparent, want_tp);

    // Subscribe + deliver: Ack, Nack (transient), Dlq (permanent), and Dlq (malformed JSON).
    mock.subscribe_json::<OrderEvent, _, _>("orders.validated", "workers", |msg| async move {
        match msg.body.order_id.as_str() {
            "OK" => Ok(()),
            "RETRY" => Err(HandlerError::transient("temporary outage")),
            _ => Err(HandlerError::permanent("bad order")),
        }
    })
    .expect("subscribe_json");

    let out_ack = mock
        .deliver(
            "orders.validated",
            RawMessage {
                body: br#"{"orderId":"OK","amount":10.0}"#.to_vec(),
                ..RawMessage::default()
            },
        )
        .await
        .expect("deliver OK");
    assert_eq!(out_ack, Outcome::Ack);

    let out_nack = mock
        .deliver(
            "orders.validated",
            RawMessage {
                body: br#"{"orderId":"RETRY","amount":10.0}"#.to_vec(),
                ..RawMessage::default()
            },
        )
        .await
        .expect("deliver RETRY");
    assert_eq!(out_nack, Outcome::Nack);

    let out_dlq = mock
        .deliver(
            "orders.validated",
            RawMessage {
                body: br#"{"orderId":"POISON","amount":10.0}"#.to_vec(),
                ..RawMessage::default()
            },
        )
        .await
        .expect("deliver POISON");
    assert_eq!(out_dlq, Outcome::Dlq);

    let out_bad_json = mock
        .deliver(
            "orders.validated",
            RawMessage {
                body: b"{not valid json".to_vec(),
                ..RawMessage::default()
            },
        )
        .await
        .expect("deliver malformed json");
    assert_eq!(out_bad_json, Outcome::Dlq);
}

/// Compliance Test Kit (CTK) integration test against a live Siroq gRPC Gateway.
///
/// Automatically skipped when `SIROQ_GRPC_ADDR` is not set.
#[tokio::test]
async fn ctk_live_gateway() {
    let Ok(addr) = std::env::var("SIROQ_GRPC_ADDR") else {
        return;
    };
    if addr.trim().is_empty() {
        return;
    }

    let api_key = std::env::var("SIROQ_API_KEY")
        .ok()
        .filter(|s| !s.trim().is_empty());
    let source = std::env::var("SIROQ_SOURCE")
        .ok()
        .filter(|s| !s.trim().is_empty())
        .unwrap_or_else(|| "rust-ctk-app".to_string());
    let dest = std::env::var("SIROQ_CTK_DEST")
        .ok()
        .filter(|s| !s.trim().is_empty())
        .unwrap_or_else(|| format!("ctk.rust.{}", Uuid::new_v4().simple()));
    let group = format!("rust-ctk-{}", Uuid::new_v4().simple());

    let client = SiroqClient::connect(SiroqConfig {
        endpoint: addr,
        source,
        api_key,
        nack_delay_ms: 50,
    })
    .await
    .expect("connect to Siroq gateway");

    let want_corr = format!("corr-rust-ctk-{}", Uuid::new_v4().simple());
    let want_tp = "00-11111111111111111111111111111111-2222222222222222-01";
    let idem_key = format!("rust-ctk-idem-{}", Uuid::new_v4().simple());

    let order = OrderEvent {
        order_id: "RUST-CTK-1".to_string(),
        amount: 99.5,
    };

    // 1. Publish with type-state builder + idempotency dedup.
    let env1 = client
        .publish_builder()
        .destination(&dest)
        .event_type("order.created.v1")
        .json_body(&order)
        .expect("json_body")
        .correlation_id(&want_corr)
        .traceparent(want_tp)
        .idempotency_key(&idem_key)
        .meta("region", "CH")
        .build()
        .expect("build env1");

    let ack1 = client.publish(env1).await.expect("publish 1");
    assert!(!ack1.duplicate, "first publish must not be duplicate");

    let ack2 = client
        .publish_json(
            &dest,
            "order.created.v1",
            &order,
            PublishOptions::new()
                .correlation_id(&want_corr)
                .traceparent(want_tp)
                .idempotency_key(&idem_key),
        )
        .await
        .expect("publish 2");
    assert!(ack2.duplicate, "second publish with same idempotency_key must be duplicate");

    struct CapturedDelivery {
        body: OrderEvent,
        correlation_id: String,
        traceparent: String,
        region: Option<String>,
        attempt: u32,
    }

    // 2. Subscribe: fail transiently on attempt 1, succeed and ACK on retry (attempt >= 2).
    let attempts = Arc::new(AtomicU32::new(0));
    let received: Arc<Mutex<Option<CapturedDelivery>>> = Arc::new(Mutex::new(None));
    let shutdown = Arc::new(Notify::new());

    let attempts_cb = Arc::clone(&attempts);
    let received_cb = Arc::clone(&received);
    let shutdown_cb = Arc::clone(&shutdown);

    tokio::time::timeout(
        Duration::from_secs(10),
        client.subscribe_json_with_shutdown::<OrderEvent, _, _, _>(
            &dest,
            &group,
            8,
            shutdown.notified(),
            move |msg| {
                let attempts_cb = Arc::clone(&attempts_cb);
                let received_cb = Arc::clone(&received_cb);
                let shutdown_cb = Arc::clone(&shutdown_cb);
                async move {
                    if attempts_cb.fetch_add(1, Ordering::SeqCst) == 0 {
                        return Err(HandlerError::transient("simulated transient error"));
                    }
                    let region = msg.headers.get("region").cloned();
                    *received_cb.lock().expect("lock") = Some(CapturedDelivery {
                        body: msg.body.clone(),
                        correlation_id: msg.correlation_id.clone(),
                        traceparent: msg.traceparent.clone(),
                        region,
                        attempt: msg.attempt,
                    });
                    shutdown_cb.notify_one();
                    Ok(())
                }
            },
        ),
    )
    .await
    .expect("timed out waiting for CTK delivery")
    .expect("subscribe_json_with_shutdown");

    let captured = received
        .lock()
        .expect("lock")
        .take()
        .expect("expected a received message");
    assert_eq!(captured.body, order);
    assert_eq!(captured.correlation_id, want_corr);
    assert_eq!(captured.traceparent, want_tp);
    assert_eq!(captured.region.as_deref(), Some("CH"));
    assert!(
        captured.attempt >= 2,
        "expected attempt >= 2 after transient Nack, got {}",
        captured.attempt
    );
}
