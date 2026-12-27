use std::collections::HashMap;
use std::future::Future;
use std::pin::Pin;
use std::sync::{Arc, Mutex};

use serde::de::DeserializeOwned;
use serde::Serialize;

use crate::envelope::{
    EnvelopeBuilder, Message, NoBody, NoDest, NoType, OutboundEnvelope, PublishAck, PublishOptions,
    RawMessage,
};
use crate::error::{HandlerError, SiroqError};
use crate::validation::{
    new_traceparent, normalize_destination, validate_destination, validate_source,
};

/// Settlement outcome returned by [`MockSiroqClient::deliver`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Outcome {
    /// Handler returned `Ok(())` — delivery acknowledged.
    Ack,
    /// Handler returned `Err(HandlerError::Transient(_))` — delivery nacked for retry.
    Nack,
    /// Handler returned `Err(HandlerError::Permanent(_))` — delivery terminated and routed to `SIROQ_DLQ`.
    Dlq,
}

/// Captures an envelope published through [`MockSiroqClient`].
#[derive(Debug, Clone)]
pub struct RecordedMessage {
    pub message: RawMessage,
    pub sequence: u64,
}

type BoxedRequestStub =
    Arc<dyn Fn(RawMessage) -> Result<RawMessage, SiroqError> + Send + Sync + 'static>;
type BoxedSubHandler = Arc<
    dyn Fn(RawMessage) -> Pin<Box<dyn Future<Output = Result<(), HandlerError>> + Send>>
        + Send
        + Sync
        + 'static,
>;

#[derive(Default)]
struct MockState {
    seq: u64,
    seen_idem: HashMap<String, u64>,
    published: Vec<RecordedMessage>,
    request_stubs: HashMap<String, BoxedRequestStub>,
    subscriptions: HashMap<String, BoxedSubHandler>,
}

/// In-memory Siroq SDK TestKit with zero network or server dependencies.
///
/// Enforces the exact same client-side canonical envelope validation as [`crate::SiroqClient`],
/// tracks published envelopes, simulates JetStream idempotency deduplication, supports request
/// responder stubs, and lets unit tests drive subscribers via [`MockSiroqClient::deliver`].
#[derive(Clone)]
pub struct MockSiroqClient {
    source: String,
    state: Arc<Mutex<MockState>>,
}

impl MockSiroqClient {
    /// Creates a `MockSiroqClient` for `source` (defaults to `"test-app"` if empty).
    pub fn new(source: impl Into<String>) -> Self {
        let src = source.into();
        let source = if src.is_empty() {
            "test-app".to_string()
        } else {
            src
        };
        Self {
            source,
            state: Arc::new(Mutex::new(MockState::default())),
        }
    }

    /// Starts a type-state [`EnvelopeBuilder`] pre-populated with this mock's `source`.
    pub fn publish_builder(&self) -> EnvelopeBuilder<NoDest, NoType, NoBody> {
        EnvelopeBuilder::new().source(self.source.clone())
    }

    /// Validates and records an [`OutboundEnvelope`] in memory, including idempotency dedup.
    pub fn publish(&self, envelope: OutboundEnvelope) -> Result<PublishAck, SiroqError> {
        validate_source(&self.source)?;
        let proto_env = envelope.to_proto(&self.source)?;

        let mut state = self.state.lock().expect("mock lock poisoned");
        if !proto_env.idempotency_key.is_empty() {
            if let Some(&prev_seq) = state.seen_idem.get(&proto_env.idempotency_key) {
                return Ok(PublishAck {
                    message_id: proto_env.message_id,
                    stream: "SIROQ_MSG".to_string(),
                    sequence: prev_seq,
                    duplicate: true,
                });
            }
        }

        state.seq += 1;
        let seq = state.seq;
        if !proto_env.idempotency_key.is_empty() {
            state
                .seen_idem
                .insert(proto_env.idempotency_key.clone(), seq);
        }

        let msg_id = proto_env.message_id.clone();
        state.published.push(RecordedMessage {
            message: RawMessage::from_proto(proto_env, 1),
            sequence: seq,
        });

        Ok(PublishAck {
            message_id: msg_id,
            stream: "SIROQ_MSG".to_string(),
            sequence: seq,
            duplicate: false,
        })
    }

    /// Serializes `payload` as JSON, validates the envelope, and records it in memory.
    pub fn publish_json<T: Serialize>(
        &self,
        destination: impl Into<String>,
        event_type: impl Into<String>,
        payload: &T,
        options: PublishOptions,
    ) -> Result<PublishAck, SiroqError> {
        let envelope = self
            .publish_builder()
            .destination(destination)
            .event_type(event_type)
            .json_body(payload)?
            .with_options(options)
            .build()?;
        self.publish(envelope)
    }

    /// Registers a synchronous request responder stub for `destination`.
    pub fn on_request<F>(&self, destination: impl Into<String>, handler: F)
    where
        F: Fn(RawMessage) -> Result<RawMessage, SiroqError> + Send + Sync + 'static,
    {
        let dest = normalize_destination(&destination.into());
        let mut state = self.state.lock().expect("mock lock poisoned");
        state.request_stubs.insert(dest, Arc::new(handler));
    }

    /// Validates the outgoing envelope and dispatches it to the registered request stub.
    pub fn request(&self, envelope: OutboundEnvelope) -> Result<RawMessage, SiroqError> {
        validate_source(&self.source)?;
        let proto_env = envelope.to_proto(&self.source)?;
        let dest = proto_env.destination.clone();

        let stub = {
            let state = self.state.lock().expect("mock lock poisoned");
            state.request_stubs.get(&dest).cloned()
        };

        let Some(stub) = stub else {
            return Err(SiroqError::NoResponder(dest));
        };

        stub(RawMessage::from_proto(proto_env, 1))
    }

    /// Serializes `payload` as JSON, invokes the registered request stub, and decodes the JSON reply.
    pub fn request_json<Req: Serialize, Resp: DeserializeOwned>(
        &self,
        destination: impl Into<String>,
        event_type: impl Into<String>,
        payload: &Req,
        options: PublishOptions,
    ) -> Result<Message<Resp>, SiroqError> {
        let envelope = self
            .publish_builder()
            .destination(destination)
            .event_type(event_type)
            .json_body(payload)?
            .with_options(options)
            .build()?;
        let reply = self.request(envelope)?;
        reply.decode_json()
    }

    /// Registers an async raw message subscriber for `destination`.
    pub fn subscribe<F, Fut>(
        &self,
        destination: impl Into<String>,
        consumer_group: impl Into<String>,
        handler: F,
    ) -> Result<(), SiroqError>
    where
        F: Fn(RawMessage) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<(), HandlerError>> + Send + 'static,
    {
        let dest = destination.into();
        let group = consumer_group.into();
        validate_destination(&dest, true)?;
        if group.trim().is_empty() {
            return Err(SiroqError::Validation(
                "consumer_group is required".to_string(),
            ));
        }
        let handler = Arc::new(handler);
        let boxed: BoxedSubHandler = Arc::new(move |msg| {
            let h = Arc::clone(&handler);
            Box::pin(async move { h(msg).await })
        });
        let mut state = self.state.lock().expect("mock lock poisoned");
        state
            .subscriptions
            .insert(normalize_destination(&dest), boxed);
        Ok(())
    }

    /// Registers an async typed JSON subscriber for `destination`.
    /// Malformed JSON payloads automatically settle as [`Outcome::Dlq`].
    pub fn subscribe_json<T, F, Fut>(
        &self,
        destination: impl Into<String>,
        consumer_group: impl Into<String>,
        handler: F,
    ) -> Result<(), SiroqError>
    where
        T: DeserializeOwned + Send + 'static,
        F: Fn(Message<T>) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<(), HandlerError>> + Send + 'static,
    {
        let handler = Arc::new(handler);
        self.subscribe(destination, consumer_group, move |raw| {
            let h = Arc::clone(&handler);
            async move {
                let msg = raw
                    .decode_json::<T>()
                    .map_err(|e| HandlerError::permanent(format!("invalid JSON body: {e}")))?;
                h(msg).await
            }
        })
    }

    /// Delivers a simulated message to the registered subscriber and returns its settlement [`Outcome`].
    pub async fn deliver(
        &self,
        destination: &str,
        mut msg: RawMessage,
    ) -> Result<Outcome, SiroqError> {
        let dest = normalize_destination(destination);
        let handler = {
            let state = self.state.lock().expect("mock lock poisoned");
            state.subscriptions.get(&dest).cloned()
        };

        let Some(handler) = handler else {
            return Err(SiroqError::NoSubscriber(dest));
        };

        if msg.attempt == 0 {
            msg.attempt = 1;
        }
        if msg.destination.is_empty() {
            msg.destination = dest;
        }
        if msg.traceparent.is_empty() {
            msg.traceparent = new_traceparent();
        }

        match handler(msg).await {
            Ok(()) => Ok(Outcome::Ack),
            Err(HandlerError::Permanent(_)) => Ok(Outcome::Dlq),
            Err(HandlerError::Transient(_)) => Ok(Outcome::Nack),
        }
    }

    /// Returns a snapshot of all recorded published messages.
    pub fn published(&self) -> Vec<RecordedMessage> {
        let state = self.state.lock().expect("mock lock poisoned");
        state.published.clone()
    }

    /// Clears recorded published messages and idempotency keys.
    pub fn clear(&self) {
        let mut state = self.state.lock().expect("mock lock poisoned");
        state.published.clear();
        state.seen_idem.clear();
        state.seq = 0;
    }
}
