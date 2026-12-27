use std::collections::HashMap;
use std::marker::PhantomData;
use std::ops::Deref;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use prost_types::Timestamp;
use serde::de::DeserializeOwned;
use serde::Serialize;

use crate::error::SiroqError;
use crate::proto::siroq::v1 as pb;
use crate::validation::{
    has_control_chars, new_correlation_id, new_message_id, new_traceparent, normalize_destination,
    utc_now_timestamp, validate_destination, validate_envelope, validate_event_type,
    validate_source, validate_traceparent, DEFAULT_MAX_PAYLOAD_BYTES,
};

/// Type-state marker: destination has not been set yet.
#[derive(Debug, Default, Clone, Copy)]
pub struct NoDest;
/// Type-state marker: destination has been set.
#[derive(Debug, Default, Clone, Copy)]
pub struct HasDest;

/// Type-state marker: event type has not been set yet.
#[derive(Debug, Default, Clone, Copy)]
pub struct NoType;
/// Type-state marker: event type has been set.
#[derive(Debug, Default, Clone, Copy)]
pub struct HasType;

/// Type-state marker: payload body has not been set yet.
#[derive(Debug, Default, Clone, Copy)]
pub struct NoBody;
/// Type-state marker: payload body has been set.
#[derive(Debug, Default, Clone, Copy)]
pub struct HasBody;

/// Compile-time type-state builder for canonical Siroq envelopes.
///
/// `build()` is **only** implemented on `EnvelopeBuilder<HasDest, HasType, HasBody>`,
/// making it a compile-time error to construct an envelope without `destination`, `type`,
/// and `body`.
///
/// # Compile-time safety examples
///
/// ```compile_fail
/// use siroq_client::EnvelopeBuilder;
///
/// // Fails to compile: missing `type` and `body`.
/// let _ = EnvelopeBuilder::new()
///     .destination("orders.ingest")
///     .build();
/// ```
///
/// ```compile_fail
/// use siroq_client::EnvelopeBuilder;
///
/// // Fails to compile: missing `destination`.
/// let _ = EnvelopeBuilder::new()
///     .event_type("order.created.v1")
///     .body(b"{\"id\":1}".to_vec())
///     .build();
/// ```
///
/// ```compile_fail
/// use siroq_client::EnvelopeBuilder;
///
/// // Fails to compile: missing `body`.
/// let _ = EnvelopeBuilder::new()
///     .destination("orders.ingest")
///     .event_type("order.created.v1")
///     .build();
/// ```
#[derive(Debug, Clone)]
pub struct EnvelopeBuilder<D = NoDest, T = NoType, B = NoBody> {
    message_id: Option<String>,
    correlation_id: Option<String>,
    source: Option<String>,
    event_type: Option<String>,
    destination: Option<String>,
    content_type: Option<String>,
    timestamp: Option<Timestamp>,
    idempotency_key: Option<String>,
    traceparent: Option<String>,
    tracestate: Option<String>,
    ttl_ms: i64,
    tenant: Option<String>,
    priority: i32,
    headers: HashMap<String, String>,
    body: Vec<u8>,
    _state: PhantomData<(D, T, B)>,
}

impl Default for EnvelopeBuilder<NoDest, NoType, NoBody> {
    fn default() -> Self {
        Self::new()
    }
}

impl EnvelopeBuilder<NoDest, NoType, NoBody> {
    /// Creates an empty type-state `EnvelopeBuilder`.
    pub fn new() -> Self {
        Self {
            message_id: None,
            correlation_id: None,
            source: None,
            event_type: None,
            destination: None,
            content_type: None,
            timestamp: None,
            idempotency_key: None,
            traceparent: None,
            tracestate: None,
            ttl_ms: 0,
            tenant: None,
            priority: 0,
            headers: HashMap::new(),
            body: Vec::new(),
            _state: PhantomData,
        }
    }
}

impl<D, T, B> EnvelopeBuilder<D, T, B> {
    /// Sets the target logical destination (e.g. `"orders.ingest"`).
    pub fn destination(self, dest: impl Into<String>) -> EnvelopeBuilder<HasDest, T, B> {
        EnvelopeBuilder {
            message_id: self.message_id,
            correlation_id: self.correlation_id,
            source: self.source,
            event_type: self.event_type,
            destination: Some(dest.into()),
            content_type: self.content_type,
            timestamp: self.timestamp,
            idempotency_key: self.idempotency_key,
            traceparent: self.traceparent,
            tracestate: self.tracestate,
            ttl_ms: self.ttl_ms,
            tenant: self.tenant,
            priority: self.priority,
            headers: self.headers,
            body: self.body,
            _state: PhantomData,
        }
    }

    /// Sets the versioned business event type (e.g. `"order.created.v1"`).
    pub fn event_type(self, event_type: impl Into<String>) -> EnvelopeBuilder<D, HasType, B> {
        EnvelopeBuilder {
            message_id: self.message_id,
            correlation_id: self.correlation_id,
            source: self.source,
            event_type: Some(event_type.into()),
            destination: self.destination,
            content_type: self.content_type,
            timestamp: self.timestamp,
            idempotency_key: self.idempotency_key,
            traceparent: self.traceparent,
            tracestate: self.tracestate,
            ttl_ms: self.ttl_ms,
            tenant: self.tenant,
            priority: self.priority,
            headers: self.headers,
            body: self.body,
            _state: PhantomData,
        }
    }

    /// Alias for [`Self::event_type`].
    pub fn r#type(self, event_type: impl Into<String>) -> EnvelopeBuilder<D, HasType, B> {
        self.event_type(event_type)
    }

    /// Sets the raw binary body bytes (defaults `content_type` to `"application/octet-stream"` if unset).
    pub fn body(self, body: impl Into<Vec<u8>>) -> EnvelopeBuilder<D, T, HasBody> {
        EnvelopeBuilder {
            message_id: self.message_id,
            correlation_id: self.correlation_id,
            source: self.source,
            event_type: self.event_type,
            destination: self.destination,
            content_type: self.content_type,
            timestamp: self.timestamp,
            idempotency_key: self.idempotency_key,
            traceparent: self.traceparent,
            tracestate: self.tracestate,
            ttl_ms: self.ttl_ms,
            tenant: self.tenant,
            priority: self.priority,
            headers: self.headers,
            body: body.into(),
            _state: PhantomData,
        }
    }

    /// Serializes `payload` as JSON and sets `content_type` to `"application/json"` unless explicitly overridden.
    pub fn json_body<P: Serialize>(
        self,
        payload: &P,
    ) -> Result<EnvelopeBuilder<D, T, HasBody>, SiroqError> {
        let bytes = serde_json::to_vec(payload)?;
        let content_type = self
            .content_type
            .or_else(|| Some("application/json".to_string()));
        Ok(EnvelopeBuilder {
            message_id: self.message_id,
            correlation_id: self.correlation_id,
            source: self.source,
            event_type: self.event_type,
            destination: self.destination,
            content_type,
            timestamp: self.timestamp,
            idempotency_key: self.idempotency_key,
            traceparent: self.traceparent,
            tracestate: self.tracestate,
            ttl_ms: self.ttl_ms,
            tenant: self.tenant,
            priority: self.priority,
            headers: self.headers,
            body: bytes,
            _state: PhantomData,
        })
    }

    /// Sets the emitting application identifier (`X-Siroq-Source`).
    /// When omitted, `SiroqClient` fills it from `SiroqConfig::source`.
    pub fn source(mut self, source: impl Into<String>) -> Self {
        self.source = Some(source.into());
        self
    }

    /// Overrides the auto-generated UUIDv7 `message_id`.
    pub fn message_id(mut self, id: impl Into<String>) -> Self {
        self.message_id = Some(id.into());
        self
    }

    /// Sets the end-to-end `correlation_id` (auto-generated UUIDv4 if omitted).
    pub fn correlation_id(mut self, id: impl Into<String>) -> Self {
        self.correlation_id = Some(id.into());
        self
    }

    /// Sets the MIME `content_type` (e.g. `"application/json"`).
    pub fn content_type(mut self, content_type: impl Into<String>) -> Self {
        self.content_type = Some(content_type.into());
        self
    }

    /// Sets the idempotency key mapped to `Nats-Msg-Id` for JetStream deduplication.
    pub fn idempotency_key(mut self, key: impl Into<String>) -> Self {
        self.idempotency_key = Some(key.into());
        self
    }

    /// Sets the W3C Trace Context `traceparent` (`00-<32hex>-<16hex>-<2hex>`).
    /// Auto-generated if omitted.
    pub fn traceparent(mut self, tp: impl Into<String>) -> Self {
        self.traceparent = Some(tp.into());
        self
    }

    /// Sets the optional W3C Trace Context `tracestate`.
    pub fn tracestate(mut self, ts: impl Into<String>) -> Self {
        self.tracestate = Some(ts.into());
        self
    }

    /// Sets the optional message TTL in milliseconds (must be >= 0).
    pub fn ttl_ms(mut self, ttl_ms: i64) -> Self {
        self.ttl_ms = ttl_ms;
        self
    }

    /// Sets the optional multi-tenant identifier.
    pub fn tenant(mut self, tenant: impl Into<String>) -> Self {
        self.tenant = Some(tenant.into());
        self
    }

    /// Sets the optional routing priority (`0..=9`).
    pub fn priority(mut self, priority: i32) -> Self {
        self.priority = priority;
        self
    }

    /// Inserts a custom business header (`X-Siroq-Meta-*`).
    pub fn header(mut self, key: impl Into<String>, value: impl Into<String>) -> Self {
        self.headers.insert(key.into(), value.into());
        self
    }

    /// Alias for [`Self::header`], matching Go SDK's `WithMeta`.
    pub fn meta(self, key: impl Into<String>, value: impl Into<String>) -> Self {
        self.header(key, value)
    }

    /// Merges multiple custom business headers.
    pub fn headers(mut self, headers: HashMap<String, String>) -> Self {
        self.headers.extend(headers);
        self
    }

    /// Overrides the auto-generated UTC timestamp.
    pub fn timestamp(mut self, ts: Timestamp) -> Self {
        self.timestamp = Some(ts);
        self
    }

    /// Applies optional publish parameters from a [`PublishOptions`] value.
    pub fn with_options(mut self, opts: PublishOptions) -> Self {
        if let Some(corr) = opts.correlation_id {
            self.correlation_id = Some(corr);
        }
        if let Some(idem) = opts.idempotency_key {
            self.idempotency_key = Some(idem);
        }
        if let Some(tp) = opts.traceparent {
            self.traceparent = Some(tp);
        }
        if let Some(ts) = opts.tracestate {
            self.tracestate = Some(ts);
        }
        if let Some(ct) = opts.content_type {
            self.content_type = Some(ct);
        }
        if let Some(ttl) = opts.ttl_ms {
            self.ttl_ms = ttl;
        }
        if let Some(tenant) = opts.tenant {
            self.tenant = Some(tenant);
        }
        if let Some(prio) = opts.priority {
            self.priority = prio;
        }
        self.headers.extend(opts.headers);
        self
    }
}

impl EnvelopeBuilder<HasDest, HasType, HasBody> {
    /// Finalizes and client-side validates the canonical envelope.
    ///
    /// Auto-generates UUIDv7 `message_id`, UTC `timestamp`, `correlation_id`,
    /// and a valid W3C `traceparent` when not explicitly provided.
    pub fn build(self) -> Result<OutboundEnvelope, SiroqError> {
        let destination_raw = self.destination.unwrap_or_default();
        let event_type = self.event_type.unwrap_or_default();
        let message_id = self
            .message_id
            .filter(|s| !s.is_empty())
            .unwrap_or_else(new_message_id);
        let correlation_id = self
            .correlation_id
            .filter(|s| !s.is_empty())
            .unwrap_or_else(new_correlation_id);
        let traceparent = self
            .traceparent
            .filter(|s| !s.is_empty())
            .unwrap_or_else(new_traceparent);
        let content_type = self
            .content_type
            .unwrap_or_else(|| "application/octet-stream".to_string());
        let timestamp = self.timestamp.unwrap_or_else(utc_now_timestamp);

        if let Some(ref src) = self.source {
            validate_source(src)?;
        }
        validate_event_type(&event_type)?;
        validate_destination(&destination_raw, false)?;
        validate_traceparent(&traceparent)?;

        if message_id.trim().is_empty() || has_control_chars(&message_id) {
            return Err(SiroqError::Validation(
                "message_id is invalid or contains control characters".to_string(),
            ));
        }
        if correlation_id.trim().is_empty() || has_control_chars(&correlation_id) {
            return Err(SiroqError::Validation(
                "correlation_id is invalid or contains control characters".to_string(),
            ));
        }
        if content_type.trim().is_empty() || has_control_chars(&content_type) {
            return Err(SiroqError::Validation(
                "content_type is required and must not contain control characters".to_string(),
            ));
        }
        if let Some(ref ts) = self.tracestate {
            if !ts.is_empty() && has_control_chars(ts) {
                return Err(SiroqError::Validation(
                    "tracestate contains control characters".to_string(),
                ));
            }
        }
        if let Some(ref idem) = self.idempotency_key {
            if !idem.is_empty() && has_control_chars(idem) {
                return Err(SiroqError::Validation(
                    "idempotency_key contains control characters".to_string(),
                ));
            }
        }
        if self.ttl_ms < 0 {
            return Err(SiroqError::Validation(
                "ttl_ms must be non-negative".to_string(),
            ));
        }
        if !(0..=9).contains(&self.priority) {
            return Err(SiroqError::Validation(
                "priority must be between 0 and 9".to_string(),
            ));
        }
        if self.body.is_empty() {
            return Err(SiroqError::Validation(
                "body must not be empty".to_string(),
            ));
        }
        if self.body.len() > DEFAULT_MAX_PAYLOAD_BYTES {
            return Err(SiroqError::Validation(format!(
                "body size {} exceeds max {} bytes",
                self.body.len(),
                DEFAULT_MAX_PAYLOAD_BYTES
            )));
        }
        for (k, v) in &self.headers {
            if k.trim().is_empty() || has_control_chars(k) || has_control_chars(v) {
                return Err(SiroqError::Validation(format!(
                    "invalid custom header {k:?}"
                )));
            }
        }

        Ok(OutboundEnvelope {
            message_id,
            correlation_id,
            source: self.source,
            event_type,
            destination: normalize_destination(&destination_raw),
            content_type,
            timestamp,
            idempotency_key: self.idempotency_key.unwrap_or_default(),
            traceparent,
            tracestate: self.tracestate.unwrap_or_default(),
            ttl_ms: self.ttl_ms,
            tenant: self.tenant.unwrap_or_default(),
            priority: self.priority,
            headers: self.headers,
            body: self.body,
        })
    }
}

/// Validated outgoing canonical Siroq envelope produced by [`EnvelopeBuilder::build`].
#[derive(Debug, Clone)]
pub struct OutboundEnvelope {
    pub message_id: String,
    pub correlation_id: String,
    pub source: Option<String>,
    pub event_type: String,
    pub destination: String,
    pub content_type: String,
    pub timestamp: Timestamp,
    pub idempotency_key: String,
    pub traceparent: String,
    pub tracestate: String,
    pub ttl_ms: i64,
    pub tenant: String,
    pub priority: i32,
    pub headers: HashMap<String, String>,
    pub body: Vec<u8>,
}

impl OutboundEnvelope {
    /// Converts into a validated Protobuf `Envelope`, filling `source` from `default_source` when unset.
    pub fn to_proto(&self, default_source: &str) -> Result<pb::Envelope, SiroqError> {
        let source = self
            .source
            .clone()
            .unwrap_or_else(|| default_source.to_string());
        let env = pb::Envelope {
            message_id: self.message_id.clone(),
            correlation_id: self.correlation_id.clone(),
            source,
            r#type: self.event_type.clone(),
            destination: normalize_destination(&self.destination),
            content_type: self.content_type.clone(),
            timestamp: Some(self.timestamp),
            idempotency_key: self.idempotency_key.clone(),
            traceparent: self.traceparent.clone(),
            ttl_ms: self.ttl_ms,
            headers: self.headers.clone(),
            body: self.body.clone(),
            payload_ref: String::new(),
            tracestate: self.tracestate.clone(),
            tenant: self.tenant.clone(),
            priority: self.priority,
        };
        validate_envelope(&env, false)?;
        Ok(env)
    }
}

/// Optional canonical metadata overrides for `publish_json` and `request_json`.
#[derive(Debug, Default, Clone)]
pub struct PublishOptions {
    pub correlation_id: Option<String>,
    pub idempotency_key: Option<String>,
    pub traceparent: Option<String>,
    pub tracestate: Option<String>,
    pub content_type: Option<String>,
    pub ttl_ms: Option<i64>,
    pub tenant: Option<String>,
    pub priority: Option<i32>,
    pub headers: HashMap<String, String>,
}

impl PublishOptions {
    /// Creates an empty `PublishOptions`.
    pub fn new() -> Self {
        Self::default()
    }

    pub fn correlation_id(mut self, id: impl Into<String>) -> Self {
        self.correlation_id = Some(id.into());
        self
    }

    pub fn idempotency_key(mut self, key: impl Into<String>) -> Self {
        self.idempotency_key = Some(key.into());
        self
    }

    pub fn traceparent(mut self, tp: impl Into<String>) -> Self {
        self.traceparent = Some(tp.into());
        self
    }

    pub fn tracestate(mut self, ts: impl Into<String>) -> Self {
        self.tracestate = Some(ts.into());
        self
    }

    pub fn content_type(mut self, ct: impl Into<String>) -> Self {
        self.content_type = Some(ct.into());
        self
    }

    pub fn ttl_ms(mut self, ttl_ms: i64) -> Self {
        self.ttl_ms = Some(ttl_ms);
        self
    }

    pub fn tenant(mut self, tenant: impl Into<String>) -> Self {
        self.tenant = Some(tenant.into());
        self
    }

    pub fn priority(mut self, priority: i32) -> Self {
        self.priority = Some(priority);
        self
    }

    pub fn header(mut self, key: impl Into<String>, value: impl Into<String>) -> Self {
        self.headers.insert(key.into(), value.into());
        self
    }

    pub fn meta(self, key: impl Into<String>, value: impl Into<String>) -> Self {
        self.header(key, value)
    }
}

/// Durable acknowledgement returned by `Publish`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PublishAck {
    pub message_id: String,
    pub stream: String,
    pub sequence: u64,
    pub duplicate: bool,
}

impl From<pb::PublishAck> for PublishAck {
    fn from(ack: pb::PublishAck) -> Self {
        Self {
            message_id: ack.message_id,
            stream: ack.stream,
            sequence: ack.sequence,
            duplicate: ack.duplicate,
        }
    }
}

/// Decoded canonical Siroq envelope delivered to a subscriber or returned by `Request`.
#[derive(Debug, Clone, Default)]
pub struct RawMessage {
    pub message_id: String,
    pub correlation_id: String,
    pub source: String,
    pub event_type: String,
    pub destination: String,
    pub content_type: String,
    pub timestamp: Option<SystemTime>,
    pub idempotency_key: String,
    pub traceparent: String,
    pub tracestate: String,
    pub tenant: String,
    pub priority: i32,
    pub attempt: u32,
    pub headers: HashMap<String, String>,
    pub body: Vec<u8>,
    pub payload_ref: String,
}

impl RawMessage {
    /// Converts a Protobuf `Envelope` and delivery attempt count into a `RawMessage`.
    pub fn from_proto(env: pb::Envelope, attempt: u32) -> Self {
        Self {
            message_id: env.message_id,
            correlation_id: env.correlation_id,
            source: env.source,
            event_type: env.r#type,
            destination: env.destination,
            content_type: env.content_type,
            timestamp: proto_timestamp_to_system_time(env.timestamp),
            idempotency_key: env.idempotency_key,
            traceparent: env.traceparent,
            tracestate: env.tracestate,
            tenant: env.tenant,
            priority: env.priority,
            attempt,
            headers: env.headers,
            body: env.body,
            payload_ref: env.payload_ref,
        }
    }

    /// Decodes the raw payload bytes as JSON into a typed [`Message<T>`].
    pub fn decode_json<T: DeserializeOwned>(self) -> Result<Message<T>, SiroqError> {
        let body: T = serde_json::from_slice(&self.body)?;
        Ok(Message { raw: self, body })
    }
}

/// Typed JSON message delivered to `subscribe_json` handlers or returned by `request_json`.
///
/// Derefs to [`RawMessage`] so envelope metadata (`msg.correlation_id`, `msg.traceparent`,
/// `msg.headers`, `msg.attempt`, `msg.event_type`, ...) is accessible directly.
#[derive(Debug, Clone)]
pub struct Message<T> {
    pub raw: RawMessage,
    pub body: T,
}

impl<T> Deref for Message<T> {
    type Target = RawMessage;

    fn deref(&self) -> &Self::Target {
        &self.raw
    }
}

fn proto_timestamp_to_system_time(ts: Option<Timestamp>) -> Option<SystemTime> {
    let ts = ts?;
    if ts.seconds >= 0 {
        let nanos = ts.nanos.max(0) as u32;
        UNIX_EPOCH.checked_add(Duration::new(ts.seconds as u64, nanos))
    } else {
        None
    }
}
