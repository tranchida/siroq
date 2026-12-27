use thiserror::Error;

/// Errors returned by Siroq SDK operations.
#[derive(Debug, Error)]
pub enum SiroqError {
    /// Client-side canonical envelope or configuration validation error caught before network I/O.
    #[error("siroq: envelope validation failed: {0}")]
    Validation(String),

    /// Underlying gRPC transport error.
    #[error("siroq: transport error: {0}")]
    Transport(#[from] tonic::transport::Error),

    /// gRPC status error returned by the Siroq Gateway.
    #[error("siroq: gateway status error: {0}")]
    Status(#[source] Box<tonic::Status>),

    /// JSON serialization or deserialization failure.
    #[error("siroq: json serialization error: {0}")]
    Serialization(#[from] serde_json::Error),

    /// Invalid gRPC metadata header value (e.g. malformed API key).
    #[error("siroq: invalid gRPC metadata: {0}")]
    InvalidMetadata(String),

    /// Subscription gRPC stream closed unexpectedly while sending an Ack/Nack frame.
    #[error("siroq: subscription stream closed")]
    StreamClosed,

    /// No request responder registered in `MockSiroqClient`.
    #[error("siroq: no request stub registered for destination {0:?}")]
    NoResponder(String),

    /// No subscriber registered in `MockSiroqClient`.
    #[error("siroq: no subscriber registered for destination {0:?}")]
    NoSubscriber(String),
}

impl From<tonic::Status> for SiroqError {
    fn from(status: tonic::Status) -> Self {
        Self::Status(Box::new(status))
    }
}

/// Error returned by a subscription message handler to control Nack / DLQ settlement.
#[derive(Debug, Clone, PartialEq, Eq, Error)]
pub enum HandlerError {
    /// Transient processing failure: NACKs the delivery (`term = false`) with backoff delay so JetStream retries.
    #[error("transient processing error: {0}")]
    Transient(String),

    /// Permanent processing failure: NACKs the delivery with `term = true`, routing directly to `SIROQ_DLQ`.
    #[error("permanent processing error: {0}")]
    Permanent(String),
}

impl HandlerError {
    /// Creates a transient handler error that schedules a delayed redelivery.
    pub fn transient(msg: impl Into<String>) -> Self {
        Self::Transient(msg.into())
    }

    /// Creates a permanent handler error that terminates delivery and routes to `SIROQ_DLQ`.
    pub fn permanent(msg: impl Into<String>) -> Self {
        Self::Permanent(msg.into())
    }

    /// Returns true if this error is permanent and should route to DLQ.
    pub fn is_permanent(&self) -> bool {
        matches!(self, Self::Permanent(_))
    }

    /// Returns the human-readable reason string.
    pub fn reason(&self) -> &str {
        match self {
            Self::Transient(msg) | Self::Permanent(msg) => msg,
        }
    }
}
