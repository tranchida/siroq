//! Official Siroq Rust SDK (`siroq-client`).
//!
//! Enforces Siroq's canonical CloudEvents-inspired `Envelope` contract with:
//! - A compile-time type-state [`EnvelopeBuilder`] where [`EnvelopeBuilder::build`] is only
//!   available once `destination`, `type`, and `body` have been set.
//! - Automatic UUIDv7 `message_id`, UTC `timestamp`, `correlation_id`, and W3C `traceparent`
//!   generation plus strict client-side validation before any network I/O.
//! - Typed `publish_json`, `request_json`, and `subscribe_json` over gRPC (`tonic`).
//! - An in-memory [`testing::MockSiroqClient`] TestKit for zero-dependency unit tests.

#[allow(clippy::result_large_err)]
pub mod proto {
    pub mod siroq {
        pub mod v1 {
            tonic::include_proto!("siroq.v1");
        }
    }
}

pub mod client;
pub mod envelope;
pub mod error;
pub mod testing;
pub mod validation;

pub use client::{SiroqClient, SiroqConfig};
pub use envelope::{
    EnvelopeBuilder, HasBody, HasDest, HasType, Message, NoBody, NoDest, NoType, OutboundEnvelope,
    PublishAck, PublishOptions, RawMessage,
};
pub use error::{HandlerError, SiroqError};
pub use testing::{MockSiroqClient, Outcome, RecordedMessage};
pub use validation::{new_correlation_id, new_message_id, new_traceparent};
