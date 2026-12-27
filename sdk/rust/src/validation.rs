use std::time::{SystemTime, UNIX_EPOCH};

use prost_types::Timestamp;
use rand::RngCore;
use uuid::Uuid;

use crate::error::SiroqError;
use crate::proto::siroq::v1::Envelope;

/// Maximum canonical payload size (10 MiB), matching `gateway.DefaultMaxPayloadBytes`.
pub const DEFAULT_MAX_PAYLOAD_BYTES: usize = 10 << 20;

/// Generates a UUIDv7 string for canonical `message_id`.
pub fn new_message_id() -> String {
    Uuid::now_v7().to_string()
}

/// Generates a UUIDv4 string for canonical `correlation_id`.
pub fn new_correlation_id() -> String {
    Uuid::new_v4().to_string()
}

/// Generates a valid W3C Trace Context `traceparent` (`00-<32hex>-<16hex>-01`).
pub fn new_traceparent() -> String {
    let mut rng = rand::thread_rng();
    let mut trace_id = [0u8; 16];
    let mut span_id = [0u8; 8];
    loop {
        rng.fill_bytes(&mut trace_id);
        if trace_id.iter().any(|&b| b != 0) {
            break;
        }
    }
    loop {
        rng.fill_bytes(&mut span_id);
        if span_id.iter().any(|&b| b != 0) {
            break;
        }
    }
    format!(
        "00-{}-{}-01",
        encode_hex(&trace_id),
        encode_hex(&span_id)
    )
}

/// Returns the current UTC timestamp as a Protobuf `Timestamp`.
pub fn utc_now_timestamp() -> Timestamp {
    let dur = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default();
    Timestamp {
        seconds: dur.as_secs() as i64,
        nanos: dur.subsec_nanos() as i32,
    }
}

/// Strips whitespace and an optional leading `"siroq.msg."` prefix.
pub fn normalize_destination(dest: &str) -> String {
    let trimmed = dest.trim();
    trimmed
        .strip_prefix("siroq.msg.")
        .unwrap_or(trimmed)
        .to_string()
}

/// Validates `source` against `^[a-zA-Z0-9][a-zA-Z0-9._-]{0,63}$`.
pub fn validate_source(source: &str) -> Result<(), SiroqError> {
    if !matches_identifier(source, 1, 64) {
        return Err(SiroqError::Validation(format!(
            "invalid source {source:?} (expected 1-64 chars matching [a-zA-Z0-9][a-zA-Z0-9._-]*)"
        )));
    }
    Ok(())
}

/// Validates `type` against `^[a-zA-Z0-9][a-zA-Z0-9._-]{1,127}$`.
pub fn validate_event_type(event_type: &str) -> Result<(), SiroqError> {
    if !matches_identifier(event_type, 2, 128) {
        return Err(SiroqError::Validation(format!(
            "invalid type {event_type:?} (expected e.g. 'order.created.v1')"
        )));
    }
    Ok(())
}

/// Validates a logical Siroq destination (NATS subject suffix).
pub fn validate_destination(dest: &str, allow_wildcard: bool) -> Result<(), SiroqError> {
    let trimmed = dest.trim();
    if trimmed.is_empty() {
        return Err(SiroqError::Validation(
            "destination is required".to_string(),
        ));
    }
    if trimmed.len() > 256 {
        return Err(SiroqError::Validation(
            "destination exceeds 256 characters".to_string(),
        ));
    }
    let normalized = trimmed.strip_prefix("siroq.msg.").unwrap_or(trimmed);
    let tokens: Vec<&str> = normalized.split('.').collect();
    for (idx, tok) in tokens.iter().enumerate() {
        if tok.is_empty() {
            return Err(SiroqError::Validation(format!(
                "empty token in destination {dest:?}"
            )));
        }
        if allow_wildcard && (*tok == "*" || (*tok == ">" && idx + 1 == tokens.len())) {
            continue;
        }
        if !tok
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'_' || b == b'-')
        {
            return Err(SiroqError::Validation(format!(
                "invalid token {tok:?} in destination {dest:?}"
            )));
        }
    }
    Ok(())
}

/// Validates a W3C Trace Context `traceparent` against `^00-[0-9a-f]{32}-[0-9a-f]{16}-[0-9a-f]{2}$`.
pub fn validate_traceparent(tp: &str) -> Result<(), SiroqError> {
    let bytes = tp.as_bytes();
    let valid = bytes.len() == 55
        && &bytes[0..3] == b"00-"
        && bytes[35] == b'-'
        && bytes[52] == b'-'
        && bytes[3..35].iter().all(|b| is_lower_hex(*b))
        && bytes[36..52].iter().all(|b| is_lower_hex(*b))
        && bytes[53..55].iter().all(|b| is_lower_hex(*b));

    if !valid {
        return Err(SiroqError::Validation(format!(
            "invalid W3C traceparent {tp:?}"
        )));
    }
    Ok(())
}

/// Strictly validates a canonical Protobuf `Envelope`, mirroring server-side `gateway.ValidateEnvelope`.
pub fn validate_envelope(env: &Envelope, allow_wildcard: bool) -> Result<(), SiroqError> {
    if env.message_id.trim().is_empty() {
        return Err(SiroqError::Validation("message_id is required".to_string()));
    }
    if has_control_chars(&env.message_id) {
        return Err(SiroqError::Validation(
            "message_id contains control characters".to_string(),
        ));
    }
    if env.correlation_id.trim().is_empty() {
        return Err(SiroqError::Validation(
            "correlation_id is required".to_string(),
        ));
    }
    if has_control_chars(&env.correlation_id) {
        return Err(SiroqError::Validation(
            "correlation_id contains control characters".to_string(),
        ));
    }

    validate_source(&env.source)?;
    validate_event_type(&env.r#type)?;
    validate_destination(&env.destination, allow_wildcard)?;

    if env.content_type.trim().is_empty() || has_control_chars(&env.content_type) {
        return Err(SiroqError::Validation(
            "content_type is required and must not contain control characters".to_string(),
        ));
    }

    match &env.timestamp {
        Some(ts) if ts.seconds > 0 || ts.nanos > 0 => {
            if ts.nanos < 0 || ts.nanos >= 1_000_000_000 {
                return Err(SiroqError::Validation(
                    "timestamp nanos out of range".to_string(),
                ));
            }
        }
        _ => {
            return Err(SiroqError::Validation(
                "valid timestamp is required".to_string(),
            ));
        }
    }

    validate_traceparent(&env.traceparent)?;

    if !env.tracestate.is_empty() && has_control_chars(&env.tracestate) {
        return Err(SiroqError::Validation(
            "tracestate contains control characters".to_string(),
        ));
    }
    if !env.idempotency_key.is_empty() && has_control_chars(&env.idempotency_key) {
        return Err(SiroqError::Validation(
            "idempotency_key contains control characters".to_string(),
        ));
    }
    if env.ttl_ms < 0 {
        return Err(SiroqError::Validation(
            "ttl_ms must be non-negative".to_string(),
        ));
    }
    if !(0..=9).contains(&env.priority) {
        return Err(SiroqError::Validation(
            "priority must be between 0 and 9".to_string(),
        ));
    }
    if env.body.is_empty() && env.payload_ref.trim().is_empty() {
        return Err(SiroqError::Validation(
            "body or payload_ref is required".to_string(),
        ));
    }
    if env.body.len() > DEFAULT_MAX_PAYLOAD_BYTES {
        return Err(SiroqError::Validation(format!(
            "body size {} exceeds max {} bytes",
            env.body.len(),
            DEFAULT_MAX_PAYLOAD_BYTES
        )));
    }
    for (k, v) in &env.headers {
        if k.trim().is_empty() || has_control_chars(k) || has_control_chars(v) {
            return Err(SiroqError::Validation(format!(
                "invalid custom header {k:?}"
            )));
        }
    }
    Ok(())
}

pub(crate) fn has_control_chars(s: &str) -> bool {
    s.bytes().any(|b| b == b'\r' || b == b'\n' || b == 0)
}

fn matches_identifier(s: &str, min_len: usize, max_len: usize) -> bool {
    let bytes = s.as_bytes();
    if bytes.len() < min_len || bytes.len() > max_len {
        return false;
    }
    if !bytes[0].is_ascii_alphanumeric() {
        return false;
    }
    bytes[1..]
        .iter()
        .all(|b| b.is_ascii_alphanumeric() || *b == b'.' || *b == b'_' || *b == b'-')
}

fn is_lower_hex(b: u8) -> bool {
    matches!(b, b'0'..=b'9' | b'a'..=b'f')
}

fn encode_hex(bytes: &[u8]) -> String {
    const HEX: &[u8; 16] = b"0123456789abcdef";
    let mut out = String::with_capacity(bytes.len() * 2);
    for &b in bytes {
        out.push(HEX[(b >> 4) as usize] as char);
        out.push(HEX[(b & 0x0f) as usize] as char);
    }
    out
}
