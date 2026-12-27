"""Canonical Siroq envelope construction, validation, context propagation, and JSON/Pydantic codecs."""

from __future__ import annotations

import contextlib
import contextvars
import json
import os
import re
import secrets
import time
import uuid
from collections.abc import Iterator, Mapping
from datetime import datetime, timezone
from typing import Any, TypeVar

from google.protobuf.timestamp_pb2 import Timestamp
from pydantic import BaseModel, TypeAdapter

from .errors import ValidationError
from .proto import gateway_pb2
from .types import SiroqMessage

T = TypeVar("T")

DEFAULT_MAX_PAYLOAD_BYTES = 10 * 1024 * 1024  # 10 MiB

SOURCE_RE = re.compile(r"^[a-zA-Z0-9][a-zA-Z0-9._-]{0,63}$")
TYPE_RE = re.compile(r"^[a-zA-Z0-9][a-zA-Z0-9._-]{1,127}$")
DEST_TOKEN_RE = re.compile(r"^[a-zA-Z0-9_-]+$")
TRACEPARENT_RE = re.compile(r"^00-[0-9a-f]{32}-[0-9a-f]{16}-[0-9a-f]{2}$")

_correlation_id_var: contextvars.ContextVar[str | None] = contextvars.ContextVar(
    "siroq_correlation_id", default=None
)
_traceparent_var: contextvars.ContextVar[str | None] = contextvars.ContextVar(
    "siroq_traceparent", default=None
)

_UNSET: Any = object()


def get_correlation_id() -> str | None:
    """Return the active propagated correlation ID for the current execution context."""
    return _correlation_id_var.get()


def set_correlation_id(correlation_id: str | None) -> contextvars.Token[str | None]:
    """Attach a correlation ID to the current execution context."""
    return _correlation_id_var.set(correlation_id)


def get_traceparent() -> str | None:
    """Return the active propagated W3C traceparent for the current execution context."""
    return _traceparent_var.get()


def set_traceparent(traceparent: str | None) -> contextvars.Token[str | None]:
    """Attach a W3C traceparent to the current execution context."""
    return _traceparent_var.set(traceparent)


@contextlib.contextmanager
def propagation_context(
    *, correlation_id: str | None = None, traceparent: str | None = None
) -> Iterator[None]:
    """Temporarily bind correlation_id and/or traceparent in contextvars."""
    corr_token = _correlation_id_var.set(correlation_id) if correlation_id is not None else None
    tp_token = _traceparent_var.set(traceparent) if traceparent is not None else None
    try:
        yield
    finally:
        if tp_token is not None:
            _traceparent_var.reset(tp_token)
        if corr_token is not None:
            _correlation_id_var.reset(corr_token)


def new_uuidv7() -> str:
    """Generate an RFC 9562 UUIDv7 string (works on Python 3.11+)."""
    ts_ms = int(time.time() * 1000) & 0xFFFFFFFFFFFF
    rand_a = int.from_bytes(os.urandom(2), "big") & 0x0FFF
    rand_b = int.from_bytes(os.urandom(8), "big") & 0x3FFFFFFFFFFFFFFF
    value = (ts_ms << 80) | (0x7 << 76) | (rand_a << 64) | (0x2 << 62) | rand_b
    return str(uuid.UUID(int=value))


def new_traceparent() -> str:
    """Generate a valid W3C Trace Context traceparent ('00-<32hex>-<16hex>-01')."""
    trace_id = secrets.token_hex(16)
    while trace_id == "0" * 32:
        trace_id = secrets.token_hex(16)
    span_id = secrets.token_hex(8)
    while span_id == "0" * 16:
        span_id = secrets.token_hex(8)
    return f"00-{trace_id}-{span_id}-01"


def _has_control_chars(value: str) -> bool:
    return "\r" in value or "\n" in value or "\x00" in value


def normalize_destination(destination: str) -> str:
    """Strip whitespace and an optional leading 'siroq.msg.' prefix."""
    return destination.strip().removeprefix("siroq.msg.")


def validate_destination(destination: str, *, allow_wildcard: bool = False) -> str:
    """Validate and return a normalized Siroq destination."""
    if not isinstance(destination, str):
        raise ValidationError("destination must be a string")
    raw = destination.strip()
    if not raw:
        raise ValidationError("destination is required")
    if len(raw) > 256:
        raise ValidationError("destination exceeds 256 characters")

    normalized = raw.removeprefix("siroq.msg.")
    tokens = normalized.split(".")
    for idx, tok in enumerate(tokens):
        if not tok:
            raise ValidationError(f"empty token in destination {destination!r}")
        if allow_wildcard and (tok == "*" or (tok == ">" and idx == len(tokens) - 1)):
            continue
        if not DEST_TOKEN_RE.match(tok):
            raise ValidationError(f"invalid token {tok!r} in destination {destination!r}")
    return normalized


def validate_source(source: str) -> str:
    """Validate an emitting application source identifier."""
    if not isinstance(source, str) or not SOURCE_RE.match(source):
        raise ValidationError(f"valid source app name is required (got {source!r})")
    return source


def validate_envelope(
    env: gateway_pb2.Envelope,
    *,
    max_payload_bytes: int = DEFAULT_MAX_PAYLOAD_BYTES,
    allow_wildcard: bool = False,
) -> None:
    """Strictly validate a canonical Protobuf Envelope before network I/O."""
    if env is None:
        raise ValidationError("envelope is required")
    if not env.message_id.strip():
        raise ValidationError("message_id is required")
    if _has_control_chars(env.message_id):
        raise ValidationError("message_id contains control characters")
    if not env.correlation_id.strip():
        raise ValidationError("correlation_id is required")
    if _has_control_chars(env.correlation_id):
        raise ValidationError("correlation_id contains control characters")
    if not SOURCE_RE.match(env.source):
        raise ValidationError(f"invalid source {env.source!r}")
    if not TYPE_RE.match(env.type):
        raise ValidationError(
            f"invalid message type {env.type!r} (expected e.g. 'order.created.v1')"
        )
    validate_destination(env.destination, allow_wildcard=allow_wildcard)
    if not env.content_type.strip() or _has_control_chars(env.content_type):
        raise ValidationError("content_type is required")
    if not env.HasField("timestamp") or (
        env.timestamp.seconds == 0 and env.timestamp.nanos == 0
    ):
        raise ValidationError("valid timestamp is required")
    if not TRACEPARENT_RE.match(env.traceparent):
        raise ValidationError(f"invalid W3C traceparent {env.traceparent!r}")
    if env.tracestate and _has_control_chars(env.tracestate):
        raise ValidationError("tracestate contains control characters")
    if env.idempotency_key and _has_control_chars(env.idempotency_key):
        raise ValidationError("idempotency_key contains control characters")
    if env.ttl_ms < 0:
        raise ValidationError("ttl_ms must be non-negative")
    if env.priority < 0 or env.priority > 9:
        raise ValidationError("priority must be between 0 and 9")
    if len(env.body) == 0 and not env.payload_ref.strip():
        raise ValidationError("body or payload_ref is required")
    if max_payload_bytes <= 0:
        max_payload_bytes = DEFAULT_MAX_PAYLOAD_BYTES
    if len(env.body) > max_payload_bytes:
        raise ValidationError(
            f"body size {len(env.body)} exceeds max {max_payload_bytes} bytes"
        )
    for k, v in env.headers.items():
        if not k.strip() or _has_control_chars(k) or _has_control_chars(v):
            raise ValidationError(f"invalid custom header {k!r}")


def serialize_json_payload(payload: Any) -> bytes:
    """Serialize a dict/JSON value or Pydantic v2 BaseModel to UTF-8 JSON bytes."""
    if isinstance(payload, BaseModel):
        return payload.model_dump_json().encode("utf-8")
    try:
        return json.dumps(payload, separators=(",", ":")).encode("utf-8")
    except (TypeError, ValueError) as exc:
        raise ValidationError(f"failed serializing JSON payload: {exc}") from exc


def deserialize_json_payload(body: bytes, model: type[T] | None = None) -> Any:
    """Deserialize JSON bytes into a dict/value or validate with a Pydantic v2 model/type."""
    if model is not None:
        if isinstance(model, type) and issubclass(model, BaseModel):
            return model.model_validate_json(body)
        return TypeAdapter(model).validate_json(body)
    return json.loads(body.decode("utf-8"))


def build_envelope(
    *,
    source: str,
    destination: str,
    msg_type: str,
    body: bytes,
    content_type: str = "application/octet-stream",
    correlation_id: str | None = None,
    idempotency_key: str | None = None,
    traceparent: str | None = None,
    tracestate: str = "",
    headers: Mapping[str, str] | None = None,
    ttl_ms: int = 0,
    tenant: str = "",
    priority: int = 0,
    max_payload_bytes: int = DEFAULT_MAX_PAYLOAD_BYTES,
) -> gateway_pb2.Envelope:
    """Construct and client-side validate a canonical Protobuf Envelope."""
    validate_source(source)
    if not isinstance(msg_type, str) or not TYPE_RE.match(msg_type):
        raise ValidationError(f"invalid message type {msg_type!r}")
    normalized_dest = validate_destination(destination, allow_wildcard=False)
    if not isinstance(body, (bytes, bytearray, memoryview)):
        raise ValidationError("body must be bytes")
    raw_body = bytes(body)
    if len(raw_body) == 0:
        raise ValidationError("body must not be empty")

    msg_id = new_uuidv7()

    corr = correlation_id if correlation_id is not None and correlation_id != "" else None
    if corr is None:
        corr = get_correlation_id() or str(uuid.uuid4())

    tp = traceparent if traceparent is not None and traceparent != "" else None
    if tp is None:
        tp = get_traceparent() or new_traceparent()
    if not TRACEPARENT_RE.match(tp):
        raise ValidationError(f"invalid W3C traceparent {tp!r}")

    if headers is not None:
        hdr_map: dict[str, str] = {}
        for k, v in headers.items():
            if not isinstance(k, str) or not isinstance(v, str):
                raise ValidationError(f"header keys and values must be strings (got {k!r})")
            hdr_map[k] = v
    else:
        hdr_map = {}

    if not isinstance(ttl_ms, int) or isinstance(ttl_ms, bool):
        raise ValidationError("ttl_ms must be an integer")
    if not isinstance(priority, int) or isinstance(priority, bool):
        raise ValidationError("priority must be an integer")

    ts = Timestamp()
    ts.FromDatetime(datetime.now(timezone.utc))

    env = gateway_pb2.Envelope(
        message_id=msg_id,
        correlation_id=corr,
        source=source,
        type=msg_type,
        destination=normalized_dest,
        content_type=content_type,
        timestamp=ts,
        idempotency_key=idempotency_key or "",
        traceparent=tp,
        tracestate=tracestate or "",
        ttl_ms=ttl_ms,
        tenant=tenant or "",
        priority=priority,
        headers=hdr_map,
        body=raw_body,
    )
    validate_envelope(env, max_payload_bytes=max_payload_bytes, allow_wildcard=False)
    return env


def proto_to_message(
    env: gateway_pb2.Envelope,
    *,
    attempt: int = 1,
    delivery_id: str = "",
    body: Any = _UNSET,
) -> SiroqMessage[Any]:
    """Convert a Protobuf Envelope into a SiroqMessage."""
    if env is None:
        return SiroqMessage(
            message_id="",
            correlation_id="",
            source="",
            type="",
            destination="",
            content_type="",
            timestamp=datetime.now(timezone.utc),
            idempotency_key="",
            traceparent="",
            tracestate="",
            tenant="",
            priority=0,
            attempt=attempt,
            headers={},
            raw_body=b"",
            body=b"" if body is _UNSET else body,
            payload_ref="",
            delivery_id=delivery_id,
        )

    if env.HasField("timestamp") and (
        env.timestamp.seconds != 0 or env.timestamp.nanos != 0
    ):
        ts = env.timestamp.ToDatetime(tzinfo=timezone.utc)
    else:
        ts = datetime.now(timezone.utc)

    raw_body = bytes(env.body)
    return SiroqMessage(
        message_id=env.message_id,
        correlation_id=env.correlation_id,
        source=env.source,
        type=env.type,
        destination=env.destination,
        content_type=env.content_type,
        timestamp=ts,
        idempotency_key=env.idempotency_key,
        traceparent=env.traceparent,
        tracestate=env.tracestate,
        tenant=env.tenant,
        priority=int(env.priority),
        attempt=int(attempt),
        headers=dict(env.headers),
        raw_body=raw_body,
        body=raw_body if body is _UNSET else body,
        payload_ref=env.payload_ref,
        delivery_id=delivery_id,
    )
