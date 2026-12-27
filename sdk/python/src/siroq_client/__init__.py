"""Official Python SDK for the Siroq messaging gateway."""

from .client import AsyncSiroqClient, SiroqClient
from .envelope import (
    DEFAULT_MAX_PAYLOAD_BYTES,
    build_envelope,
    deserialize_json_payload,
    get_correlation_id,
    get_traceparent,
    new_traceparent,
    new_uuidv7,
    normalize_destination,
    propagation_context,
    serialize_json_payload,
    set_correlation_id,
    set_traceparent,
    validate_destination,
    validate_envelope,
)
from .errors import PermanentError, SiroqError, ValidationError
from .testing import AsyncMockSiroqClient, MockSiroqClient, Outcome, RecordedMessage
from .types import PublishAck, SiroqMessage

__all__ = [
    "AsyncMockSiroqClient",
    "AsyncSiroqClient",
    "DEFAULT_MAX_PAYLOAD_BYTES",
    "MockSiroqClient",
    "Outcome",
    "PermanentError",
    "PublishAck",
    "RecordedMessage",
    "SiroqClient",
    "SiroqError",
    "SiroqMessage",
    "ValidationError",
    "build_envelope",
    "deserialize_json_payload",
    "get_correlation_id",
    "get_traceparent",
    "new_traceparent",
    "new_uuidv7",
    "normalize_destination",
    "propagation_context",
    "serialize_json_payload",
    "set_correlation_id",
    "set_traceparent",
    "validate_destination",
    "validate_envelope",
]
