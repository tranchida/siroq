"""Public data structures returned and delivered by the Siroq Python SDK."""

from __future__ import annotations

from dataclasses import dataclass, field
from datetime import datetime
from typing import Any, Generic, TypeVar

T = TypeVar("T")


@dataclass(slots=True)
class PublishAck:
    """Confirmation of durable message acceptance by Siroq."""

    message_id: str
    stream: str
    sequence: int
    duplicate: bool


@dataclass(slots=True)
class SiroqMessage(Generic[T]):
    """Decoded canonical Siroq envelope delivered to a subscriber or returned by Request."""

    message_id: str
    correlation_id: str
    source: str
    type: str
    destination: str
    content_type: str
    timestamp: datetime
    idempotency_key: str
    traceparent: str
    tracestate: str
    tenant: str
    priority: int
    attempt: int
    headers: dict[str, str] = field(default_factory=dict)
    raw_body: bytes = b""
    body: T = None  # type: ignore[assignment]
    payload_ref: str = ""
    delivery_id: str = ""

    def json(self, model: type[Any] | None = None) -> Any:
        """Decode ``raw_body`` as JSON, optionally validating with a Pydantic v2 model/type."""
        from .envelope import deserialize_json_payload

        return deserialize_json_payload(self.raw_body, model=model)
