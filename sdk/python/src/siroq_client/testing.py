"""In-memory Siroq TestKit (MockSiroqClient & AsyncMockSiroqClient) with zero network dependencies."""

from __future__ import annotations

import inspect
import json
import threading
import uuid
from collections.abc import Awaitable, Callable, Mapping
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Any, Literal, TypeVar, overload

from pydantic import BaseModel, ValidationError as PydanticValidationError

from .envelope import (
    DEFAULT_MAX_PAYLOAD_BYTES,
    build_envelope,
    deserialize_json_payload,
    new_traceparent,
    new_uuidv7,
    normalize_destination,
    propagation_context,
    proto_to_message,
    serialize_json_payload,
    validate_destination,
    validate_source,
)
from .errors import PermanentError, SiroqError, ValidationError
from .types import PublishAck, SiroqMessage

T = TypeVar("T")

Outcome = Literal["ACK", "NACK", "DLQ"]


@dataclass(slots=True)
class RecordedMessage(SiroqMessage[bytes]):
    """Envelope captured by MockSiroqClient during publish."""

    sequence: int = 0


@dataclass(slots=True)
class _MockSubscription:
    destination: str
    consumer_group: str
    handler: Callable[[SiroqMessage[Any]], Any]
    model: type[Any] | None = None
    decode_json: bool = True


def _match_destination(pattern: str, destination: str) -> bool:
    """Match a logical Siroq destination against a NATS-style wildcard pattern."""
    pat_tokens = normalize_destination(pattern).split(".")
    dest_tokens = normalize_destination(destination).split(".")
    for idx, pat in enumerate(pat_tokens):
        if pat == ">":
            return idx < len(dest_tokens)
        if idx >= len(dest_tokens):
            return False
        if pat == "*":
            continue
        if pat != dest_tokens[idx]:
            return False
    return len(pat_tokens) == len(dest_tokens)


def _coerce_reply_message(
    raw_reply: Any,
    req_msg: SiroqMessage[bytes],
) -> SiroqMessage[bytes]:
    if isinstance(raw_reply, SiroqMessage):
        return raw_reply
    if isinstance(raw_reply, (bytes, bytearray, memoryview)):
        raw_bytes = bytes(raw_reply)
        content_type = "application/octet-stream"
    elif isinstance(raw_reply, str):
        raw_bytes = raw_reply.encode("utf-8")
        content_type = "application/json"
    else:
        raw_bytes = serialize_json_payload(raw_reply)
        content_type = "application/json"

    return SiroqMessage(
        message_id=new_uuidv7(),
        correlation_id=req_msg.correlation_id,
        source="mock-responder",
        type=f"{req_msg.type}.reply",
        destination=req_msg.destination,
        content_type=content_type,
        timestamp=datetime.now(timezone.utc),
        idempotency_key="",
        traceparent=req_msg.traceparent,
        tracestate=req_msg.tracestate,
        tenant=req_msg.tenant,
        priority=0,
        attempt=1,
        headers={},
        raw_body=raw_bytes,
        body=raw_bytes,
    )


def _coerce_delivery_message(
    destination: str,
    payload: Any,
    *,
    msg_type: str,
    source: str,
    correlation_id: str | None,
    traceparent: str | None,
    tracestate: str,
    idempotency_key: str,
    tenant: str,
    priority: int,
    headers: Mapping[str, str] | None,
    attempt: int,
    content_type: str,
) -> SiroqMessage[Any]:
    norm_dest = normalize_destination(destination)
    if isinstance(payload, SiroqMessage):
        msg = SiroqMessage(
            message_id=payload.message_id or new_uuidv7(),
            correlation_id=payload.correlation_id or correlation_id or str(uuid.uuid4()),
            source=payload.source or source,
            type=payload.type or msg_type,
            destination=payload.destination or norm_dest,
            content_type=payload.content_type or content_type,
            timestamp=payload.timestamp,
            idempotency_key=payload.idempotency_key or idempotency_key,
            traceparent=payload.traceparent or traceparent or new_traceparent(),
            tracestate=payload.tracestate or tracestate,
            tenant=payload.tenant or tenant,
            priority=payload.priority,
            attempt=payload.attempt or attempt or 1,
            headers=dict(payload.headers),
            raw_body=payload.raw_body
            if payload.raw_body
            else (
                bytes(payload.body)
                if isinstance(payload.body, (bytes, bytearray, memoryview))
                else serialize_json_payload(payload.body)
            ),
            body=payload.body,
            payload_ref=payload.payload_ref,
            delivery_id=payload.delivery_id or str(uuid.uuid4()),
        )
        return msg

    if isinstance(payload, (bytes, bytearray, memoryview)):
        raw_bytes = bytes(payload)
    elif isinstance(payload, str):
        raw_bytes = payload.encode("utf-8")
    elif isinstance(payload, BaseModel) or payload is not None:
        raw_bytes = serialize_json_payload(payload)
    else:
        raw_bytes = b""

    return SiroqMessage(
        message_id=new_uuidv7(),
        correlation_id=correlation_id or str(uuid.uuid4()),
        source=source,
        type=msg_type,
        destination=norm_dest,
        content_type=content_type,
        timestamp=datetime.now(timezone.utc),
        idempotency_key=idempotency_key,
        traceparent=traceparent or new_traceparent(),
        tracestate=tracestate,
        tenant=tenant,
        priority=priority,
        attempt=attempt if attempt > 0 else 1,
        headers=dict(headers) if headers else {},
        raw_body=raw_bytes,
        body=raw_bytes,
        delivery_id=str(uuid.uuid4()),
    )


class MockSiroqClient:
    """In-memory Siroq SDK TestKit enforcing the exact canonical Envelope contract."""

    def __init__(
        self,
        source: str = "test-app",
        *,
        max_payload_bytes: int = DEFAULT_MAX_PAYLOAD_BYTES,
    ) -> None:
        validate_source(source)
        self._source = source
        self._max_payload_bytes = max_payload_bytes
        self._lock = threading.RLock()
        self._seq = 0
        self._seen_idem: dict[str, int] = {}
        self._published: list[RecordedMessage] = []
        self._request_stubs: dict[str, Callable[[SiroqMessage[bytes]], Any]] = {}
        self._subscriptions: list[_MockSubscription] = []

    @property
    def source(self) -> str:
        return self._source

    @property
    def published(self) -> list[RecordedMessage]:
        """Return a snapshot of all non-duplicate published messages."""
        with self._lock:
            return list(self._published)

    def reset(self) -> None:
        """Clear recorded messages and idempotency history."""
        with self._lock:
            self._seq = 0
            self._seen_idem.clear()
            self._published.clear()

    def close(self) -> None:
        return None

    def __enter__(self) -> MockSiroqClient:
        return self

    def __exit__(self, exc_type: Any, exc: Any, tb: Any) -> None:
        self.close()

    def publish(
        self,
        destination: str,
        msg_type: str,
        body: bytes,
        *,
        content_type: str = "application/octet-stream",
        correlation_id: str | None = None,
        idempotency_key: str | None = None,
        traceparent: str | None = None,
        tracestate: str = "",
        headers: Mapping[str, str] | None = None,
        ttl_ms: int = 0,
        tenant: str = "",
        priority: int = 0,
        timeout: float | None = None,
    ) -> PublishAck:
        del timeout
        env = build_envelope(
            source=self._source,
            destination=destination,
            msg_type=msg_type,
            body=body,
            content_type=content_type,
            correlation_id=correlation_id,
            idempotency_key=idempotency_key,
            traceparent=traceparent,
            tracestate=tracestate,
            headers=headers,
            ttl_ms=ttl_ms,
            tenant=tenant,
            priority=priority,
            max_payload_bytes=self._max_payload_bytes,
        )

        with self._lock:
            if env.idempotency_key and env.idempotency_key in self._seen_idem:
                return PublishAck(
                    message_id=env.message_id,
                    stream="SIROQ_MSG",
                    sequence=self._seen_idem[env.idempotency_key],
                    duplicate=True,
                )

            self._seq += 1
            seq = self._seq
            if env.idempotency_key:
                self._seen_idem[env.idempotency_key] = seq

            msg = proto_to_message(env, attempt=1)
            self._published.append(
                RecordedMessage(
                    message_id=msg.message_id,
                    correlation_id=msg.correlation_id,
                    source=msg.source,
                    type=msg.type,
                    destination=msg.destination,
                    content_type=msg.content_type,
                    timestamp=msg.timestamp,
                    idempotency_key=msg.idempotency_key,
                    traceparent=msg.traceparent,
                    tracestate=msg.tracestate,
                    tenant=msg.tenant,
                    priority=msg.priority,
                    attempt=msg.attempt,
                    headers=dict(msg.headers),
                    raw_body=msg.raw_body,
                    body=msg.raw_body,
                    payload_ref=msg.payload_ref,
                    sequence=seq,
                )
            )
            return PublishAck(
                message_id=env.message_id,
                stream="SIROQ_MSG",
                sequence=seq,
                duplicate=False,
            )

    def publish_json(
        self,
        destination: str,
        msg_type: str,
        payload: Any,
        *,
        correlation_id: str | None = None,
        idempotency_key: str | None = None,
        traceparent: str | None = None,
        tracestate: str = "",
        headers: Mapping[str, str] | None = None,
        ttl_ms: int = 0,
        tenant: str = "",
        priority: int = 0,
        timeout: float | None = None,
    ) -> PublishAck:
        raw = serialize_json_payload(payload)
        return self.publish(
            destination,
            msg_type,
            raw,
            content_type="application/json",
            correlation_id=correlation_id,
            idempotency_key=idempotency_key,
            traceparent=traceparent,
            tracestate=tracestate,
            headers=headers,
            ttl_ms=ttl_ms,
            tenant=tenant,
            priority=priority,
            timeout=timeout,
        )

    def on_request(
        self,
        destination: str,
        handler: Callable[[SiroqMessage[bytes]], Any],
    ) -> None:
        """Register a stub responder for Request / RequestJSON calls to destination."""
        norm = validate_destination(destination, allow_wildcard=False)
        if not callable(handler):
            raise ValidationError("handler must be callable")
        with self._lock:
            self._request_stubs[norm] = handler

    def request(
        self,
        destination: str,
        msg_type: str,
        body: bytes,
        *,
        content_type: str = "application/octet-stream",
        correlation_id: str | None = None,
        idempotency_key: str | None = None,
        traceparent: str | None = None,
        tracestate: str = "",
        headers: Mapping[str, str] | None = None,
        ttl_ms: int = 0,
        tenant: str = "",
        priority: int = 0,
        timeout: float | None = None,
    ) -> SiroqMessage[bytes]:
        del timeout
        env = build_envelope(
            source=self._source,
            destination=destination,
            msg_type=msg_type,
            body=body,
            content_type=content_type,
            correlation_id=correlation_id,
            idempotency_key=idempotency_key,
            traceparent=traceparent,
            tracestate=tracestate,
            headers=headers,
            ttl_ms=ttl_ms,
            tenant=tenant,
            priority=priority,
            max_payload_bytes=self._max_payload_bytes,
        )
        with self._lock:
            fn = self._request_stubs.get(env.destination)
        if fn is None:
            raise SiroqError(f"no request stub registered for {env.destination!r}")
        req_msg = proto_to_message(env, attempt=1)
        raw_reply = fn(req_msg)
        return _coerce_reply_message(raw_reply, req_msg)

    @overload
    def request_json(
        self,
        destination: str,
        msg_type: str,
        payload: Any,
        *,
        response_model: type[T],
        correlation_id: str | None = None,
        idempotency_key: str | None = None,
        traceparent: str | None = None,
        tracestate: str = "",
        headers: Mapping[str, str] | None = None,
        ttl_ms: int = 0,
        tenant: str = "",
        priority: int = 0,
        timeout: float | None = None,
    ) -> SiroqMessage[T]: ...

    @overload
    def request_json(
        self,
        destination: str,
        msg_type: str,
        payload: Any,
        *,
        response_model: None = None,
        correlation_id: str | None = None,
        idempotency_key: str | None = None,
        traceparent: str | None = None,
        tracestate: str = "",
        headers: Mapping[str, str] | None = None,
        ttl_ms: int = 0,
        tenant: str = "",
        priority: int = 0,
        timeout: float | None = None,
    ) -> SiroqMessage[Any]: ...

    def request_json(
        self,
        destination: str,
        msg_type: str,
        payload: Any,
        *,
        response_model: type[Any] | None = None,
        correlation_id: str | None = None,
        idempotency_key: str | None = None,
        traceparent: str | None = None,
        tracestate: str = "",
        headers: Mapping[str, str] | None = None,
        ttl_ms: int = 0,
        tenant: str = "",
        priority: int = 0,
        timeout: float | None = None,
    ) -> SiroqMessage[Any]:
        raw = serialize_json_payload(payload)
        reply = self.request(
            destination,
            msg_type,
            raw,
            content_type="application/json",
            correlation_id=correlation_id,
            idempotency_key=idempotency_key,
            traceparent=traceparent,
            tracestate=tracestate,
            headers=headers,
            ttl_ms=ttl_ms,
            tenant=tenant,
            priority=priority,
            timeout=timeout,
        )
        reply.body = deserialize_json_payload(reply.raw_body, model=response_model)
        return reply

    def _register_subscription(
        self,
        destination: str,
        consumer_group: str,
        handler: Callable[[SiroqMessage[Any]], Any],
        *,
        model: type[Any] | None,
        decode_json: bool,
        max_in_flight: int,
    ) -> None:
        norm = validate_destination(destination, allow_wildcard=True)
        if not isinstance(consumer_group, str) or not consumer_group.strip():
            raise ValidationError("consumer_group is required")
        if not callable(handler):
            raise ValidationError("handler must be callable")
        if not isinstance(max_in_flight, int) or isinstance(max_in_flight, bool) or max_in_flight <= 0:
            raise ValidationError("max_in_flight must be a positive integer")
        with self._lock:
            self._subscriptions.append(
                _MockSubscription(
                    destination=norm,
                    consumer_group=consumer_group.strip(),
                    handler=handler,
                    model=model,
                    decode_json=decode_json,
                )
            )

    def subscribe(
        self,
        destination: str,
        consumer_group: str,
        model: type[Any] | None = None,
        max_in_flight: int = 32,
    ) -> Callable[[Callable[[SiroqMessage[Any]], Any]], Callable[[SiroqMessage[Any]], Any]]:
        """Decorator registering a JSON subscriber on the mock client."""
        norm = validate_destination(destination, allow_wildcard=True)
        if not isinstance(consumer_group, str) or not consumer_group.strip():
            raise ValidationError("consumer_group is required")

        def decorator(fn: Callable[[SiroqMessage[Any]], Any]) -> Callable[[SiroqMessage[Any]], Any]:
            self._register_subscription(
                norm,
                consumer_group,
                fn,
                model=model,
                decode_json=True,
                max_in_flight=max_in_flight,
            )
            return fn

        return decorator

    def subscribe_json(
        self,
        destination: str,
        consumer_group: str,
        handler: Callable[[SiroqMessage[Any]], Any],
        *,
        model: type[Any] | None = None,
        max_in_flight: int = 32,
    ) -> None:
        self._register_subscription(
            destination,
            consumer_group,
            handler,
            model=model,
            decode_json=True,
            max_in_flight=max_in_flight,
        )

    def subscribe_raw(
        self,
        destination: str,
        consumer_group: str,
        handler: Callable[[SiroqMessage[Any]], Any],
        *,
        max_in_flight: int = 32,
    ) -> None:
        self._register_subscription(
            destination,
            consumer_group,
            handler,
            model=None,
            decode_json=False,
            max_in_flight=max_in_flight,
        )

    def _find_subscription(self, destination: str) -> _MockSubscription:
        norm = normalize_destination(destination)
        with self._lock:
            for sub in reversed(self._subscriptions):
                if _match_destination(sub.destination, norm):
                    return sub
        raise SiroqError(f"no subscriber registered for {norm!r}")

    def deliver(
        self,
        destination: str,
        payload: Any,
        *,
        msg_type: str = "test.event.v1",
        source: str = "test-producer",
        correlation_id: str | None = None,
        traceparent: str | None = None,
        tracestate: str = "",
        idempotency_key: str = "",
        tenant: str = "",
        priority: int = 0,
        headers: Mapping[str, str] | None = None,
        attempt: int = 1,
        content_type: str = "application/json",
    ) -> Outcome:
        """Deliver a simulated message to a registered subscriber and return 'ACK', 'NACK', or 'DLQ'."""
        sub = self._find_subscription(destination)
        msg = _coerce_delivery_message(
            destination,
            payload,
            msg_type=msg_type,
            source=source,
            correlation_id=correlation_id,
            traceparent=traceparent,
            tracestate=tracestate,
            idempotency_key=idempotency_key,
            tenant=tenant,
            priority=priority,
            headers=headers,
            attempt=attempt,
            content_type=content_type,
        )

        if sub.decode_json:
            try:
                msg.body = deserialize_json_payload(msg.raw_body, model=sub.model)
            except (json.JSONDecodeError, UnicodeDecodeError, PydanticValidationError):
                return "DLQ"

        try:
            with propagation_context(
                correlation_id=msg.correlation_id or None,
                traceparent=msg.traceparent or None,
            ):
                result = sub.handler(msg)
                if inspect.isawaitable(result):
                    raise TypeError(
                        "async subscriber handler requires AsyncMockSiroqClient.deliver()"
                    )
        except PermanentError:
            return "DLQ"
        except Exception:
            return "NACK"
        return "ACK"


class AsyncMockSiroqClient:
    """Async in-memory Siroq SDK TestKit matching ``AsyncSiroqClient``."""

    def __init__(
        self,
        source: str = "test-app",
        *,
        max_payload_bytes: int = DEFAULT_MAX_PAYLOAD_BYTES,
    ) -> None:
        self._sync = MockSiroqClient(source=source, max_payload_bytes=max_payload_bytes)
        self._async_request_stubs: dict[str, Callable[[SiroqMessage[bytes]], Any]] = {}

    @property
    def source(self) -> str:
        return self._sync.source

    @property
    def published(self) -> list[RecordedMessage]:
        return self._sync.published

    def reset(self) -> None:
        self._sync.reset()

    async def close(self) -> None:
        return None

    async def __aenter__(self) -> AsyncMockSiroqClient:
        return self

    async def __aexit__(self, exc_type: Any, exc: Any, tb: Any) -> None:
        await self.close()

    async def publish(
        self,
        destination: str,
        msg_type: str,
        body: bytes,
        *,
        content_type: str = "application/octet-stream",
        correlation_id: str | None = None,
        idempotency_key: str | None = None,
        traceparent: str | None = None,
        tracestate: str = "",
        headers: Mapping[str, str] | None = None,
        ttl_ms: int = 0,
        tenant: str = "",
        priority: int = 0,
        timeout: float | None = None,
    ) -> PublishAck:
        return self._sync.publish(
            destination,
            msg_type,
            body,
            content_type=content_type,
            correlation_id=correlation_id,
            idempotency_key=idempotency_key,
            traceparent=traceparent,
            tracestate=tracestate,
            headers=headers,
            ttl_ms=ttl_ms,
            tenant=tenant,
            priority=priority,
            timeout=timeout,
        )

    async def publish_json(
        self,
        destination: str,
        msg_type: str,
        payload: Any,
        *,
        correlation_id: str | None = None,
        idempotency_key: str | None = None,
        traceparent: str | None = None,
        tracestate: str = "",
        headers: Mapping[str, str] | None = None,
        ttl_ms: int = 0,
        tenant: str = "",
        priority: int = 0,
        timeout: float | None = None,
    ) -> PublishAck:
        return self._sync.publish_json(
            destination,
            msg_type,
            payload,
            correlation_id=correlation_id,
            idempotency_key=idempotency_key,
            traceparent=traceparent,
            tracestate=tracestate,
            headers=headers,
            ttl_ms=ttl_ms,
            tenant=tenant,
            priority=priority,
            timeout=timeout,
        )

    def on_request(
        self,
        destination: str,
        handler: Callable[[SiroqMessage[bytes]], Awaitable[Any] | Any],
    ) -> None:
        norm = validate_destination(destination, allow_wildcard=False)
        if not callable(handler):
            raise ValidationError("handler must be callable")
        self._async_request_stubs[norm] = handler

    async def request(
        self,
        destination: str,
        msg_type: str,
        body: bytes,
        *,
        content_type: str = "application/octet-stream",
        correlation_id: str | None = None,
        idempotency_key: str | None = None,
        traceparent: str | None = None,
        tracestate: str = "",
        headers: Mapping[str, str] | None = None,
        ttl_ms: int = 0,
        tenant: str = "",
        priority: int = 0,
        timeout: float | None = None,
    ) -> SiroqMessage[bytes]:
        del timeout
        env = build_envelope(
            source=self._sync.source,
            destination=destination,
            msg_type=msg_type,
            body=body,
            content_type=content_type,
            correlation_id=correlation_id,
            idempotency_key=idempotency_key,
            traceparent=traceparent,
            tracestate=tracestate,
            headers=headers,
            ttl_ms=ttl_ms,
            tenant=tenant,
            priority=priority,
            max_payload_bytes=self._sync._max_payload_bytes,
        )
        fn = self._async_request_stubs.get(env.destination)
        if fn is None:
            raise SiroqError(f"no request stub registered for {env.destination!r}")
        req_msg = proto_to_message(env, attempt=1)
        raw_reply = fn(req_msg)
        if inspect.isawaitable(raw_reply):
            raw_reply = await raw_reply
        return _coerce_reply_message(raw_reply, req_msg)

    @overload
    async def request_json(
        self,
        destination: str,
        msg_type: str,
        payload: Any,
        *,
        response_model: type[T],
        correlation_id: str | None = None,
        idempotency_key: str | None = None,
        traceparent: str | None = None,
        tracestate: str = "",
        headers: Mapping[str, str] | None = None,
        ttl_ms: int = 0,
        tenant: str = "",
        priority: int = 0,
        timeout: float | None = None,
    ) -> SiroqMessage[T]: ...

    @overload
    async def request_json(
        self,
        destination: str,
        msg_type: str,
        payload: Any,
        *,
        response_model: None = None,
        correlation_id: str | None = None,
        idempotency_key: str | None = None,
        traceparent: str | None = None,
        tracestate: str = "",
        headers: Mapping[str, str] | None = None,
        ttl_ms: int = 0,
        tenant: str = "",
        priority: int = 0,
        timeout: float | None = None,
    ) -> SiroqMessage[Any]: ...

    async def request_json(
        self,
        destination: str,
        msg_type: str,
        payload: Any,
        *,
        response_model: type[Any] | None = None,
        correlation_id: str | None = None,
        idempotency_key: str | None = None,
        traceparent: str | None = None,
        tracestate: str = "",
        headers: Mapping[str, str] | None = None,
        ttl_ms: int = 0,
        tenant: str = "",
        priority: int = 0,
        timeout: float | None = None,
    ) -> SiroqMessage[Any]:
        raw = serialize_json_payload(payload)
        reply = await self.request(
            destination,
            msg_type,
            raw,
            content_type="application/json",
            correlation_id=correlation_id,
            idempotency_key=idempotency_key,
            traceparent=traceparent,
            tracestate=tracestate,
            headers=headers,
            ttl_ms=ttl_ms,
            tenant=tenant,
            priority=priority,
            timeout=timeout,
        )
        reply.body = deserialize_json_payload(reply.raw_body, model=response_model)
        return reply

    def subscribe(
        self,
        destination: str,
        consumer_group: str,
        model: type[Any] | None = None,
        max_in_flight: int = 32,
    ) -> Callable[[Callable[[SiroqMessage[Any]], Any]], Callable[[SiroqMessage[Any]], Any]]:
        return self._sync.subscribe(
            destination, consumer_group, model=model, max_in_flight=max_in_flight
        )

    def subscribe_json(
        self,
        destination: str,
        consumer_group: str,
        handler: Callable[[SiroqMessage[Any]], Any],
        *,
        model: type[Any] | None = None,
        max_in_flight: int = 32,
    ) -> None:
        self._sync.subscribe_json(
            destination,
            consumer_group,
            handler,
            model=model,
            max_in_flight=max_in_flight,
        )

    def subscribe_raw(
        self,
        destination: str,
        consumer_group: str,
        handler: Callable[[SiroqMessage[Any]], Any],
        *,
        max_in_flight: int = 32,
    ) -> None:
        self._sync.subscribe_raw(
            destination,
            consumer_group,
            handler,
            max_in_flight=max_in_flight,
        )

    async def deliver(
        self,
        destination: str,
        payload: Any,
        *,
        msg_type: str = "test.event.v1",
        source: str = "test-producer",
        correlation_id: str | None = None,
        traceparent: str | None = None,
        tracestate: str = "",
        idempotency_key: str = "",
        tenant: str = "",
        priority: int = 0,
        headers: Mapping[str, str] | None = None,
        attempt: int = 1,
        content_type: str = "application/json",
    ) -> Outcome:
        """Deliver a simulated message to an async or sync subscriber and return 'ACK', 'NACK', or 'DLQ'."""
        sub = self._sync._find_subscription(destination)
        msg = _coerce_delivery_message(
            destination,
            payload,
            msg_type=msg_type,
            source=source,
            correlation_id=correlation_id,
            traceparent=traceparent,
            tracestate=tracestate,
            idempotency_key=idempotency_key,
            tenant=tenant,
            priority=priority,
            headers=headers,
            attempt=attempt,
            content_type=content_type,
        )

        if sub.decode_json:
            try:
                msg.body = deserialize_json_payload(msg.raw_body, model=sub.model)
            except (json.JSONDecodeError, UnicodeDecodeError, PydanticValidationError):
                return "DLQ"

        try:
            with propagation_context(
                correlation_id=msg.correlation_id or None,
                traceparent=msg.traceparent or None,
            ):
                result = sub.handler(msg)
                if inspect.isawaitable(result):
                    await result
        except PermanentError:
            return "DLQ"
        except Exception:
            return "NACK"
        return "ACK"
