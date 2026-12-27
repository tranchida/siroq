"""Official Siroq Python SDK clients: AsyncSiroqClient (grpc.aio) and SiroqClient (sync)."""

from __future__ import annotations

import asyncio
import contextlib
import inspect
import json
import queue
import threading
from collections.abc import Awaitable, Callable, Iterator, Mapping
from dataclasses import dataclass
from typing import Any, TypeVar, overload

import grpc
import grpc.aio
from pydantic import ValidationError as PydanticValidationError

from .envelope import (
    DEFAULT_MAX_PAYLOAD_BYTES,
    build_envelope,
    deserialize_json_payload,
    propagation_context,
    proto_to_message,
    serialize_json_payload,
    validate_destination,
    validate_source,
)
from .errors import PermanentError, ValidationError
from .proto import gateway_pb2, gateway_pb2_grpc
from .types import PublishAck, SiroqMessage

T = TypeVar("T")

AsyncMessageHandler = Callable[[SiroqMessage[Any]], Awaitable[None] | None]
SyncMessageHandler = Callable[[SiroqMessage[Any]], None]


@dataclass(slots=True)
class _SubscriptionSpec:
    destination: str
    consumer_group: str
    handler: Callable[[SiroqMessage[Any]], Any]
    model: type[Any] | None = None
    max_in_flight: int = 32
    decode_json: bool = True


def _validate_subscription_args(
    destination: str,
    consumer_group: str,
    handler: Any,
    max_in_flight: int,
) -> tuple[str, str]:
    normalized = validate_destination(destination, allow_wildcard=True)
    if not isinstance(consumer_group, str) or not consumer_group.strip():
        raise ValidationError("consumer_group is required")
    if not callable(handler):
        raise ValidationError("handler must be callable")
    if not isinstance(max_in_flight, int) or isinstance(max_in_flight, bool) or max_in_flight <= 0:
        raise ValidationError("max_in_flight must be a positive integer")
    return normalized, consumer_group.strip()


def _channel_options(max_payload_bytes: int) -> list[tuple[str, Any]]:
    limit = max_payload_bytes + (1 << 20)
    return [
        ("grpc.max_send_message_length", limit),
        ("grpc.max_receive_message_length", limit),
    ]


class AsyncSiroqClient:
    """Asynchronous Siroq SDK client backed by ``grpc.aio``."""

    def __init__(
        self,
        endpoint: str,
        source: str,
        *,
        api_key: str = "",
        tls: bool = False,
        credentials: grpc.ChannelCredentials | None = None,
        nack_delay_ms: int = 200,
        max_payload_bytes: int = DEFAULT_MAX_PAYLOAD_BYTES,
    ) -> None:
        if not isinstance(endpoint, str) or not endpoint.strip():
            raise ValidationError("endpoint is required")
        validate_source(source)
        if nack_delay_ms < 0:
            raise ValidationError("nack_delay_ms must be non-negative")

        self._endpoint = endpoint.strip()
        self._source = source
        self._api_key = api_key
        self._tls = tls
        self._credentials = credentials
        self._nack_delay_ms = nack_delay_ms
        self._max_payload_bytes = max_payload_bytes

        self._channel: grpc.aio.Channel | None = None
        self._stub: gateway_pb2_grpc.GatewayServiceStub | None = None
        self._subscriptions: list[_SubscriptionSpec] = []

    @property
    def source(self) -> str:
        return self._source

    @property
    def endpoint(self) -> str:
        return self._endpoint

    def _metadata(self) -> tuple[tuple[str, str], ...] | None:
        if not self._api_key:
            return None
        return (("x-api-key", self._api_key),)

    def _ensure_stub(self) -> gateway_pb2_grpc.GatewayServiceStub:
        if self._stub is None:
            opts = _channel_options(self._max_payload_bytes)
            if self._credentials is not None:
                self._channel = grpc.aio.secure_channel(
                    self._endpoint, self._credentials, options=opts
                )
            elif self._tls:
                self._channel = grpc.aio.secure_channel(
                    self._endpoint, grpc.ssl_channel_credentials(), options=opts
                )
            else:
                self._channel = grpc.aio.insecure_channel(self._endpoint, options=opts)
            self._stub = gateway_pb2_grpc.GatewayServiceStub(self._channel)
        return self._stub

    async def close(self) -> None:
        """Close the underlying gRPC channel."""
        if self._channel is not None:
            ch = self._channel
            self._channel = None
            self._stub = None
            await ch.close()

    async def __aenter__(self) -> AsyncSiroqClient:
        self._ensure_stub()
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
        """Validate and publish a raw bytes payload wrapped in a canonical Siroq Envelope."""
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
        stub = self._ensure_stub()
        ack = await stub.Publish(env, metadata=self._metadata(), timeout=timeout)
        return PublishAck(
            message_id=ack.message_id,
            stream=ack.stream,
            sequence=int(ack.sequence),
            duplicate=bool(ack.duplicate),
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
        """Serialize a dict/JSON value or Pydantic v2 BaseModel and publish with application/json."""
        raw = serialize_json_payload(payload)
        return await self.publish(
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
        """Send a synchronous Request-Reply envelope and return the raw reply message."""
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
        stub = self._ensure_stub()
        reply = await stub.Request(env, metadata=self._metadata(), timeout=timeout)
        return proto_to_message(reply, attempt=1)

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
        """Send a JSON Request-Reply envelope and decode/validate the JSON reply."""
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
    ) -> Callable[[AsyncMessageHandler], AsyncMessageHandler]:
        """Decorator registering a durable JSON subscription handler executed by ``run()``."""
        normalized = validate_destination(destination, allow_wildcard=True)
        if not isinstance(consumer_group, str) or not consumer_group.strip():
            raise ValidationError("consumer_group is required")
        if not isinstance(max_in_flight, int) or isinstance(max_in_flight, bool) or max_in_flight <= 0:
            raise ValidationError("max_in_flight must be a positive integer")
        group = consumer_group.strip()

        def decorator(fn: AsyncMessageHandler) -> AsyncMessageHandler:
            if not callable(fn):
                raise ValidationError("handler must be callable")
            self._subscriptions.append(
                _SubscriptionSpec(
                    destination=normalized,
                    consumer_group=group,
                    handler=fn,
                    model=model,
                    max_in_flight=max_in_flight,
                    decode_json=True,
                )
            )
            return fn

        return decorator

    async def subscribe_raw(
        self,
        destination: str,
        consumer_group: str,
        handler: AsyncMessageHandler,
        *,
        max_in_flight: int = 32,
        stop_event: asyncio.Event | None = None,
    ) -> None:
        """Open a durable streaming subscription delivering raw bytes messages."""
        await self._subscribe_loop(
            destination=destination,
            consumer_group=consumer_group,
            handler=handler,
            model=None,
            max_in_flight=max_in_flight,
            decode_json=False,
            stop_event=stop_event,
        )

    async def subscribe_json(
        self,
        destination: str,
        consumer_group: str,
        handler: AsyncMessageHandler,
        *,
        model: type[Any] | None = None,
        max_in_flight: int = 32,
        stop_event: asyncio.Event | None = None,
    ) -> None:
        """Open a durable streaming subscription decoding JSON (and optional Pydantic model)."""
        await self._subscribe_loop(
            destination=destination,
            consumer_group=consumer_group,
            handler=handler,
            model=model,
            max_in_flight=max_in_flight,
            decode_json=True,
            stop_event=stop_event,
        )

    async def _subscribe_loop(
        self,
        *,
        destination: str,
        consumer_group: str,
        handler: AsyncMessageHandler,
        model: type[Any] | None,
        max_in_flight: int,
        decode_json: bool,
        stop_event: asyncio.Event | None,
    ) -> None:
        normalized, group = _validate_subscription_args(
            destination, consumer_group, handler, max_in_flight
        )
        stub = self._ensure_stub()
        call = stub.Subscribe(metadata=self._metadata())
        try:
            await call.write(
                gateway_pb2.SubscribeRequest(
                    destination=normalized,
                    consumer_group=group,
                    max_in_flight=max_in_flight,
                    start=True,
                )
            )

            while True:
                if stop_event is not None and stop_event.is_set():
                    break

                read_task = asyncio.create_task(call.read())
                if stop_event is not None:
                    stop_task = asyncio.create_task(stop_event.wait())
                    done, pending = await asyncio.wait(
                        {read_task, stop_task},
                        return_when=asyncio.FIRST_COMPLETED,
                    )
                    for task in pending:
                        task.cancel()
                        with contextlib.suppress(asyncio.CancelledError):
                            await task
                    if stop_task in done and read_task not in done:
                        break
                    delivery = read_task.result()
                else:
                    delivery = await read_task

                if delivery is grpc.aio.EOF:
                    break

                await self._handle_delivery(
                    call=call,
                    delivery=delivery,
                    handler=handler,
                    model=model,
                    decode_json=decode_json,
                )

                if stop_event is not None and stop_event.is_set():
                    break
        except grpc.aio.AioRpcError as exc:
            if exc.code() == grpc.StatusCode.CANCELLED and (
                stop_event is not None and stop_event.is_set()
            ):
                return
            raise
        finally:
            # Close client write side first so the gateway processes all prior Ack/Nack frames
            # in order before seeing io.EOF and tearing down the stream.
            with contextlib.suppress(Exception, asyncio.CancelledError):
                await call.done_writing()
            with contextlib.suppress(Exception, asyncio.CancelledError):
                await asyncio.wait_for(call.wait_for_connection(), timeout=0.05)
            with contextlib.suppress(Exception, asyncio.CancelledError):
                # Allow server a brief moment to process final Ack/Nack before cancelling.
                await asyncio.wait_for(call.read(), timeout=0.25)
            call.cancel()

    async def _handle_delivery(
        self,
        *,
        call: grpc.aio.StreamStreamCall[gateway_pb2.SubscribeRequest, gateway_pb2.Delivery],
        delivery: gateway_pb2.Delivery,
        handler: AsyncMessageHandler,
        model: type[Any] | None,
        decode_json: bool,
    ) -> None:
        raw_msg = proto_to_message(
            delivery.envelope,
            attempt=int(delivery.attempt) or 1,
            delivery_id=delivery.delivery_id,
        )

        if decode_json:
            try:
                raw_msg.body = deserialize_json_payload(raw_msg.raw_body, model=model)
            except (json.JSONDecodeError, UnicodeDecodeError, PydanticValidationError) as exc:
                await call.write(
                    gateway_pb2.SubscribeRequest(
                        nack=gateway_pb2.NackMessage(
                            delivery_id=delivery.delivery_id,
                            term=True,
                            reason=f"invalid JSON body: {exc}",
                        )
                    )
                )
                return

        try:
            with propagation_context(
                correlation_id=raw_msg.correlation_id or None,
                traceparent=raw_msg.traceparent or None,
            ):
                result = handler(raw_msg)
                if inspect.isawaitable(result):
                    await result
        except PermanentError as exc:
            await call.write(
                gateway_pb2.SubscribeRequest(
                    nack=gateway_pb2.NackMessage(
                        delivery_id=delivery.delivery_id,
                        term=True,
                        reason=str(exc) or "permanent error",
                    )
                )
            )
        except Exception as exc:
            await call.write(
                gateway_pb2.SubscribeRequest(
                    nack=gateway_pb2.NackMessage(
                        delivery_id=delivery.delivery_id,
                        term=False,
                        delay_ms=self._nack_delay_ms,
                        reason=str(exc),
                    )
                )
            )
        else:
            await call.write(
                gateway_pb2.SubscribeRequest(
                    ack=gateway_pb2.AckMessage(delivery_id=delivery.delivery_id)
                )
            )

    async def run(self, *, stop_event: asyncio.Event | None = None) -> None:
        """Run all subscriptions registered via ``@client.subscribe(...)`` concurrently."""
        if not self._subscriptions:
            return
        tasks = [
            asyncio.create_task(
                self._subscribe_loop(
                    destination=spec.destination,
                    consumer_group=spec.consumer_group,
                    handler=spec.handler,
                    model=spec.model,
                    max_in_flight=spec.max_in_flight,
                    decode_json=spec.decode_json,
                    stop_event=stop_event,
                )
            )
            for spec in self._subscriptions
        ]
        try:
            await asyncio.gather(*tasks)
        except BaseException:
            for t in tasks:
                if not t.done():
                    t.cancel()
            await asyncio.gather(*tasks, return_exceptions=True)
            raise


class SiroqClient:
    """Synchronous Siroq SDK client backed by standard ``grpc``."""

    def __init__(
        self,
        endpoint: str,
        source: str,
        *,
        api_key: str = "",
        tls: bool = False,
        credentials: grpc.ChannelCredentials | None = None,
        nack_delay_ms: int = 200,
        max_payload_bytes: int = DEFAULT_MAX_PAYLOAD_BYTES,
    ) -> None:
        if not isinstance(endpoint, str) or not endpoint.strip():
            raise ValidationError("endpoint is required")
        validate_source(source)
        if nack_delay_ms < 0:
            raise ValidationError("nack_delay_ms must be non-negative")

        self._endpoint = endpoint.strip()
        self._source = source
        self._api_key = api_key
        self._tls = tls
        self._credentials = credentials
        self._nack_delay_ms = nack_delay_ms
        self._max_payload_bytes = max_payload_bytes

        opts = _channel_options(max_payload_bytes)
        if credentials is not None:
            self._channel = grpc.secure_channel(self._endpoint, credentials, options=opts)
        elif tls:
            self._channel = grpc.secure_channel(
                self._endpoint, grpc.ssl_channel_credentials(), options=opts
            )
        else:
            self._channel = grpc.insecure_channel(self._endpoint, options=opts)
        self._stub = gateway_pb2_grpc.GatewayServiceStub(self._channel)
        self._subscriptions: list[_SubscriptionSpec] = []

    @property
    def source(self) -> str:
        return self._source

    @property
    def endpoint(self) -> str:
        return self._endpoint

    def _metadata(self) -> tuple[tuple[str, str], ...] | None:
        if not self._api_key:
            return None
        return (("x-api-key", self._api_key),)

    def close(self) -> None:
        """Close the underlying gRPC channel."""
        self._channel.close()

    def __enter__(self) -> SiroqClient:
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
        """Validate and publish a raw bytes payload wrapped in a canonical Siroq Envelope."""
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
        ack = self._stub.Publish(env, metadata=self._metadata(), timeout=timeout)
        return PublishAck(
            message_id=ack.message_id,
            stream=ack.stream,
            sequence=int(ack.sequence),
            duplicate=bool(ack.duplicate),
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
        """Serialize a dict/JSON value or Pydantic v2 BaseModel and publish with application/json."""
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
        """Send a synchronous Request-Reply envelope and return the raw reply message."""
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
        reply = self._stub.Request(env, metadata=self._metadata(), timeout=timeout)
        return proto_to_message(reply, attempt=1)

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
        """Send a JSON Request-Reply envelope and decode/validate the JSON reply."""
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

    def subscribe(
        self,
        destination: str,
        consumer_group: str,
        model: type[Any] | None = None,
        max_in_flight: int = 32,
    ) -> Callable[[SyncMessageHandler], SyncMessageHandler]:
        """Decorator registering a durable JSON subscription handler executed by ``run()``."""
        normalized = validate_destination(destination, allow_wildcard=True)
        if not isinstance(consumer_group, str) or not consumer_group.strip():
            raise ValidationError("consumer_group is required")
        if not isinstance(max_in_flight, int) or isinstance(max_in_flight, bool) or max_in_flight <= 0:
            raise ValidationError("max_in_flight must be a positive integer")
        group = consumer_group.strip()

        def decorator(fn: SyncMessageHandler) -> SyncMessageHandler:
            if not callable(fn):
                raise ValidationError("handler must be callable")
            self._subscriptions.append(
                _SubscriptionSpec(
                    destination=normalized,
                    consumer_group=group,
                    handler=fn,
                    model=model,
                    max_in_flight=max_in_flight,
                    decode_json=True,
                )
            )
            return fn

        return decorator

    def subscribe_raw(
        self,
        destination: str,
        consumer_group: str,
        handler: SyncMessageHandler,
        *,
        max_in_flight: int = 32,
        stop_event: threading.Event | None = None,
    ) -> None:
        """Open a blocking durable subscription delivering raw bytes messages."""
        self._subscribe_loop(
            destination=destination,
            consumer_group=consumer_group,
            handler=handler,
            model=None,
            max_in_flight=max_in_flight,
            decode_json=False,
            stop_event=stop_event,
        )

    def subscribe_json(
        self,
        destination: str,
        consumer_group: str,
        handler: SyncMessageHandler,
        *,
        model: type[Any] | None = None,
        max_in_flight: int = 32,
        stop_event: threading.Event | None = None,
    ) -> None:
        """Open a blocking durable subscription decoding JSON (and optional Pydantic model)."""
        self._subscribe_loop(
            destination=destination,
            consumer_group=consumer_group,
            handler=handler,
            model=model,
            max_in_flight=max_in_flight,
            decode_json=True,
            stop_event=stop_event,
        )

    def _subscribe_loop(
        self,
        *,
        destination: str,
        consumer_group: str,
        handler: SyncMessageHandler,
        model: type[Any] | None,
        max_in_flight: int,
        decode_json: bool,
        stop_event: threading.Event | None,
    ) -> None:
        normalized, group = _validate_subscription_args(
            destination, consumer_group, handler, max_in_flight
        )

        req_q: queue.Queue[gateway_pb2.SubscribeRequest | None] = queue.Queue()
        req_q.put(
            gateway_pb2.SubscribeRequest(
                destination=normalized,
                consumer_group=group,
                max_in_flight=max_in_flight,
                start=True,
            )
        )

        close_lock = threading.Lock()
        send_closed = False
        handling_delivery = False
        finished_event = threading.Event()

        def close_send_stream() -> None:
            nonlocal send_closed
            with close_lock:
                if not send_closed:
                    send_closed = True
                    req_q.put(None)

        def req_iter() -> Iterator[gateway_pb2.SubscribeRequest]:
            while True:
                item = req_q.get()
                if item is None:
                    return
                yield item

        stream = self._stub.Subscribe(req_iter(), metadata=self._metadata())

        watcher: threading.Thread | None = None
        if stop_event is not None:

            def _watch_stop() -> None:
                while not finished_event.is_set():
                    if stop_event.wait(timeout=0.05):
                        with close_lock:
                            if not handling_delivery and not send_closed:
                                close_send_stream()
                        return

            watcher = threading.Thread(target=_watch_stop, daemon=True)
            watcher.start()

        try:
            for delivery in stream:
                with close_lock:
                    handling_delivery = True

                raw_msg = proto_to_message(
                    delivery.envelope,
                    attempt=int(delivery.attempt) or 1,
                    delivery_id=delivery.delivery_id,
                )

                response_frame: gateway_pb2.SubscribeRequest
                if decode_json:
                    try:
                        raw_msg.body = deserialize_json_payload(raw_msg.raw_body, model=model)
                    except (
                        json.JSONDecodeError,
                        UnicodeDecodeError,
                        PydanticValidationError,
                    ) as exc:
                        response_frame = gateway_pb2.SubscribeRequest(
                            nack=gateway_pb2.NackMessage(
                                delivery_id=delivery.delivery_id,
                                term=True,
                                reason=f"invalid JSON body: {exc}",
                            )
                        )
                    else:
                        response_frame = self._invoke_sync_handler(
                            delivery.delivery_id, raw_msg, handler
                        )
                else:
                    response_frame = self._invoke_sync_handler(
                        delivery.delivery_id, raw_msg, handler
                    )

                with close_lock:
                    if not send_closed:
                        req_q.put(response_frame)
                    handling_delivery = False

                if stop_event is not None and stop_event.is_set():
                    close_send_stream()
                    break
        except grpc.RpcError as exc:
            if exc.code() == grpc.StatusCode.CANCELLED and (
                stop_event is not None and stop_event.is_set()
            ):
                return
            raise
        finally:
            finished_event.set()
            close_send_stream()
            if watcher is not None:
                watcher.join(timeout=0.5)
            # Drain briefly so the gateway processes the final Ack/Nack frame after END_STREAM.
            try:
                for _ in stream:
                    break
            except grpc.RpcError:
                pass
            stream.cancel()

    def _invoke_sync_handler(
        self,
        delivery_id: str,
        msg: SiroqMessage[Any],
        handler: SyncMessageHandler,
    ) -> gateway_pb2.SubscribeRequest:
        try:
            with propagation_context(
                correlation_id=msg.correlation_id or None,
                traceparent=msg.traceparent or None,
            ):
                handler(msg)
        except PermanentError as exc:
            return gateway_pb2.SubscribeRequest(
                nack=gateway_pb2.NackMessage(
                    delivery_id=delivery_id,
                    term=True,
                    reason=str(exc) or "permanent error",
                )
            )
        except Exception as exc:
            return gateway_pb2.SubscribeRequest(
                nack=gateway_pb2.NackMessage(
                    delivery_id=delivery_id,
                    term=False,
                    delay_ms=self._nack_delay_ms,
                    reason=str(exc),
                )
            )
        return gateway_pb2.SubscribeRequest(
            ack=gateway_pb2.AckMessage(delivery_id=delivery_id)
        )

    def run(self, *, stop_event: threading.Event | None = None) -> None:
        """Run all subscriptions registered via ``@client.subscribe(...)``."""
        if not self._subscriptions:
            return
        if len(self._subscriptions) == 1:
            spec = self._subscriptions[0]
            self._subscribe_loop(
                destination=spec.destination,
                consumer_group=spec.consumer_group,
                handler=spec.handler,
                model=spec.model,
                max_in_flight=spec.max_in_flight,
                decode_json=spec.decode_json,
                stop_event=stop_event,
            )
            return

        errors: list[BaseException] = []
        err_lock = threading.Lock()

        def _worker(spec: _SubscriptionSpec) -> None:
            try:
                self._subscribe_loop(
                    destination=spec.destination,
                    consumer_group=spec.consumer_group,
                    handler=spec.handler,
                    model=spec.model,
                    max_in_flight=spec.max_in_flight,
                    decode_json=spec.decode_json,
                    stop_event=stop_event,
                )
            except BaseException as exc:
                with err_lock:
                    errors.append(exc)

        threads = [
            threading.Thread(target=_worker, args=(spec,), daemon=True)
            for spec in self._subscriptions
        ]
        for t in threads:
            t.start()
        for t in threads:
            t.join()
        if errors:
            raise errors[0]
