"""Unit, loopback gRPC, and CTK integration tests for the Siroq Python SDK."""

from __future__ import annotations

import asyncio
import os
import threading
import time
import uuid
from datetime import datetime, timezone
from typing import Any

import grpc
import grpc.aio
import pytest
from google.protobuf.timestamp_pb2 import Timestamp
from pydantic import BaseModel, Field

from siroq_client import (
    AsyncMockSiroqClient,
    AsyncSiroqClient,
    MockSiroqClient,
    PermanentError,
    SiroqClient,
    SiroqError,
    SiroqMessage,
    ValidationError,
    build_envelope,
    get_correlation_id,
    get_traceparent,
    new_traceparent,
    new_uuidv7,
    propagation_context,
    validate_destination,
)
from siroq_client.envelope import TRACEPARENT_RE
from siroq_client.proto import gateway_pb2, gateway_pb2_grpc


class OrderEvent(BaseModel):
    order_id: str = Field(alias="orderId", default="")
    amount: float = 0.0

    model_config = {"populate_by_name": True}


class QuoteRequest(BaseModel):
    sku: str
    qty: int


class QuoteResponse(BaseModel):
    sku: str
    total: float


# ---------------------------------------------------------------------------
# 1. Envelope validation, UUIDv7, W3C traceparent, Pydantic v2 codecs
# ---------------------------------------------------------------------------


def test_uuidv7_and_traceparent_generation() -> None:
    id1 = new_uuidv7()
    time.sleep(0.002)
    id2 = new_uuidv7()

    u1 = uuid.UUID(id1)
    u2 = uuid.UUID(id2)
    assert u1.version == 7
    assert u2.version == 7
    assert u1.variant == uuid.RFC_4122
    assert id1 < id2  # time-ordered

    tp = new_traceparent()
    assert TRACEPARENT_RE.match(tp) is not None


def test_envelope_validation_rejects_contract_violations() -> None:
    # Invalid source
    with pytest.raises(ValidationError):
        build_envelope(source="", destination="orders.ingest", msg_type="order.created.v1", body=b"{}")
    with pytest.raises(ValidationError):
        build_envelope(
            source="-bad", destination="orders.ingest", msg_type="order.created.v1", body=b"{}"
        )

    # Invalid message type (too short / bad chars)
    with pytest.raises(ValidationError):
        build_envelope(source="erp", destination="orders.ingest", msg_type="x", body=b"{}")
    with pytest.raises(ValidationError):
        build_envelope(source="erp", destination="orders.ingest", msg_type="bad type!", body=b"{}")

    # Invalid destination (empty, double dot, wildcard on publish)
    with pytest.raises(ValidationError):
        build_envelope(source="erp", destination="", msg_type="order.created.v1", body=b"{}")
    with pytest.raises(ValidationError):
        build_envelope(source="erp", destination="orders..bad", msg_type="order.created.v1", body=b"{}")
    with pytest.raises(ValidationError):
        build_envelope(source="erp", destination="orders.>", msg_type="order.created.v1", body=b"{}")

    # Wildcard allowed on subscribe validation
    assert validate_destination("siroq.msg.orders.>", allow_wildcard=True) == "orders.>"
    assert validate_destination("orders.*", allow_wildcard=True) == "orders.*"

    # Empty body
    with pytest.raises(ValidationError):
        build_envelope(source="erp", destination="orders.ingest", msg_type="order.created.v1", body=b"")

    # Invalid traceparent
    with pytest.raises(ValidationError):
        build_envelope(
            source="erp",
            destination="orders.ingest",
            msg_type="order.created.v1",
            body=b"{}",
            traceparent="not-a-traceparent",
        )

    # Out-of-range priority & negative TTL
    with pytest.raises(ValidationError):
        build_envelope(
            source="erp",
            destination="orders.ingest",
            msg_type="order.created.v1",
            body=b"{}",
            priority=10,
        )
    with pytest.raises(ValidationError):
        build_envelope(
            source="erp",
            destination="orders.ingest",
            msg_type="order.created.v1",
            body=b"{}",
            priority=-1,
        )
    with pytest.raises(ValidationError):
        build_envelope(
            source="erp",
            destination="orders.ingest",
            msg_type="order.created.v1",
            body=b"{}",
            ttl_ms=-5,
        )

    # Control chars in headers / idempotency_key
    with pytest.raises(ValidationError):
        build_envelope(
            source="erp",
            destination="orders.ingest",
            msg_type="order.created.v1",
            body=b"{}",
            headers={"region": "EU\r\nEvil"},
        )
    with pytest.raises(ValidationError):
        build_envelope(
            source="erp",
            destination="orders.ingest",
            msg_type="order.created.v1",
            body=b"{}",
            idempotency_key="bad\nkey",
        )

    # Payload exceeding max_payload_bytes
    with pytest.raises(ValidationError):
        build_envelope(
            source="erp",
            destination="orders.ingest",
            msg_type="order.created.v1",
            body=b"0123456789",
            max_payload_bytes=5,
        )


def test_envelope_normalizes_destination_and_populates_defaults() -> None:
    env = build_envelope(
        source="erp-orders",
        destination="  siroq.msg.orders.ingest  ",
        msg_type="order.created.v1",
        body=b'{"ok":true}',
        content_type="application/json",
        headers={"region": "CH"},
        tenant="acme",
        priority=5,
        ttl_ms=60_000,
    )
    assert env.destination == "orders.ingest"
    assert uuid.UUID(env.message_id).version == 7
    assert env.correlation_id != ""
    assert TRACEPARENT_RE.match(env.traceparent)
    assert env.HasField("timestamp")
    assert env.headers["region"] == "CH"
    assert env.tenant == "acme"
    assert env.priority == 5
    assert env.ttl_ms == 60_000


# ---------------------------------------------------------------------------
# 2. MockSiroqClient & AsyncMockSiroqClient TestKit
# ---------------------------------------------------------------------------


def test_mock_client_publish_dedup_pydantic_and_request() -> None:
    mock = MockSiroqClient("erp-orders")

    # Client-side validation rejects invalid type before recording
    with pytest.raises(ValidationError):
        mock.publish_json("orders.ingest", "x", OrderEvent(order_id="1", amount=10.0))
    assert len(mock.published) == 0

    # Publish Pydantic v2 model + idempotency deduplication
    evt = OrderEvent(order_id="ORD-1", amount=42.5)
    ack1 = mock.publish_json(
        "orders.ingest",
        "order.created.v1",
        evt,
        idempotency_key="ord-1",
        headers={"region": "EU"},
        tenant="tenant-a",
        priority=3,
    )
    assert not ack1.duplicate
    assert ack1.sequence == 1
    assert ack1.stream == "SIROQ_MSG"

    ack2 = mock.publish_json(
        "orders.ingest",
        "order.created.v1",
        evt,
        idempotency_key="ord-1",
    )
    assert ack2.duplicate
    assert ack2.sequence == 1

    assert len(mock.published) == 1
    rec = mock.published[0]
    assert rec.source == "erp-orders"
    assert rec.destination == "orders.ingest"
    assert rec.content_type == "application/json"
    assert rec.headers["region"] == "EU"
    assert rec.tenant == "tenant-a"
    assert rec.priority == 3
    assert TRACEPARENT_RE.match(rec.traceparent)
    decoded = rec.json(OrderEvent)
    assert isinstance(decoded, OrderEvent)
    assert decoded.order_id == "ORD-1"
    assert decoded.amount == 42.5

    # Request-Reply with Pydantic request & response_model
    def quote_stub(req: SiroqMessage[bytes]) -> QuoteResponse:
        q = req.json(QuoteRequest)
        return QuoteResponse(sku=q.sku, total=q.qty * 12.5)

    mock.on_request("pricing.quote", quote_stub)

    want_tp = "00-11111111111111111111111111111111-2222222222222222-01"
    reply = mock.request_json(
        "pricing.quote",
        "quote.request.v1",
        QuoteRequest(sku="WIDGET-9", qty=4),
        response_model=QuoteResponse,
        correlation_id="corr-quote-1",
        traceparent=want_tp,
    )
    assert isinstance(reply.body, QuoteResponse)
    assert reply.body.sku == "WIDGET-9"
    assert reply.body.total == 50.0
    assert reply.correlation_id == "corr-quote-1"
    assert reply.traceparent == want_tp

    # Missing request stub raises SiroqError
    with pytest.raises(SiroqError):
        mock.request_json("unknown.svc", "ping.v1", {"ping": True})


def test_mock_client_subscribe_ack_nack_dlq_and_context_propagation() -> None:
    mock = MockSiroqClient("erp-orders")
    captured_ctx: list[tuple[str | None, str | None]] = []

    @mock.subscribe("orders.>", "workers", model=OrderEvent)
    def handle_order(msg: SiroqMessage[OrderEvent]) -> None:
        assert isinstance(msg.body, OrderEvent)
        captured_ctx.append((get_correlation_id(), get_traceparent()))
        if msg.body.order_id == "OK":
            # Downstream publish inside handler inherits correlation_id & traceparent!
            mock.publish_json("orders.processed", "order.processed.v1", {"id": msg.body.order_id})
            return
        if msg.body.order_id == "RETRY":
            raise RuntimeError("temporary outage")
        raise PermanentError("poison order")

    want_tp = "00-aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa-bbbbbbbbbbbbbbbb-01"
    out_ok = mock.deliver(
        "orders.validated",
        {"orderId": "OK", "amount": 10.0},
        correlation_id="corr-sub-1",
        traceparent=want_tp,
    )
    assert out_ok == "ACK"
    assert captured_ctx[-1] == ("corr-sub-1", want_tp)
    assert get_correlation_id() is None  # cleaned up after handler exits
    assert len(mock.published) == 1
    assert mock.published[0].correlation_id == "corr-sub-1"
    assert mock.published[0].traceparent == want_tp

    assert mock.deliver("orders.validated", {"orderId": "RETRY", "amount": 5.0}) == "NACK"
    assert mock.deliver("orders.validated", {"orderId": "POISON", "amount": 1.0}) == "DLQ"

    # Malformed JSON or Pydantic validation failure routes straight to DLQ
    assert mock.deliver("orders.validated", b"{not valid json") == "DLQ"
    assert mock.deliver("orders.validated", {"orderId": "BAD", "amount": "not-a-float"}) == "DLQ"


async def test_async_mock_client_full_flow() -> None:
    async with AsyncMockSiroqClient("async-app") as mock:
        ack1 = await mock.publish_json(
            "events.user",
            "user.signed_up.v1",
            {"user": "alice"},
            idempotency_key="u-1",
        )
        ack2 = await mock.publish_json(
            "events.user",
            "user.signed_up.v1",
            {"user": "alice"},
            idempotency_key="u-1",
        )
        assert not ack1.duplicate and ack2.duplicate

        async def async_quote(req: SiroqMessage[bytes]) -> dict[str, Any]:
            q = req.json(QuoteRequest)
            return {"sku": q.sku, "total": q.qty * 3.0}

        mock.on_request("pricing.async", async_quote)
        resp = await mock.request_json(
            "pricing.async",
            "quote.get.v1",
            QuoteRequest(sku="A1", qty=3),
            response_model=QuoteResponse,
        )
        assert resp.body == QuoteResponse(sku="A1", total=9.0)

        @mock.subscribe("events.user", "async-group")
        async def on_user(msg: SiroqMessage[dict[str, Any]]) -> None:
            if msg.body["action"] == "fail":
                raise RuntimeError("retry me")
            if msg.body["action"] == "poison":
                raise PermanentError("bad user")

        assert await mock.deliver("events.user", {"action": "ok"}) == "ACK"
        assert await mock.deliver("events.user", {"action": "fail"}) == "NACK"
        assert await mock.deliver("events.user", {"action": "poison"}) == "DLQ"


# ---------------------------------------------------------------------------
# 3. In-process gRPC loopback verification (AsyncSiroqClient & SiroqClient)
# ---------------------------------------------------------------------------


class _LoopbackGatewayServicer(gateway_pb2_grpc.GatewayServiceServicer):
    def __init__(self, expected_api_key: str) -> None:
        self.expected_api_key = expected_api_key
        self.published: list[gateway_pb2.Envelope] = []
        self.received_controls: list[gateway_pb2.SubscribeRequest] = []
        self.seen_idem: dict[str, int] = {}
        self.seq = 0

    def _check_auth(self, context: grpc.aio.ServicerContext[Any, Any]) -> bool:
        md = dict(context.invocation_metadata())
        if md.get("x-api-key") != self.expected_api_key:
            return False
        return True

    async def Publish(
        self, request: gateway_pb2.Envelope, context: grpc.aio.ServicerContext[Any, Any]
    ) -> gateway_pb2.PublishAck:
        if not self._check_auth(context):
            await context.abort(grpc.StatusCode.UNAUTHENTICATED, "invalid api key")
        if request.idempotency_key and request.idempotency_key in self.seen_idem:
            return gateway_pb2.PublishAck(
                message_id=request.message_id,
                stream="SIROQ_MSG",
                sequence=self.seen_idem[request.idempotency_key],
                duplicate=True,
            )
        self.seq += 1
        if request.idempotency_key:
            self.seen_idem[request.idempotency_key] = self.seq
        self.published.append(request)
        return gateway_pb2.PublishAck(
            message_id=request.message_id,
            stream="SIROQ_MSG",
            sequence=self.seq,
            duplicate=False,
        )

    async def Request(
        self, request: gateway_pb2.Envelope, context: grpc.aio.ServicerContext[Any, Any]
    ) -> gateway_pb2.Envelope:
        if not self._check_auth(context):
            await context.abort(grpc.StatusCode.UNAUTHENTICATED, "invalid api key")
        ts = Timestamp()
        ts.FromDatetime(datetime.now(timezone.utc))
        return gateway_pb2.Envelope(
            message_id=new_uuidv7(),
            correlation_id=request.correlation_id,
            source="loopback-responder",
            type=request.type + ".reply",
            destination=request.destination,
            content_type="application/json",
            timestamp=ts,
            traceparent=request.traceparent,
            body=b'{"sku":"LOOP","total":77.5}',
        )

    async def Subscribe(
        self,
        request_iterator: Any,
        context: grpc.aio.ServicerContext[Any, Any],
    ) -> Any:
        if not self._check_auth(context):
            await context.abort(grpc.StatusCode.UNAUTHENTICATED, "invalid api key")

        first = await request_iterator.__anext__()
        self.received_controls.append(first)
        assert first.start is True

        # Deliver 3 messages: 1st will be transient NACK, 2nd ACK, 3rd permanent DLQ
        payloads = [
            ("d-1", 1, b'{"orderId":"RETRY","amount":1.0}'),
            ("d-2", 2, b'{"orderId":"OK","amount":2.0}'),
            ("d-3", 1, b'{"orderId":"POISON","amount":3.0}'),
        ]
        for delivery_id, attempt, body in payloads:
            ts = Timestamp()
            ts.FromDatetime(datetime.now(timezone.utc))
            yield gateway_pb2.Delivery(
                delivery_id=delivery_id,
                attempt=attempt,
                envelope=gateway_pb2.Envelope(
                    message_id=new_uuidv7(),
                    correlation_id="corr-loop",
                    source="loop-pub",
                    type="order.created.v1",
                    destination=first.destination,
                    content_type="application/json",
                    timestamp=ts,
                    traceparent="00-11111111111111111111111111111111-2222222222222222-01",
                    headers={"env": "test"},
                    body=body,
                ),
            )
            ctrl = await request_iterator.__anext__()
            self.received_controls.append(ctrl)


async def test_grpc_loopback_async_and_sync_clients() -> None:
    servicer = _LoopbackGatewayServicer(expected_api_key="srq_secret_key")
    server = grpc.aio.server()
    gateway_pb2_grpc.add_GatewayServiceServicer_to_server(servicer, server)
    port = server.add_insecure_port("127.0.0.1:0")
    await server.start()
    endpoint = f"127.0.0.1:{port}"

    try:
        # 1. AsyncSiroqClient: Publish + Request + Subscribe decorator + run()
        async with AsyncSiroqClient(
            endpoint, "py-loop-app", api_key="srq_secret_key", nack_delay_ms=75
        ) as client:
            ack1 = await client.publish_json(
                "orders.loop",
                "order.created.v1",
                OrderEvent(order_id="L-1", amount=15.0),
                idempotency_key="loop-1",
            )
            ack2 = await client.publish_json(
                "orders.loop",
                "order.created.v1",
                OrderEvent(order_id="L-1", amount=15.0),
                idempotency_key="loop-1",
            )
            assert not ack1.duplicate and ack2.duplicate

            quote = await client.request_json(
                "pricing.loop",
                "quote.v1",
                QuoteRequest(sku="LOOP", qty=1),
                response_model=QuoteResponse,
            )
            assert quote.body == QuoteResponse(sku="LOOP", total=77.5)

            seen_orders: list[tuple[str, int]] = []

            @client.subscribe("orders.loop", "loop-group", model=OrderEvent, max_in_flight=8)
            async def handle(msg: SiroqMessage[OrderEvent]) -> None:
                seen_orders.append((msg.body.order_id, msg.attempt))
                if msg.body.order_id == "RETRY":
                    raise RuntimeError("transient")
                if msg.body.order_id == "POISON":
                    raise PermanentError("poison payload")

            await client.run()
            assert seen_orders == [("RETRY", 1), ("OK", 2), ("POISON", 1)]

        # Verify wire control frames sent by AsyncSiroqClient
        ctrls = servicer.received_controls
        assert len(ctrls) == 4
        assert ctrls[0].start is True
        assert ctrls[0].max_in_flight == 8
        assert ctrls[1].WhichOneof("control") == "nack"
        assert ctrls[1].nack.delivery_id == "d-1"
        assert ctrls[1].nack.term is False
        assert ctrls[1].nack.delay_ms == 75
        assert ctrls[2].WhichOneof("control") == "ack"
        assert ctrls[2].ack.delivery_id == "d-2"
        assert ctrls[3].WhichOneof("control") == "nack"
        assert ctrls[3].nack.delivery_id == "d-3"
        assert ctrls[3].nack.term is True

        # 2. Sync SiroqClient exercised in a worker thread against the same gRPC server
        servicer.received_controls.clear()

        def run_sync_client() -> tuple[QuoteResponse, list[str]]:
            with SiroqClient(
                endpoint, "py-sync-app", api_key="srq_secret_key", nack_delay_ms=50
            ) as sc:
                with propagation_context(correlation_id="sync-corr"):
                    pub_ack = sc.publish_json(
                        "orders.sync",
                        "order.created.v1",
                        {"orderId": "S-1", "amount": 9.5},
                    )
                    assert not pub_ack.duplicate
                q = sc.request_json(
                    "pricing.sync",
                    "quote.v1",
                    {"sku": "LOOP", "qty": 2},
                    response_model=QuoteResponse,
                )
                got: list[str] = []

                @sc.subscribe("orders.sync", "sync-group", model=OrderEvent)
                def on_msg(msg: SiroqMessage[OrderEvent]) -> None:
                    got.append(msg.body.order_id)
                    if msg.body.order_id == "RETRY":
                        raise ValueError("transient sync")
                    if msg.body.order_id == "POISON":
                        raise PermanentError("poison sync")

                sc.run()
                return q.body, got

        sync_quote, sync_seen = await asyncio.to_thread(run_sync_client)
        assert sync_quote == QuoteResponse(sku="LOOP", total=77.5)
        assert sync_seen == ["RETRY", "OK", "POISON"]
        assert servicer.received_controls[1].nack.term is False
        assert servicer.received_controls[1].nack.delay_ms == 50
        assert servicer.received_controls[2].ack.delivery_id == "d-2"
        assert servicer.received_controls[3].nack.term is True

        # 3. Wrong API key rejected with UNAUTHENTICATED
        async with AsyncSiroqClient(endpoint, "py-loop-app", api_key="wrong") as bad_client:
            with pytest.raises(grpc.aio.AioRpcError) as exc_info:
                await bad_client.publish_json("orders.loop", "order.created.v1", {"ok": True})
            assert exc_info.value.code() == grpc.StatusCode.UNAUTHENTICATED

        # 4. Verify tests/publish_one.py CLI helper end-to-end against loopback server
        import json
        import subprocess
        import sys
        from pathlib import Path

        helper = Path(__file__).parent / "publish_one.py"
        want_tp = "00-33333333333333333333333333333333-4444444444444444-01"
        proc = await asyncio.to_thread(
            subprocess.run,
            [
                sys.executable,
                str(helper),
                "--endpoint",
                endpoint,
                "--api-key",
                "srq_secret_key",
                "--source",
                "py-cli-app",
                "--destination",
                "orders.cli",
                "--type",
                "order.created.v1",
                "--correlation-id",
                "corr-cli-1",
                "--traceparent",
                want_tp,
                "--body",
                '{"orderId":"CLI-1","amount":12.34}',
            ],
            capture_output=True,
            text=True,
            check=True,
        )
        ack_json = json.loads(proc.stdout)
        assert ack_json["duplicate"] is False
        assert ack_json["stream"] == "SIROQ_MSG"
        last_env = servicer.published[-1]
        assert last_env.source == "py-cli-app"
        assert last_env.destination == "orders.cli"
        assert last_env.correlation_id == "corr-cli-1"
        assert last_env.traceparent == want_tp
        assert json.loads(last_env.body) == {"orderId": "CLI-1", "amount": 12.34}
    finally:
        await server.stop(0)


# ---------------------------------------------------------------------------
# 4. CTK Integration Test (runs when SIROQ_GRPC_ADDR env var is set)
# ---------------------------------------------------------------------------


@pytest.mark.skipif(
    not os.environ.get("SIROQ_GRPC_ADDR"),
    reason="SIROQ_GRPC_ADDR not set; skipping live Siroq CTK integration test",
)
async def test_ctk_integration_against_live_siroq() -> None:
    grpc_addr = os.environ["SIROQ_GRPC_ADDR"]
    api_key = os.environ.get("SIROQ_API_KEY", "")
    source = os.environ.get("SIROQ_SOURCE", "py-ctk-app")
    dest_prefix = os.environ.get("SIROQ_DEST_PREFIX", "ctk")
    forbidden_dest = os.environ.get("SIROQ_FORBIDDEN_DEST", "forbidden.topic")

    run_id = uuid.uuid4().hex[:8]
    orders_dest = f"{dest_prefix}.py_orders_{run_id}"
    poison_dest = f"{dest_prefix}.py_poison_{run_id}"
    want_tp = "00-11111111111111111111111111111111-2222222222222222-01"
    want_corr = f"corr-py-ctk-{run_id}"

    async with AsyncSiroqClient(
        grpc_addr,
        source,
        api_key=api_key,
        nack_delay_ms=50,
    ) as client:
        # 1. Publish Pydantic model + idempotency deduplication + traceparent/correlation propagation
        idem_key = f"py-ctk-idem-{run_id}"
        ack1 = await client.publish_json(
            orders_dest,
            "order.created.v1",
            OrderEvent(order_id="PY-1", amount=99.5),
            correlation_id=want_corr,
            traceparent=want_tp,
            idempotency_key=idem_key,
            headers={"region": "CH"},
        )
        assert not ack1.duplicate
        assert ack1.sequence > 0

        ack2 = await client.publish_json(
            orders_dest,
            "order.created.v1",
            OrderEvent(order_id="PY-1", amount=99.5),
            correlation_id=want_corr,
            traceparent=want_tp,
            idempotency_key=idem_key,
        )
        assert ack2.duplicate

        # 2. ACL rejection on forbidden destination (when authenticated with scoped API key)
        if api_key:
            with pytest.raises(grpc.aio.AioRpcError) as exc_info:
                await client.publish_json(
                    forbidden_dest,
                    "order.created.v1",
                    OrderEvent(order_id="FORBIDDEN", amount=1.0),
                )
            assert exc_info.value.code() == grpc.StatusCode.PERMISSION_DENIED

        # 3. Subscribe: transient failure -> NACK retry -> ACK on attempt >= 2
        stop_retry = asyncio.Event()
        attempts = 0
        delivered_msg: SiroqMessage[OrderEvent] | None = None

        async def handle_retry(msg: SiroqMessage[OrderEvent]) -> None:
            nonlocal attempts, delivered_msg
            attempts += 1
            if attempts == 1:
                raise RuntimeError("transient ctk failure")
            delivered_msg = msg
            stop_retry.set()

        await asyncio.wait_for(
            client.subscribe_json(
                orders_dest,
                f"py-ctk-group-{run_id}",
                handle_retry,
                model=OrderEvent,
                stop_event=stop_retry,
            ),
            timeout=10.0,
        )
        assert delivered_msg is not None
        assert delivered_msg.body.order_id == "PY-1"
        assert delivered_msg.body.amount == 99.5
        assert delivered_msg.correlation_id == want_corr
        assert delivered_msg.traceparent == want_tp
        assert delivered_msg.headers.get("region") == "CH"
        assert delivered_msg.attempt >= 2

        # 4. PermanentError -> NackMessage(term=True) -> routed to SIROQ_DLQ (never redelivered)
        await client.publish_json(
            poison_dest,
            "order.created.v1",
            OrderEvent(order_id="POISON-PY", amount=0.0),
            correlation_id=want_corr,
            traceparent=want_tp,
        )

        poison_attempts = 0
        stop_poison = asyncio.Event()

        async def handle_poison(msg: SiroqMessage[OrderEvent]) -> None:
            nonlocal poison_attempts
            poison_attempts += 1
            raise PermanentError(f"permanent poison failure for {msg.body.order_id}")

        async def _stop_after_poison() -> None:
            deadline = time.monotonic() + 8.0
            while poison_attempts == 0 and time.monotonic() < deadline:
                await asyncio.sleep(0.05)
            # Wait briefly to verify terminated message is NOT redelivered
            await asyncio.sleep(0.35)
            stop_poison.set()

        stopper = asyncio.create_task(_stop_after_poison())
        try:
            await asyncio.wait_for(
                client.subscribe_json(
                    poison_dest,
                    f"py-ctk-poison-group-{run_id}",
                    handle_poison,
                    model=OrderEvent,
                    stop_event=stop_poison,
                ),
                timeout=10.0,
            )
        finally:
            await stopper

        assert poison_attempts == 1
