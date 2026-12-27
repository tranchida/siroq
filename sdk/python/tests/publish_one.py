"""CLI helper to publish a single Siroq message using the official Python SDK."""

from __future__ import annotations

import argparse
import json
import sys
from typing import Any

from siroq_client import SiroqClient


def _parse_headers(items: list[str] | None) -> dict[str, str] | None:
    if not items:
        return None
    headers: dict[str, str] = {}
    for item in items:
        if "=" not in item:
            raise ValueError(f"invalid --header {item!r}, expected KEY=VALUE")
        k, v = item.split("=", 1)
        headers[k] = v
    return headers


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Publish one Siroq message via Python SDK")
    parser.add_argument("--endpoint", required=True, help="Siroq gRPC endpoint (host:port)")
    parser.add_argument("--api-key", default="", help="Siroq SDK API key")
    parser.add_argument("--source", required=True, help="Source application name")
    parser.add_argument("--destination", required=True, help="Logical destination")
    parser.add_argument("--type", dest="msg_type", required=True, help="Versioned event type")
    parser.add_argument("--correlation-id", default=None, help="Correlation ID")
    parser.add_argument("--traceparent", default=None, help="W3C traceparent")
    parser.add_argument("--body", required=True, help="JSON (or raw text) message body")
    parser.add_argument("--idempotency-key", default=None, help="Optional idempotency key")
    parser.add_argument("--tenant", default="", help="Optional tenant ID")
    parser.add_argument("--priority", type=int, default=0, help="Optional priority (0-9)")
    parser.add_argument("--ttl-ms", type=int, default=0, help="Optional TTL in ms")
    parser.add_argument(
        "--header",
        action="append",
        default=None,
        help="Optional custom header as KEY=VALUE (repeatable)",
    )
    args = parser.parse_args(argv)

    headers = _parse_headers(args.header)

    with SiroqClient(
        endpoint=args.endpoint,
        source=args.source,
        api_key=args.api_key,
    ) as client:
        parsed_json: Any = None
        is_json = False
        try:
            parsed_json = json.loads(args.body)
            is_json = True
        except json.JSONDecodeError:
            is_json = False

        if is_json:
            ack = client.publish_json(
                args.destination,
                args.msg_type,
                parsed_json,
                correlation_id=args.correlation_id,
                idempotency_key=args.idempotency_key,
                traceparent=args.traceparent,
                headers=headers,
                ttl_ms=args.ttl_ms,
                tenant=args.tenant,
                priority=args.priority,
            )
        else:
            ack = client.publish(
                args.destination,
                args.msg_type,
                args.body.encode("utf-8"),
                content_type="text/plain",
                correlation_id=args.correlation_id,
                idempotency_key=args.idempotency_key,
                traceparent=args.traceparent,
                headers=headers,
                ttl_ms=args.ttl_ms,
                tenant=args.tenant,
                priority=args.priority,
            )

    print(
        json.dumps(
            {
                "message_id": ack.message_id,
                "stream": ack.stream,
                "sequence": ack.sequence,
                "duplicate": ack.duplicate,
            }
        )
    )
    return 0


if __name__ == "__main__":
    sys.exit(main())
