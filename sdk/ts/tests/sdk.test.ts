import assert from "node:assert/strict";
import { describe, it } from "node:test";
import { z } from "zod";
import {
  buildEnvelope,
  generateTraceparent,
  generateUUIDv7,
  MockSiroqClient,
  PermanentError,
  SiroqClient,
  TRACEPARENT_PATTERN,
  ValidationError,
  type SiroqMessage,
} from "../src/index.js";

const OrderEventSchema = z.object({
  orderId: z.string().min(1),
  amount: z.number().positive(),
});

const QuoteRequestSchema = z.object({
  sku: z.string().min(1),
  qty: z.number().int().positive(),
});

const QuoteResponseSchema = z.object({
  sku: z.string().min(1),
  total: z.number().nonnegative(),
});

type OrderEvent = z.infer<typeof OrderEventSchema>;
type QuoteRequest = z.infer<typeof QuoteRequestSchema>;
type QuoteResponse = z.infer<typeof QuoteResponseSchema>;

const UUID_V7_RE = /^[0-9a-f]{8}-[0-9a-f]{4}-7[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$/;

describe("Envelope generation & client-side ValidationError", () => {
  it("generates valid RFC 9562 UUIDv7, W3C traceparent, and RFC3339 timestamp", () => {
    const id = generateUUIDv7();
    assert.match(id, UUID_V7_RE);

    const tp = generateTraceparent();
    assert.match(tp, TRACEPARENT_PATTERN);

    const env = buildEnvelope("erp-orders", "siroq.msg.orders.ingest", "order.created.v1", '{"ok":true}', {
      contentType: "application/json",
    });
    assert.match(env.messageId, UUID_V7_RE);
    assert.match(env.correlationId, UUID_V7_RE);
    assert.match(env.traceparent, TRACEPARENT_PATTERN);
    assert.equal(env.destination, "orders.ingest");
    assert.ok(!Number.isNaN(Date.parse(env.timestamp)));
    assert.ok(env.timestamp.endsWith("Z"));
  });

  it("rejects invalid client config and invalid envelope fields before network I/O", async () => {
    assert.throws(
      () => new SiroqClient({ endpoint: "", source: "erp-orders" }),
      ValidationError,
    );
    assert.throws(
      () => new SiroqClient({ endpoint: "127.0.0.1:9443", source: "-bad-source" }),
      ValidationError,
    );

    const client = new SiroqClient({ endpoint: "127.0.0.1:1", source: "erp-orders" });
    try {
      await assert.rejects(
        () => client.publishJSON("orders.ingest", "x", { orderId: "1", amount: 10 }),
        ValidationError,
      );
      await assert.rejects(
        () => client.publishJSON("", "order.created.v1", { orderId: "1", amount: 10 }),
        ValidationError,
      );
      await assert.rejects(
        () => client.publishJSON("orders..ingest", "order.created.v1", { orderId: "1", amount: 10 }),
        ValidationError,
      );
      await assert.rejects(
        () => client.publishJSON("orders.*", "order.created.v1", { orderId: "1", amount: 10 }),
        ValidationError,
      );
      await assert.rejects(
        () => client.publish("orders.ingest", "order.created.v1", new Uint8Array(0)),
        ValidationError,
      );
      await assert.rejects(
        () =>
          client.publishJSON("orders.ingest", "order.created.v1", { orderId: "1", amount: 10 }, {
            traceparent: "invalid-traceparent",
          }),
        ValidationError,
      );
      await assert.rejects(
        () =>
          client.publishJSON("orders.ingest", "order.created.v1", { orderId: "1", amount: 10 }, {
            priority: 12,
          }),
        ValidationError,
      );
      await assert.rejects(
        () =>
          client.publishJSON("orders.ingest", "order.created.v1", { orderId: "1", amount: 10 }, {
            ttlMs: -5,
          }),
        ValidationError,
      );
      await assert.rejects(
        () =>
          client.publishJSON("orders.ingest", "order.created.v1", { orderId: "1", amount: 10 }, {
            headers: { region: "EU\r\nInjected" },
          }),
        ValidationError,
      );
      await assert.rejects(
        () =>
          client.publishJSON("orders.ingest", "order.created.v1", { orderId: "", amount: -5 }, {
            schema: OrderEventSchema,
          }),
        ValidationError,
      );
      await assert.rejects(
        () => client.subscribe("orders.ingest", "   ", async () => {}),
        ValidationError,
      );
    } finally {
      client.close();
    }
  });
});

describe("MockSiroqClient TestKit", () => {
  it("supports publishJSON, Zod validation, and idempotency deduplication", async () => {
    const mock = new MockSiroqClient("erp-orders");

    await assert.rejects(
      () =>
        mock.publishJSON("orders.ingest", "order.created.v1", { orderId: "", amount: 0 }, {
          schema: OrderEventSchema,
        }),
      ValidationError,
    );

    const ack1 = await mock.publishJSON<OrderEvent>(
      "orders.ingest",
      "order.created.v1",
      { orderId: "ORD-1", amount: 42.5 },
      {
        schema: OrderEventSchema,
        idempotencyKey: "ord-1",
        headers: { region: "EU" },
      },
    );
    assert.equal(ack1.duplicate, false);
    assert.equal(ack1.sequence, 1);
    assert.match(ack1.messageId, UUID_V7_RE);

    const ack2 = await mock.publishJSON<OrderEvent>(
      "orders.ingest",
      "order.created.v1",
      { orderId: "ORD-1", amount: 42.5 },
      {
        schema: OrderEventSchema,
        idempotencyKey: "ord-1",
      },
    );
    assert.equal(ack2.duplicate, true);
    assert.equal(ack2.sequence, 1);

    const recorded = mock.published;
    assert.equal(recorded.length, 1);
    assert.equal(recorded[0]?.source, "erp-orders");
    assert.equal(recorded[0]?.destination, "orders.ingest");
    assert.equal(recorded[0]?.headers.region, "EU");
    assert.match(recorded[0]?.traceparent ?? "", TRACEPARENT_PATTERN);
    assert.deepEqual(
      JSON.parse(Buffer.from(recorded[0]!.body).toString("utf8")),
      { orderId: "ORD-1", amount: 42.5 },
    );
  });

  it("supports requestJSON stubs and Zod request/response validation", async () => {
    const mock = new MockSiroqClient("erp-orders");
    mock.onRequestJSON<QuoteRequest, QuoteResponse>("pricing.quote", (req) => ({
      sku: req.body.sku,
      total: req.body.qty * 19.5,
    }));

    const wantTP = "00-11111111111111111111111111111111-2222222222222222-01";
    const resp = await mock.requestJSON<QuoteRequest, QuoteResponse>(
      "pricing.quote",
      "pricing.quote.v1",
      { sku: "WIDGET-1", qty: 3 },
      {
        correlationId: "corr-quote-1",
        traceparent: wantTP,
        requestSchema: QuoteRequestSchema,
        responseSchema: QuoteResponseSchema,
      },
    );
    assert.equal(resp.body.sku, "WIDGET-1");
    assert.equal(resp.body.total, 58.5);
    assert.equal(resp.correlationId, "corr-quote-1");
    assert.equal(resp.traceparent, wantTP);

    // Invalid response triggers ValidationError.
    mock.onRequestJSON("pricing.broken", () => ({ sku: "", total: -1 }));
    await assert.rejects(
      () =>
        mock.requestJSON("pricing.broken", "pricing.quote.v1", { sku: "A", qty: 1 }, {
          responseSchema: QuoteResponseSchema,
        }),
      ValidationError,
    );
  });

  it("supports subscribeJSON + deliver() returning ACK, NACK, and DLQ (including Zod failures)", async () => {
    const mock = new MockSiroqClient("erp-orders");
    const controller = new AbortController();

    const subPromise = mock.subscribeJSON<OrderEvent>(
      "orders.validated",
      "workers",
      async (msg: SiroqMessage<OrderEvent>) => {
        if (msg.body.orderId === "OK") {
          return;
        }
        if (msg.body.orderId === "RETRY") {
          throw new Error("temporary downstream outage");
        }
        throw new PermanentError("poison order");
      },
      { schema: OrderEventSchema, signal: controller.signal },
    );

    const outAck = await mock.deliverJSON("orders.validated", { orderId: "OK", amount: 10 });
    assert.equal(outAck, "ACK");

    const outNack = await mock.deliverJSON("orders.validated", { orderId: "RETRY", amount: 10 });
    assert.equal(outNack, "NACK");

    const outDlq = await mock.deliverJSON("orders.validated", { orderId: "POISON", amount: 10 });
    assert.equal(outDlq, "DLQ");

    // Zod schema failure routes directly to DLQ.
    const outBadSchema = await mock.deliverJSON("orders.validated", { orderId: "", amount: -99 });
    assert.equal(outBadSchema, "DLQ");

    // Malformed JSON routes directly to DLQ.
    const outBadJson = await mock.deliver("orders.validated", { body: "{not-json" });
    assert.equal(outBadJson, "DLQ");

    controller.abort();
    await subPromise;
  });

  it("supports consume() AsyncIterable on MockSiroqClient", async () => {
    const mock = new MockSiroqClient("erp-orders");
    const controller = new AbortController();

    const consumerTask = (async () => {
      const seen: string[] = [];
      for await (const delivery of mock.consume("orders.stream", "iter-group", {
        signal: controller.signal,
      })) {
        const text = Buffer.from(delivery.message.body).toString("utf8");
        seen.push(text);
        if (text === "ok") {
          await delivery.ack();
        } else if (text === "retry") {
          await delivery.nack({ delayMs: 50, reason: "retry me" });
        } else {
          await delivery.nack({ term: true, reason: "dlq me" });
          controller.abort();
        }
      }
      return seen;
    })();

    assert.equal(await mock.deliver("orders.stream", { body: "ok" }), "ACK");
    assert.equal(await mock.deliver("orders.stream", { body: "retry" }), "NACK");
    assert.equal(await mock.deliver("orders.stream", { body: "bad" }), "DLQ");

    const seen = await consumerTask;
    assert.deepEqual(seen, ["ok", "retry", "bad"]);
  });
});

describe("Siroq CTK integration", { skip: !process.env.SIROQ_GRPC_ADDR }, () => {
  const endpoint = process.env.SIROQ_GRPC_ADDR ?? "";
  const apiKey = process.env.SIROQ_API_KEY || undefined;
  const source = process.env.SIROQ_SOURCE || "ts-ctk-app";
  const prefix = process.env.SIROQ_ALLOWED_PREFIX || "ctk";
  const forbiddenDest = process.env.SIROQ_FORBIDDEN_DEST || "forbidden.topic";

  it("passes publish, idempotency dedup, ACL rejection, subscribe retry+Ack, permanent DLQ, and consume", async () => {
    const runId = Date.now().toString(36);
    const ordersDest = `${prefix}.ts_orders_${runId}`;
    const dlqDest = `${prefix}.ts_dlq_${runId}`;
    const consumeDest = `${prefix}.ts_consume_${runId}`;

    const client = new SiroqClient({
      endpoint,
      source,
      apiKey,
      insecure: true,
      nackDelayMs: 50,
    });

    try {
      // 1. Publish + Idempotency dedup + W3C traceparent & CorrelationID propagation.
      const wantTP = "00-11111111111111111111111111111111-2222222222222222-01";
      const wantCorr = `corr-ts-ctk-${runId}`;
      const idemKey = `ts-ctk-idem-${runId}`;

      const ack1 = await client.publishJSON<OrderEvent>(
        ordersDest,
        "order.created.v1",
        { orderId: "TS-1", amount: 99.5 },
        {
          schema: OrderEventSchema,
          correlationId: wantCorr,
          traceparent: wantTP,
          idempotencyKey: idemKey,
          headers: { region: "CH" },
        },
      );
      assert.equal(ack1.duplicate, false);
      assert.ok(ack1.sequence > 0);

      const ack2 = await client.publishJSON<OrderEvent>(
        ordersDest,
        "order.created.v1",
        { orderId: "TS-1", amount: 99.5 },
        {
          schema: OrderEventSchema,
          correlationId: wantCorr,
          traceparent: wantTP,
          idempotencyKey: idemKey,
        },
      );
      assert.equal(ack2.duplicate, true);
      assert.equal(ack2.sequence, ack1.sequence);

      // 2. ACL rejection on forbidden destination (when an API key is configured).
      if (apiKey) {
        await assert.rejects(
          () =>
            client.publishJSON(forbiddenDest, "order.created.v1", {
              orderId: "FORBIDDEN",
              amount: 1,
            }),
          (err: unknown) => {
            const code = (err as { code?: number })?.code;
            return code === 7; // gRPC PERMISSION_DENIED
          },
        );
      }

      // 3. Subscribe: fail transiently on first attempt, then ACK on attempt >= 2.
      const subCtrl = new AbortController();
      const timeout = setTimeout(() => subCtrl.abort(), 10_000);
      let attempts = 0;
      let received: SiroqMessage<OrderEvent> | null = null;

      try {
        await client.subscribeJSON<OrderEvent>(
          ordersDest,
          `ts-ctk-group-${runId}`,
          async (msg) => {
            attempts += 1;
            if (attempts === 1) {
              throw new Error("transient processing failure");
            }
            received = msg;
            subCtrl.abort();
          },
          { schema: OrderEventSchema, signal: subCtrl.signal },
        );
      } finally {
        clearTimeout(timeout);
      }

      assert.ok(received !== null, "expected to receive subscribed message");
      const msg: SiroqMessage<OrderEvent> = received;
      assert.equal(msg.body.orderId, "TS-1");
      assert.equal(msg.body.amount, 99.5);
      assert.equal(msg.correlationId, wantCorr);
      assert.equal(msg.traceparent, wantTP);
      assert.equal(msg.headers.region, "CH");
      assert.ok(msg.attempt >= 2, `expected attempt >= 2 after retry, got ${msg.attempt}`);

      // 4. PermanentError routes directly to DLQ (terminates delivery without retry).
      await client.publishJSON<OrderEvent>(
        dlqDest,
        "order.created.v1",
        { orderId: "POISON-1", amount: 12 },
        { schema: OrderEventSchema },
      );

      const dlqCtrl = new AbortController();
      let dlqDeliveries = 0;
      const dlqTimer = setTimeout(() => dlqCtrl.abort(), 1_200);
      try {
        await client.subscribeJSON<OrderEvent>(
          dlqDest,
          `ts-ctk-dlq-${runId}`,
          async () => {
            dlqDeliveries += 1;
            throw new PermanentError("non-retryable poison payload");
          },
          { schema: OrderEventSchema, signal: dlqCtrl.signal },
        );
      } finally {
        clearTimeout(dlqTimer);
      }
      assert.equal(dlqDeliveries, 1, "PermanentError must terminate delivery after 1 attempt");

      // 5. AsyncIterable consume() + explicit ack().
      await client.publishJSON<OrderEvent>(
        consumeDest,
        "order.created.v1",
        { orderId: "CONSUME-1", amount: 7 },
        { schema: OrderEventSchema, correlationId: `corr-consume-${runId}` },
      );

      const consumeCtrl = new AbortController();
      const consumeTimer = setTimeout(() => consumeCtrl.abort(), 8_000);
      let consumedOrderId = "";
      try {
        for await (const delivery of client.consume(consumeDest, `ts-ctk-iter-${runId}`, {
          signal: consumeCtrl.signal,
        })) {
          const decoded = JSON.parse(Buffer.from(delivery.message.body).toString("utf8")) as OrderEvent;
          consumedOrderId = decoded.orderId;
          await delivery.ack();
          break;
        }
      } finally {
        clearTimeout(consumeTimer);
      }
      assert.equal(consumedOrderId, "CONSUME-1");
    } finally {
      client.close();
    }
  });
});
