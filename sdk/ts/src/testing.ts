import {
  buildEnvelope,
  generateTraceparent,
  generateUUIDv7,
  normalizeDestination,
  validateConsumerGroup,
  validateDestination,
  validateSource,
  validateWithSchema,
} from "./envelope.js";
import { PermanentError, ValidationError } from "./errors.js";
import type {
  ConsumedDelivery,
  JSONMessageHandler,
  NackOptions,
  PublishAck,
  PublishJSONOptions,
  PublishOptions,
  RawMessageHandler,
  RequestJSONOptions,
  SiroqClientAPI,
  SiroqMessage,
  SiroqRawMessage,
  SubscribeJSONOptions,
  SubscribeOptions,
} from "./types.js";

/**
 * Settlement outcome returned by {@link MockSiroqClient.deliver}.
 */
export type DeliveryOutcome = "ACK" | "NACK" | "DLQ";

/**
 * Message recorded in memory by {@link MockSiroqClient}.
 */
export interface RecordedMessage extends SiroqRawMessage {
  sequence: number;
}

export type MockRequestHandler = (
  req: SiroqRawMessage,
) => SiroqRawMessage | Partial<SiroqRawMessage> | Promise<SiroqRawMessage | Partial<SiroqRawMessage>>;

export type MockJSONRequestHandler<Req, Resp> = (
  req: SiroqMessage<Req>,
) => Resp | { body: Resp; headers?: Record<string, string>; type?: string } | Promise<Resp | { body: Resp; headers?: Record<string, string>; type?: string }>;

interface PendingConsumerDelivery {
  item: ConsumedDelivery<SiroqRawMessage>;
  settled: Promise<DeliveryOutcome>;
}

interface ConsumerChannel {
  queue: PendingConsumerDelivery[];
  waiter: ((res: IteratorResult<ConsumedDelivery<SiroqRawMessage>>) => void) | null;
  closed: boolean;
}

/**
 * In-memory Siroq SDK TestKit implementing {@link SiroqClientAPI} with zero network dependencies.
 */
export class MockSiroqClient implements SiroqClientAPI {
  private readonly source: string;
  private seq = 0;
  private readonly seenIdem = new Map<string, number>();
  private readonly recorded: RecordedMessage[] = [];
  private readonly requestStubs = new Map<string, MockRequestHandler>();
  private readonly subscriptions = new Map<string, RawMessageHandler>();
  private readonly consumers = new Map<string, ConsumerChannel>();

  constructor(source = "test-app") {
    this.source = validateSource(source);
  }

  /**
   * Returns a snapshot of all messages published via this mock client.
   */
  get published(): RecordedMessage[] {
    return this.recorded.map((m) => ({
      ...m,
      headers: { ...m.headers },
      body: m.body.slice(),
    }));
  }

  /**
   * Clears recorded messages, idempotency cache, stubs, and subscriptions.
   */
  reset(): void {
    this.seq = 0;
    this.seenIdem.clear();
    this.recorded.length = 0;
    this.requestStubs.clear();
    this.subscriptions.clear();
    for (const ch of this.consumers.values()) {
      ch.closed = true;
      ch.waiter?.({ done: true, value: undefined });
      ch.waiter = null;
    }
    this.consumers.clear();
  }

  close(): void {
    for (const ch of this.consumers.values()) {
      ch.closed = true;
      ch.waiter?.({ done: true, value: undefined });
      ch.waiter = null;
    }
  }

  async publish(
    destination: string,
    type: string,
    body: Uint8Array | Buffer | string,
    opts?: PublishOptions,
  ): Promise<PublishAck> {
    const env = buildEnvelope(this.source, destination, type, body, opts);

    if (env.idempotencyKey) {
      const prevSeq = this.seenIdem.get(env.idempotencyKey);
      if (prevSeq !== undefined) {
        return {
          messageId: env.messageId,
          stream: "SIROQ_MSG",
          sequence: prevSeq,
          duplicate: true,
        };
      }
    }

    this.seq += 1;
    const sequence = this.seq;
    if (env.idempotencyKey) {
      this.seenIdem.set(env.idempotencyKey, sequence);
    }

    const recorded: RecordedMessage = {
      messageId: env.messageId,
      correlationId: env.correlationId,
      source: env.source,
      type: env.type,
      destination: env.destination,
      contentType: env.contentType,
      timestamp: env.timestamp,
      traceparent: env.traceparent,
      priority: env.priority,
      attempt: 1,
      headers: { ...env.headers },
      body: new Uint8Array(env.body).slice(),
      sequence,
    };
    if (env.idempotencyKey) {
      recorded.idempotencyKey = env.idempotencyKey;
    }
    if (env.tracestate) {
      recorded.tracestate = env.tracestate;
    }
    if (env.tenant) {
      recorded.tenant = env.tenant;
    }
    this.recorded.push(recorded);

    return {
      messageId: env.messageId,
      stream: "SIROQ_MSG",
      sequence,
      duplicate: false,
    };
  }

  async publishJSON<T>(
    destination: string,
    type: string,
    body: T,
    opts?: PublishJSONOptions<T>,
  ): Promise<PublishAck> {
    let validated: T = body;
    if (opts?.schema) {
      validated = validateWithSchema(opts.schema, body, "publishJSON body");
    }
    let encoded: Buffer;
    try {
      const json = JSON.stringify(validated);
      if (json === undefined) {
        throw new Error("body serialized to undefined");
      }
      encoded = Buffer.from(json, "utf8");
    } catch (err) {
      throw new ValidationError(
        `failed to serialize JSON body: ${err instanceof Error ? err.message : String(err)}`,
        { cause: err },
      );
    }
    return this.publish(destination, type, encoded, {
      ...opts,
      contentType: opts?.contentType ?? "application/json",
    });
  }

  /**
   * Registers a raw request-reply stub for `destination`.
   */
  onRequest(destination: string, handler: MockRequestHandler): void {
    const dest = validateDestination(destination, false);
    this.requestStubs.set(dest, handler);
  }

  /**
   * Registers a typed JSON request-reply stub for `destination`.
   */
  onRequestJSON<Req, Resp>(
    destination: string,
    handler: MockJSONRequestHandler<Req, Resp>,
  ): void {
    this.onRequest(destination, async (req) => {
      const parsed = JSON.parse(Buffer.from(req.body).toString("utf8")) as Req;
      const { body: rawBody, ...rest } = req;
      const res = await handler({ ...rest, body: parsed, rawBody });

      let respBody: unknown = res;
      let respHeaders: Record<string, string> = {};
      let respType = `${req.type}.reply`;
      if (
        res &&
        typeof res === "object" &&
        "body" in res &&
        Object.keys(res).every((k) => k === "body" || k === "headers" || k === "type")
      ) {
        const wrapped = res as { body: Resp; headers?: Record<string, string>; type?: string };
        respBody = wrapped.body;
        respHeaders = wrapped.headers ?? {};
        respType = wrapped.type ?? respType;
      }

      return {
        messageId: generateUUIDv7(),
        correlationId: req.correlationId,
        source: "mock-responder",
        type: respType,
        destination: req.destination,
        contentType: "application/json",
        timestamp: new Date().toISOString(),
        traceparent: req.traceparent,
        priority: 0,
        attempt: 1,
        headers: respHeaders,
        body: new Uint8Array(Buffer.from(JSON.stringify(respBody), "utf8")),
      };
    });
  }

  async request(
    destination: string,
    type: string,
    body: Uint8Array | Buffer | string,
    opts?: PublishOptions,
  ): Promise<SiroqRawMessage> {
    const env = buildEnvelope(this.source, destination, type, body, opts);
    const stub = this.requestStubs.get(env.destination);
    if (!stub) {
      throw new Error(`siroq mock: no request stub registered for "${env.destination}"`);
    }

    const reqMsg: SiroqRawMessage = {
      messageId: env.messageId,
      correlationId: env.correlationId,
      source: env.source,
      type: env.type,
      destination: env.destination,
      contentType: env.contentType,
      timestamp: env.timestamp,
      traceparent: env.traceparent,
      priority: env.priority,
      attempt: 1,
      headers: { ...env.headers },
      body: new Uint8Array(env.body).slice(),
    };
    if (env.idempotencyKey) {
      reqMsg.idempotencyKey = env.idempotencyKey;
    }
    if (env.tracestate) {
      reqMsg.tracestate = env.tracestate;
    }
    if (env.tenant) {
      reqMsg.tenant = env.tenant;
    }

    const rawReply = await stub(reqMsg);
    return {
      messageId: rawReply.messageId ?? generateUUIDv7(),
      correlationId: rawReply.correlationId ?? env.correlationId,
      source: rawReply.source ?? "mock-responder",
      type: rawReply.type ?? `${env.type}.reply`,
      destination: rawReply.destination ?? env.destination,
      contentType: rawReply.contentType ?? "application/octet-stream",
      timestamp: rawReply.timestamp ?? new Date().toISOString(),
      traceparent: rawReply.traceparent ?? env.traceparent,
      priority: rawReply.priority ?? 0,
      attempt: rawReply.attempt ?? 1,
      headers: { ...(rawReply.headers ?? {}) },
      body: rawReply.body ? new Uint8Array(rawReply.body).slice() : new Uint8Array(0),
    };
  }

  async requestJSON<Req, Resp = unknown>(
    destination: string,
    type: string,
    body: Req,
    opts?: RequestJSONOptions<Req, Resp>,
  ): Promise<SiroqMessage<Resp>> {
    let validatedReq: Req = body;
    if (opts?.requestSchema) {
      validatedReq = validateWithSchema(opts.requestSchema, body, "requestJSON body");
    }
    let encoded: Buffer;
    try {
      const json = JSON.stringify(validatedReq);
      if (json === undefined) {
        throw new Error("request body serialized to undefined");
      }
      encoded = Buffer.from(json, "utf8");
    } catch (err) {
      throw new ValidationError(
        `failed to serialize JSON request: ${err instanceof Error ? err.message : String(err)}`,
        { cause: err },
      );
    }

    const reply = await this.request(destination, type, encoded, {
      ...opts,
      contentType: opts?.contentType ?? "application/json",
    });

    let parsed: unknown;
    try {
      parsed = JSON.parse(Buffer.from(reply.body).toString("utf8"));
    } catch (err) {
      throw new ValidationError(
        `failed to parse JSON response: ${err instanceof Error ? err.message : String(err)}`,
        { cause: err },
      );
    }

    const respSchema = opts?.responseSchema ?? opts?.schema;
    const typedBody = respSchema
      ? validateWithSchema(respSchema, parsed, "requestJSON response")
      : (parsed as Resp);

    const { body: rawBody, ...rest } = reply;
    return {
      ...rest,
      body: typedBody,
      rawBody,
    };
  }

  async subscribe(
    destination: string,
    consumerGroup: string,
    handler: RawMessageHandler,
    opts?: SubscribeOptions,
  ): Promise<void> {
    const dest = validateDestination(destination, true);
    validateConsumerGroup(consumerGroup);
    if (typeof handler !== "function") {
      throw new ValidationError("handler is required");
    }

    this.subscriptions.set(dest, handler);

    if (!opts?.signal) {
      return;
    }
    if (opts.signal.aborted) {
      this.subscriptions.delete(dest);
      return;
    }

    await new Promise<void>((resolve) => {
      opts.signal!.addEventListener(
        "abort",
        () => {
          this.subscriptions.delete(dest);
          resolve();
        },
        { once: true },
      );
    });
  }

  async subscribeJSON<T>(
    destination: string,
    consumerGroup: string,
    handler: JSONMessageHandler<T>,
    opts?: SubscribeJSONOptions<T>,
  ): Promise<void> {
    if (typeof handler !== "function") {
      throw new ValidationError("handler is required");
    }
    return this.subscribe(
      destination,
      consumerGroup,
      async (raw) => {
        let parsed: unknown;
        try {
          parsed = JSON.parse(Buffer.from(raw.body).toString("utf8"));
        } catch (err) {
          throw new PermanentError(
            `invalid JSON body: ${err instanceof Error ? err.message : String(err)}`,
            { cause: err },
          );
        }

        let typedBody: T;
        if (opts?.schema) {
          try {
            typedBody = validateWithSchema(opts.schema, parsed, "subscribeJSON body");
          } catch (err) {
            throw new PermanentError(
              err instanceof Error ? err.message : "subscribeJSON schema validation failed",
              { cause: err },
            );
          }
        } else {
          typedBody = parsed as T;
        }

        const { body: rawBody, ...rest } = raw;
        await handler({
          ...rest,
          body: typedBody,
          rawBody,
        });
      },
      opts,
    );
  }

  consume(
    destination: string,
    consumerGroup: string,
    opts?: SubscribeOptions,
  ): AsyncIterable<ConsumedDelivery<SiroqRawMessage>> {
    const dest = validateDestination(destination, true);
    validateConsumerGroup(consumerGroup);

    const channel: ConsumerChannel = {
      queue: [],
      waiter: null,
      closed: false,
    };
    this.consumers.set(dest, channel);

    const closeChannel = () => {
      if (channel.closed) {
        return;
      }
      channel.closed = true;
      if (this.consumers.get(dest) === channel) {
        this.consumers.delete(dest);
      }
      if (channel.waiter) {
        const w = channel.waiter;
        channel.waiter = null;
        w({ done: true, value: undefined });
      }
    };

    if (opts?.signal) {
      if (opts.signal.aborted) {
        closeChannel();
      } else {
        opts.signal.addEventListener("abort", closeChannel, { once: true });
      }
    }

    return {
      [Symbol.asyncIterator](): AsyncIterator<ConsumedDelivery<SiroqRawMessage>> {
        return {
          next(): Promise<IteratorResult<ConsumedDelivery<SiroqRawMessage>>> {
            if (channel.queue.length > 0) {
              const entry = channel.queue.shift()!;
              return Promise.resolve({ done: false, value: entry.item });
            }
            if (channel.closed) {
              return Promise.resolve({ done: true, value: undefined });
            }
            return new Promise((resolve) => {
              channel.waiter = resolve;
            });
          },
          return(): Promise<IteratorResult<ConsumedDelivery<SiroqRawMessage>>> {
            opts?.signal?.removeEventListener("abort", closeChannel);
            closeChannel();
            return Promise.resolve({ done: true, value: undefined });
          },
        };
      },
    };
  }

  async *consumeJSON<T>(
    destination: string,
    consumerGroup: string,
    opts?: SubscribeJSONOptions<T>,
  ): AsyncIterable<ConsumedDelivery<SiroqMessage<T>>> {
    for await (const delivery of this.consume(destination, consumerGroup, opts)) {
      let decoded: T;
      try {
        const parsed: unknown = JSON.parse(Buffer.from(delivery.message.body).toString("utf8"));
        decoded = opts?.schema
          ? validateWithSchema(opts.schema, parsed, "subscribeJSON body")
          : (parsed as T);
      } catch (err) {
        const reason = err instanceof Error ? err.message : String(err);
        await delivery.nack({ term: true, reason: `invalid JSON payload: ${reason}` });
        continue;
      }

      const { body: rawBody, ...rest } = delivery.message;
      yield {
        deliveryId: delivery.deliveryId,
        message: {
          ...rest,
          body: decoded,
          rawBody,
        },
        ack: () => delivery.ack(),
        nack: (nackOpts?: NackOptions) => delivery.nack(nackOpts),
      };
    }
  }

  /**
   * Delivers a simulated message to a registered subscriber or active `consume()` loop
   * for `destination` and returns `"ACK" | "NACK" | "DLQ"`.
   */
  async deliver(
    destination: string,
    msg: Partial<Omit<SiroqRawMessage, "body">> & { body: Uint8Array | Buffer | string },
  ): Promise<DeliveryOutcome> {
    const dest = normalizeDestination(destination);
    const bodyBytes =
      typeof msg.body === "string"
        ? new Uint8Array(Buffer.from(msg.body, "utf8"))
        : new Uint8Array(msg.body).slice();

    const fullMsg: SiroqRawMessage = {
      messageId: msg.messageId || generateUUIDv7(),
      correlationId: msg.correlationId || generateUUIDv7(),
      source: msg.source || this.source,
      type: msg.type || "test.event.v1",
      destination: msg.destination || dest,
      contentType: msg.contentType || "application/json",
      timestamp: msg.timestamp || new Date().toISOString(),
      traceparent: msg.traceparent || generateTraceparent(),
      priority: msg.priority ?? 0,
      attempt: msg.attempt && msg.attempt > 0 ? msg.attempt : 1,
      headers: { ...(msg.headers ?? {}) },
      body: bodyBytes,
    };
    if (msg.idempotencyKey) {
      fullMsg.idempotencyKey = msg.idempotencyKey;
    }
    if (msg.tracestate) {
      fullMsg.tracestate = msg.tracestate;
    }
    if (msg.tenant) {
      fullMsg.tenant = msg.tenant;
    }
    if (msg.payloadRef) {
      fullMsg.payloadRef = msg.payloadRef;
    }

    const consumer = this.consumers.get(dest);
    if (consumer && !consumer.closed) {
      let resolveOutcome!: (outcome: DeliveryOutcome) => void;
      const settled = new Promise<DeliveryOutcome>((resolve) => {
        resolveOutcome = resolve;
      });
      let isSettled = false;

      const item: ConsumedDelivery<SiroqRawMessage> = {
        deliveryId: generateUUIDv7(),
        message: fullMsg,
        async ack(): Promise<void> {
          if (!isSettled) {
            isSettled = true;
            resolveOutcome("ACK");
          }
        },
        async nack(nackOpts?: NackOptions): Promise<void> {
          if (!isSettled) {
            isSettled = true;
            resolveOutcome(nackOpts?.term ? "DLQ" : "NACK");
          }
        },
      };

      if (consumer.waiter) {
        const w = consumer.waiter;
        consumer.waiter = null;
        w({ done: false, value: item });
      } else {
        consumer.queue.push({ item, settled });
      }
      return settled;
    }

    const handler = this.subscriptions.get(dest);
    if (!handler) {
      throw new Error(`siroq mock: no subscriber registered for "${dest}"`);
    }

    try {
      await handler(fullMsg);
      return "ACK";
    } catch (err) {
      if (err instanceof PermanentError) {
        return "DLQ";
      }
      return "NACK";
    }
  }

  /**
   * Convenience wrapper around {@link deliver} that JSON-encodes `body`.
   */
  async deliverJSON(
    destination: string,
    body: unknown,
    meta?: Partial<Omit<SiroqRawMessage, "body">>,
  ): Promise<DeliveryOutcome> {
    return this.deliver(destination, {
      ...meta,
      contentType: meta?.contentType ?? "application/json",
      body: JSON.stringify(body),
    });
  }
}
