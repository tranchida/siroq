import type { ZodType } from "zod";

/**
 * Structural schema interface compatible with Zod schemas (`z.ZodType<T>`).
 */
export type SchemaLike<T> =
  | ZodType<T>
  | {
      safeParse(
        input: unknown,
      ): { success: true; data: T } | { success: false; error: { message?: string } };
    };

/**
 * Configuration options for {@link SiroqClient}.
 */
export interface SiroqClientOptions {
  /** Siroq gRPC Gateway host:port (e.g. "127.0.0.1:9443"). */
  endpoint: string;
  /** Emitting application identifier (e.g. "erp-orders"). */
  source: string;
  /** Optional SDK API key ("srq_..."), transmitted as gRPC metadata `x-api-key`. */
  apiKey?: string;
  /** Use plaintext gRPC credentials (default: true unless TLS certs are supplied). */
  insecure?: boolean;
  /** Optional custom CA root certificates PEM for TLS. */
  tlsRootCerts?: Buffer;
  /** Optional client private key PEM for mTLS. */
  tlsPrivateKey?: Buffer;
  /** Optional client certificate chain PEM for mTLS. */
  tlsCertChain?: Buffer;
  /** Default redelivery delay in ms for transient NACKs (default: 200). */
  nackDelayMs?: number;
}

/**
 * Durable acceptance acknowledgement returned by `publish` / `publishJSON`.
 */
export interface PublishAck {
  messageId: string;
  stream: string;
  sequence: number;
  duplicate: boolean;
}

/**
 * Decoded canonical Siroq envelope with raw binary payload.
 */
export interface SiroqRawMessage {
  messageId: string;
  correlationId: string;
  source: string;
  type: string;
  destination: string;
  contentType: string;
  /** RFC3339 UTC timestamp string (ISO-8601). */
  timestamp: string;
  idempotencyKey?: string;
  traceparent: string;
  tracestate?: string;
  tenant?: string;
  priority: number;
  attempt: number;
  headers: Record<string, string>;
  body: Uint8Array;
  payloadRef?: string;
}

/**
 * Typed JSON Siroq message delivered to `subscribeJSON`, `consumeJSON`, or returned by `requestJSON`.
 */
export interface SiroqMessage<T = unknown> extends Omit<SiroqRawMessage, "body"> {
  body: T;
  rawBody: Uint8Array;
}

/**
 * Per-message options for `publish` and `request`.
 */
export interface PublishOptions {
  correlationId?: string;
  idempotencyKey?: string;
  traceparent?: string;
  tracestate?: string;
  contentType?: string;
  ttlMs?: number;
  tenant?: string;
  priority?: number;
  headers?: Record<string, string>;
  timeoutMs?: number;
  signal?: AbortSignal;
}

/**
 * Options for `publishJSON`, supporting optional Zod schema validation on the outgoing body.
 */
export interface PublishJSONOptions<T = unknown> extends PublishOptions {
  schema?: SchemaLike<T>;
}

/**
 * Options for `requestJSON`, supporting optional Zod validation on request and/or response bodies.
 */
export interface RequestJSONOptions<Req = unknown, Resp = unknown> extends PublishOptions {
  requestSchema?: SchemaLike<Req>;
  responseSchema?: SchemaLike<Resp>;
  /** Shorthand alias for `responseSchema`. */
  schema?: SchemaLike<Resp>;
}

/**
 * Options for `subscribe` and `consume`.
 */
export interface SubscribeOptions {
  /** Maximum concurrent unacknowledged deliveries (default: 32). */
  maxInFlight?: number;
  /** Signal to gracefully stop the subscription. */
  signal?: AbortSignal;
  /** Override redelivery delay in ms for transient NACKs. */
  nackDelayMs?: number;
}

/**
 * Options for `subscribeJSON` and `consumeJSON`.
 */
export interface SubscribeJSONOptions<T = unknown> extends SubscribeOptions {
  /** Optional Zod schema used to validate each decoded JSON message body. */
  schema?: SchemaLike<T>;
}

/**
 * Options for manually nacking a consumed delivery.
 */
export interface NackOptions {
  /** When true, routes immediately to SIROQ_DLQ and terminates redelivery. */
  term?: boolean;
  /** Optional redelivery backoff delay in milliseconds (ignored when `term` is true). */
  delayMs?: number;
  /** Optional diagnostic failure reason. */
  reason?: string;
}

/**
 * Delivery yielded by `consume()` or `consumeJSON()`.
 */
export interface ConsumedDelivery<TMessage = SiroqRawMessage> {
  deliveryId: string;
  message: TMessage;
  ack(): Promise<void>;
  nack(opts?: NackOptions): Promise<void>;
}

/**
 * Handler callback for raw subscriptions.
 */
export type RawMessageHandler = (msg: SiroqRawMessage) => void | Promise<void>;

/**
 * Handler callback for typed JSON subscriptions.
 */
export type JSONMessageHandler<T> = (msg: SiroqMessage<T>) => void | Promise<void>;

/**
 * Common SDK client contract implemented by both {@link SiroqClient} and {@link MockSiroqClient}.
 */
export interface SiroqClientAPI {
  publish(
    destination: string,
    type: string,
    body: Uint8Array | Buffer | string,
    opts?: PublishOptions,
  ): Promise<PublishAck>;

  publishJSON<T>(
    destination: string,
    type: string,
    body: T,
    opts?: PublishJSONOptions<T>,
  ): Promise<PublishAck>;

  request(
    destination: string,
    type: string,
    body: Uint8Array | Buffer | string,
    opts?: PublishOptions,
  ): Promise<SiroqRawMessage>;

  requestJSON<Req, Resp = unknown>(
    destination: string,
    type: string,
    body: Req,
    opts?: RequestJSONOptions<Req, Resp>,
  ): Promise<SiroqMessage<Resp>>;

  subscribe(
    destination: string,
    consumerGroup: string,
    handler: RawMessageHandler,
    opts?: SubscribeOptions,
  ): Promise<void>;

  subscribeJSON<T>(
    destination: string,
    consumerGroup: string,
    handler: JSONMessageHandler<T>,
    opts?: SubscribeJSONOptions<T>,
  ): Promise<void>;

  consume(
    destination: string,
    consumerGroup: string,
    opts?: SubscribeOptions,
  ): AsyncIterable<ConsumedDelivery<SiroqRawMessage>>;

  consumeJSON<T>(
    destination: string,
    consumerGroup: string,
    opts?: SubscribeJSONOptions<T>,
  ): AsyncIterable<ConsumedDelivery<SiroqMessage<T>>>;

  close(): void;
}
