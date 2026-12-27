import * as grpc from "@grpc/grpc-js";
import {
  buildEnvelope,
  builtEnvelopeToProto,
  protoToRawMessage,
  validateConsumerGroup,
  validateDestination,
  validateSource,
  validateWithSchema,
} from "./envelope.js";
import { PermanentError, ValidationError } from "./errors.js";
import {
  getGatewayServiceConstructor,
  type GatewayServiceClient,
  type ProtoDelivery,
  type ProtoSubscribeRequest,
} from "./proto.js";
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
  SiroqClientOptions,
  SiroqMessage,
  SiroqRawMessage,
  SubscribeJSONOptions,
  SubscribeOptions,
} from "./types.js";

const DEFAULT_NACK_DELAY_MS = 200;
const DEFAULT_MAX_IN_FLIGHT = 32;

function writeFrame(
  stream: grpc.ClientDuplexStream<ProtoSubscribeRequest, ProtoDelivery>,
  frame: ProtoSubscribeRequest,
): Promise<void> {
  return new Promise<void>((resolve, reject) => {
    if (stream.writableEnded || stream.destroyed) {
      resolve();
      return;
    }
    stream.write(frame, (err?: Error | null) => {
      if (err) {
        reject(err);
      } else {
        resolve();
      }
    });
  });
}

function isCancelledGrpcError(err: unknown): boolean {
  if (!err || typeof err !== "object") {
    return false;
  }
  return (err as grpc.ServiceError).code === grpc.status.CANCELLED;
}

/**
 * Official Siroq TypeScript/JavaScript gRPC SDK client enforcing the canonical Envelope contract.
 */
export class SiroqClient implements SiroqClientAPI {
  private readonly source: string;
  private readonly apiKey?: string;
  private readonly nackDelayMs: number;
  private readonly rpc: GatewayServiceClient;

  constructor(options: SiroqClientOptions) {
    if (!options || typeof options.endpoint !== "string" || options.endpoint.trim().length === 0) {
      throw new ValidationError("endpoint is required");
    }
    this.source = validateSource(options.source);
    this.apiKey = options.apiKey;
    this.nackDelayMs = options.nackDelayMs ?? DEFAULT_NACK_DELAY_MS;
    if (!Number.isFinite(this.nackDelayMs) || this.nackDelayMs < 0) {
      throw new ValidationError("nackDelayMs must be non-negative");
    }

    const hasTlsCerts = Boolean(
      options.tlsRootCerts || options.tlsPrivateKey || options.tlsCertChain,
    );
    const useInsecure = options.insecure ?? !hasTlsCerts;
    const creds = useInsecure
      ? grpc.credentials.createInsecure()
      : grpc.credentials.createSsl(
          options.tlsRootCerts ?? null,
          options.tlsPrivateKey ?? null,
          options.tlsCertChain ?? null,
        );

    const GatewayService = getGatewayServiceConstructor();
    this.rpc = new GatewayService(options.endpoint.trim(), creds);
  }

  /**
   * Releases the underlying gRPC channel.
   */
  close(): void {
    this.rpc.close();
  }

  private buildMetadata(): grpc.Metadata {
    const md = new grpc.Metadata();
    if (this.apiKey) {
      md.set("x-api-key", this.apiKey);
    }
    return md;
  }

  private buildCallOptions(opts?: PublishOptions): grpc.CallOptions {
    const callOpts: grpc.CallOptions = {};
    if (opts?.timeoutMs !== undefined) {
      if (!Number.isFinite(opts.timeoutMs) || opts.timeoutMs <= 0) {
        throw new ValidationError("timeoutMs must be a positive number");
      }
      callOpts.deadline = new Date(Date.now() + opts.timeoutMs);
    }
    return callOpts;
  }

  /**
   * Validates and publishes a raw payload wrapped in Siroq's canonical Envelope.
   */
  async publish(
    destination: string,
    type: string,
    body: Uint8Array | Buffer | string,
    opts?: PublishOptions,
  ): Promise<PublishAck> {
    const env = buildEnvelope(this.source, destination, type, body, opts);
    const protoEnv = builtEnvelopeToProto(env);
    const callOpts = this.buildCallOptions(opts);
    const metadata = this.buildMetadata();

    return new Promise<PublishAck>((resolve, reject) => {
      if (opts?.signal?.aborted) {
        reject(opts.signal.reason ?? new Error("Publish aborted"));
        return;
      }

      const call = this.rpc.Publish(protoEnv, metadata, callOpts, (err, ack) => {
        opts?.signal?.removeEventListener("abort", onAbort);
        if (err) {
          reject(err);
          return;
        }
        resolve({
          messageId: ack?.messageId || env.messageId,
          stream: ack?.stream ?? "",
          sequence: Number(ack?.sequence ?? 0),
          duplicate: Boolean(ack?.duplicate),
        });
      });

      const onAbort = () => {
        call.cancel();
      };
      opts?.signal?.addEventListener("abort", onAbort, { once: true });
    });
  }

  /**
   * Optionally validates `body` with a Zod schema, serializes it to JSON, and publishes
   * it with `contentType: "application/json"`.
   */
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
   * Sends a synchronous Request-Reply canonical Envelope and resolves with the reply.
   */
  async request(
    destination: string,
    type: string,
    body: Uint8Array | Buffer | string,
    opts?: PublishOptions,
  ): Promise<SiroqRawMessage> {
    const env = buildEnvelope(this.source, destination, type, body, opts);
    const protoEnv = builtEnvelopeToProto(env);
    const callOpts = this.buildCallOptions(opts);
    const metadata = this.buildMetadata();

    return new Promise<SiroqRawMessage>((resolve, reject) => {
      if (opts?.signal?.aborted) {
        reject(opts.signal.reason ?? new Error("Request aborted"));
        return;
      }

      const call = this.rpc.Request(protoEnv, metadata, callOpts, (err, reply) => {
        opts?.signal?.removeEventListener("abort", onAbort);
        if (err) {
          reject(err);
          return;
        }
        resolve(protoToRawMessage(reply, 1));
      });

      const onAbort = () => {
        call.cancel();
      };
      opts?.signal?.addEventListener("abort", onAbort, { once: true });
    });
  }

  /**
   * Sends a synchronous JSON Request-Reply message and parses (and optionally validates)
   * the JSON response into `SiroqMessage<Resp>`.
   */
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

  /**
   * Opens a durable streaming subscription as an `AsyncIterable` yielding
   * `{ deliveryId, message, ack(), nack(opts?) }`.
   */
  consume(
    destination: string,
    consumerGroup: string,
    opts?: SubscribeOptions,
  ): AsyncIterable<ConsumedDelivery<SiroqRawMessage>> {
    const normalizedDest = validateDestination(destination, true);
    const normalizedGroup = validateConsumerGroup(consumerGroup);
    const maxInFlight = opts?.maxInFlight ?? DEFAULT_MAX_IN_FLIGHT;
    if (!Number.isInteger(maxInFlight) || maxInFlight <= 0) {
      throw new ValidationError("maxInFlight must be a positive integer");
    }
    const defaultNackDelayMs = opts?.nackDelayMs ?? this.nackDelayMs;

    const self = this;
    return {
      [Symbol.asyncIterator](): AsyncIterator<ConsumedDelivery<SiroqRawMessage>> {
        if (opts?.signal?.aborted) {
          return {
            async next() {
              return { done: true, value: undefined };
            },
          };
        }

        const stream = self.rpc.Subscribe(self.buildMetadata());
        const queue: ConsumedDelivery<SiroqRawMessage>[] = [];
        let waiter: {
          resolve: (res: IteratorResult<ConsumedDelivery<SiroqRawMessage>>) => void;
          reject: (err: unknown) => void;
        } | null = null;
        let ended = false;
        let aborted = false;
        let streamError: unknown = null;
        let closed = false;

        const finishGracefully = () => {
          if (closed) {
            return;
          }
          closed = true;
          ended = true;
          opts?.signal?.removeEventListener("abort", onAbort);
          try {
            if (!stream.writableEnded && !stream.destroyed) {
              stream.end();
            }
          } catch {
            // ignore errors on teardown
          }
          // Safety net in case the server does not promptly close after client half-close.
          const timer = setTimeout(() => {
            try {
              if (!stream.destroyed) {
                stream.cancel();
              }
            } catch {
              // ignore
            }
          }, 500);
          timer.unref();
        };

        const onAbort = () => {
          aborted = true;
          ended = true;
          if (waiter) {
            const w = waiter;
            waiter = null;
            finishGracefully();
            w.resolve({ done: true, value: undefined });
          }
        };

        opts?.signal?.addEventListener("abort", onAbort, { once: true });

        stream.on("data", (del: ProtoDelivery) => {
          if (aborted) {
            return;
          }
          const deliveryId = del.deliveryId ?? "";
          const message = protoToRawMessage(del.envelope, del.attempt ?? 1);
          let settled = false;

          const item: ConsumedDelivery<SiroqRawMessage> = {
            deliveryId,
            message,
            async ack(): Promise<void> {
              if (settled) {
                return;
              }
              settled = true;
              await writeFrame(stream, { ack: { deliveryId } });
            },
            async nack(nackOpts?: NackOptions): Promise<void> {
              if (settled) {
                return;
              }
              settled = true;
              const term = Boolean(nackOpts?.term);
              const delayMs = term ? 0 : Math.max(0, Math.trunc(nackOpts?.delayMs ?? defaultNackDelayMs));
              await writeFrame(stream, {
                nack: {
                  deliveryId,
                  term,
                  delayMs: String(delayMs),
                  reason: nackOpts?.reason ?? "",
                },
              });
            },
          };

          if (waiter) {
            const w = waiter;
            waiter = null;
            w.resolve({ done: false, value: item });
          } else {
            queue.push(item);
          }
        });

        stream.on("error", (err: Error) => {
          ended = true;
          if (aborted && isCancelledGrpcError(err)) {
            if (waiter) {
              const w = waiter;
              waiter = null;
              w.resolve({ done: true, value: undefined });
            }
            return;
          }
          streamError = err;
          if (waiter) {
            const w = waiter;
            waiter = null;
            w.reject(err);
          }
        });

        stream.on("end", () => {
          ended = true;
          opts?.signal?.removeEventListener("abort", onAbort);
          if (waiter) {
            const w = waiter;
            waiter = null;
            w.resolve({ done: true, value: undefined });
          }
        });

        // Send initial Subscribe start control frame.
        stream.write({
          destination: normalizedDest,
          consumerGroup: normalizedGroup,
          maxInFlight,
          start: true,
        });

        return {
          next(): Promise<IteratorResult<ConsumedDelivery<SiroqRawMessage>>> {
            if (queue.length > 0 && !aborted) {
              const item = queue.shift()!;
              return Promise.resolve({ done: false, value: item });
            }
            if (streamError !== null) {
              const err = streamError;
              streamError = null;
              return Promise.reject(err);
            }
            if (ended || aborted) {
              finishGracefully();
              return Promise.resolve({ done: true, value: undefined });
            }
            return new Promise((resolve, reject) => {
              waiter = { resolve, reject };
            });
          },
          return(): Promise<IteratorResult<ConsumedDelivery<SiroqRawMessage>>> {
            aborted = true;
            finishGracefully();
            return Promise.resolve({ done: true, value: undefined });
          },
          throw(err?: unknown): Promise<IteratorResult<ConsumedDelivery<SiroqRawMessage>>> {
            aborted = true;
            finishGracefully();
            return Promise.reject(err);
          },
        };
      },
    };
  }

  /**
   * Opens a durable streaming subscription as an `AsyncIterable` decoding JSON payloads
   * (with optional Zod schema validation). Malformed JSON or schema-invalid deliveries
   * are automatically nacked with `term: true` (DLQ) and skipped.
   */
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
      const typedMsg: SiroqMessage<T> = {
        ...rest,
        body: decoded,
        rawBody,
      };

      yield {
        deliveryId: delivery.deliveryId,
        message: typedMsg,
        ack: () => delivery.ack(),
        nack: (nackOpts?: NackOptions) => delivery.nack(nackOpts),
      };
    }
  }

  /**
   * Opens a durable subscription and dispatches raw deliveries to `handler`.
   * - Returning void / resolving ACKs the message.
   * - Throwing {@link PermanentError} sends `NackMessage{ term: true }` (routes to DLQ).
   * - Throwing any other error sends `NackMessage{ term: false, delayMs }` (retries).
   */
  async subscribe(
    destination: string,
    consumerGroup: string,
    handler: RawMessageHandler,
    opts?: SubscribeOptions,
  ): Promise<void> {
    if (typeof handler !== "function") {
      throw new ValidationError("handler is required");
    }
    const nackDelayMs = opts?.nackDelayMs ?? this.nackDelayMs;

    for await (const delivery of this.consume(destination, consumerGroup, opts)) {
      try {
        await handler(delivery.message);
        await delivery.ack();
      } catch (err) {
        if (err instanceof PermanentError) {
          await delivery.nack({ term: true, reason: err.message });
        } else {
          const reason = err instanceof Error ? err.message : String(err);
          await delivery.nack({ term: false, delayMs: nackDelayMs, reason });
        }
      }
      if (opts?.signal?.aborted) {
        break;
      }
    }
  }

  /**
   * Opens a durable subscription, decodes each JSON body (and optionally validates it with Zod),
   * and dispatches typed messages to `handler`.
   * Malformed JSON or Zod validation failures are treated as {@link PermanentError} (DLQ).
   */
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
}
