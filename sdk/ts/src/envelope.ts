import { randomBytes } from "node:crypto";
import { ValidationError } from "./errors.js";
import type { PublishOptions, SchemaLike, SiroqRawMessage } from "./types.js";

export const DEFAULT_MAX_PAYLOAD_BYTES = 10 * 1024 * 1024; // 10 MiB

export const SOURCE_PATTERN = /^[a-zA-Z0-9][a-zA-Z0-9._-]{0,63}$/;
export const TYPE_PATTERN = /^[a-zA-Z0-9][a-zA-Z0-9._-]{1,127}$/;
export const DEST_TOKEN_PATTERN = /^[a-zA-Z0-9_-]+$/;
export const TRACEPARENT_PATTERN = /^00-[0-9a-f]{32}-[0-9a-f]{16}-[0-9a-f]{2}$/;

export interface ProtoTimestamp {
  seconds?: string | number;
  nanos?: number;
}

export interface ProtoEnvelope {
  messageId: string;
  correlationId: string;
  source: string;
  type: string;
  destination: string;
  contentType: string;
  timestamp: ProtoTimestamp;
  idempotencyKey: string;
  traceparent: string;
  ttlMs: string;
  headers: Record<string, string>;
  body: Buffer;
  payloadRef: string;
  tracestate: string;
  tenant: string;
  priority: number;
}

export interface BuiltEnvelope {
  messageId: string;
  correlationId: string;
  source: string;
  type: string;
  destination: string;
  contentType: string;
  timestamp: string;
  timestampDate: Date;
  idempotencyKey: string;
  traceparent: string;
  tracestate: string;
  ttlMs: number;
  tenant: string;
  priority: number;
  headers: Record<string, string>;
  body: Buffer;
}

/**
 * Generates an RFC 9562 UUIDv7 string (48-bit Unix ms timestamp + version 7 + variant 10xx).
 */
export function generateUUIDv7(): string {
  const bytes = randomBytes(16);
  const now = BigInt(Date.now());
  bytes[0] = Number((now >> 40n) & 0xffn);
  bytes[1] = Number((now >> 32n) & 0xffn);
  bytes[2] = Number((now >> 24n) & 0xffn);
  bytes[3] = Number((now >> 16n) & 0xffn);
  bytes[4] = Number((now >> 8n) & 0xffn);
  bytes[5] = Number(now & 0xffn);
  bytes[6] = ((bytes[6] ?? 0) & 0x0f) | 0x70;
  bytes[8] = ((bytes[8] ?? 0) & 0x3f) | 0x80;

  const hex = bytes.toString("hex");
  return `${hex.slice(0, 8)}-${hex.slice(8, 12)}-${hex.slice(12, 16)}-${hex.slice(16, 20)}-${hex.slice(20, 32)}`;
}

/**
 * Generates a valid W3C Trace Context traceparent ("00-<32hex>-<16hex>-01").
 */
export function generateTraceparent(): string {
  const traceId = randomBytes(16);
  const spanId = randomBytes(8);
  if (traceId.every((b) => b === 0)) {
    traceId[15] = 1;
  }
  if (spanId.every((b) => b === 0)) {
    spanId[7] = 1;
  }
  return `00-${traceId.toString("hex")}-${spanId.toString("hex")}-01`;
}

export function hasControlChars(value: string): boolean {
  for (let i = 0; i < value.length; i++) {
    const code = value.charCodeAt(i);
    if (code === 0x0d || code === 0x0a || code === 0x00) {
      return true;
    }
  }
  return false;
}

/**
 * Strips whitespace and an optional leading "siroq.msg." prefix.
 */
export function normalizeDestination(destination: string): string {
  const trimmed = destination.trim();
  return trimmed.startsWith("siroq.msg.") ? trimmed.slice("siroq.msg.".length) : trimmed;
}

/**
 * Validates a logical Siroq destination against the gateway contract.
 */
export function validateDestination(destination: string, allowWildcard: boolean): string {
  if (typeof destination !== "string") {
    throw new ValidationError("destination is required");
  }
  const trimmed = destination.trim();
  if (trimmed.length === 0) {
    throw new ValidationError("destination is required");
  }
  if (trimmed.length > 256) {
    throw new ValidationError("destination exceeds 256 characters");
  }
  const normalized = normalizeDestination(trimmed);
  if (normalized.length === 0) {
    throw new ValidationError(`invalid destination "${destination}"`);
  }
  const tokens = normalized.split(".");
  for (let i = 0; i < tokens.length; i++) {
    const tok = tokens[i] ?? "";
    if (tok.length === 0) {
      throw new ValidationError(`empty token in destination "${destination}"`);
    }
    if (allowWildcard && (tok === "*" || (tok === ">" && i === tokens.length - 1))) {
      continue;
    }
    if (!DEST_TOKEN_PATTERN.test(tok)) {
      throw new ValidationError(`invalid token "${tok}" in destination "${destination}"`);
    }
  }
  return normalized;
}

export function validateSource(source: string): string {
  if (typeof source !== "string" || !SOURCE_PATTERN.test(source)) {
    throw new ValidationError(`valid source app name is required (got "${String(source)}")`);
  }
  return source;
}

export function validateConsumerGroup(consumerGroup: string): string {
  if (typeof consumerGroup !== "string" || consumerGroup.trim().length === 0) {
    throw new ValidationError("consumerGroup is required");
  }
  if (hasControlChars(consumerGroup)) {
    throw new ValidationError("consumerGroup contains control characters");
  }
  return consumerGroup.trim();
}

export function validateWithSchema<T>(schema: SchemaLike<T>, value: unknown, label: string): T {
  const result = schema.safeParse(value);
  if (!result.success) {
    const detail = result.error?.message ? `: ${result.error.message}` : "";
    throw new ValidationError(`${label} failed schema validation${detail}`, {
      cause: result.error,
    });
  }
  return result.data;
}

export function toBuffer(body: Uint8Array | Buffer | string): Buffer {
  if (Buffer.isBuffer(body)) {
    return body;
  }
  if (typeof body === "string") {
    return Buffer.from(body, "utf8");
  }
  if (body instanceof Uint8Array) {
    return Buffer.from(body.buffer, body.byteOffset, body.byteLength);
  }
  throw new ValidationError("body must be a Uint8Array, Buffer, or string");
}

/**
 * Constructs and strictly validates a canonical Siroq Envelope prior to network I/O.
 */
export function buildEnvelope(
  source: string,
  destination: string,
  type: string,
  body: Uint8Array | Buffer | string,
  opts: PublishOptions = {},
): BuiltEnvelope {
  validateSource(source);

  if (typeof type !== "string" || !TYPE_PATTERN.test(type)) {
    throw new ValidationError(
      `invalid message type "${String(type)}" (expected e.g. "order.created.v1")`,
    );
  }

  const normalizedDest = validateDestination(destination, false);

  const bodyBuf = toBuffer(body);
  if (bodyBuf.byteLength === 0) {
    throw new ValidationError("body must not be empty");
  }
  if (bodyBuf.byteLength > DEFAULT_MAX_PAYLOAD_BYTES) {
    throw new ValidationError(
      `body size ${bodyBuf.byteLength} exceeds max ${DEFAULT_MAX_PAYLOAD_BYTES} bytes`,
    );
  }

  const contentType = opts.contentType ?? "application/octet-stream";
  if (contentType.trim().length === 0 || hasControlChars(contentType)) {
    throw new ValidationError(`invalid content_type "${contentType}"`);
  }

  const messageId = generateUUIDv7();

  const correlationId = opts.correlationId ?? generateUUIDv7();
  if (correlationId.trim().length === 0 || hasControlChars(correlationId)) {
    throw new ValidationError(`invalid correlation_id "${correlationId}"`);
  }

  const traceparent = opts.traceparent ?? generateTraceparent();
  if (!TRACEPARENT_PATTERN.test(traceparent)) {
    throw new ValidationError(`invalid W3C traceparent "${traceparent}"`);
  }

  const tracestate = opts.tracestate ?? "";
  if (tracestate.length > 0 && hasControlChars(tracestate)) {
    throw new ValidationError("tracestate contains control characters");
  }

  const idempotencyKey = opts.idempotencyKey ?? "";
  if (idempotencyKey.length > 0 && hasControlChars(idempotencyKey)) {
    throw new ValidationError("idempotency_key contains control characters");
  }

  const ttlMs = opts.ttlMs ?? 0;
  if (!Number.isFinite(ttlMs) || ttlMs < 0) {
    throw new ValidationError("ttl_ms must be non-negative");
  }

  const priority = opts.priority ?? 0;
  if (!Number.isInteger(priority) || priority < 0 || priority > 9) {
    throw new ValidationError("priority must be an integer between 0 and 9");
  }

  const tenant = opts.tenant ?? "";
  if (tenant.length > 0 && hasControlChars(tenant)) {
    throw new ValidationError("tenant contains control characters");
  }

  const headers: Record<string, string> = {};
  if (opts.headers) {
    for (const [k, v] of Object.entries(opts.headers)) {
      if (k.trim().length === 0 || hasControlChars(k) || hasControlChars(v)) {
        throw new ValidationError(`invalid custom header "${k}"`);
      }
      headers[k] = v;
    }
  }

  const now = new Date();
  return {
    messageId,
    correlationId,
    source,
    type,
    destination: normalizedDest,
    contentType,
    timestamp: now.toISOString(),
    timestampDate: now,
    idempotencyKey,
    traceparent,
    tracestate,
    ttlMs: Math.trunc(ttlMs),
    tenant,
    priority,
    headers,
    body: bodyBuf,
  };
}

export function dateToProtoTimestamp(date: Date): ProtoTimestamp {
  const ms = date.getTime();
  const seconds = Math.floor(ms / 1000);
  const nanos = (ms - seconds * 1000) * 1_000_000;
  return { seconds: String(seconds), nanos };
}

export function protoTimestampToISO(ts?: ProtoTimestamp | null): string {
  if (!ts) {
    return new Date().toISOString();
  }
  const sec = Number(ts.seconds ?? 0);
  const nanos = Number(ts.nanos ?? 0);
  if (!Number.isFinite(sec) || !Number.isFinite(nanos) || (sec === 0 && nanos === 0)) {
    return new Date().toISOString();
  }
  const ms = sec * 1000 + Math.floor(nanos / 1_000_000);
  return new Date(ms).toISOString();
}

export function builtEnvelopeToProto(env: BuiltEnvelope): ProtoEnvelope {
  return {
    messageId: env.messageId,
    correlationId: env.correlationId,
    source: env.source,
    type: env.type,
    destination: env.destination,
    contentType: env.contentType,
    timestamp: dateToProtoTimestamp(env.timestampDate),
    idempotencyKey: env.idempotencyKey,
    traceparent: env.traceparent,
    ttlMs: String(env.ttlMs),
    headers: { ...env.headers },
    body: env.body,
    payloadRef: "",
    tracestate: env.tracestate,
    tenant: env.tenant,
    priority: env.priority,
  };
}

export function protoToRawMessage(env: Partial<ProtoEnvelope> | null | undefined, attempt: number): SiroqRawMessage {
  const rawBody = env?.body
    ? Buffer.isBuffer(env.body)
      ? new Uint8Array(env.body.buffer, env.body.byteOffset, env.body.byteLength).slice()
      : new Uint8Array(env.body).slice()
    : new Uint8Array(0);

  const headers: Record<string, string> = {};
  if (env?.headers) {
    for (const [k, v] of Object.entries(env.headers)) {
      headers[k] = v;
    }
  }

  const msg: SiroqRawMessage = {
    messageId: env?.messageId ?? "",
    correlationId: env?.correlationId ?? "",
    source: env?.source ?? "",
    type: env?.type ?? "",
    destination: env?.destination ?? "",
    contentType: env?.contentType || "application/octet-stream",
    timestamp: protoTimestampToISO(env?.timestamp),
    traceparent: env?.traceparent ?? "",
    priority: typeof env?.priority === "number" ? env.priority : 0,
    attempt: attempt > 0 ? attempt : 1,
    headers,
    body: rawBody,
  };

  if (env?.idempotencyKey) {
    msg.idempotencyKey = env.idempotencyKey;
  }
  if (env?.tracestate) {
    msg.tracestate = env.tracestate;
  }
  if (env?.tenant) {
    msg.tenant = env.tenant;
  }
  if (env?.payloadRef) {
    msg.payloadRef = env.payloadRef;
  }

  return msg;
}
