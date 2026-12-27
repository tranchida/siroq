#!/usr/bin/env node
import { parseArgs } from "node:util";
import { SiroqClient } from "../dist/index.js";

const { values } = parseArgs({
  options: {
    endpoint: { type: "string" },
    "api-key": { type: "string" },
    source: { type: "string", default: "ts-consumer" },
    destination: { type: "string" },
    group: { type: "string" },
    "timeout-ms": { type: "string", default: "15000" },
  },
  strict: true,
});

if (!values.endpoint || !values.destination || !values.group) {
  console.error(
    "Usage: consume_one.mjs --endpoint <host:port> --destination <dest> --group <group> [--api-key <key>] [--source <app>] [--timeout-ms <ms>]",
  );
  process.exit(2);
}

const timeoutMs = Number(values["timeout-ms"] ?? "15000");
if (!Number.isFinite(timeoutMs) || timeoutMs <= 0) {
  console.error(`Invalid --timeout-ms: ${values["timeout-ms"]}`);
  process.exit(2);
}

const client = new SiroqClient({
  endpoint: values.endpoint,
  source: values.source || "ts-consumer",
  apiKey: values["api-key"] || undefined,
  insecure: true,
});

const controller = new AbortController();
let timedOut = false;
const timer = setTimeout(() => {
  timedOut = true;
  controller.abort();
}, timeoutMs);

try {
  let received = null;

  for await (const delivery of client.consume(values.destination, values.group, {
    signal: controller.signal,
  })) {
    const msg = delivery.message;
    const rawText = Buffer.from(msg.body).toString("utf8");
    let decodedBody = rawText;
    try {
      decodedBody = JSON.parse(rawText);
    } catch {
      // Keep raw UTF-8 string if payload is not JSON.
    }

    received = {
      messageId: msg.messageId,
      correlationId: msg.correlationId,
      traceparent: msg.traceparent,
      source: msg.source,
      type: msg.type,
      destination: msg.destination,
      contentType: msg.contentType,
      timestamp: msg.timestamp,
      headers: msg.headers,
      attempt: msg.attempt,
      body: decodedBody,
    };

    await delivery.ack();
    break;
  }

  clearTimeout(timer);
  client.close();

  if (!received) {
    console.error(timedOut ? `Timed out after ${timeoutMs}ms waiting for message` : "Stream ended without receiving a message");
    process.exit(1);
  }

  process.stdout.write(`${JSON.stringify(received)}\n`);
  process.exit(0);
} catch (err) {
  clearTimeout(timer);
  client.close();
  console.error(err instanceof Error ? err.stack || err.message : String(err));
  process.exit(1);
}
