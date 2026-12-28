import test from "node:test";
import assert from "node:assert/strict";
import { process } from "./enrich.js";

function createMockExchange(body, { headers = {}, props = {} } = {}) {
  let currentBody = typeof body === "string" ? body : JSON.stringify(body);
  const hdrs = { ...headers };
  return {
    correlationId: "corr-unit-1",
    body: () => currentBody,
    json: () => JSON.parse(currentBody),
    setBody: (v) => { currentBody = typeof v === "string" ? v : JSON.stringify(v); },
    setJson: (v) => { currentBody = JSON.stringify(v); hdrs["Content-Type"] ??= "application/json"; },
    header: (k) => hdrs[k] ?? null,
    headers: () => ({ ...hdrs }),
    setHeader: (k, v) => { hdrs[k] = v; },
    removeHeader: (k) => { delete hdrs[k]; },
    prop: (k) => props[k] ?? null,
    secret: () => null,
    stop: () => {},
    log: () => {},
  };
}

test("enrich computes VIP order totals and header", () => {
  const ex = createMockExchange(
    { items: [{ qty: 2, price: 600 }] },
    { props: { "vat.rate": "0.20" } },
  );
  process(ex);
  assert.equal(ex.header("X-Order-Tier"), "VIP");
  assert.deepEqual(ex.json(), {
    items: [{ qty: 2, price: 600 }],
    totalHT: 1200,
    totalTTC: 1440,
    tier: "VIP",
  });
});

test("enrich rejects empty items list", () => {
  const ex = createMockExchange({ items: [] });
  assert.throws(() => process(ex), /at least one item/);
});
