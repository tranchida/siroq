#!/usr/bin/env bash
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT_DIR"

HTTP_ADDR="127.0.0.1:18480"
GRPC_ADDR="127.0.0.1:19443"
NATS_PORT="14422"
TMP_DIR="$(mktemp -d /tmp/siroq-ctk-XXXXXX)"
SIROQ_PID=""

cleanup() {
  if [[ -n "$SIROQ_PID" ]]; then
    kill "$SIROQ_PID" 2>/dev/null || true
    wait "$SIROQ_PID" 2>/dev/null || true
  fi
  rm -rf "$TMP_DIR"
}
trap cleanup EXIT

echo "==> 1. Building siroq binary"
go build -o bin/siroq ./cmd/siroq

echo "==> 2. Starting ephemeral siroq all-in-one (strict API key auth)"
./bin/siroq start \
  --http-addr "$HTTP_ADDR" \
  --grpc-addr "$GRPC_ADDR" \
  --nats-port "$NATS_PORT" \
  --gateway-allow-anonymous=false \
  --data-dir "$TMP_DIR/data" \
  > "$TMP_DIR/siroq.log" 2>&1 &
SIROQ_PID=$!

for _ in $(seq 1 40); do
  if curl -fsS "http://$HTTP_ADDR/healthz" >/dev/null 2>&1; then
    break
  fi
  sleep 0.1
done
curl -fsS "http://$HTTP_ADDR/healthz" >/dev/null

mint_key() {
  local name="$1"
  local source="$2"
  local pub="$3"
  local sub="$4"
  ./bin/siroq ctl --url "http://$HTTP_ADDR" apikey create \
    --name "$name" --source "$source" --publish "$pub" --subscribe "$sub" \
    | awk '/API Key/ {print $NF}'
}

echo "==> 3. Minting scoped SDK API keys"
TS_KEY="$(mint_key ts-ctk ts-ctk-app "ctk.>" "ctk.>,orders.validated")"
PY_KEY="$(mint_key py-ctk py-ctk-app "ctk.>,orders.ingest" "ctk.>")"
RUST_KEY="$(mint_key rust-ctk rust-ctk-app "ctk.>" "ctk.>,orders.validated")"
JAVA_KEY="$(mint_key java-ctk java-ctk-app "ctk.>" "ctk.>")"
sleep 0.3

echo "==> 4. Running CTK: Go SDK"
go test -race -count=1 ./sdk/go/...

echo "==> 5. Running CTK: TypeScript SDK"
(cd sdk/ts && SIROQ_GRPC_ADDR="$GRPC_ADDR" SIROQ_API_KEY="$TS_KEY" SIROQ_SOURCE="ts-ctk-app" npm test)

echo "==> 6. Running CTK: Python SDK"
(cd sdk/python && SIROQ_GRPC_ADDR="$GRPC_ADDR" SIROQ_API_KEY="$PY_KEY" SIROQ_SOURCE="py-ctk-app" uv run pytest -v)

echo "==> 7. Running CTK: Rust SDK"
(cd sdk/rust && SIROQ_GRPC_ADDR="$GRPC_ADDR" SIROQ_API_KEY="$RUST_KEY" SIROQ_SOURCE="rust-ctk-app" mise x rust@stable -- cargo test -- --nocapture)

echo "==> 8. Running CTK: Java 21 SDK"
docker run --rm --network host \
  -e SIROQ_GRPC_ADDR="$GRPC_ADDR" \
  -e SIROQ_API_KEY="$JAVA_KEY" \
  -e SIROQ_SOURCE="java-ctk-app" \
  -v "$ROOT_DIR":/work -w /work/sdk/java \
  maven:3.9-eclipse-temurin-21 mvn -q test

echo "==> 9. Deploying YAML mediation bundle for cross-language E2E"
BUNDLE_DIR="$TMP_DIR/orders-polyglot"
mkdir -p "$BUNDLE_DIR/routes"
cat > "$BUNDLE_DIR/mediation.yaml" <<'EOF'
apiVersion: siroq/v1
kind: Mediation
metadata:
  name: orders-polyglot
  version: 1.0.0
  description: "Transforms Python producer events and forwards to TS & Rust consumers"
spec:
  targetGroup: default
  audit:
    level: FULL
EOF

cat > "$BUNDLE_DIR/routes/main.yaml" <<EOF
- route:
    id: transform-order
    from:
      uri: "nats:siroq.msg.orders.ingest?url=nats://127.0.0.1:${NATS_PORT}&jetstream=true&stream=SIROQ_MSG&durable=polyglot_ingest"
      steps:
        - setHeader:
            name: "X-Siroq-Type"
            constant: "order.validated.v1"
        - setHeader:
            name: "X-Siroq-Meta-Processed-By"
            constant: "siroq-yaml-route"
        - setBody:
            constant: '{"orderId":"ORD-POLY-42","status":"VALIDATED","processedBy":"siroq-yaml-route"}'
        - to: "nats:siroq.msg.orders.validated?url=nats://127.0.0.1:${NATS_PORT}&jetstream=true&stream=SIROQ_MSG"
EOF

./bin/siroq ctl --url "http://$HTTP_ADDR" deploy --wait "$BUNDLE_DIR"

echo "==> 10. Cross-Language E2E: Python Producer -> Siroq YAML Route (Transform + Audit) -> TS & Rust Consumers"
CORR_ID="corr-polyglot-e2e-2026"
TRACEPARENT="00-abcdef0123456789abcdef0123456789-0123456789abcdef-01"

# Start TypeScript & Rust consumers in parallel on separate consumer groups
node sdk/ts/tests/consume_one.mjs \
  --endpoint "$GRPC_ADDR" \
  --api-key "$TS_KEY" \
  --source "ts-ctk-app" \
  --destination "orders.validated" \
  --group "ts-billing-group" \
  > "$TMP_DIR/ts_out.json" &
TS_PID=$!

SIROQ_GRPC_ADDR="$GRPC_ADDR" \
SIROQ_API_KEY="$RUST_KEY" \
SIROQ_SOURCE="rust-ctk-app" \
SIROQ_DEST="orders.validated" \
SIROQ_GROUP="rust-shipping-group" \
  ./sdk/rust/target/debug/examples/consume_one \
  > "$TMP_DIR/rust_out.json" &
RUST_PID=$!

sleep 0.5

# Publish typed event from Python SDK
(cd sdk/python && uv run python tests/publish_one.py \
  --endpoint "$GRPC_ADDR" \
  --api-key "$PY_KEY" \
  --source "py-ctk-app" \
  --destination "orders.ingest" \
  --type "order.created.v1" \
  --correlation-id "$CORR_ID" \
  --traceparent "$TRACEPARENT" \
  --body '{"orderId":"ORD-POLY-42","amount":199.90}')

wait "$TS_PID"
wait "$RUST_PID"

echo "--- TypeScript consumer output ---"
cat "$TMP_DIR/ts_out.json"
echo "--- Rust consumer output ---"
cat "$TMP_DIR/rust_out.json"

# Assert exact propagation of X-Siroq-Correlation-Id, traceparent, and transformed payload
grep -q "$CORR_ID" "$TMP_DIR/ts_out.json"
grep -q "$TRACEPARENT" "$TMP_DIR/ts_out.json"
grep -q '"VALIDATED"' "$TMP_DIR/ts_out.json"
grep -q 'siroq-yaml-route' "$TMP_DIR/ts_out.json"

grep -q "$CORR_ID" "$TMP_DIR/rust_out.json"
grep -q "$TRACEPARENT" "$TMP_DIR/rust_out.json"
grep -q 'VALIDATED' "$TMP_DIR/rust_out.json"

# Verify Audit DB recorded the transformed exchange with exact correlation ID
sleep 0.4
AUDIT_OUT="$(./bin/siroq ctl --url "http://$HTTP_ADDR" audit list --correlation-id "$CORR_ID")"
echo "--- Siroq Audit Trail ---"
echo "$AUDIT_OUT"
echo "$AUDIT_OUT" | grep -q "orders-polyglot"
echo "$AUDIT_OUT" | grep -q "OK"

echo ""
echo "ALL 5 POLYGLOT SDK CTKs + CROSS-LANGUAGE E2E (Python -> Siroq YAML -> TS & Rust + Audit) PASSED!"
