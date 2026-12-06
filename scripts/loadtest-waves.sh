#!/usr/bin/env bash
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
FLY_BIN="${FLY_BIN:-$(command -v fly || echo /home/codespace/.fly/bin/fly)}"

SERVER_APP="${SERVER_APP:-air-pg-server}"
SERVER_BASELINE_ID="${SERVER_BASELINE_ID:-080e625dfde148}"
GATEWAY_APP="${GATEWAY_APP:-air-pg-gateway}"
GATEWAY_ID="${GATEWAY_ID:-83dde2db704368}"
PAGESERVER_APP="${PAGESERVER_APP:-air-pg-pageserver}"
PAGESERVER_ID="${PAGESERVER_ID:-84ee503b2391d8}"
READ_ENGINE_APP="${READ_ENGINE_APP:-air-pg-read-engine}"
READ_ENGINE_ID="${READ_ENGINE_ID:-6837171a0465d8}"
AUTOSCALER_APP="${AUTOSCALER_APP:-air-pg-autoscaler}"
AUTOSCALER_ID="${AUTOSCALER_ID:-28623d4f6d74d8}"

LOADGEN_APP="${LOADGEN_APP:-air-pg-loadgen}"
FLY_REGION="${FLY_REGION:-sin}"
CLEANUP_LOADGEN="${CLEANUP_LOADGEN:-true}"

WAVE_SIZE="${WAVE_SIZE:-10}"
WAVE_INTERVAL="${WAVE_INTERVAL:-1m}"
MAX_WAVES="${MAX_WAVES:-10}"
CONNS_PER_DB="${CONNS_PER_DB:-100}"
THINK="${THINK:-1s}"
DIAL_CONC="${DIAL_CONC:-200}"
CREATE_CONC="${CREATE_CONC:-2}"
PREFIX="${PREFIX:-w$(date +%H%M)_}"

BIN_PATH="$(mktemp /tmp/wave-loadtest-XXXXXX)"
LOADGEN_ID=""

cleanup() {
  rm -f "$BIN_PATH"
  if [[ "$CLEANUP_LOADGEN" == "true" && -n "$LOADGEN_ID" ]]; then
    echo "==> Destroying temporary loadgen machine $LOADGEN_ID..."
    "$FLY_BIN" machine destroy "$LOADGEN_ID" --app "$LOADGEN_APP" --force >/dev/null 2>&1 || true
  fi
}
trap cleanup EXIT

echo "==> Building linux/amd64 wave-loadtest binary..."
(cd "$ROOT_DIR" && CGO_ENABLED=0 GOOS=linux GOARCH=amd64 go build -o "$BIN_PATH" ./scripts/wave-loadtest)

echo "==> Ensuring core Fly machines are started..."
"$FLY_BIN" machine start "$PAGESERVER_ID" --app "$PAGESERVER_APP" >/dev/null || true
"$FLY_BIN" machine start "$READ_ENGINE_ID" --app "$READ_ENGINE_APP" >/dev/null || true
"$FLY_BIN" machine start "$SERVER_BASELINE_ID" --app "$SERVER_APP" >/dev/null || true
"$FLY_BIN" machine start "$GATEWAY_ID" --app "$GATEWAY_APP" >/dev/null || true
"$FLY_BIN" machine start "$AUTOSCALER_ID" --app "$AUTOSCALER_APP" >/dev/null || true

if [[ -z "${AIR_INTERNAL_TOKEN:-}" ]]; then
  echo "==> Fetching AIR_INTERNAL_TOKEN from $SERVER_APP..."
  AIR_INTERNAL_TOKEN="$("$FLY_BIN" ssh console --app "$SERVER_APP" --machine "$SERVER_BASELINE_ID" -C 'sh -c "printf %s \"\$AIR_INTERNAL_TOKEN\""' 2>/dev/null | tr -d '\r\n')"
fi

if [[ -z "${AIR_INTERNAL_TOKEN:-}" ]]; then
  echo "ERROR: AIR_INTERNAL_TOKEN is empty" >&2
  exit 1
fi

echo "==> Clearing any stale autoscaler state and restarting $AUTOSCALER_APP..."
"$FLY_BIN" ssh console --app "$AUTOSCALER_APP" --machine "$AUTOSCALER_ID" -C 'sh -c "rm -f /var/lib/air-autoscaler/autoscaler_state.json /var/lib/air-autoscaler/state.json /var/lib/air-autoscaler/gateway/autoscaler_state.json /var/lib/air-autoscaler/gateway/state.json"' >/dev/null || true
"$FLY_BIN" machine restart "$AUTOSCALER_ID" --app "$AUTOSCALER_APP" >/dev/null

if ! "$FLY_BIN" status --app "$LOADGEN_APP" >/dev/null 2>&1; then
  echo "==> Creating temporary loadgen Fly app $LOADGEN_APP..."
  "$FLY_BIN" apps create "$LOADGEN_APP" --org personal >/dev/null
fi

echo "==> Launching temporary loadgen machine in $FLY_REGION (2x CPU, 2GB RAM)..."
RUN_OUT="$("$FLY_BIN" machine run alpine:3.21 \
  --app "$LOADGEN_APP" \
  --region "$FLY_REGION" \
  --vm-cpu-kind shared \
  --vm-cpus 2 \
  --vm-memory 2048 \
  --entrypoint /bin/sh \
  -- -c "sleep 3600")"
echo "$RUN_OUT"
LOADGEN_ID="$(echo "$RUN_OUT" | sed -n 's/.*Machine ID: \([0-9a-f]\{14\}\).*/\1/p' | head -n1)"
if [[ -z "$LOADGEN_ID" ]]; then
  LOADGEN_ID="$("$FLY_BIN" machines list --app "$LOADGEN_APP" --json | python3 -c 'import sys,json; m=json.load(sys.stdin); print(m[0]["id"] if m else "")')"
fi
echo "==> Loadgen machine ID: $LOADGEN_ID"

echo "==> Uploading wave-loadtest binary to $LOADGEN_ID..."
"$FLY_BIN" ssh console --app "$LOADGEN_APP" --machine "$LOADGEN_ID" -C 'sh -c "cat > /usr/local/bin/wave-loadtest && chmod +x /usr/local/bin/wave-loadtest"' < "$BIN_PATH"

echo "==> Running wave load test detached on $LOADGEN_ID (wave_size=$WAVE_SIZE interval=$WAVE_INTERVAL max_waves=$MAX_WAVES conns_per_db=$CONNS_PER_DB)..."
"$FLY_BIN" ssh console --app "$LOADGEN_APP" --machine "$LOADGEN_ID" -C "sh -c 'nohup env AIR_INTERNAL_TOKEN=$AIR_INTERNAL_TOKEN /usr/local/bin/wave-loadtest -url ${GATEWAY_HTTP_URL:-http://air-pg-gateway.internal:8082} -host air-pg-gateway.internal -port 5432 -prefix $PREFIX -wave-size $WAVE_SIZE -wave-interval $WAVE_INTERVAL -max-waves $MAX_WAVES -conns $CONNS_PER_DB -think $THINK -dial-conc $DIAL_CONC -create-conc $CREATE_CONC > /tmp/wave-loadtest.log 2>&1 < /dev/null & echo \$! > /tmp/wave-loadtest.pid'"

LAST_LINE=0
while true; do
  STATUS="$("$FLY_BIN" ssh console --app "$LOADGEN_APP" --machine "$LOADGEN_ID" -C "sh -c 'pid=\$(cat /tmp/wave-loadtest.pid 2>/dev/null || true); if [ -n \"\$pid\" ] && kill -0 \"\$pid\" 2>/dev/null; then echo RUNNING; else echo DONE; fi; wc -l < /tmp/wave-loadtest.log 2>/dev/null || echo 0'" 2>/dev/null | tr -d '\r')"
  STATE="$(echo "$STATUS" | head -n1)"
  TOTAL="$(echo "$STATUS" | tail -n1)"
  if [[ "$TOTAL" =~ ^[0-9]+$ ]] && (( TOTAL > LAST_LINE )); then
    START=$((LAST_LINE + 1))
    "$FLY_BIN" ssh console --app "$LOADGEN_APP" --machine "$LOADGEN_ID" -C "sh -c 'sed -n \"${START},${TOTAL}p\" /tmp/wave-loadtest.log'" 2>/dev/null || true
    LAST_LINE="$TOTAL"
  fi
  if [[ "$STATE" == "DONE" ]]; then
    break
  fi
  sleep 10
done

echo ""
echo "==> Final $SERVER_APP machines:"
"$FLY_BIN" machines list --app "$SERVER_APP"

echo ""
echo "==> Recent $AUTOSCALER_APP scale events:"
"$FLY_BIN" logs --app "$AUTOSCALER_APP" --no-tail | grep -E "scale_out|telemetry socket|blocked" | tail -n 30 || true
