#!/usr/bin/env bash
set -euo pipefail

BENCH_DIR="$(cd "$(dirname "$0")" && pwd)"
CERTS_DIR="$BENCH_DIR/certs"
OUT_DIR="$BENCH_DIR/results/spike"
mkdir -p "$OUT_DIR"

NET_NAME="air-bench-net"
INTERNAL_TOKEN="air_bench_internal_token_2026"

start_variant() {
  local image="$1"
  shift
  docker rm -f air-rust-gateway >/dev/null 2>&1 || true
  docker run -d \
    --name air-rust-gateway \
    --network "$NET_NAME" \
    --memory=256m \
    --memory-swap=256m \
    --cpus=1 \
    --ulimit nofile=65536:65536 \
    -e AIR_INTERNAL_TOKEN="$INTERNAL_TOKEN" \
    -e AIR_MESH_TLS_CA=/run/air-tls/ca.crt \
    -e AIR_MESH_TLS_CERT=/run/air-tls/mesh-gateway.crt \
    -e AIR_MESH_TLS_KEY=/run/air-tls/mesh-gateway.key \
    -e AIR_TLS_CERT=/run/air-tls/gateway.crt \
    -e AIR_TLS_KEY=/run/air-tls/gateway.key \
    -e AIR_BACKEND_TLS_CA=/run/air-tls/ca.crt \
    -e AIR_STRICT_SNI_BINDING=false \
    -e AIR_DB_GRPC_ADDR=air-bench-control:9090 \
    -e AIR_BACKEND_HOST=air-pg-backend \
    -e AIR_GATEWAY_ADDR=0.0.0.0:5432 \
    -e AIR_GATEWAY_ADMIN_ADDR=127.0.0.1:8081 \
    -e AIR_POOL_MAX_BACKENDS=4 \
    -e AIR_MAX_AGGREGATE_BACKENDS=256 \
    -e AIR_MAX_CLIENT_CONNS=16384 \
    -e AIR_MAX_TENANT_CLIENT_CONNS=1000 \
    "$@" \
    -v "$CERTS_DIR:/run/air-tls:ro" \
    "$image" >/dev/null

  for i in $(seq 1 30); do
    if docker exec air-rust-gateway nc -z 127.0.0.1 8081 >/dev/null 2>&1; then
      return 0
    fi
    sleep 0.5
  done
  echo "Failed to start $image" >&2
  docker logs air-rust-gateway >&2
  return 1
}

run_bench() {
  docker run --rm \
    --network "$NET_NAME" \
    --ulimit nofile=65536:65536 \
    -v "$CERTS_DIR:/run/air-tls:ro" \
    -v "$OUT_DIR:/results" \
    -v /var/run/docker.sock:/var/run/docker.sock \
    air-gw-bench:bench \
    -host=air-rust-gateway \
    -port=5432 \
    -sni=gateway.air.local \
    -ca=/run/air-tls/ca.crt \
    -wrong-ca=/run/air-tls/wrong-ca.crt \
    -control-http="http://air-bench-control:8080" \
    -backend-host=air-pg-backend \
    -backend-port=5432 \
    -container=air-rust-gateway \
    "$@"
}

case "${1:-}" in
  start)
    shift
    start_variant "$@"
    ;;
  bench)
    shift
    run_bench "$@"
    ;;
  *)
    echo "Usage: $0 {start <image> [docker env args...]|bench [bench args...]}"
    exit 1
    ;;
esac
