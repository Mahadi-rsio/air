#!/usr/bin/env bash
set -euo pipefail

BENCH_DIR="$(cd "$(dirname "$0")" && pwd)"
CERTS_DIR="$BENCH_DIR/certs"
RESULTS_DIR="$BENCH_DIR/results"
mkdir -p "$RESULTS_DIR"

NET_NAME="air-bench-net"
INTERNAL_TOKEN="air_bench_internal_token_2026"

start_control() {
  docker rm -f air-bench-control >/dev/null 2>&1 || true
  docker run -d \
    --name air-bench-control \
    --network "$NET_NAME" \
    -e AIR_INTERNAL_TOKEN="$INTERNAL_TOKEN" \
    -e AIR_MESH_TLS_CA=/run/air-tls/ca.crt \
    -e AIR_MESH_TLS_CERT=/run/air-tls/mesh-server.crt \
    -e AIR_MESH_TLS_KEY=/run/air-tls/mesh-server.key \
    -e AIR_GRPC_ADDR=0.0.0.0:9090 \
    -e AIR_HTTP_ADDR=0.0.0.0:8080 \
    -e AIR_BACKEND_HOST=air-pg-backend \
    -v "$CERTS_DIR:/run/air-tls:ro" \
    air-bench-control:bench \
    -num-tenants=1000 -pg-host=air-pg-backend -pg-port=5432 >/dev/null

  for i in $(seq 1 20); do
    if docker exec air-bench-control wget -qO- http://127.0.0.1:8080/healthz >/dev/null 2>&1; then
      echo "[control] air-bench-control ready"
      return 0
    fi
    sleep 0.5
  done
  echo "[control] failed to become ready" >&2
  docker logs air-bench-control
  return 1
}

start_pgbouncer_gateway() {
  docker rm -f air-pgbouncer-gateway >/dev/null 2>&1 || true
  docker run -d \
    --name air-pgbouncer-gateway \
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
    -e AIR_DB_GRPC_ADDR=air-bench-control:9090 \
    -e AIR_BACKEND_HOST=air-pg-backend \
    -e AIR_POOL_MAX_BACKENDS=4 \
    -e AIR_MAX_DB_CONNECTIONS=8 \
    -e AIR_MAX_CLIENT_CONNS=16384 \
    -e AIR_MAX_USER_CLIENT_CONNS=1000 \
    -e AIR_SERVER_TLS_SSLMODE=verify-full \
    -e GOMEMLIMIT=20MiB \
    -e GOGC=50 \
    -v "$CERTS_DIR:/run/air-tls:ro" \
    air-pgbouncer-gateway:bench >/dev/null

  for i in $(seq 1 30); do
    if docker exec air-pgbouncer-gateway wget -qO- http://127.0.0.1:8081/healthz >/dev/null 2>&1; then
      echo "[gw] air-pgbouncer-gateway ready (256 MiB, 1 CPU, nofile=65536)"
      return 0
    fi
    sleep 0.5
  done
  echo "[gw] air-pgbouncer-gateway failed to become ready" >&2
  docker logs air-pgbouncer-gateway
  return 1
}

start_go_gateway() {
  docker rm -f air-gateway >/dev/null 2>&1 || true
  docker run -d \
    --name air-gateway \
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
    -e AIR_DB_GRPC_ADDR=air-bench-control:9090 \
    -e AIR_BACKEND_HOST=air-pg-backend \
    -e AIR_READ_ENGINE_PORT=0 \
    -e AIR_GATEWAY_ADDR=0.0.0.0:5432 \
    -e AIR_GATEWAY_ADMIN_ADDR=127.0.0.1:8081 \
    -e AIR_POOL_MODE=true \
    -e AIR_REQUIRE_TLS=true \
    -e AIR_STRICT_SNI_BINDING=false \
    -e AIR_POOL_MAX_BACKENDS=4 \
    -e AIR_MAX_AGGREGATE_BACKENDS=512 \
    -e AIR_MAX_CLIENT_CONNS=16384 \
    -e AIR_MAX_TENANT_CLIENT_CONNS=1000 \
    -e AIR_BILLING_ENABLED=false \
    -e AIR_WRITE_BUFFER_GLOBAL_MAX=16777216 \
    -e AIR_WRITE_QUEUE_MAX_BYTES=16777216 \
    -e AIR_WRITE_BUFFER_SESSION_MAX=2097152 \
    -e GOMEMLIMIT=200MiB \
    -e GOGC=100 \
    -v "$CERTS_DIR:/run/air-tls:ro" \
    air-gateway:bench >/dev/null

  for i in $(seq 1 30); do
    if docker exec air-gateway nc -z 127.0.0.1 8081 >/dev/null 2>&1; then
      echo "[gw] air-gateway ready (256 MiB, 1 CPU, nofile=65536)"
      return 0
    fi
    sleep 0.5
  done
  echo "[gw] air-gateway failed to become ready" >&2
  docker logs air-gateway
  return 1
}

start_rust_gateway() {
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
    -v "$CERTS_DIR:/run/air-tls:ro" \
    air-rust-gateway:bench >/dev/null

  for i in $(seq 1 30); do
    if docker exec air-rust-gateway nc -z 127.0.0.1 8081 >/dev/null 2>&1; then
      echo "[gw] air-rust-gateway ready (256 MiB, 1 CPU, nofile=65536)"
      return 0
    fi
    sleep 0.5
  done
  echo "[gw] air-rust-gateway failed to become ready" >&2
  docker logs air-rust-gateway
  return 1
}

run_bench() {
  local gw_host="$1"
  shift
  docker run --rm \
    --network "$NET_NAME" \
    --ulimit nofile=65536:65536 \
    -v "$CERTS_DIR:/run/air-tls:ro" \
    -v "$RESULTS_DIR:/results" \
    -v /var/run/docker.sock:/var/run/docker.sock \
    air-gw-bench:bench \
    -host="$gw_host" \
    -port=5432 \
    -sni=gateway.air.local \
    -ca=/run/air-tls/ca.crt \
    -wrong-ca=/run/air-tls/wrong-ca.crt \
    -control-http="http://air-bench-control:8080" \
    -backend-host=air-pg-backend \
    -backend-port=5432 \
    -container="$gw_host" \
    "$@"
}

case "${1:-}" in
  start-control)
    start_control
    ;;
  start-pgbouncer)
    start_pgbouncer_gateway
    ;;
  start-go)
    start_go_gateway
    ;;
  start-rust)
    start_rust_gateway
    ;;
  bench)
    shift
    run_bench "$@"
    ;;
  *)
    echo "Usage: $0 {start-control|start-pgbouncer|start-go|start-rust|bench <gw_host> [args...]}"
    exit 1
    ;;
esac
