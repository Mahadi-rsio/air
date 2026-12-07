#!/usr/bin/env bash
set -euo pipefail

OUT_DIR="${1:-$(cd "$(dirname "$0")" && pwd)/certs}"
mkdir -p "$OUT_DIR"

# 1. Local Root CA
openssl req -x509 -newkey rsa:2048 -nodes -days 30 \
  -keyout "$OUT_DIR/ca.key" \
  -out "$OUT_DIR/ca.crt" \
  -subj "/CN=air-local-ca" 2>/dev/null

# Also generate a second "wrong" CA for negative TLS tests
openssl req -x509 -newkey rsa:2048 -nodes -days 30 \
  -keyout "$OUT_DIR/wrong-ca.key" \
  -out "$OUT_DIR/wrong-ca.crt" \
  -subj "/CN=air-wrong-ca" 2>/dev/null

issue_cert() {
  local name="$1"
  local cn="$2"
  local san="$3"
  local eku="$4"

  cat > "$OUT_DIR/${name}.ext" <<EOF
basicConstraints=CA:FALSE
keyUsage=digitalSignature,keyEncipherment
extendedKeyUsage=${eku}
subjectAltName=${san}
EOF

  openssl req -newkey ec -pkeyopt ec_paramgen_curve:prime256v1 -nodes \
    -keyout "$OUT_DIR/${name}.key" \
    -out "$OUT_DIR/${name}.csr" \
    -subj "/CN=${cn}" 2>/dev/null

  openssl x509 -req -in "$OUT_DIR/${name}.csr" \
    -CA "$OUT_DIR/ca.crt" -CAkey "$OUT_DIR/ca.key" -CAcreateserial \
    -out "$OUT_DIR/${name}.crt" -days 30 \
    -extfile "$OUT_DIR/${name}.ext" 2>/dev/null

  rm -f "$OUT_DIR/${name}.csr" "$OUT_DIR/${name}.ext"
}

# 2. Gateway public TLS cert (ECDSA P-256 for fast handshakes and low memory)
issue_cert "gateway" "gateway.air.local" \
  "DNS:gateway.air.local,DNS:*.air.local,DNS:air-gateway,DNS:air-pgbouncer-gateway,DNS:air-rust-gateway,DNS:localhost,IP:127.0.0.1" \
  "serverAuth"

# 3. PostgreSQL backend TLS cert
issue_cert "pg-backend" "air-pg-backend" \
  "DNS:air-pg-backend,DNS:localhost,IP:127.0.0.1" \
  "serverAuth"

# 4. Mesh mTLS certs (serverAuth + clientAuth)
issue_cert "mesh-server" "air-server" \
  "DNS:air-server,DNS:air-bench-control,DNS:localhost,IP:127.0.0.1" \
  "serverAuth,clientAuth"

issue_cert "mesh-gateway" "air-gateway" \
  "DNS:air-gateway,DNS:air-pgbouncer-gateway,DNS:air-rust-gateway,DNS:localhost,IP:127.0.0.1" \
  "serverAuth,clientAuth"

chmod 644 "$OUT_DIR"/*.crt
chmod 600 "$OUT_DIR"/*.key
# Postgres container runs as uid 70 (postgres) in alpine; make pg-backend.key readable for container bind mount
chmod 644 "$OUT_DIR/pg-backend.key" "$OUT_DIR/gateway.key" "$OUT_DIR/mesh-gateway.key" "$OUT_DIR/mesh-server.key"

echo "Generated certificates in $OUT_DIR"
