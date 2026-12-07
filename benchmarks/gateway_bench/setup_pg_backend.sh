#!/usr/bin/env bash
set -euo pipefail

BENCH_DIR="$(cd "$(dirname "$0")" && pwd)"
CERTS_DIR="$BENCH_DIR/certs"
NUM_TENANTS="${NUM_TENANTS:-1000}"
PG_CONTAINER="air-pg-backend"
NET_NAME="air-bench-net"

docker network inspect "$NET_NAME" >/dev/null 2>&1 || docker network create "$NET_NAME" >/dev/null

if ! docker ps -q -f "name=^/${PG_CONTAINER}$" | grep -q .; then
  docker rm -f "$PG_CONTAINER" >/dev/null 2>&1 || true
  docker run -d \
    --name "$PG_CONTAINER" \
    --network "$NET_NAME" \
    --ulimit nofile=65536:65536 \
    -e POSTGRES_USER=postgres \
    -e POSTGRES_PASSWORD=air_bench_admin \
    -e POSTGRES_DB=postgres \
    -v "$CERTS_DIR:/run/air-tls:ro" \
    --entrypoint /bin/sh \
    postgres:17-alpine \
    -c 'mkdir -p /tmp/pg-tls && cp /run/air-tls/pg-backend.crt /run/air-tls/pg-backend.key /run/air-tls/ca.crt /tmp/pg-tls/ && chown -R postgres:postgres /tmp/pg-tls && chmod 600 /tmp/pg-tls/pg-backend.key && exec docker-entrypoint.sh postgres -c ssl=on -c ssl_cert_file=/tmp/pg-tls/pg-backend.crt -c ssl_key_file=/tmp/pg-tls/pg-backend.key -c ssl_ca_file=/tmp/pg-tls/ca.crt -c password_encryption=scram-sha-256 -c max_connections=1024 -c shared_buffers=256MB -c work_mem=2MB -c synchronous_commit=on -c listen_addresses=*'
fi

echo "Waiting for $PG_CONTAINER to become ready..."
for i in $(seq 1 30); do
  if docker exec "$PG_CONTAINER" pg_isready -U postgres >/dev/null 2>&1; then
    break
  fi
  sleep 1
done

# Enforce hostssl + scram-sha-256 on external connections, trust/scram on local
docker exec -i "$PG_CONTAINER" sh -c 'cat > /var/lib/postgresql/data/pg_hba.conf <<EOF
local   all             all                                     trust
hostssl all             all             0.0.0.0/0               scram-sha-256
hostssl all             all             ::/0                    scram-sha-256
EOF'
docker exec "$PG_CONTAINER" psql -U postgres -c "SELECT pg_reload_conf();" >/dev/null

# Check how many tenant_ databases already exist
EXISTING=$(docker exec "$PG_CONTAINER" psql -U postgres -tAc "SELECT count(*) FROM pg_database WHERE datname LIKE 'tenant_%';")
echo "Existing tenant databases: $EXISTING (target: $NUM_TENANTS)"

if [ "$EXISTING" -lt "$NUM_TENANTS" ]; then
  echo "Provisioning $NUM_TENANTS tenant roles and databases..."
  SQL_FILE="/tmp/air_create_tenants.sql"
  python3 - "$NUM_TENANTS" > "$SQL_FILE" <<'PY'
import sys
n = int(sys.argv[1])
for i in range(n):
    tid = f"tenant_{i:04d}"
    pw = f"air_pw_{i:04d}_secret"
    print(f"DO $$ BEGIN IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = '{tid}') THEN CREATE ROLE {tid} LOGIN PASSWORD '{pw}'; END IF; END $$;")
for i in range(n):
    tid = f"tenant_{i:04d}"
    print(f"SELECT 'CREATE DATABASE {tid} OWNER {tid}' WHERE NOT EXISTS (SELECT 1 FROM pg_database WHERE datname = '{tid}')\\gexec")
PY
  docker cp "$SQL_FILE" "$PG_CONTAINER:/tmp/air_create_tenants.sql"
  docker exec "$PG_CONTAINER" psql -U postgres -f /tmp/air_create_tenants.sql >/dev/null
  rm -f "$SQL_FILE"

  echo "Creating bench_writes table in $NUM_TENANTS tenant databases (parallel)..."
  python3 - "$NUM_TENANTS" "$PG_CONTAINER" <<'PY'
import subprocess, sys, concurrent.futures

n = int(sys.argv[1])
container = sys.argv[2]

def init_db(i):
    tid = f"tenant_{i:04d}"
    sql = (
        f"CREATE TABLE IF NOT EXISTS bench_writes ("
        f"id bigserial PRIMARY KEY, "
        f"op_id text UNIQUE NOT NULL, "
        f"tenant_id text NOT NULL, "
        f"payload text, "
        f"created_at timestamptz DEFAULT now()"
        f"); "
        f"CREATE INDEX IF NOT EXISTS idx_bench_writes_tenant_created ON bench_writes (tenant_id, created_at); "
        f"ALTER TABLE bench_writes OWNER TO {tid};"
    )
    subprocess.run(
        ["docker", "exec", container, "psql", "-U", "postgres", "-d", tid, "-c", sql],
        check=True, stdout=subprocess.DEVNULL, stderr=subprocess.PIPE
    )

with concurrent.futures.ThreadPoolExecutor(max_workers=16) as ex:
    list(ex.map(init_db, range(n)))
PY
fi

FINAL_COUNT=$(docker exec "$PG_CONTAINER" psql -U postgres -tAc "SELECT count(*) FROM pg_database WHERE datname LIKE 'tenant_%';")
echo "Provisioned $FINAL_COUNT tenant databases in $PG_CONTAINER."
