#!/bin/sh
set -eu

RUN_DIR="${AIR_PGBOUNCER_RUN_DIR:-/var/run/air-pgbouncer}"
mkdir -p "$RUN_DIR"

# Start Go AIR adapter in the background (syncs Control Plane routes, serves auth_query unix socket, handles RELOAD/KILL)
/usr/local/bin/air-pgbouncer-adapter \
  -grpc-addr "${AIR_DB_GRPC_ADDR:-air-bench-control:9090}" \
  -admin-http "${AIR_GATEWAY_ADMIN_ADDR:-127.0.0.1:8081}" \
  -backend-host "${AIR_BACKEND_HOST:-air-pg-backend}" \
  -run-dir "$RUN_DIR" \
  -pgb-port "${AIR_PGBOUNCER_PORT:-5432}" \
  -pool-size "${AIR_POOL_MAX_BACKENDS:-4}" \
  -max-db-conns "${AIR_MAX_DB_CONNECTIONS:-8}" &
ADAPTER_PID=$!

# Wait for initial databases.ini and auth_query unix socket
i=0
while [ ! -S "$RUN_DIR/.s.PGSQL.6433" ] || [ ! -f "$RUN_DIR/databases.ini" ]; do
  i=$((i + 1))
  if [ "$i" -gt 60 ]; then
    echo "Timed out waiting for air-pgbouncer-adapter to initialize" >&2
    exit 1
  fi
  sleep 0.25
done

# Generate pgbouncer.ini
cat > "$RUN_DIR/pgbouncer.ini" <<EOF
[databases]
%include $RUN_DIR/databases.ini

[pgbouncer]
listen_addr = 0.0.0.0
listen_port = ${AIR_PGBOUNCER_PORT:-5432}
unix_socket_dir = $RUN_DIR
pool_mode = ${AIR_PGB_POOL_MODE:-transaction}
max_client_conn = ${AIR_MAX_CLIENT_CONNS:-16384}
default_pool_size = ${AIR_POOL_MAX_BACKENDS:-4}
min_pool_size = 0
reserve_pool_size = ${AIR_RESERVE_POOL_SIZE:-2}
reserve_pool_timeout = 2
max_db_connections = ${AIR_MAX_DB_CONNECTIONS:-8}
max_user_connections = ${AIR_MAX_USER_CLIENT_CONNS:-1000}
server_idle_timeout = ${AIR_POOL_IDLE_TIMEOUT:-30}
server_reset_query = DISCARD ALL
server_check_delay = 30
max_prepared_statements = ${AIR_PGB_MAX_PREPARED:-100}
pkt_buf = ${AIR_PGB_PKT_BUF:-4096}
sbuf_loopcnt = 5
ignore_startup_parameters = extra_float_digits,options

client_tls_sslmode = require
client_tls_cert_file = ${AIR_TLS_CERT:-/run/air-tls/public.crt}
client_tls_key_file = ${AIR_TLS_KEY:-/run/air-tls/public.key}
client_tls_protocols = secure

server_tls_sslmode = ${AIR_SERVER_TLS_SSLMODE:-verify-full}
server_tls_ca_file = ${AIR_MESH_TLS_CA:-/run/air-tls/ca.crt}

auth_type = hba
auth_hba_file = /etc/pgbouncer/hba.conf
auth_query = SELECT usename, passwd FROM air_auth(\$1)
auth_dbname = air_auth
auth_user = air_auth_user
admin_users = pgbouncer

log_connections = 0
log_disconnections = 0
log_pooler_errors = 1
stats_period = 60
EOF

# Forward termination signals cleanly
trap 'kill -TERM $ADAPTER_PID 2>/dev/null || true; exit 0' TERM INT

exec /usr/bin/pgbouncer "$RUN_DIR/pgbouncer.ini"
