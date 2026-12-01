#!/bin/sh
set -eu

DATA_DIR="${AIR_DATA_DIR:-/var/lib/air-pageserver}"
mkdir -p "$DATA_DIR/ps_layers" "$DATA_DIR/ps_cache"

if [ "$(id -u)" = "0" ]; then
  chown -R airps "$DATA_DIR"
  if command -v su-exec >/dev/null 2>&1; then
    exec su-exec airps /usr/local/bin/air-pageserver "$@"
  fi
  exec gosu airps /usr/local/bin/air-pageserver "$@"
fi

exec /usr/local/bin/air-pageserver "$@"
