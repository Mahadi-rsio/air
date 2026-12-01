#!/bin/sh
set -eu

STATE_DIR="${AUTOSCALER_STATE_DIR:-/var/lib/air-autoscaler}"
mkdir -p "$STATE_DIR"

if [ "$(id -u)" = "0" ]; then
  chown -R airauto "$STATE_DIR"
  if command -v su-exec >/dev/null 2>&1; then
    exec su-exec airauto /usr/local/bin/air-autoscaler "$@"
  fi
  exec gosu airauto /usr/local/bin/air-autoscaler "$@"
fi

exec /usr/local/bin/air-autoscaler "$@"
