# syntax=docker/dockerfile:1.7

FROM golang:1.26-alpine AS builder
WORKDIR /src
COPY go.mod go.sum ./
RUN --mount=type=cache,target=/go/pkg/mod \
    go mod download
COPY cmd/ ./cmd/
COPY internal/ ./internal/
RUN --mount=type=cache,target=/go/pkg/mod \
    --mount=type=cache,target=/root/.cache/go-build \
    CGO_ENABLED=0 GOOS=linux go build -trimpath -ldflags="-s -w" -o /out-air-pgbouncer-adapter ./cmd/air-pgbouncer-adapter

FROM alpine:3.21
RUN apk add --no-cache pgbouncer ca-certificates \
    && adduser -S -D -H -u 10001 airgw \
    && mkdir -p /var/run/air-pgbouncer /etc/pgbouncer \
    && chown -R airgw /var/run/air-pgbouncer /etc/pgbouncer

COPY --from=builder /out-air-pgbouncer-adapter /usr/local/bin/air-pgbouncer-adapter
COPY gateway/pgbouncer/hba.conf /etc/pgbouncer/hba.conf
COPY gateway/pgbouncer/entrypoint.sh /usr/local/bin/entrypoint.sh
RUN chmod +x /usr/local/bin/entrypoint.sh

USER airgw
ENV GOMEMLIMIT=20MiB \
    GOGC=50 \
    AIR_PGBOUNCER_RUN_DIR=/var/run/air-pgbouncer \
    AIR_GATEWAY_ADMIN_ADDR=127.0.0.1:8081

EXPOSE 5432 8081
ENTRYPOINT ["/usr/local/bin/entrypoint.sh"]
