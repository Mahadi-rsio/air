# syntax=docker/dockerfile:1.7

# Stage 1: Build standalone static Go air-gateway binary
FROM golang:1.26-alpine AS builder
WORKDIR /src
COPY go.mod go.sum ./
RUN --mount=type=cache,target=/go/pkg/mod \
    go mod download
COPY cmd/ ./cmd/
COPY internal/ ./internal/
RUN --mount=type=cache,target=/go/pkg/mod \
    --mount=type=cache,target=/root/.cache/go-build \
    CGO_ENABLED=0 GOOS=linux go build -trimpath -ldflags="-s -w" -o /out-air-gateway ./cmd/air-gateway

# Stage 2: Minimal Alpine runtime image for air-gateway (~25 MB)
FROM alpine:3.21
RUN apk add --no-cache ca-certificates \
    && adduser -S -D -H -u 10001 airgw \
    && mkdir -p /var/lib/air-gateway/metering \
    && chown -R airgw /var/lib/air-gateway

COPY --from=builder /out-air-gateway /usr/local/bin/air-gateway

USER airgw
ENV AIR_GATEWAY_ADDR=0.0.0.0:5432 \
    AIR_GATEWAY_ADMIN_ADDR=127.0.0.1:8081 \
    AIR_POOL_MODE=true

EXPOSE 5432 8081
ENTRYPOINT ["/usr/local/bin/air-gateway"]
