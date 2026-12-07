# syntax=docker/dockerfile:1.7

FROM rust:1-alpine AS builder
RUN apk add --no-cache musl-dev protobuf-dev protoc
WORKDIR /src
COPY proto/ ./proto/
COPY gateway/rust/ ./gateway/rust/
WORKDIR /src/gateway/rust
ARG CARGO_FEATURES=""
RUN --mount=type=cache,target=/usr/local/cargo/registry \
    --mount=type=cache,target=/src/gateway/rust/target \
    if [ -n "$CARGO_FEATURES" ]; then \
      cargo build --release --features "$CARGO_FEATURES"; \
    else \
      cargo build --release; \
    fi && cp target/release/air-rust-gateway /out-air-rust-gateway

FROM alpine:3.21
RUN apk add --no-cache ca-certificates \
    && adduser -S -D -H -u 10001 airgw \
    && mkdir -p /var/lib/air-gateway/metering \
    && chown -R airgw /var/lib/air-gateway
COPY --from=builder /out-air-rust-gateway /usr/local/bin/air-rust-gateway
USER airgw
EXPOSE 5432 8081
ENTRYPOINT ["/usr/local/bin/air-rust-gateway"]
