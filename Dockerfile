# syntax=docker/dockerfile:1.7

# Stage 1: Build air-server static Go binary
FROM golang:1.26-alpine AS go-builder
WORKDIR /src
COPY go.mod go.sum ./
RUN --mount=type=cache,target=/go/pkg/mod \
    go mod download
COPY cmd/ ./cmd/
COPY internal/ ./internal/
COPY migrations/ ./migrations/
RUN --mount=type=cache,target=/go/pkg/mod \
    --mount=type=cache,target=/root/.cache/go-build \
    CGO_ENABLED=0 GOOS=linux go build -trimpath -ldflags="-s -w" -o /out/air-server ./cmd/air-server

# Stage 2: Build patched PostgreSQL 17.12 (smgr_hook) + supautils + air_smgr on Alpine (musl)
FROM alpine:3.21 AS pg-builder
RUN apk add --no-cache \
    ca-certificates curl bzip2 patch git build-base pkgconf perl \
    bison flex readline-dev zlib-dev openssl-dev libxml2-dev \
    ossp-uuid-dev icu-dev linux-headers \
    && curl -fsSL --retry 5 --retry-all-errors https://ftp.postgresql.org/pub/source/v17.12/postgresql-17.12.tar.bz2 -o /tmp/pg17.tar.bz2 \
    && tar -xjf /tmp/pg17.tar.bz2 -C /tmp \
    && rm -f /tmp/pg17.tar.bz2

COPY patches/pg17-smgr-hook.patch /tmp/pg17-smgr-hook.patch
RUN patch -d /tmp/postgresql-17.12 -p1 < /tmp/pg17-smgr-hook.patch \
    && cd /tmp/postgresql-17.12 \
    && ./configure --prefix=/usr/lib/postgresql/17 --with-openssl --with-libxml --with-uuid=ossp \
    && make -j"$(nproc)" world-bin \
    && make install-world-bin \
    && rm -rf /tmp/postgresql-17.12

RUN git clone --depth 1 https://github.com/supabase/supautils.git /tmp/supautils \
    && make -C /tmp/supautils PG_CONFIG=/usr/lib/postgresql/17/bin/pg_config \
    && make -C /tmp/supautils PG_CONFIG=/usr/lib/postgresql/17/bin/pg_config install \
    && rm -rf /tmp/supautils

COPY extensions/air_smgr /tmp/air_smgr
RUN make -C /tmp/air_smgr PG_CONFIG=/usr/lib/postgresql/17/bin/pg_config clean \
    && make -C /tmp/air_smgr PG_CONFIG=/usr/lib/postgresql/17/bin/pg_config \
    && make -C /tmp/air_smgr PG_CONFIG=/usr/lib/postgresql/17/bin/pg_config install \
    && rm -rf /tmp/air_smgr

# Strip debug symbols and remove build-only headers/docs/static archives from PG17 install
RUN rm -rf /usr/lib/postgresql/17/include \
    /usr/lib/postgresql/17/share/doc \
    /usr/lib/postgresql/17/share/man \
    /usr/lib/postgresql/17/lib/pgxs \
    && find /usr/lib/postgresql/17/lib -name '*.a' -delete \
    && find /usr/lib/postgresql/17/bin /usr/lib/postgresql/17/lib -type f -exec strip --strip-unneeded {} + 2>/dev/null || true

# Stage 3: Minimal Alpine runtime with patched PostgreSQL 17 + supautils + air_smgr (~90-110 MB)
FROM alpine:3.21
RUN apk add --no-cache \
    ca-certificates zstd su-exec tzdata \
    readline zlib libcrypto3 libssl3 libxml2 ossp-uuid icu-libs \
    && addgroup -S -g 70 postgres \
    && adduser -S -D -H -u 70 -G postgres postgres \
    && mkdir -p /var/lib/air /run/postgresql \
    && chown -R postgres:postgres /var/lib/air /run/postgresql \
    && chmod 0755 /var/lib/air

COPY --from=pg-builder /usr/lib/postgresql/17 /usr/lib/postgresql/17
COPY --from=go-builder /out/air-server /usr/local/bin/air-server
COPY scripts/air-entrypoint.sh /usr/local/bin/air-entrypoint.sh
RUN chmod +x /usr/local/bin/air-entrypoint.sh
COPY migrations/ /app/migrations/

WORKDIR /app
ENV AIR_DATA_DIR=/var/lib/air \
    AIR_PG_BIN_DIR=/usr/lib/postgresql/17/bin \
    PATH="/usr/lib/postgresql/17/bin:${PATH}"

EXPOSE 9090
ENTRYPOINT ["/usr/local/bin/air-entrypoint.sh"]
