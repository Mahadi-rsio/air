# AIR 256 MiB PostgreSQL TLS Gateway Capacity Report

- **Branch**: `feat/pgbouncer-gateway-prototype` (base commit `2183a7590148db52e1423c554f466008980f28fe`)
- **Manifest**: [manifest.json](file:///home/antigravity/Mahadi-rsio/air/benchmarks/gateway_bench/manifest.json)
- **Raw Metrics**: `benchmarks/gateway_bench/results/*.json`
- **Profiles**: `benchmarks/gateway_bench/profiles/*`

## 1. Environment & Topology

- **Gateway Container Limits**: `256 MiB` (`268435456` bytes hard cgroup v2 `memory.max` & `memory.swap.max`), `1` CPU, `nofile=65536`.
- **PostgreSQL Backend**: `postgres:17-alpine` (`max_connections=1024`, `shared_buffers=256MB`, `ssl=on`, `password_encryption=scram-sha-256`), **1,000 actual tenant databases** (`tenant_0000`–`tenant_0999`) with per-tenant SCRAM-SHA-256 roles and indexed `bench_writes` tables.
- **Control Plane**: `air-bench-control` implementing `AirDBControl` gRPC (`ListDatabases`, `WatchTenantChanges`, `GetTenantRoute`, `WakeTenant`, `BatchTouchActivity`) over **mesh mTLS (TLS 1.3)** and `x-air-internal-token`.
- **TLS Policy**: Client -> Gateway requires `sslmode=verify-full` (ECDSA P-256 cert signed by local CA); Gateway -> PostgreSQL uses `sslmode=verify-full`.
- **Note on Fly.io Validation**: All local correctness and capacity benchmarks completed. Fly.io validation was not executed because `flyctl` is not installed/authorized in this sandbox VM.

## 2. Correctness Verification (17/17 Passed on All Three Gateways)

All three gateways (`air-gateway`, `air-pgbouncer-gateway`, `air-rust-gateway`) passed all 17 correctness checks:
- `sslmode=verify-full` + SCRAM-SHA-256 login
- Rejection of plaintext (`sslmode=disable`), wrong CA, hostname mismatch, invalid credentials, and cross-tenant access (`user=tenant_0000`, `database=tenant_0001`)
- Transaction `COMMIT`, `ROLLBACK`, division-by-zero error + recovery/reuse, `CancelRequest` + reuse, abrupt TCP disconnect mid-transaction, backend row reconciliation (`commit=1, rb=0, err=0, disc=0`)
- Tenant lifecycle transitions via `WatchTenantChanges` + `GetTenantRoute` / `WakeTenant`: `LOCKED` rejected, re-activated accepted, `SUSPENDED` wakes on connect

### Session Feature Support Matrix (Transaction Pooling)

| Feature | `air-pgbouncer-gateway` | `air-rust-gateway` | Notes |
| :--- | :--- | :--- | :--- |
| Extended Query Prepared Statements | Supported (`max_prepared_statements=100`) | Supported (per-backend `prepared` cache) | Deduplicates `Parse` to avoid `42P05` on pooled backends |
| `SET LOCAL` (transaction-scoped) | Supported | Supported | Scoped to attached backend transaction |
| Session `SET` / `DISCARD ALL` | Reset on return (`DISCARD ALL`) | Not persisted across transactions | Session settings do not persist across `ReadyForQuery('I')` |
| Temporary Tables | Single-transaction only | Single-transaction only | Multi-transaction temp tables unsafe in tx pooling |
| `LISTEN` / `NOTIFY` | Single-transaction only | Single-transaction only | Async cross-tx `LISTEN` unsupported in tx pooling |

## 3. Comparison Table (256 MiB, 1 CPU, 1,000 Tenant Databases)

| Metric | Baseline `air-gateway` (Go) | `air-pgbouncer-gateway` (PgBouncer 1.23.1 + Go) | `air-rust-gateway` (Tokio + `rustls` + `tonic`) |
| :--- | :--- | :--- | :--- |
| **Max Idle TLS Clients (before OOM)** | ~9,500–9,999 (OOM at 10,000) | 8,597 (OOM) | **11,428** (10,807 musl / 11,428 mimalloc) |
| **10,000 Idle TLS Clients** | **FAIL** (OOMKilled, `256.03 MiB` peak) | **FAIL** (OOMKilled at 8,597) | **Established 10,000/10,000** (`235.93 MiB` / `239.30 MiB` peak, 0 drops) |
| **Sustainable Idle Clients (>=20% headroom, <=204.8 MiB)** | **~6,500** (8k = `228.3 MiB`) | **~6,000** (8k = `245.4 MiB`) | **8,000** (`187.84 MiB` / `191.44 MiB` peak, 25.2% headroom) |
| **Memory per Added TLS Client** | ~25.2–28.4 KiB/client | ~30.1 KiB/client | **~23.2–23.9 KiB/client** (`~18.7 KiB` anon + `~4.5 KiB` slab) |
| **Sustained Login Churn (100/s offered)** | 67.0 logins/s (p99 `7,362 ms`) | 22.3 logins/s (p99 `7,099 ms`) | **79.0 logins/s** (p99 `5,824 ms`) |
| **Writes @ 4k clients, 100 offered TPS (1k DBs)** | 1.25 TPS (25 ok, p99 `4,579 ms`, `207.3 MiB` peak) | 13.8 TPS (276 ok, p99 `4,858 ms`, `226.9 MiB` peak) | **33.0 TPS** (660 ok, p99 `4,835 ms`, `128.0 MiB` peak) |
| **Writes @ 10k clients, 100 offered TPS (1k DBs)** | N/A (OOM at 10k) | N/A (OOM at 8,597) | 28.0 TPS (560 ok, p99 `4,629 ms`, `255.9 MiB` peak) |
| **Writes @ 1k offered TPS (1k DBs)** | N/A | 0.75 TPS (OOM `256 MiB`) | 0.05 TPS (OOM `256.1 MiB` at 10k) |
| **1,000-Tenant Synchronized Burst** | 288 / 1,000 committed (`5,324 ms`) | **1,000 / 1,000** (`8,014 ms`, `111.3 MiB`) | **1,000 / 1,000** (`11,702 ms`, `50.1 MiB`) |
| **Noisy-Neighbor Fairness (100 normal + 1 burst)** | 0 / 8,065 ok | 9,860 ok (0 fail, p99 `148.6 ms`) | **9,951 ok** (0 fail, p99 **`46.6 ms`**) |

## 4. Profiling & Bottleneck Analysis

1. **PgBouncer + Go Adapter (`pgbouncer_smaps_churn.txt`, `pgbouncer_adapter_heap.pb.gz`, `pgbouncer_adapter_cpu.pb.gz`)**:
   - The Go adapter (`air-pgbouncer-adapter`) is lightweight: `2.72 MiB` live Go heap (`1.63 MiB` at 4k) and `1.40%` CPU during 50 logins/s churn.
   - `pgbouncer` (C + OpenSSL 3.3.7) consumes **`~30.1 KiB` per authenticated TLS client** (`208 MiB` `anon` + `34 MiB` `slab` at 8,000 clients = `245.4 MiB`), hitting the 256 MiB OOM limit at `8,597` clients.
   - During login churn and 1,000-tenant writes, PgBouncer's single-threaded event loop + `auth_query` + OpenSSL TLS handshakes saturates at `22.3 logins/s` and `13.8 write TPS`.
2. **Rust Alternative (`air-rust-gateway`, `rust_smaps_4k.txt`)**:
   - At 4,000 idle TLS clients, process PSS is `44.5 MiB` (`41.0 MiB` `Pss_Anon`, `3.5 MiB` `Pss_File`) plus `17.1 MiB` kernel `slab`.
   - At 10,000 idle TLS clients, `air-rust-gateway` holds all 10,000 sessions (`235.93 MiB` current, `239.30 MiB` peak, `0` drops), with `189.58 MiB` `anon` (`~18.7 KiB/client`) and `45.33 MiB` kernel `slab` (`~4.5 KiB/client`).
   - Adding `mimalloc` + `max_fragment_size = 4096` + 8 KiB socket buffer caps raised the OOM ceiling from `10,807` to `11,428` clients, because `rustls::ServerConnection`'s internal `MessageDeframer` still retains ~18 KiB/connection of `anon` memory.
   - Under 1,000-tenant writes on 1 CPU with a single PG instance (`max_connections=1024`), capping `AIR_MAX_AGGREGATE_BACKENDS=256` causes LRU backend eviction and TLS+SCRAM re-handshake storms across the 1,000 databases, limiting write throughput to `28–33 TPS` on 1 CPU.

## 5. Conclusions

1. **Can one 256 MiB gateway sustain 10,000 idle TLS sessions?**
   - **Baseline `air-gateway` (Go)** and **PgBouncer 1.23.1 + OpenSSL 3.3.7**: **No.** Both OOM-kill before 10,000 (`8,597` for PgBouncer, `<10,000` for Go).
   - **`air-rust-gateway` (Tokio + `rustls`)**: **Yes for holding 10,000 established TLS sessions** (`235.93 MiB` current / `239.30 MiB` peak, 0 disconnects, max `11,428`), **but it falls short of the 20% headroom criterion** (`<= 204.8 MiB`, achieving 6.5% headroom at 10k and 25.2% headroom at 8,000).
2. **Can it sustain 10,000 connections while serving writes to 1,000 tenant databases?**
   - **No.** At 10,000 connected clients (`236–240 MiB`), opening backend TLS connections and query buffers pushes peak memory to `256 MiB` (OOM), and `1,000`-database LRU backend thrashing on 1 CPU limits sustained writes to `28–33 TPS` (well below the 100 / 1,000 / 5,000 TPS tiers and 250 ms p99 target).
3. **What is the first measured bottleneck, and what change would address it?**
   - **First measured bottleneck (Idle capacity)**: **Per-connection TLS state memory** (`~26 KiB` in OpenSSL `SSL*` for PgBouncer; `~18.7 KiB` in `rustls::ServerConnection` `MessageDeframer` for Rust) plus **`~4.5 KiB/conn` kernel TCP `slab`**.
   - **First measured bottleneck (1,000-tenant writes)**: **Backend TLS+SCRAM connection thrashing on 1 CPU** when `max_aggregate_backends < num_active_tenants`, combined with zero memory headroom at 10k clients.
   - **Changes that would address it**:
     1. **TLS memory**: Drop/shrink `rustls` `MessageDeframer` / `ChunkVecBuffer` on idle connections (or use a custom TLS state machine / kTLS / session-state-only idle parking) to cut `anon` from `18.7 KiB` to `<6 KiB/client`, bringing 10,000 idle TLS sessions to `~110–130 MiB` (>45% headroom).
     2. **1,000-tenant writes**: Use a shared multiplexed backend transport or Unix-socket/non-TLS loopback/mesh connection pooler to `air-server` (or raise `max_connections` / shard across backend PG cells) to eliminate per-query TLS+SCRAM backend handshakes, and scale gateway memory to `512 MiB` / `2+ vCPUs` for 1,000-tenant active write workloads.
