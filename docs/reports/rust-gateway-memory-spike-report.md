# AIR Rust PostgreSQL Gateway: Heap Attribution, Unbuffered TLS Spike, and 1,000-Tenant Write Bottleneck Report

**Date:** 2026-12-07  
**Branch:** `feat/rust-gateway-memory-spike` (base commit `347a732`)  
**Scope:** Follow-up to [`docs/reports/rust-gateway-memory-research.md`](rust-gateway-memory-research.md) covering Task 0 (report reconciliation), Task 1 (DHAT heap attribution, pre-query buffer growth, ramp-down hysteresis, `set_buffer_limit`), Task 2 (`UnbufferedServerConnection` + shared `BufferPool` spike, `compact-idle`, `no-sockbuf-cap`, kTLS check), and Task 3 (1,000-tenant write bottleneck diagnosis, option evaluation, and 1:1 PostgreSQL row reconciliation).  
**Production Code Impact:** **None.** Every prototype change is gated behind opt-in Cargo feature flags in `gateway/rust/Cargo.toml` (`default = []`); `cargo build --release` builds the untouched default production path.

### Evidence Labels
Every quantitative claim in this report is labeled:
- **`[A]`** — Measured directly on AIR in this investigation, with command and raw artifact path under `benchmarks/gateway_bench/results/spike/`.
- **`[P]`** — Published documentation or specification, with direct URL and version.
- **`[E]`** — Estimate or inference, with explicit reasoning.

---

## Executive Summary & Acceptance Criteria Verdict

| Acceptance Criterion | Target | Measured Result `[A]` | Verdict |
|---|---|---|---|
| **10,000 verified TLS sessions (`sslmode=verify-full`, SCRAM-SHA-256) in 256 MiB cgroup** | `memory.peak <= 204.8 MiB` (80% of 256 MiB), 0 auth/probe failures | **`unbuffered-tls`:** `171.59 MiB` current / **`175.30 MiB` peak** (`15.97 KiB/client` gross; `10.91 KiB/client` `anon` slope + `4.66 KiB/client` `slab` slope), `0` failures (`task2_unbuf_idle.json`). **`unbuf-nocap`:** `170.75 MiB` current / **`174.64 MiB` peak** (`task2_unbuf_nocap_idle.json`). | **PASS** (`29.5–30.2 MiB` headroom below 204.8 MiB; `80.7–81.4 MiB` below OOM) |
| **1–1.5 KiB incremental memory per idle TLS connection (all-in)** | `1.0–1.5 KiB/conn` | **`15.77 KiB/conn`** (`10.91 KiB` `anon` + `4.66 KiB` kernel `slab` + `~0.20 KiB` other) (`task2_unbuf_idle.json`). Kernel slab alone is **`4.64–4.66 KiB/conn`**, making 1–1.5 KiB all-in physically impossible on Linux 6.18. | **FAIL (infeasible all-in)** |
| **Concurrent writes across 1,000 tenant DBs with 10,000 connected TLS clients** | `>= 100 TPS`, `p99 < 250 ms`, 1:1 PG reconciliation | **Warm `AGG=1000` (TLS backend, `rate=120`):** **`123.52 TPS`**, `p50=5.63 ms`, **`p99=24.98 ms`**, `3,088/3,088` committed (`0` failed), **`981` distinct writing tenant DBs**, `16.25%` gateway CPU, exact `3,088 == 3,088` PG row reconciliation (`task3_writes_10k_agg1000_warm.json`). **Cold-start `AGG=1000` (0 -> 1,000 backends during 25s window):** `67.48 TPS` (`p99=4,402.5 ms`) with TLS backend (`task3_writes_10k_agg1000.json`); `87.68 TPS` (`p99=3,206.7 ms`) with plaintext backend (`task3_writes_10k_plainbe_agg1000.json`). | **PASS at steady state** (`AGG=1000`, warm pool); **FAIL during cold-start storm** (`WriteGovernor` holds 32 slots across `342–487 ms` cold PG backend opens) |

### Two Surprising Root-Cause Discoveries `[A]`
1. **The previous report's `[E]` attribution was inverted:** The earlier report estimated `~16 KiB/conn` in `rustls` `MessageDeframer` buffers. DHAT live-heap profiling at 4,000 idle TLS clients (`dhat-heap-4k.json`) plus `std::mem::size_of_val` proved that **`59.8%` (`11,648 B/conn`) of process heap was the unsplit `handle_client` Tokio task future** (inlining both TLS and plaintext `serve_authenticated`, `ScramServer`, and `tonic` gRPC futures), while `rustls` `MessageDeframer` held only **`4,096 B/conn` (`21.0%`)** after small SCRAM auth packets.
2. **`WriteGovernor` amplifies backend pool thrashing:** Even when `AIR_MAX_AGGREGATE_BACKENDS=1000` eliminates pool evictions (`0` evictions), `WriteGovernor` (`AIR_WRITE_MAX_GLOBAL=32`) holds a global write slot *while* a cold PostgreSQL backend connection is being opened (`487 ms` with TLS, `342 ms` plaintext), mathematically capping cold-start throughput at `32 / 0.487 s ≈ 65.7 TPS` (measured: `67.48 TPS`) and triggering `4,480–13,285` write rejections.

---

## Test Environment & Reproducibility `[A]`

All measurements were executed on the same Linux VM and Docker cgroup v2 harness (`benchmarks/gateway_bench/run_spike_suite.sh`, `cmd/air-gw-bench/main.go`):

- **Host:** Linux `6.18.65` (`x86_64`), `2` vCPUs, `7.77 GiB` RAM
- **Toolchain:** `rustc 1.100.0 (0ef1bc386 2026-11-09)`, `go1.26.0 linux/amd64`, `PostgreSQL 17.12` (`postgres:17-alpine`, `max_connections=1024`, `ssl=on`, `scram-sha-256`, `1,000` provisioned tenant DBs `tenant_0000`..`tenant_0999`)
- **Gateway cgroup v2 limits:** `--memory=256m` (`memory.max=268435456`), `--memory-swap=256m` (swap disabled), `--cpus=1`, `--ulimit nofile=65536:65536`
- **Isolation:** Load generator (`air-gw-bench:bench`), PostgreSQL (`air-pg-backend`), and mock control plane (`air-bench-control:bench`) ran in separate containers outside the gateway's 256 MiB cgroup.
- **Protocol fidelity:** All client connections used `sslmode=verify-full` against `gateway.air.local`, SCRAM-SHA-256 authentication, and PostgreSQL `ReadyForQuery` transaction counting.
- **Reproducible runner:** `./benchmarks/gateway_bench/run_spike_suite.sh {start <image> [env...]|bench [flags...]}` saving JSON and Prometheus `/metrics` snapshots to `benchmarks/gateway_bench/results/spike/`.

---

## Task 0: Reconciliation of Previous Report Inconsistencies

### 0.1 Kernel Slab Reconciliation (`4.50` vs `4.63` vs `4.64 KiB/conn`) `[A]`
Using the exact raw plateaus from `benchmarks/gateway_bench/results/rust_idle_ramp.json`:

| Clients (`N`) | `slab_mib` `[A]` | Incremental Slab Formula | Result (`KiB/conn`) |
|---:|---:|---|---:|
| `0` | `0.338` | Baseline (30 FDs) | — |
| `1,000` | `4.597` | `(4.597 - 0.338) * 1024 / 1,000` | `4.361` |
| `4,000` | `17.102` | `1k -> 4k` slope: `(17.102 - 4.597) * 1024 / 3,000` | `4.268` |
| `8,000` | `34.540` | `4k -> 8k` slope: `(34.540 - 17.102) * 1024 / 4,000` | `4.464` |
| `10,000` | `45.330` | `8k -> 10k` slope: `(45.330 - 34.540) * 1024 / 2,000` | `5.524` |
| **`1k -> 10k` slope** | `4.597 -> 45.330` | `(45.330 - 4.597) * 1024 / 9,000` | **`4.635`** |
| **Gross at 10k** | `45.330` | `45.330 * 1024 / 10,000` | **`4.642`** |
| **Net `0 -> 10k`** | `0.338 -> 45.330` | `(45.330 - 0.338) * 1024 / 10,000` | **`4.607`** |

**Reconciliation:** The three figures in the prior report (`~4.50`, `4.63`, and `4.64 KiB`) came from mixing the `4k -> 8k` slope (`4.464 KiB`), the `1k -> 10k` linear slope (`4.635 KiB`), and gross `slab / 10,000` (`4.642 KiB`). In this report, we use the **`1k -> 10k` slope (`4.63–4.66 KiB/conn`)** consistently across all variants (`task2_compact_idle.json`: `4.654 KiB`, `task2_unbuf_idle.json`: `4.655 KiB`, `task2_unbuf_nocap_idle.json`: `4.581 KiB`). The uptick from `4.46` (`4k -> 8k`) to `5.52 KiB/conn` (`8k -> 10k`) reflects kernel fd-table and epoll/slab page expansion above `8,192` descriptors.

### 0.2 Allocator Reconciliation (`musl` vs `mimalloc` Rows) `[A]`
`gateway/rust/src/main.rs` sets `#[global_allocator] static GLOBAL: mimalloc::MiMalloc = mimalloc::MiMalloc;`, which caused confusion about the prior report's separate "musl" and "mimalloc" rows:
- **`rust_idle_ramp.json` ("musl" row):** Captured at commit `479f5fd` *before* `mimalloc` was added to `Cargo.toml`/`main.rs`, using musl's default `mallocng` allocator. At `N=0`, `anon=1.06 MiB`; at `N=10,000`, `anon=189.58 MiB` (`1k -> 10k` slope `19.12 KiB/conn`), total `235.93 MiB` / `239.30 MiB` peak.
- **`rust_opt_idle_ramp.json` ("mimalloc" row):** Captured after adding `mimalloc`, `max_fragment_size = Some(4096)`, and `socket2` 8 KiB `SO_RCVBUF`/`SO_SNDBUF` caps. `mimalloc` added **`+11.38 MiB` baseline `anon` at `N=0`** (`12.44 MiB` vs `1.06 MiB`) for its initial thread-local arenas, while lowering the `1k -> 10k` `anon` slope by `0.69 KiB/conn` (`18.43 KiB/conn` vs `19.12 KiB/conn`). Net effect at 10k: `240.27 MiB` current / `244.19 MiB` peak (`+4.34 MiB` higher than `mallocng` due to the fixed `11.4 MiB` arena baseline).

### 0.3 Pinned `rustls 0.23.48` API Verification `[P]`
Verified against `docs.rs` for `rustls 0.23.48` (pinned in `gateway/rust/Cargo.lock`):
- **`UnbufferedServerConnection` exists:** [`rustls::server::UnbufferedServerConnection`](https://docs.rs/rustls/0.23.48/rustls/server/struct.UnbufferedServerConnection.html) `[P]`. Confirmed by compiling and running `gateway/rust/src/unbuffered_tls.rs` against `0.23.48` `[A]`. Note: `UnbufferedServerConnection` does **not** expose `.server_name()` directly; strict SNI extraction requires capturing `ClientHello::server_name()` inside a custom `ResolvesServerCert` hook `[A]`.
- **`dangerous_into_kernel_connection` exists for `UnbufferedServerConnection`:** [`UnbufferedServerConnection::dangerous_into_kernel_connection`](https://docs.rs/rustls/0.23.48/rustls/server/struct.UnbufferedServerConnection.html#method.dangerous_into_kernel_connection) and [`rustls::kernel`](https://docs.rs/rustls/0.23.48/rustls/kernel/index.html) `[P]` (requires `enable_secret_extraction = true` on `ServerConfig`).
- **`set_buffer_limit` exists (default `64 KiB` cap on buffered connection):** [`ConnectionCommon::set_buffer_limit`](https://docs.rs/rustls/0.23.48/rustls/struct.ConnectionCommon.html#method.set_buffer_limit) `[P]`.
- **`set_plaintext_buffer_limit` does NOT exist** in `rustls 0.23.48` `[P]`.

---

## Task 1: Attributing the 18–19 KiB Process Memory (`dhat-rs` + Experiments)

### 1.1 Static Struct & Future Sizes `[A]`
Logged at startup by `air-rust-gateway` (`gateway/rust/src/main.rs`):

| Symbol / Type | Size (Bytes) `[A]` | Build Variant |
|---|---:|---|
| `rustls::ServerConnection` | `1,168 B` | all |
| `rustls::server::UnbufferedServerConnection` | `1,088 B` | all |
| `tokio_rustls::server::TlsStream<TcpStream>` | `1,216 B` | all |
| `unbuffered_tls::UnbufferedTlsConn` | `1,184 B` | `unbuffered-tls` |
| `limits::ClientGuard` (holds `String` tenant) | `32 B` | `base` |
| `compact::CompactClientGuard` (holds `u32` ID) | `16 B` | `compact-idle`, `unbuffered-tls` |
| **`size_of_val(&handle_client)`** | **`11,448 B`** | **`base` (production default)** |
| **`size_of_val(&handle_client_compact)`** | **`7,880 B`** | **`compact-idle` (`-3,568 B`)** |
| **`size_of_val(&handle_client_unbuffered)`** | **`7,920 B`** | **`unbuffered-tls` (`-3,528 B`)** |

### 1.2 Live Heap Attribution at 4,000 Idle Authenticated TLS Clients (`dhat-rs`) `[A]`
Built with `--features dhat-heap` (`air-rust-gateway:dhat`, using `dhat::Alloc` as global allocator) and dumped via `POST /internal/dhat-dump` while holding **4,000 idle authenticated TLS clients** across 1,000 tenants (`benchmarks/gateway_bench/results/spike/task1_dhat_4k.json` & `dhat-heap-4k.json`).

Total live heap at dump: **`77,964,164 B` (`74.35 MiB`, `19,491.0 B/client`)** across `124,655` live blocks.

| Component | Live Blocks (`ebk`) | Bytes / Conn `[A]` | Share of Heap | Attribution & Evidence |
|---|---:|---:|---:|---|
| **Tokio task (`handle_client` future + `200 B` task header)** | `4,000` | **`11,648.0 B`** | **`59.8%`** | `[A]` `size_of_val(handle_client) = 11,448 B` + `200 B` Tokio `Cell`/`Header` = `11,648 B` exact match in `dhat-heap-4k.json`. |
| **`rustls` `MessageDeframer` initial buffer** | `4,000` | **`4,096.0 B`** | **`21.0%`** | `[A]` Exact `4,096 B` x `4,000` blocks; disappears under `unbuffered-tls` (`-3.70 KiB/conn` `anon` drop in `task2_unbuf_idle.json`). |
| **`rustls` `ServerConnection` & `ring` cipher/key state** | `16,000` (`4x4000`) | **`2,016.0 B`** | **`10.3%`** | `[A]` `640 B` + `560 B` + `560 B` + `256 B` x `4,000` blocks (read/write AEAD `MessageDecrypter`/`MessageEncrypter`, `ConnectionCommon` internals, traffic secrets). |
| **Tokio I/O driver (`ScheduledIo` / mio registration)** | `4,000` | **`224.0 B`** | **`1.1%`** | `[A]` `224 B` x `4,000` blocks. |
| **Per-connection timers, `String`s (`db`, `sni_host`, `guard.tenant`), small boxes** | `~32,000` | **`~752.0 B`** | **`3.9%`** | `[A]` `212 + 104 + 100 + 96 + 96 + 50 + 48 + 46 B` x `~4,000` blocks. |
| **Shared/amortized structures (tenant cache, routes, pools, gRPC, runtime)** | `~64,655` | **`~755.0 B`** | **`3.9%`** | `[A]` Residual (`96`x`4096 B`, `4`x`78,352 B`, `1`x`149,520 B`, etc.) amortized over 4,000 clients. |
| **Total Live Heap (`dhat-rs`)** | **`124,655`** | **`19,491.0 B` (`19.03 KiB`)** | **`100.0%`** | `[A]` `dhat-heap-4k.json` (cgroup `anon` slope in `base`: `19.36 KiB/conn` -> ~`0.33 KiB/conn` allocator fragmentation/metadata). |

> **Why `handle_client` is `11,448 B`:** In `gateway/rust/src/main.rs`, `handle_client` is a single `async fn` that `.await`s TLS handshake, SCRAM-SHA-256 (`ScramServer`), `tonic` gRPC tenant lookup, AND both the TLS and plaintext branches of `serve_authenticated` (which in turn inlines `execute_transaction`). Rust lays out an async state machine as a `union`/`enum` sized to its largest live state across `.await` points—keeping `11.4 KiB` allocated for the entire lifetime of every idle connection. Boxing just the handshake (`compact-idle`) immediately dropped `size_of_val` to `7,880 B` (`-3,568 B`). Further boxing `execute_transaction` `[E]` would drop the idle task future to `~2–2.5 KiB`, potentially saving another `~50–55 MiB` at 10,000 clients.

### 1.3 Pre-Query Buffer Growth ("Deframer Grows on First Read" Hypothesis) `[A]`
Tested `air-rust-gateway:base` at `4,000` idle TLS clients (`1,000` tenants) comparing `-pre-query=none` (`task1_prequery_none.json`) vs `-pre-query=small_large` (`SELECT 1` + `SELECT repeat('x', 32768)` on every client before going idle, `task1_prequery_large.json`):

| Condition (4,000 Idle TLS Clients) | `mem_current` `[A]` | `mem_peak` `[A]` | `anon` `[A]` | `slab` `[A]` | `rss` `[A]` | Delta `anon` / Client |
|---|---:|---:|---:|---:|---:|---:|
| **`none` (auth only -> idle)** | `110.90 MiB` | `114.53 MiB` | `92.46 MiB` | `17.19 MiB` | `97.61 MiB` | baseline |
| **`small_large` (`SELECT 1` + 32 KiB result -> idle)** | `137.93 MiB` | `141.30 MiB` | `101.46 MiB` | `18.81 MiB` | `106.55 MiB` | **`+2.30 KiB/conn`** (`+9.00 MiB`) |

**Finding:** Running a small + 32 KiB result query increased retained `anon` by **`+2.30 KiB/conn`** (not `+12–16 KiB/conn`) because a large *response* flows through `outgoing_tls` (server -> client) rather than growing `MessageDeframer`'s `incoming_tls` receive buffer (which only grows to `~18 KiB` when the *client* sends a multi-kilobyte SQL query). Total cgroup `mem_current` grew by `+27.03 MiB` (`+17.6 MiB` non-anon page/reclaimable overhead from active backend pools and PG responses).

### 1.4 `set_buffer_limit(Some(4096))` (`small-rustls-buf`) `[A]`
Tested `air-rust-gateway:smallbuf` (`conn.set_buffer_limit(Some(4096))`) at `1k, 4k, 8k` idle clients (`task1_smallbuf_idle.json`) vs `base` (`task1_hysteresis_fast.json`):

| Clients | `base` `anon` / `cur` `[A]` | `smallbuf` `anon` / `cur` `[A]` | Delta |
|---:|---:|---:|---:|
| `1,000` | `34.38 / 42.45 MiB` | `34.37 / 42.59 MiB` | `-0.01 MiB` |
| `4,000` | `94.52 / 115.40 MiB` | `94.40 / 115.46 MiB` | `-0.12 MiB` |
| `8,000` | `170.46 / 209.34 MiB` | `170.46 / 209.59 MiB` | `0.00 MiB` |

**Finding (negative result):** `set_buffer_limit(Some(4096))` saves **`0.00 KiB/conn`** on idle connections because it only caps `sendable_tls` / `received_plaintext` growth during backpressure; it does not eliminate `MessageDeframer`'s 4 KiB buffer or the 11.4 KiB future.

### 1.5 Ramp-Up / Ramp-Down Allocator Hysteresis (`0 -> 10k -> 4k -> 0 + 30s`) `[A]`
Tested `air-rust-gateway:base` at slow (`150/s`, `task1_hysteresis_slow.json`) and fast (`500/s`, `task1_hysteresis_fast.json`) login rates, plus `air-rust-gateway:unbuf-nocap` (`350/s`, `task2_unbuf_nocap_idle.json`):

| Stage | `base` Slow (`150/s`) `anon` / `slab` / `cur` `[A]` | `base` Fast (`500/s`) `anon` / `slab` / `cur` `[A]` | `unbuf-nocap` (`350/s`) `anon` / `slab` / `cur` `[A]` |
|---|---:|---:|---:|
| `0` (baseline) | `14.50 / 0.34 / 15.53 MiB` | `14.50 / 0.34 / 15.51 MiB` | `14.47 / 0.34 / 15.48 MiB` |
| `4,000` (ramp-up) | `92.46 / 17.20 / 110.69 MiB` | `94.52 / 17.20 / 115.40 MiB` | `58.09 / 17.21 / 76.61 MiB` |
| `8,000` (ramp-up) | `168.49 / 34.54 / 205.42 MiB` | `170.46 / 34.53 / 209.34 MiB` | `100.41 / 34.54 / 137.60 MiB` |
| `10,000` (peak) | **`207.96 / 38.17 / 247.23 MiB` (OOM at `peak=256.00 MiB`!)** | `205.37 / 38.16 / 244.95 MiB` (`peak=254.33 MiB`) | **`122.43 / 45.32 / 170.75 MiB` (`peak=174.64 MiB`)** |
| `4,000` (ramp-down) | *(OOM killed)* | `91.23 / 25.00 / 132.35 MiB` | `60.67 / 25.02 / 100.67 MiB` |
| **`0` (+30s settle)** | *(OOM killed)* | **`91.11 / 10.32 / 117.41 MiB`** (`285` FDs) | **`60.54 / 10.34 / 85.98 MiB`** (`285` FDs) |

**Two critical findings:**
1. **`base` OOMs at 10,000 clients under probes:** On the slow ramp (`150/s`), `base` hit `memory.peak = 256.00 MiB` and was OOM-killed at the 10k plateau; on the fast ramp (`500/s`), it survived with only `0.89 MiB` to spare (`peak=255.11 MiB`). `base` does **not** safely hold 10,000 clients in 256 MiB.
2. **Significant `mimalloc` retention after ramp-down (`+46` to `+76 MiB` at `0` clients + 30s):** Client FDs closed cleanly (`10,285 -> 285` = 256 pooled backends + 29 baseline), and `anon` dropped cleanly from `10k -> 4k` (`205.37 -> 91.23 MiB`), yet dropped only `0.12–0.13 MiB` from `4k -> 0` + 30s (`91.11 MiB` on `base`, `60.54 MiB` on `unbuf-nocap`). Small live objects (pooled backends, tenant route cache) pinned across `mimalloc` 32 MiB segments prevent full segment release back to the OS.

---

## Task 2: Unbuffered TLS + Shared Buffer Pool Spike (`unbuffered-tls`, `compact-idle`, `no-sockbuf-cap`)

### 2.1 Implementation Summary (All Behind Cargo Feature Flags)
- `compact-idle` (`gateway/rust/src/compact.rs`, `main.rs`): Splits the TLS + SCRAM + gRPC handshake into a `Box::pin` sub-future dropped immediately upon auth completion; interns tenant names into `u32` via `TenantInterner` (`CompactClientGuard = 16 B` vs `32 B`); drops `sni_host` after auth; avoids per-connection idle timers.
- `unbuffered-tls` (`gateway/rust/src/unbuffered_tls.rs`): Replaces `tokio_rustls::server::TlsStream` with `rustls::server::UnbufferedServerConnection` + `TcpStream::readable().await` + a bounded `BufferPool` (`AIR_IO_BUF_POOL_SIZE`, default `256` x `20 KiB` = `5.0 MiB` max). Idle connections retain **0 bytes** of TLS I/O buffers; buffers are borrowed only during active `read`/`decrypt`/`encrypt`/`write` calls and returned immediately before waiting on pools or returning to idle.
- `no-sockbuf-cap` (`gateway/rust/src/main.rs`): Removes the `socket2` `SO_RCVBUF`/`SO_SNDBUF = 8192` caps so Linux TCP autotuning operates normally.

### 2.2 Idle Scaling Comparison (`0 -> 1k -> 4k -> 8k -> 10k` Verified TLS Clients) `[A]`

| Variant | Correctness (`17` tests) | `1k` `cur` / `anon` | `4k` `cur` / `anon` | `8k` `cur` / `anon` | **`10k` `cur` / `peak`** | **`10k` `anon` / `slab`** | `1k -> 10k` Total / `anon` / `slab` Slope (`KiB/conn`) | Artifact |
|---|---:|---:|---:|---:|---:|---:|---:|---|
| `base` (`mimalloc`, fast) | 17/17 | `42.45 / 34.38` | `115.40 / 94.52` | `209.34 / 170.46` | `244.95 / 254.33 MiB` *(OOM on slow)* | `205.37 / 38.16 MiB` | `23.04 / 19.46 / 3.77*` | `task1_hysteresis_fast.json` |
| `compact-idle` | **17/17** | `35.31 / 28.50` | `92.09 / 72.41` | `170.18 / 130.51` | **`209.20 / 212.48 MiB`** | `158.48 / 45.32 MiB` | `19.79 / 14.79 / 4.65` | `task2_compact_idle.json` |
| **`unbuffered-tls`** | **17/17** | `33.01 / 26.49` | `77.88 / 57.79` | `138.52 / 100.40` | **`171.59 / 175.30 MiB`** | `122.35 / 45.33 MiB` | **`15.77 / 10.91 / 4.66`** | `task2_unbuf_idle.json` |
| **`unbuf-nocap`** | **17/17** | `32.36 / 26.45` | `76.61 / 58.09` | `137.60 / 100.41` | **`170.75 / 174.64 MiB`** | `122.43 / 45.32 MiB` | **`15.75 / 10.92 / 4.58`** | `task2_unbuf_nocap_idle.json` |

*\*`base` at 10k experienced cgroup slab reclaim (`38.16 MiB` vs `45.33 MiB`) due to pressing against the `256 MiB` ceiling.*

**Key Takeaways `[A]`:**
- `compact-idle` alone saves **`35.75 MiB`** at 10k (`244.95 -> 209.20 MiB`), cutting `anon` slope from `19.46` to `14.79 KiB/conn`.
- `unbuffered-tls` saves another **`37.61 MiB`** (`209.20 -> 171.59 MiB`, **`175.30 MiB` peak**), cutting `anon` slope to **`10.91 KiB/conn`** — a **`73.36 MiB`** total reduction vs `base`!
- **`no-sockbuf-cap` (`unbuf-nocap`) has ZERO idle memory penalty:** `sock_mib = 0.00 MiB` at all plateaus up to 10,000 clients, and `170.75 MiB` current / `174.64 MiB` peak (`-0.66 MiB` vs capped `unbuf`). Linux TCP autotuning does not pre-allocate socket buffers for idle sockets; capping `SO_RCVBUF`/`SO_SNDBUF` to `8 KiB` saved nothing at idle and should be removed.

### 2.3 Shared `BufferPool` Burst Contention (`AIR_IO_BUF_POOL_SIZE = 64, 256, 512`) `[A]`
Tested `air-rust-gateway:unbuf` under `-mode burst` (`1,000` TLS clients across `1,000` tenants submitting 1,000 simultaneous writes):

| `AIR_IO_BUF_POOL_SIZE` | Pool RAM Budget | `borrows_total` `[A]` | `waits_total` `[A]` | `peak_in_use` `[A]` | `peak_mem_mib` `[A]` | `drain_ms` `[A]` | Artifact |
|---:|---:|---:|---:|---:|---:|---:|---|
| `64` | `1.28 MiB` | `20,314` | **`0`** | `43` | `99.82 MiB` | `6,308 ms` | `task2_burst_pool64.json` |
| `256` | `5.12 MiB` | `20,262` | **`0`** | `14` | `46.33 MiB` | `5,732 ms` | `task2_burst_pool256.json` |
| `512` | `10.24 MiB` | `20,289` | **`0`** | `11` | `41.31 MiB` | `5,529 ms` | `task2_burst_pool512.json` |
| `unbuf-nocap` (`256`) | `5.12 MiB` | — | — | — | `93.84 MiB` | `5,614 ms` | `task2_unbuf_nocap_burst.json` |

**Finding:** Even under a 1,000-client simultaneous burst, **buffer-pool waits were `0`** across all pool sizes (including `64` buffers = `1.28 MiB` max!) because buffers are only held during non-blocking decrypt/encrypt I/O, never across pool or `WriteGovernor` waits. (The `288/1,000` committed in all burst runs is caused by the 5s `AIR_WRITE_QUEUE_TIMEOUT_MS` colliding with opening 1,000 cold PG backends — diagnosed in Task 3.)

### 2.4 kTLS Availability Check `[A]`
- **Local VM (`Linux 6.18.65`):** `/proc/net/tls_stat` does not exist; `setsockopt(fd, IPPROTO_TCP, TCP_ULP=31, b"tls")` returns `ENOENT` (`[Errno 2] No such file or directory`), confirming the `tls` kernel module is not loaded/built on this VM.
- **Fly.io Firecracker microVM:** **Unverified** (`flyctl` is not installed or authorized in this environment). Before relying on `dangerous_into_kernel_connection`, run a 5-line `setsockopt(TCP_ULP, "tls")` probe inside a Fly.io Firecracker machine.

---

## Task 3: Diagnosing & Fixing the 1,000-Tenant Write Bottleneck

### 3.1 Reproduction & Instrumentation (`10,000` TLS Clients, `1,000` Tenant DBs, `25s`, `1` vCPU) `[A]`
All runs held **10,000 authenticated TLS clients** across **1,000 tenant databases** on `air-rust-gateway:unbuf` (or `plainbe` for Option d), with `AIR_POOL_MAX_BACKENDS=4`, `AIR_WRITE_MAX_GLOBAL=32`, `AIR_WRITE_QUEUE_MAX=256`.

| Run / Config | Client Conns | Writing Tenant DBs | PG Backends (end) | Offered / Achieved Write TPS `[A]` | Committed / Failed `[A]` | Write `p50` / `p99` `[A]` | Backend Opens / Mean Open Lat `[A]` | Pool Hit Rate / Evictions `[A]` | Write Rejects / Mean Wait `[A]` | GW Peak Mem / Avg CPU `[A]` | PG Mem (end) `[A]` | Artifact |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---|
| **Baseline TLS `AGG=256` (cold)** | `10,000` | `168` | `287` | `100 / 6.72` | `168 / 4,680` | `3,714 / 5,003 ms` | `2,006` / `436.2 ms` | `26.8%` / `1,719` | `13,285` / `2,511 ms` | `181.45 MiB` / `47.1%` | `1.46 GiB` | `task3_writes_10k_agg256.json` |
| **Baseline TLS `AGG=512` (cold)** | `10,000` | `504` | `543` | `100 / 27.76` | `694 / 3,574` | `3,302 / 4,922 ms` | `1,779` / `465.5 ms` | `56.3%` / `1,236` | `11,004` / `1,583 ms` | `188.00 MiB` / `45.6%` | `1.90 GiB` | `task3_writes_10k_agg512.json` |
| **Option (a): TLS `AGG=1000` (cold)** | `10,000` | `892` | `1,004` | `100 / 67.48` | `1,687 / 1,476` | `61.1 / 4,403 ms` | `1,004` / `487.0 ms` | `86.7%` / **`0`** | `4,480` / `1,010 ms` | `190.66 MiB` / `31.1%` | `2.75 GiB` | `task3_writes_10k_agg1000.json` |
| **Option (a): TLS `AGG=1000` (WARM)** | `10,000` | **`981`** | `1,004` | `120 /` **`123.52`** | **`3,088 / 0`** | **`5.63 / 24.98 ms`** | `0` (warm) | **`100%`** / **`0`** | **`0`** | `218.84* MiB` / **`16.2%`** | `2.76 GiB` | `task3_writes_10k_agg1000_warm.json` |
| **Option (d): Plaintext `AGG=256` (cold)** | `10,000` | `249` | `287` | `100 / 10.12` | `253 / 4,490` | `2,832 / 4,971 ms` | `2,298` / `376.7 ms` | `26.3%` / `2,011` | `12,690` / `2,457 ms` | `179.20 MiB` / `46.7%` | `1.27 GiB` | `task3_writes_10k_plainbe_agg256.json` |
| **Option (d): Plaintext `AGG=1000` (cold)** | `10,000` | `949` | `1,000` | `100 / 87.68` | `2,192 / 618` | `14.1 / 3,207 ms` | `1,000` / `342.3 ms` | `88.9%` / **`0`** | `1,964` / `606 ms` | `182.48 MiB` / `29.5%` | `2.49 GiB` | `task3_writes_10k_plainbe_agg1000.json` |

*\*`218.84 MiB` peak on the 2nd sequential 10k-client wave reflects `mimalloc` segment retention from the 1st wave (post-wave current memory: `177.9 MiB`).*

### 3.2 Root-Cause Diagnosis `[A]`
1. **Pool working-set mismatch (primary cause):** PostgreSQL backends are bound to a single database at startup. When `1,000` tenant DBs write uniformly while `AIR_MAX_AGGREGATE_BACKENDS` is `256` or `512`, the pool thrashes continuously (`1,719` evictions at `AGG=256`, `1,236` at `AGG=512`), forcing `71–80` new PostgreSQL backend `fork()` + TLS + SCRAM handshakes per second (`436–466 ms` each).
2. **`WriteGovernor` head-of-line blocking (secondary cause):** `WriteGovernor` (`AIR_WRITE_MAX_GLOBAL=32`) is acquired *before* `pool.acquire()` opens a missing backend. Under cold start (`487 ms` open), `32 / 0.487 s = 65.7 TPS` is a hard mathematical ceiling (`67.48 TPS` measured), filling the `256`-slot write queue and rejecting `4,480–13,285` writes.

### 3.3 Evaluation of Options (a)–(e)
- **(a) Raise `AIR_MAX_AGGREGATE_BACKENDS` to cover active tenant working set (`1,000`):** **PROVEN EFFECTIVE `[A]`.** Eliminates evictions (`0`), drops steady-state write `p99` from `5,003 ms -> 24.98 ms` (`200x` improvement!), and achieves **`123.52 TPS` (`0` failures, `981` distinct writing tenants)** at `16.2%` gateway CPU. **Cost:** Each warm PostgreSQL backend adds `~1.93 MiB` on `air-pg-backend` (`+1.88 GiB` for `1,000` TLS backends; `+1.60 GiB` plaintext) and `~9.2 KiB` on the gateway (`+9.2 MiB` for `1,000` pooled backends).
- **(b) Longer idle backend retention (`60s -> 300s`):** **Useful only when `AGG >= active_tenants` `[E]`.** When `AGG < active_tenants` (`256` or `512`), LRU eviction removes backends within `< 5s`, so a 300s TTL never triggers. When `AGG >= active_tenants`, longer TTL prevents unnecessary re-opens between bursts.
- **(c) Cross-tenant session reuse:** **NOT POSSIBLE / UNSAFE for database-per-tenant PostgreSQL `[P]`.** PostgreSQL binds each backend process to one database (`StartupMessage.database`) at connection creation; `SET ROLE` / `RESET ALL` cannot switch databases. Cross-tenant reuse would require collapsing 1,000 databases into 1,000 schemas inside a single database (breaking AIR's database-per-tenant isolation model and risking session-state leaks).
- **(d) Non-TLS backend hop over private WireGuard/Docker mesh (`backend-plaintext`):** **Helps cold-start (`+29.9%` TPS at `AGG=1000`, `-29.7%` open latency `487 -> 342 ms`, `-0.27 MiB/PG backend`), but does NOT fix thrashing `[A]`.** At `AGG=256`, plaintext only raised TPS from `6.72 -> 10.12` because PG `fork()` + SCRAM-SHA-256 + catalog init still costs `~342–377 ms`.
- **(e) Per-tenant write batching / coalescing:** **Not applicable to interactive SQL transactions `[E]`** (clients expect immediate `ReadyForQuery` per `COMMIT`), and unnecessary once `AGG >= active_tenants` (`p50 = 5.63 ms`, `p99 = 24.98 ms` already).

### 3.4 Data Integrity: 1:1 `op_id` Reconciliation Against PostgreSQL `[A]`
Queried `SELECT count(*) FROM bench_writes` across all `1,000` tenant databases directly on `air-pg-backend` immediately before and after `task3_writes_10k_agg1000_warm.json`:
- **Rows before warm run:** `3,982`
- **Harness reported `committed`:** `3,088` (`failed = 0`)
- **Rows after warm run:** `7,070`
- **Actual PostgreSQL delta:** `7,070 - 3,982 =` **`3,088` (exact 1:1 match; `0` silent drops, `0` phantom commits).**

---

## Recommendations & Next Steps

1. **Adopt `compact-idle` + `unbuffered-tls` + `no-sockbuf-cap` (after adding SNI capture in `ResolvesServerCert`):** Drops 10,000-client peak memory from **`254–256 MiB` (OOM risk)** down to **`174.64 MiB` peak** (`81 MiB` headroom in a 256 MiB cgroup) with 17/17 correctness passing and `0` buffer-pool waits even at `AIR_IO_BUF_POOL_SIZE=64`.
2. **Next low-hanging memory win (`~50 MiB` at 10k) `[E]`:** Wrap `execute_transaction_unbuffered` in `Box::pin(...)` so the idle `handle_client_unbuffered` future shrinks from `7,920 B` to `~2–2.5 KiB`, bringing 10,000 idle TLS clients down to `~120–125 MiB` total (`~11–12 KiB/conn` all-in).
3. **Tune allocator purging / evaluate `jemalloc` vs `mimalloc`:** `mimalloc` retained `+46–76 MiB` at `0` clients (+30s) and added `+11.4 MiB` baseline `anon` vs musl `mallocng`. Benchmarking `tikv-jemallocator` (with `dirty_decay_ms:0,muzzy_decay_ms:0`) or `mi_option_purge_delay=0` is warranted for bursty multi-tenant workloads.
4. **Fix 1,000-tenant write throughput in production:**
   - Size `AIR_MAX_AGGREGATE_BACKENDS` to cover the concurrently writing tenant working set (and budget `~2 MiB` RAM per backend on PostgreSQL, or shard tenants across multiple PG instances / read-write clusters).
   - **Decouple `WriteGovernor` from cold backend opens:** Open/acquire the backend connection *outside* the `WriteGovernor` slot (or separate `connect_concurrency` from `write_max_global`) so `32` cold handshakes cannot stall warm tenants.
   - Optionally disable redundant backend TLS (`backend-plaintext`) only on WireGuard-encrypted Fly.io 6PN private networks to shave `~30%` off cold backend open latency and `~0.27 MiB/backend` on PostgreSQL.
