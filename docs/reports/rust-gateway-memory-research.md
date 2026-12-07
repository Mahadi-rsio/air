# Research Report: Reducing Per-Connection Memory in AIR’s Rust PostgreSQL Gateway

> **Evidence Labels**
> - **`[A]`** Measured on AIR (with command and raw artifact path)
> - **`[P]`** Published primary source (with version and direct link)
> - **`[E]`** Analytical estimate or inference (with explicit reasoning)

---

## Executive Summary of Conclusions

1. **Verdict on the 1–1.5 KiB target by memory scope:**
   - **(a) Gateway application state only (excluding TLS & kernel): Plausible (`[E]` ~0.4–1.2 KiB/conn).** Achievable in Rust by separating handshake futures from the idle loop, interning `tenant_id` (`u32`), dropping `sni_host` post-auth, and borrowing I/O buffers from a shared pool only on socket readability.
   - **(b) Gateway process including TLS (`anon` / PSS): Implausible with buffered `rustls::ServerConnection` (`[A]` ~18.7 KiB/conn), plausible near ~1.5–4 KiB/conn (`[E]`) with `rustls::server::UnbufferedServerConnection` + shared buffer pool or kTLS (`dangerous_into_kernel_connection`).** In `air-rust-gateway` today, `rustls` retains ~16–17 KiB of per-connection deframer/crypto/buffer state (`[A]` `189.58 MiB` `anon` at 10,000 clients).
   - **(c) Total cgroup v2 memory including attributable kernel memory (`memory.current`): Physically impossible at 1–1.5 KiB/conn on Linux.** Measured kernel `slab` alone is **`[A]` 4.50 KiB/conn** (`45.33 MiB` for 10,000 sockets, `0` `sock` buffer bytes while idle) — matching published Linux 6.x measurements of **`[P]` ~4.5 KiB/socket** (`struct tcp_sock` + `struct file` + `dentry` + `inode` + `epitem`).
2. **Budget arithmetic for 10,000 TLS clients in 256 MiB:**
   - Raw ceiling: `256 MiB / 10,000 = 26.21 KiB/conn` (`[E]`).
   - With `>=20%` headroom (`<= 204.8 MiB` peak) and `~20 MiB` reserved for binary/runtime/tenant maps/backend pools, the **realistic all-in cgroup budget is `~18.5 KiB/conn`** (`[E]`).
   - Current `air-rust-gateway` uses **`[A]` 23.2–23.9 KiB/conn** all-in (`18.7 KiB` `anon` + `4.5 KiB` `slab`), holding **10,000 idle TLS clients** (`235.93 MiB` current / `239.30 MiB` peak, OOM at `11,428`), and clearing the 20% headroom bar at **8,000 clients** (`187.84 MiB` / `191.44 MiB` peak).
   - Dropping userspace TLS+task memory from `~18.7 KiB` to **`<= 4–6 KiB`** (all-in `<= 8.5–10.5 KiB/conn`) brings 10,000 idle TLS clients to **`~105–125 MiB`** (`[E]`), leaving **`~130 MiB`** for 1,000-tenant active write pools and bursts.
3. **1,000-tenant concurrent writes bottleneck:**
   - Keeping 10,000 idle TLS clients while writing across 1,000 tenant databases is currently bottlenecked by **backend TLS+SCRAM connection thrashing** when `max_aggregate_backends (256–512) < active_tenants (1,000)` on 1 vCPU (`[A]` `28–33 TPS` at 4k–10k clients).
4. **Top recommendation:** Keep **Rust** (`gateway/rust/`), migrate the hot client I/O loop from `tokio-rustls` (`ServerConnection`) to **`rustls::server::UnbufferedServerConnection` + `TcpStream::readable()` + shared bounded buffer pool** (Rank #1), split the handshake future from the idle loop, intern `tenant_id` (`u32`), and evaluate **Fly Proxy `handlers = ["pg_tls"]`** where trust-boundary rules permit.

---

## 1. Inspection of AIR Repository & Existing Artifacts

### 1.1 Existing Rust Gateway (`gateway/rust/`)
- **Runtime & Crates** (`gateway/rust/Cargo.toml:6-25`):
  - `tokio = "1.41"` (resolved to `1.54.1` in Docker build `[A]`), single-threaded runtime `#[tokio::main(flavor = "current_thread")]` (`gateway/rust/src/main.rs:106`).
  - `tokio-rustls = "0.26"` (resolved `0.26.6`), `rustls = "0.23"` (resolved `0.23.48`) with `features = ["ring", "std", "tls12"]` and `default-features = false`.
  - `tonic = "0.12"` (`tls`, `tls-roots`), `prost = "0.13"`.
  - `mimalloc = "0.1"` set as `#[global_allocator]` (`gateway/rust/src/main.rs:44-45`) inside a static musl Alpine image (`rust:1-alpine` -> `alpine:3.21`, `gateway/rust/Dockerfile:3-18`).
- **TLS configuration** (`gateway/rust/src/main.rs:114-119`):
  - `server_cfg.session_storage = Arc::new(rustls::server::NoServerSessionStorage {});`
  - `server_cfg.max_fragment_size = Some(4096);`
  - **Not set:** `ServerConnection::set_buffer_limit(...)` is never called (defaults to `Some(64 * 1024)` cap `[P]`). `set_buffer_limit` is a cap, not a pre-allocation; however, `tokio-rustls` holds a `rustls::ServerConnection` whose internal `MessageDeframer` (`Vec<u8>`) grows up to TLS record size (`~16–18 KiB`) on first read and is not shrunk back to 0 when idle.
- **Socket options** (`gateway/rust/src/main.rs:321-324`):
  - `tcp.set_nodelay(true)`, `sock_ref.set_recv_buffer_size(8192)`, `sock_ref.set_send_buffer_size(8192)` via `socket2`. Setting `SO_RCVBUF`/`SO_SNDBUF` explicitly **disables Linux TCP receive/send buffer autotuning** (`[P]`).
- **Connection lifecycle & Rust-specific per-connection memory** (`gateway/rust/src/main.rs:369-706`):
  - Every accepted client spawns a `tokio::spawn(async move { handle_client(tcp, st).await; })` task (`gateway/rust/src/main.rs:355-357`).
  - **Future bloat across `.await`**: `handle_client` calls `serve_authenticated` inline (`async fn` without `Box::pin` separation), so the single task future holds the union of all handshake locals (`ScramServer`, `HashMap<String, String>` startup params, `Vec<u8>` greeting, `sni_host: String`, `auth_timeout`) plus the idle loop state (`TlsStream<TcpStream>`, `ClientGuard { state: Arc<GatewayState>, tenant: Option<String> }`, `db: String`, `Option<BackendConn>`, `Option<OwnedSemaphorePermit>`, `Option<HashMap<String, Vec<u8>>>` prepared statements, and `tokio::time::Timeout` timer wheel entry whenever `client_idle_timeout_ms > 0` at `gateway/rust/src/main.rs:687-706`).
  - **Per-connection clones/allocations**: `Arc<GatewayState>` (2 clones: in `handle_client` and `ClientGuard`), `db: String` (cloned again into `guard.tenant: Option<String>` at `gateway/rust/src/main.rs:607`), `sni_host: String` (held across `.await` until `serve_authenticated` returns).
  - **Buffers**: `read_pg_packet` (`gateway/rust/src/pgwire.rs:146-163`) allocates a `[0u8; 5]` header on the future stack and only allocates a `Vec<u8>` after reading the 5-byte header — so **no PG query buffer is held while idle**.
  - **Note on `rustc -Zprint-type-sizes`**: Host `rustc 1.100.0` is stable (nightly `-Z` flags unavailable without nightly toolchain); exact future sizes are therefore labeled `[E]` (`~1.2–2.0 KiB` per task including Tokio `Header` + `TlsStream` + `Timeout` + handshake locals).
- **Connection pool & tenant discovery**:
  - `PoolManager` (`gateway/rust/src/pool.rs:35-320`): transaction-level pooling, `max_aggregate_backends` (512 in `fly.gateway.toml`, 256 in local bench), `pool_max_backends` (4 per tenant), LRU idle eviction, `DashMap<(u32, u32), CancelTarget>`.
  - `ControlClient` (`gateway/rust/src/control.rs:35-230`): `tonic` gRPC over mesh mTLS with `x-air-internal-token`, `ListDatabases` initial sync, `WatchTenantChanges` stream, `GetTenantRoute`/`WakeTenant` on-demand, `BatchTouchActivity` every 2s, cached in `DashMap<String, TenantRoute>`.

### 1.2 PgBouncer Prototype (`gateway/pgbouncer/` & `cmd/air-pgbouncer-adapter/`)
- **Configuration** (`gateway/pgbouncer/entrypoint.sh:34-66`):
  - PgBouncer `1.23.1`, `libevent 2.1.13` (`epoll`), `OpenSSL 3.3.7` (`[A]` container logs).
  - `pool_mode = transaction`, `max_client_conn = 16384`, `default_pool_size = 4`, `min_pool_size = 0`, `reserve_pool_size = 2`, `max_db_connections = 8`, `max_user_connections = 1000`, `pkt_buf = 4096`, `max_prepared_statements = 100`, `client_tls_sslmode = require`, `server_tls_sslmode = verify-full`.
  - 1,000 tenant entries written to `databases.ini` (`%include`), creating up to 1,000 `(database, user)` pool objects (`PgPool`) in PgBouncer.
- **Incomplete / unverified integration vs `air-gateway` / `air-rust-gateway`**:
  - No `ReadEngine` SQL read/write routing or causal LSN watermark tracking.
  - No `GatewayAdmin` gRPC server (`DrainTenant`, `SetTenantLimits`, `RegisterNamespace`).
  - No query metering/billing spool or strict SNI tenant binding.
  - `air-pgbouncer-adapter` (`[A]` `2.72 MiB` live Go heap, `1.4%` CPU during churn; `benchmarks/gateway_bench/profiles/pgbouncer_adapter_heap.pb.gz`) issues `RELOAD`/`KILL`/`RESUME` via Unix socket; PgBouncer's single-threaded event loop + `auth_query` + OpenSSL handshakes saturated at **`[A]` 22.3 logins/s** and **`[A]` 13.8 write TPS** (`benchmarks/gateway_bench/results/pgb_churn.json`, `pgb_writes_100.json`), and OOM-killed at **`[A]` 8,597 clients** (`benchmarks/gateway_bench/results/pgb_idle_ramp.json`).

### 1.3 Verification of Original "4,000 Pooled Clients / 16 Writers / 4,500 Pressure" Artifact
- Searching `docs/` and `benchmarks/` found **no single report** documenting a 4,000-client / 4,500-pressure Fly.io 256 MiB test with 16 concurrent writers:
  - `deploy/fly/fly.gateway.toml:23` previously configured `AIR_MAX_CLIENT_CONNS = "4000"` on a 256 MiB Fly machine (updated to `8000` for Rust).
  - `docs/reports/phase20.9-multitenant-fairness.md:11` tested `16` concurrent writers on `tenant_a` (noisy-neighbor fairness, not 4,000 idle TLS clients).
  - `docs/reports/phase29-production-validation.md:5` explicitly noted that 256 MB cgroup v2 limits were **not** tested at the OS cgroup layer prior to our `benchmarks/gateway_bench/` runs.
- All baseline figures below use our reproducible 256 MiB cgroup v2 **`[A]`** measurements in `benchmarks/gateway_bench/results/*.json`.

---

## 2. Per-Connection Memory Breakdown (One Idle, Authenticated PG TLS Client)

### 2.1 Measured `[A]` Slopes Across Plateaus (1k -> 4k -> 8k -> 10k)
From `benchmarks/gateway_bench/results/{rust_idle_ramp,rust_opt_idle_ramp,pgb_idle_ramp,go_idle_ramp}.json` on Linux `6.18.65 x86_64`, Docker cgroup v2 `memory.max=268435456`, `memory.swap.max=0`, `nofile=65536`:

| Gateway | 0 Clients `current` | 4,000 Clients `current` (`anon` / `slab` / `sock`) | 8,000 Clients `current` (`anon` / `slab` / `sock`) | 10,000 Clients `current` (`anon` / `slab` / `sock`) | Slope (4k->8k / 1k->10k) |
| :--- | :--- | :--- | :--- | :--- | :--- |
| **`air-rust-gateway` (musl)** `[A]` | `2.01 MiB` | `96.35 MiB` (`78.31` / `17.10` / `0.00`) | `187.84 MiB` (`152.44` / `34.54` / `0.00`) | `235.93 MiB` (`189.58` / `45.33` / `0.00`) | **`23.78 KiB/conn`** (`19.04` anon + `4.63` slab) |
| **`air-rust-gateway` (mimalloc+4K frag)** `[A]` | `13.38 MiB` | `105.18 MiB` (`84.36` / `17.10` / `0.00`) | `193.30 MiB` (`154.36` / `34.54` / `0.00`) | `240.27 MiB` (`190.29` / `45.33` / `0.00`) | **`23.22 KiB/conn`** (`18.43` anon + `4.63` slab) |
| **`air-pgbouncer-gateway` (OpenSSL 3.3.7)** `[A]` | `10.29 MiB` | `143.50 MiB` (`123.19` / `17.20` / `0.00`) | `245.41 MiB` (`208.00` / `34.07` / `0.00`) | OOM @ `8,597` | **`26.09 KiB/conn`** (4k->8k; `30.10` avg @ 8k) |
| **Baseline `air-gateway` (Go 1.26)** `[A]` | `6.55 MiB` | `151.39 MiB` (`132.18` / `17.95` / `0.00`) | `228.29 MiB` (`189.37` / `36.50` / `0.00`) | `252.45 MiB` (`256.03` peak, OOMKilled) | **`24.80 KiB/conn`** (`20.80` anon + `4.25` slab) |

> **Cgroup v2 Kernel Accounting Verification `[A]`:** On Linux `6.18.65`, kernel socket metadata **is charged directly to the gateway's cgroup** via `memory.stat` `slab` (`~4.50–4.63 KiB/conn`), while `memory.stat` `sock` (queued TCP skb payload) stays at **`0.00 MiB`** when connections are idle.

### 2.2 Component-Level Breakdown (Idle Authenticated TLS Client)

| Layer & Component | Committed Idle Cost | Upper Limit / Active-Only Cost | Label & Basis |
| :--- | :--- | :--- | :--- |
| **1. Kernel (charged to cgroup `slab`)** | **`~4.50 KiB`** total | `sock` grows up to `tcp_rmem`/`tcp_wmem` when queued | **`[A]`** `45.33 MiB / 10,000` in `rust_idle_ramp.json`; **`[P]`** `~4.5 KiB/socket` (`string-wise.com/beyond-65k`, Linux 6.x) |
| — `struct tcp_sock` (`TCP` / `TCPv6` slab) | `~2.2–2.5 KiB` | — | **`[P]`** `>2 KiB` per `tcp_sock` (`struct tcp6_sock` slightly larger) |
| — `sock_inode_cache` + `struct file` (`filp`) + `dentry` | `~1.4–1.6 KiB` | — | **`[E]`** `~704 B` inode + `~256 B` filp + `~192 B` dentry + slab rounding |
| — `eventpoll_epi` (`epitem`) + FD table slot (`8 B` ptr) | `~0.15–0.20 KiB` | — | **`[E]`** `~128 B` epitem + fdtable amortized |
| — Socket buffers (`sk_buff` in `memory.stat` `sock`) | **`0 B`** (idle, empty queues) | `tcp_rmem` default `4K/128K/32M`, `tcp_wmem` `4K/16K/4M` (`[A]` host sysctl); capped to `8K` in `main.rs:323-324` | **`[A]`** `sock_mib = 0.00` at 10k idle |
| — `nf_conntrack` | `~0.3 KiB` (host-global, **not** cgroup-charged) | — | **`[E]`** host table only |
| **2. TLS Library (`rustls 0.23.48` via `tokio-rustls`)** | **`~16.0–17.0 KiB`** | Handshake peak `~32–48 KiB`; write cap `64 KiB` (`DEFAULT_BUFFER_LIMIT` `[P]`) | **`[A]`/`[E]`** Total `anon` slope is `18.4–19.0 KiB`; subtracting `~1.5–2.0 KiB` Tokio task/future leaves `~16.5–17.0 KiB` in `ServerConnection` (`MessageDeframer` `~16 KiB` + cipher keys/state `~1 KiB`) |
| **3. Gateway / Tokio / Allocator (`anon`)** | **`~1.5–2.2 KiB`** | Active query `Vec<u8>` up to `write_buffer_session_max` (2 MiB) | **`[E]`** `tokio::spawn` task header + `handle_client`/`serve_authenticated` future (`~1.2–1.6 KiB`) + `ClientGuard` + `db: String` (2x) + `sni_host: String` + `Timeout` timer wheel node + `mimalloc` page overhead (`~10–15%`) |
| **4. Shared Structures (amortized over 10k)** | **`~0.1–0.2 KiB/conn`** | 1,000 `TenantRoute` entries (`~250 KiB`), `WriteGovernor` (`~150 KiB`), `PoolManager` (256–512 idle backends `~8–15 MiB` when warm) | **`[A]`** 0-client baseline `2.01 MiB` (musl) / `13.38 MiB` (mimalloc arenas) |

### 2.3 Measurement & Environment Sensitivity
- **RSS vs PSS vs Cgroup `memory.current`**: Process RSS (`193.79 MiB` at 10k `[A]`) **excludes** kernel `slab` (`45.33 MiB` `[A]`) and **double-counts** shared pages (`libc`/binary). Cgroup `memory.current` (`235.93 MiB`) is the only number that governs OOM kills on Docker and Fly.io.
- **Traffic history**: Before the first TLS record arrives, `rustls` buffers are smaller; after receiving a record, `MessageDeframer` retains its allocated capacity until drop. Similarly, `mimalloc` retains freed segments (`13.38 MiB` baseline vs `2.01 MiB` musl) unless purge timers fire.
- **Separate Reporting of Key Quantities (from our 10k / 1k-tenant `[A]` runs)**:
  - **Client connections**: `10,000` simultaneous authenticated TLS sessions (`235.93 MiB` idle).
  - **Active transactions**: `<= 32` global (`WriteGovernor` default) / up to `1,000` queued in synchronized burst.
  - **PostgreSQL backend connections**: `<= 256` (bench) / `<= 512` (`fly.gateway.toml`), `4` per tenant max.
  - **Writing tenant databases**: `1,000` distinct databases (`434`–`558` distinct writers in 20s sustained runs; `1,000/1,000` in synchronized burst).

---

## 3. Ranked Optimization Candidates

| Rank | Optimization | Expected Memory / Perf Impact | Effort | Risk | Notes |
| :---: | :--- | :--- | :---: | :---: | :--- |
| **1** | **`rustls::server::UnbufferedServerConnection` + `TcpStream::readable()` + Shared Bounded Buffer Pool** | **`[E]` -14 to -16 KiB/conn** (`anon` `18.7 -> ~2.5–4.0 KiB`; 10k total `~85–100 MiB`) | Medium–High | Medium | `UnbufferedServerConnection` exists in pinned `rustls 0.23.48` (`[P]`). Idle socket waits on `tcp.readable().await` with **zero** TLS/PG I/O buffers; borrows a 16 KiB slab buffer from a bounded pool (e.g., 512 buffers = `8 MiB`) only while decrypting/framing, then returns it immediately. Backpressure: if pool is exhausted during a burst, tasks await a semaphore permit before reading (kernel TCP window applies backpressure naturally). |
| **2** | **Shrink Tokio Future & Compact Idle State** | **`[E]` -0.8 to -1.5 KiB/conn** | Low | Low | Split `handle_client` handshake into a separate `async fn` whose locals drop before entering the idle loop; intern `tenant_id` to `u32` (4 B vs 2x `String` = 72+ B); drop `sni_host` after SNI check; replace per-connection `tokio::time::timeout` with a single global sweep or coarse timer wheel (`last_active: AtomicU32`). |
| **3** | **Fly Proxy `handlers = ["pg_tls"]` Edge TLS Offload** (see Section 4) | **`[E]` -16.5 KiB/conn** inside gateway (removes all client TLS from 256 MiB VM) | Low (config) | High (trust model) | Fly Proxy supports native PostgreSQL `SSLRequest` TLS termination (`[P]` `docs.fly.io/networking/services`), moving TLS memory off the 256 MiB machine. However, disables strict SNI-to-tenant enforcement inside the gateway unless PROXY protocol / trust boundary is accepted. |
| **4** | **kTLS via `UnbufferedServerConnection::dangerous_into_kernel_connection`** | **`[E]` -15 KiB/conn** userspace (offset by **`[E]` +1–2 KiB/conn** kernel `tls_context` slab) | High | High | Verified in `rustls 0.23.48` (`[P]`, replaces deprecated `dangerous_extract_secrets` which lacked TLS 1.3 ticket & KeyUpdate support). **Blocked/unverified locally**: host kernel `6.18.65` returns `ENOENT` on `setsockopt(SOL_TCP, TCP_ULP, "tls")` (`[A]`). Requires handling TLS 1.3 `KeyUpdate`, `close_notify`, and `NewSessionTicket` control records via `recvmsg`/`cmsg` (`SOL_TLS` / `TLS_GET_RECORD_TYPE`). |
| **5** | **Backend Transport Multiplexing / Non-TLS Local Hop to `air-server`** | **10–30x higher 1,000-tenant write TPS** on 1 vCPU (`[E]`) | Medium | Low | Fixes the 1,000-tenant write bottleneck (`28–33 TPS` `[A]` caused by LRU backend eviction + TLS/SCRAM re-handshakes when `max_aggregate_backends < 1,000`). Keep `verify-full` TLS across network boundaries; use Unix sockets or persistent multiplexed backend pools where co-located. |
| **6** | **Allocator Tuning (`jemalloc` w/ `dirty_decay_ms:1000` vs `mimalloc` vs `musl`)** | **`[A]`/`[E]` 5–12 MiB** baseline/hysteresis | Low | Low | Measured `[A]`: `mimalloc` raised baseline from `2.01 -> 13.38 MiB` (`+11.4 MiB`), but cut per-client slope by `0.56 KiB/conn` and raised OOM ceiling `10,807 -> 11,428`. `jemalloc` with `MALLOC_CONF="narenas:1,dirty_decay_ms:1000,muzzy_decay_ms:0"` avoids multi-arena bloat on 1 vCPU and returns freed pages promptly after disconnect storms. |
| **7** | **Custom `mio`/epoll State Machine (replacing `tokio::spawn`)** | **`[E]` -0.3 to -0.6 KiB/conn** | High | Medium | Eliminates Tokio task header (`~64–128 B`) and future padding, but complicates `tonic` gRPC integration. Only worth doing if Rank #1 + #2 still exceed target. |
| **8** | **OpenSSL 3.3 (`SSL_MODE_RELEASE_BUFFERS` / `SSL_free_buffers`)** | Worse than unbuffered `rustls` | Medium | Medium | Even with `SSL_MODE_RELEASE_BUFFERS` (`[P]` OpenSSL 3.3 docs), OpenSSL 3.x `SSL` + `EVP_CIPHER_CTX` + `BIO` structs retain **`[E]` ~6–12 KiB/conn** (PgBouncer with OpenSSL 3.3.7 measured `[A]` `26.1 KiB/conn` without release-buffers). |
| **9** | **TCP Buffer Tuning (`SO_RCVBUF` / `tcp_rmem`)** | **`[A]` 0 B saved when idle**; hurts active throughput | Low | Medium | Measured `[A]`: `sock_mib = 0.00` at 10k idle regardless of `SO_RCVBUF=8192`. Calling `setsockopt(SO_RCVBUF)` **disables Linux TCP autotuning** (`[P]`) and caps BDP on active queries. Remove `SO_RCVBUF`/`SO_SNDBUF` calls and rely on kernel `tcp_rmem` min=`4096`. |
| **10** | **Admission Control, Handshake Cap & WriteGovernor** | Protects tail latency & prevents OOM spikes | Low | Low | Already implemented in `air-rust-gateway`: `tls_handshake_sem(64)`, `IpTokenBucketLimiter`, `WriteGovernor` round-robin FIFO, `BufferBudget`. |
| **11** | **SIMD / Assembly** | **0 B memory saved**; CPU only | High | High | Not justified for memory. Handshake CPU is already inside `ring` (AES-NI / SHA-NI / P-256 assembly `[P]`). |

**What NOT to customize (especially on Fly.io):**
- **Do NOT write custom TLS crypto** (use `rustls` + `ring` / `aws-lc-rs`).
- **Do NOT write a userspace TCP stack** (DPDK/smoltcp incompatible with Fly Firecracker virtio-net and adds operational risk).
- **Do NOT build a custom Linux kernel** (Fly.io controls the Firecracker guest kernel; `sysctl` tuning is limited to container-namespaced net sysctls).

---

## 4. TLS on a Separate Proxy, kTLS, and Offload Assessment

1. **Separate TLS-Terminating Proxy Container/VM**:
   - **Total system memory**: Does **not** reduce total memory — it merely moves the `~180–200 MiB` TLS state (`[A]`) to another VM, while **doubling** TCP connection count (`10k` client sockets + `10k` proxy->gateway sockets = `20k` kernel sockets = **`[E]` ~90 MiB` total kernel slab** across both VMs).
   - **Operational & security cost**: Adds a network hop, extra failure domain, and loses direct client-cert/SNI visibility unless `PROXY protocol v2` is enabled.
2. **Fly.io Edge `pg_tls` Handler (`[[services.ports]] handlers = ["pg_tls"]`)**:
   - **Verified in Fly docs `[P]`** (`https://docs.fly.io/networking/services`, `https://docs.fly.io/reference/fly-proxy`): Fly Proxy natively handles PostgreSQL `SSLRequest` and terminates TLS at the edge, forwarding plaintext PostgreSQL over Fly's WireGuard private network to the Machine.
   - **Trade-off**: Zero TLS memory inside the 256 MiB gateway (`[E]` 10k clients would drop to `~60–70 MiB` total), **but** you must verify whether Fly's edge certificate covers your tenant wildcard SANs and whether plaintext-inside-WireGuard satisfies your security/compliance model (and Fly Proxy does not forward client SNI inside the PG StartupMessage, so `AIR_STRICT_SNI_BINDING` would have to be disabled).
3. **Kernel TLS (kTLS)**:
   - **Local verification `[A]`**: Tested on devbox kernel `6.18.65` via `setsockopt(IPPROTO_TCP, TCP_ULP=31, "tls")` -> `[Errno 2] No such file or directory`; `/proc/net/tls_stat` does not exist (`CONFIG_TLS` module not loaded/enabled).
   - **Fly.io verification**: **Cannot be verified here** (`flyctl` is not installed/authorized in this VM). Fly.io Firecracker kernels must be probed directly (`modprobe tls` / `setsockopt(TCP_ULP, "tls")`) before relying on kTLS. Even when available, kTLS moves cipher state into kernel slab (`~1–2 KiB/conn` `[E]`) and requires full `cmsg` handling for TLS 1.3 `KeyUpdate`, `NewSessionTicket`, and `close_notify` (`[P]` Linux `Documentation/networking/tls.rst`).

---

## 5. Recommended Design for the Next Rust Prototype Iteration

Keep **Rust** (`gateway/rust/`) — no language rewrite is needed. Apply these four targeted changes in order:
1. **TLS Layer**: Replace `tokio-rustls::TlsAcceptor` (`ServerConnection`) with **`rustls::server::UnbufferedServerConnection`** (`rustls 0.23.48`, `ring` provider, `NoServerSessionStorage`). Complete the handshake using a temporary stack/pooled buffer; once `AppData` phase begins, park the connection on `tcp.readable().await` with **0 B of I/O buffers**. On readability, borrow a 16 KiB buffer from a shared `ArrayQueue` pool (capped at e.g. 512 buffers = `8 MiB`), decrypt, parse PG frame, and immediately return the buffer.
2. **Runtime & Task Layout**: Keep `tokio` (`flavor = "current_thread"` on 1 vCPU), but box/separate the handshake phase from the idle loop so handshake structs (`ScramServer`, startup `HashMap`) do not inflate the idle future size. Intern `tenant_id` to `u32` via a shared `TenantInterner`, drop `sni_host` post-auth, and replace per-connection `tokio::time::timeout` with a single 30s idle-sweeper task.
3. **Allocator & Sockets**: Use `jemalloc` (`tikv-jemallocator`) configured with `narenas:1,dirty_decay_ms:1000,muzzy_decay_ms:0` (or benchmark against `mimalloc` with `MIMALLOC_PURGE_DELAY=1000`). Remove `set_recv_buffer_size(8192)` / `set_send_buffer_size(8192)` to restore kernel TCP autotuning.
4. **Pooling & gRPC**: Retain `PoolManager` (transaction pooling, `max_aggregate_backends=512`, `pool_max_backends=4`), `WriteGovernor` (bounded per-tenant FIFO + round-robin), and `tonic` mTLS `ControlClient` (`WatchTenantChanges` + `BatchTouchActivity`). For 1,000-tenant active writes, eliminate backend TLS+SCRAM churn by co-locating/multiplexing the gateway-to-server hop or scaling backend pool capacity.

---

## 6. Step-by-Step Reproducible Experiment & Profiling Plan

1. **Isolation & Topology**:
   - Gateway container: `docker run --memory=256m --memory-swap=256m --cpus=1 --ulimit nofile=65536:65536` (cgroup v2 `memory.max=268435456`, swap disabled).
   - Outside the 256 MiB cgroup: `air-pg-backend` (`postgres:17-alpine`, 1,000 provisioned tenant DBs, `ssl=on`, `scram-sha-256`), `air-bench-control` (mesh mTLS `AirDBControl` gRPC), and `air-gw-bench` load generator (`--ulimit nofile=65536:65536`, verify load-gen CPU < 70%, RAM < 4 GiB, ephemeral port range `ip_local_port_range` >= 28k or multiple client IPs).
2. **Idle Capacity & Hysteresis Ramp**:
   - Record 0-client baseline (`memory.current`, `memory.peak`, `memory.stat` `{anon, kernel, sock, slab, file}`, `/proc/<pid>/smaps_rollup` `Rss`/`Pss`, open FDs, and host `sudo cat /proc/slabinfo | grep -E 'TCP|sock_inode|filp|eventpoll|skbuff'` where root is available).
   - Ramp `1k -> 4k -> 8k -> 10k` clients (`sslmode=verify-full`, SCRAM-SHA-256, counted only after `ReadyForQuery('I')`). Hold each plateau until `memory.current` stabilizes (`>= 60s` dev / `10–30m` final), probing 50 random sessions every 5s with `SELECT 1`.
   - **Ramp down** `10k -> 4k -> 0` and re-measure after 30s to expose allocator retention / hysteresis.
   - Compute incremental bytes/connection via linear regression slope `(mem[8k] - mem[1k]) / 7000` separately for `anon`, `slab`, and `memory.current` (never add RSS + cgroup `memory.current`, as `memory.current` already includes process `anon` + `file` + kernel `slab` + `sock`).
3. **Profiling Runs (Separate from Clean Capacity Runs)**:
   - Heap profiling: `dhat-rs` (`--features dhat-heap`) or `heaptrack` / `jemalloc` `prof:true` at 4,000 idle clients to verify per-connection allocation sites.
   - Task inspection: `tokio-console` (`RUSTFLAGS="--cfg tokio_unstable"`) at 1,000 clients to confirm task count and future poll/idle state.
   - Future size check: nightly `RUSTFLAGS="-Zprint-type-sizes" cargo +nightly build --release` to print exact byte sizes of `handle_client` and `serve_authenticated`.
4. **Active Writes, Login Burst, and Churn**:
   - Hold 10k TLS clients across 1,000 tenant DBs; run open-loop writes (`100`, `1,000`, `5,000` offered TPS), 1,000-tenant synchronized burst, and 100 logins/s reconnect churn. Report offered TPS, committed TPS, distinct writing tenants, p95/p99 latency, errors, backend pool usage, queue depth, and peak cgroup memory.
   - Run identical commands against `air-gateway` (Go), `air-pgbouncer-gateway`, and `air-rust-gateway` via `benchmarks/gateway_bench/run_bench.sh`.

---

## 7. Pass/Fail Acceptance Test (10,000 Sessions + 1,000-Tenant Writes)

A candidate gateway build **PASSES** only if **all** criteria succeed across **two consecutive runs** without intrusive profilers:

1. **Phase 1 — 10,000 Idle Verified-TLS Hold (256 MiB cgroup, 1 CPU)**:
   - `10,000/10,000` clients authenticate via `sslmode=verify-full` + SCRAM-SHA-256 and receive `ReadyForQuery('I')`.
   - `0` OOM kills (`OOMKilled == false`) and `0` process restarts.
   - `memory.peak <= 204.8 MiB` (`>= 20%` headroom below 256 MiB).
   - After **10 minutes** idle with periodic `SELECT 1` probes, **`>= 99.0%`** (`>= 9,900`, target `>= 99.9%`) sessions remain connected and responsive.
2. **Phase 2 — Concurrent Writes Across 1,000 Tenant Databases (while 10,000 TLS clients stay connected)**:
   - All `1,000` distinct tenant databases commit writes with unique `op_id`s reconciled 1:1 against backend PostgreSQL (`0` silent drops, `0` cross-tenant leaks).
   - Sustained write tier (`>= 100` offered TPS, scaling to `1,000` TPS): error rate `< 0.1%`, p99 end-to-end commit latency `< 250 ms`, `memory.peak <= 230 MiB`, bounded queue depth.
3. **Phase 3 — Reconnect Burst Recovery**:
   - Disconnect `1,000` clients simultaneously and reconnect them at `>= 100 logins/s` while remaining `9,000` clients continue querying.
   - `>= 99.9%` reconnect success, `0` OOM kills, and post-burst `memory.current` returns within `<= 5%` of pre-burst steady state within 60 seconds.

---

## 8. Primary Sources & AIR Code References

### Primary Sources (`[P]`)
- **rustls `0.23.46–0.23.48`** (`UnbufferedServerConnection`, `rustls::kernel`, `dangerous_into_kernel_connection`, `ServerConnection::set_buffer_limit` 64 KiB default):
  - https://docs.rs/rustls/latest/rustls/server/struct.UnbufferedServerConnection.html
  - https://docs.rs/rustls/latest/rustls/kernel/index.html
  - https://docs.rs/rustls/latest/rustls/unbuffered/index.html
  - https://docs.rs/rustls/latest/src/rustls/conn.rs.html
- **Linux Kernel kTLS & TCP Memory**:
  - https://docs.kernel.org/networking/tls-offload.html
  - https://docs.kernel.org/networking/tls.html
  - https://string-wise.com/beyond-65k
- **OpenSSL `3.3.x`** (`SSL_MODE_RELEASE_BUFFERS`, `SSL_free_buffers`):
  - https://docs.openssl.org/3.3/man3/SSL_CTX_set_mode
- **PgBouncer `1.23.x`** (`pkt_buf`, `max_client_conn`, single-threaded event loop):
  - https://www.pgbouncer.org/config.html
- **Fly.io Proxy & `pg_tls` Handler**:
  - https://docs.fly.io/networking/services
  - https://docs.fly.io/reference/fly-proxy
  - https://docs.fly.io/apps/concurrency

### AIR Repository References (`[A]`)
- Rust gateway: `gateway/rust/Cargo.toml:1-34`, `gateway/rust/src/main.rs:44-135`, `gateway/rust/src/main.rs:321-706`, `gateway/rust/src/pool.rs:35-320`, `gateway/rust/src/control.rs:35-230`, `gateway/rust/src/pgwire.rs:146-163`
- PgBouncer prototype: `gateway/pgbouncer/entrypoint.sh:30-66`, `gateway/pgbouncer/hba.conf:1-6`, `cmd/air-pgbouncer-adapter/main.go`
- Fly deployment config: `deploy/fly/fly.gateway.toml:1-104`
- Measured `[A]` raw outputs & profiles: `benchmarks/gateway_bench/REPORT.md`, `benchmarks/gateway_bench/results/*.json`, `benchmarks/gateway_bench/profiles/*`
