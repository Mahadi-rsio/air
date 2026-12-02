# Production-Grade Infrastructure & Neon-Scale Architecture Plan (`Mahadi-rsio/air`)

**Date:** 2026-12-02  
**Baseline Commit:** `701ff06` on `main` (`57b0fc9` preserved; `.agents/teamwork/` excluded)  
**Scope:** Pooler, Gateway, Session & Transaction Lifecycle, Cross-Connection Consistency, ReadAdapter / Wire Protocol, Security, DoS Resilience, and High-Connection ("Many Connections Like Neon") Architecture.

---

## 1. Executive Summary

A comprehensive, read-only audit of `/home/antigravity/Mahadi-rsio/air` identified **28 distinct defects** across `internal/gateway/`, `internal/readadapter/`, `cmd/air-gateway/`, `cmd/air-read-engine/`, `internal/cell/`, `internal/control/`, and `deploy/fly/`:
- **9 Critical** (nil-pointer crash under concurrent disconnect, unauthenticated `air-read-engine` PG-wire with auto-tenant creation, cleartext client auth, pre-auth unbounded metrics OOM, cross-tenant global-slot starvation, extended-query `Flush`/`Sync` transaction & dirty-backend corruption, `air.read_watermark` client bypass, `ts.Reader` authorizer race, and non-native `globalLSN`/empty-generation watermark bypasses).
- **14 High** (plaintext gateway→PG17, SNI bypass on `database=postgres`, SQL smuggling in `reSetStmt`, fail-open admin auth, missing socket/idle/tx-idle/statement timeouts, unbounded read-engine backends & `WakeTenant` thundering herd, regex session-pinning bypasses & `ROLLBACK` GUC persistence, `DEALLOCATE`/`Close` desync, `CancelRequest` session-kill & `O(N_peers)` amplification, 25ms `MSG_PEEK` polling per query, `DeleteTenantDB` use-after-close, `SyncFromPrimary` per-query storm, catalog LSN advancement on failed table registration, and SQLite `c.mu` ignoring `ctx.Done()`).
- **5 Medium** (explicit tx bypassing `WriteGovernor`, per-checkout empty-query RTTs, `gwPID` collisions & TLS `close_notify` blind spot, unauthenticated tenant enumeration, generic `42000` SQLSTATEs, and SQLite C-heap / `tenantUsed` memory accounting gaps).

At high connection counts (10,000–100,000+ concurrent clients, Neon-style), `air` is currently constrained by `MaxClientConns=1024`, 1 goroutine/conn + 1 goroutine/query (`25ms` `MSG_PEEK` polling), per-client prepared statement maps, global-before-local slot acquisition, and synchronous per-query LSN/`DISCARD ALL` round-trips.

This document provides a **zero-mistake, phased engineering plan** (P0 → P1 → P2) with exact `file:line` references, concrete fixes, a Neon-scale target architecture, and mandatory verification gates.

---

## 2. Consolidated Defect & Vulnerability Inventory

### 2.1 Critical Findings (P0 — Immediate Production Blockers)

| ID | Area | Location (`file:line`) | Defect & Failure Scenario |
|---|---|---|---|
| **C1** | Gateway / Concurrency | `internal/gateway/pooler.go:43-48, 859-877, 1087-1184` | **Nil-pointer panic & data race on `BackendConn.Conn`:** `watchClientDisconnect` calls `b.Conn.Close()` without synchronization while `releaseCurrent`/`releaseReadBackend` -> `b.Close()` sets `b.Conn = nil` **before** `defer stopWatch()` executes. Concurrent client disconnect + backend I/O error crashes `air-gateway`. |
| **C2** | Security / Auth | `internal/readadapter/sqlite_server.go:1251-1267, 1286-1296, 1376-1437`; `deploy/fly/fly.read-engine.toml:13` | **Unauthenticated `air-read-engine` + auto-create tenant:** `performHandshake` accepts any `StartupMessage` without credentials, calls `getOrCreateTenant(dbName)` (auto-creating missing tenant stores), and returns `AuthenticationOk`. Service binds `[::]:5433`. |
| **C3** | Security / Auth | `internal/gateway/pooler.go:614-634`; `internal/gateway/config.go:77-113` | **Cleartext password auth & TLS off by default:** `authenticateClient` sends `BuildAuthCleartext()` (PG auth type `3`) and `DefaultConfig().RequireTLS` defaults to `false`. |
| **C4** | DoS / Memory | `internal/gateway/client_session.go:204`; `internal/gateway/metrics.go:209-210, 300-337, 461-520` | **Pre-auth unbounded metrics allocation:** `TryAcquireTenantUser(startupTenant, reqUser)` executes *before* `authenticateClient` and `ResolveTenant`. Arbitrary strings permanently allocate `m.tenants`/`m.users` entries, exhausting `GOMEMLIMIT=180MiB` and locking `/metrics`. |
| **C5** | Pooler / Deadlock | `internal/gateway/pooler.go:2201-2261, 2875-2931`; `deploy/fly/fly.gateway.toml:24-25` | **Global slot acquired before per-tenant slot:** `acquireSlot` acquires `acquireGlobalBackendSlot` (`MaxAggregateBackends=12`) *before* waiting up to 10s on `p.activeBackends < p.maxBackends`. One saturated tenant starves all other tenants. |
| **C6** | Tx / Wire Protocol | `internal/gateway/pooler.go:1465-2062, 2143, 2697-2782`; `internal/readadapter/sqlite_server.go:1357-1365, 2653-3022` | **Extended Query `Flush ('H')` & `Sync ('S')` corruption:** (a) In `pooler.go`, `Flush ('H')` skips `st.txStatus` updates; disconnecting before `'S'` returns a mid-tx/aborted backend to `idlePool` as clean. (b) In `sqlite_server.go`, `Sync ('S')` resets `txStatus == 'E'` to `'I'`; failed `Parse` doesn't suppress `Bind`/`Execute` until `Sync`; `Execute` ignores `maxRows`; `Bind` ignores result format codes. |
| **C7** | Watermark / Cross-Conn | `internal/gateway/pooler.go:1000-1013, 1055-1056`; `internal/readadapter/sqlite_server.go:2116-2123, 2331-2358` | **`air.read_watermark` client bypass:** Client `DISCARD ALL`, `RESET ALL`, or `SET air.read_watermark = 'off'` clears `sess.reqWatermark` on Read Engine while `pooler.go` `rb.ReadWatermark` stays cached (or `ensureSessionAndStmts` replays `SET air.read_watermark = 'off'` *before* `ensureReadBackendWatermark` short-circuits), disabling read-after-write enforcement. |
| **C8** | ReadAdapter / Concurrency | `internal/readadapter/sqlite_server.go:1536-1595, 1902-1906, 2920` | **Authorizer disabled concurrently on shared `ts.Reader`:** `refreshNativeCatalogWithSnap` calls `ts.Reader.SetReadOnlyAuthorizer(false)` under `ts.mu` without holding `ts.Reader.mu`, racing with concurrent `Query*` / `DescribeColumns` calls. |
| **C9** | Watermark / Snapshot | `internal/readadapter/sqlite_server.go:1780-1803, 1877-1885, 2885-2921`; `internal/readadapter/adapter.go:123-135` | **Watermark & `Describe` enforcement gaps:** Non-native mode falls back to `s.globalLSN` (`0x1000000`) when `SyncedLSN == 0`; `validateGeneration` passes any generation when `activeGen == ""`; `handleDescribe` uses `sess.sessionCtx()` (bypasses watermark, timeout, `scheduler`, and `ts.sem`). |

### 2.2 High-Severity Findings (P1 — Reliability, Security & Isolation)

| ID | Area | Location (`file:line`) | Defect & Failure Scenario |
|---|---|---|---|
| **H1** | Security / TLS | `internal/cell/agent.go:506`; `internal/gateway/pooler.go:2351-2360`; `internal/gateway/client_session.go:254` | **Plaintext Gateway → PG17 backend:** `WriteTenantConfigs` sets `ssl = off` and primary `acquireBackend` / `proxyBidirectional` dial plaintext TCP. |
| **H2** | Security / Isolation | `internal/gateway/auth.go:57-71`; `internal/gateway/client_session.go:179-202` | **SNI tenant bypass:** `ExtractTenant` falls back to `params["user"]` when `database == "postgres"`, while `client_session.go:196` skips `sniTenant != dbTenant` check when `dbTenant == "postgres"`. |
| **H3** | Security / SQL | `internal/gateway/sql_inspect.go:5-24`; `internal/gateway/pooler.go:760-769, 1199-1275` | **Regex bypass & SQL smuggling:** `^`-anchored regexes miss multi-statement/commented `CREATE TEMP TABLE`, `LISTEN`, `SET ROLE`, `DECLARE ... CURSOR WITH HOLD`, `set_config(..., false)`. `reSetStmt` captures trailing `; <stmt>` into `st.sessionVars` and replays it on future backends. `SET` inside a `ROLLBACK`ed tx persists in `st.sessionVars` and replays in random map order. |
| **H4** | Security / Admin | `internal/gateway/admin_grpc.go:28-31, 50-182`; `admin_http.go:109-112`; `mesh_ha.go:504-507`; `internal/control/grpc.go:41-44` | **Fail-open admin auth & missing `ValidateTenantID`:** Empty `AIR_INTERNAL_TOKEN` disables auth on all 4 admin/control servers; `AdminGRPCServer` never calls `ValidateTenantID`. |
| **H5** | DoS / Timeouts | `internal/gateway/pooler.go:54-78, 2151-2182, 2492-2691`; `config.go:88`; `disconnect.go:78-88`; `cmd/air-gateway/main.go:282-286`; `sqlite_server.go:1255` | **Missing socket/idle/tx/statement deadlines & accept-loop stall:** No read/write deadlines on `b.Conn` after dial; `ClientIdleTimeoutMS` defaults to `0`; no `idle_in_transaction_session_timeout` or `statement_timeout`; `main.go:283` does synchronous 1s write inside `Accept()`; `sqlite_server.go:1255` clears deadline. |
| **H6** | Pooler / Scale | `internal/gateway/pooler.go:2328-2363, 2393-2459` | **Unbounded read-engine backends & `WakeTenant` thundering herd:** `acquireReadBackend` has no active-connection semaphore; `acquireBackend` calls `wake()` without `singleflight`. |
| **H7** | Extended Query | `internal/gateway/pooler.go:1653-1663, 1700-1710, 1752-1759, 1806-1808` | **Prepared statement desync:** `DEALLOCATE ALL` and `Close ('C')` mutate `st.clientStmts`/`targetB.PreparedStmts` without `undoParses`; `rollbackParses()` deletes batch `Parse`s even when `Parse` succeeded before a `Bind`/`Execute` error. |
| **H8** | RAW / Discovery | `internal/gateway/tenant_watermark.go:258-294`; `internal/gateway/discovery.go:187-200, 600-606, 740, 776-784` | **Mutating function & `Generation` gaps:** `statementMutatesState` returns `false` on `RouteReasonCapabilityFallback` (custom write functions don't advance watermark); `TenantDiscovery` never populates `TenantRoute.Generation` and `reconcileSnapshot` ignores `FencingEpoch` changes when `State`/`Port` match. |
| **H9** | ReadAdapter / Cancel & TLS | `internal/readadapter/sqlite_server.go:595-597, 1278, 1391-1397` | **`CancelRequest` kills entire session & `SSLRequest` declined:** `s.sessions[pid]` stores `connCancel` instead of query-scoped cancel; `SSLRequest` returns `'N'` even when `WireTLS` is configured. |
| **H10** | ReadAdapter / Framing | `internal/readadapter/sqlite_server.go:2182-2187, 2402-2455, 2736, 3371-3401` | **`splitSQLStatements`, `COPY`, & `Bind` framing bugs:** `splitSQLStatements` ignores comments/`E'...'`/`$$...$$`; `COPY TO STDOUT` doesn't escape `\t`/`\n`/`\r`/`\\`; `COPY FROM` doesn't drain `CopyData`; `handleBind` treats `plen < -1` as NULL. |
| **H11** | Watermark / Session | `internal/readadapter/sqlite_server.go:2300-2363` | **Case-sensitive `SET` prefixes & `SET LOCAL` persistence:** `SET session ...` fails to strip prefix; `SET LOCAL air.read_watermark` persists across transactions. |
| **H12** | ReadAdapter / Catalog | `internal/readadapter/sqlite_server.go:1605-1671` | **Catalog LSN advances on failed table registration:** `UnregisterNativeTable` runs before `RegisterNativeTableWithOptimizer`, and `slot.catalogLSN` advances even when registration fails. |
| **H13** | ReadAdapter / Locking | `internal/readadapter/sqlite_cgo.go:484-491`; `internal/readadapter/sqlite_server.go:79, 815` | **Non-native `ts.Reader` serialization & un-cancellable lock wait:** `c.mu.Lock()` blocks before `ctx.Err()` check. |
| **H14** | ReadAdapter / Lifecycle | `internal/readadapter/sqlite_server.go:695-736, 2265-2268` | **`DeleteTenantDB` use-after-close & `SyncFromPrimary` storm:** `DeleteTenantDB` closes DBs/vtabs without draining active queries; non-native `SELECT` calls `SyncFromPrimary(context.Background())` on every query. |

### 2.3 Medium-Severity Findings (P1/P2)

| ID | Area | Location (`file:line`) | Defect & Failure Scenario |
|---|---|---|---|
| **M1** | Security / Enumeration | `internal/gateway/client_session.go:204-237`; `pooler.go:2076` | Pre-auth `ResolveTenantNoWake` + `route.State` leaks distinct SQLSTATEs (`3D000`/`57P03`/`28P01`) and raw gRPC errors. |
| **M2** | Pooler / Perf & Gov | `internal/gateway/pooler.go:671-674, 2303-2314` | Explicit `BEGIN...COMMIT` bypasses `WriteGovernor`; unconditional `execSimpleBackend(b, "")` + `DISCARD ALL;` adds per-query RTTs. |
| **M3** | Pooler / Cancel & TLS | `internal/gateway/pooler.go:2065-2066`; `disconnect.go:34-56`; `mesh_ha.go:380-400` | Per-pool `gwPID` (`10000 + clientID%50000`) collides across tenants; `MSG_PEEK` misses TLS `close_notify`; `CancelRequest` broadcasts to all `peers` (`O(N_peers)`). |
| **M4** | ReadAdapter / SQLSTATE | `internal/readadapter/sqlite_server.go:1460, 2373, 2672, 2988, 3009` | Generic `"42000"` returned instead of `57014`, `53200`, `54000`, `42P01`, `42704`. |
| **M5** | ReadAdapter / Memory | `internal/readadapter/sqlite_cgo.go:699-791`; `sqlite_vtab.go:64, 76`; `memory_budget.go:93` | Streaming releases budget every 128 rows; `pgRowBufPool`, C-heap `realloc`, and SQLite internal sort/hash heap (`sqlite3_soft_heap_limit64`) are un-enforced; `tenantUsed` never pruned. |

---

## 3. Phased Production-Grade Remediation Plan

### Phase 0 (P0): Immediate Stability, Auth & Data-Integrity Fixes
1. **Thread-Safe `BackendConn.Close()` & Watcher Ordering (`C1`):**
   - Protect `BackendConn.Conn` with `closeOnce sync.Once` + `mu sync.Mutex` (or `atomic.Pointer[net.Conn]`) so `Close()` is idempotent and never nils `b.Conn` while `watchClientDisconnect` reads it.
   - Always invoke `stopWatch()` **before** `releaseCurrent`/`releaseReadBackend` on error paths (avoid `defer stopWatch()` outliving `b.Close()`).
2. **Authenticate `air-read-engine` & Disable Auto-Create (`C2`):**
   - Require `AIR_INTERNAL_TOKEN` (via PG password/startup parameter or mandatory mTLS client cert CN/SAN verification) in `performHandshake` (`sqlite_server.go:1376`).
   - Replace `s.getOrCreateTenant(dbName)` in `serveConn` (`1264`) with `s.getExistingTenant(dbName)` (provision tenants strictly via authenticated Admin/Control gRPC).
3. **Fix `acquireSlot` Ordering (`C5`):**
   - In `pooler.go:2211-2259`, acquire the **per-tenant** semaphore (`p.semMu`/`p.semCond`) **first**, unlock `p.semMu` after incrementing `p.activeBackends`, and *then* call `pm.acquireGlobalBackendSlot(ctx)` (with non-blocking try-acquire or bounded timeout), calling a dedicated `releaseTenantSlot()` on global failure so `pm.releaseGlobalBackendSlot()` is never double-released.
4. **Move Metrics Tracking Post-Auth & Bound Cardinality (`C4`, `M1`):**
   - Move `metrics.TryAcquireTenantUser` (`client_session.go:204`) to execute **after** `ResolveTenant` + `authenticateClient`. Add LRU/TTL eviction for `m.tenants`/`m.users`. Unify pre-auth failures to `28000`/`28P01` without raw gRPC error strings.
5. **Fix Extended-Query `Flush ('H')` & `Sync ('S')` State Machines (`C6`):**
   - In `pooler.go`: track `st.extInFlight` and `st.extErrored` across `'H'` batches; never pass `dirty=false` to `releaseCurrent` if `st.extInFlight` is true.
   - In `sqlite_server.go`: remove `if sess.txStatus == 'E' { sess.txStatus = 'I' }` from `case 'S'` (`1357-1359`); add `inExtendedError bool` to suppress `P`/`B`/`D`/`E`/`C` until `'S'`; parse `maxRows` in `handleExecute` and result format codes in `handleBind`.
6. **Close All `air.read_watermark` & `ts.Reader` Bypasses (`C7`, `C8`, `C9`):**
   - Reject client-originated `SET`/`RESET` of `air.read_watermark` in `sqlite_server.go` (or treat `air.read_watermark` as a privileged gateway-only GUC / per-query wire attribute) AND invalidate `rb.ReadWatermark = ""` in `pooler.go` on any `DISCARD`/`RESET`, keeping `ensureSessionAndStmts` **before** `ensureReadBackendWatermark` (`pooler.go:1056, 1855`) so gateway-enforced `SET air.read_watermark` always runs last and cannot be overwritten.
   - In `sqlite_server.go:1879`, remove the `s.globalLSN` fallback when `SyncedLSN == 0` (return `SnapshotBehindError`).
   - In `adapter.go:130`, require `activeGen != ""` when `generation != ""` (fail closed).
   - Pass `sess.queryCtx()` to `describeReaderColumns` (`sqlite_server.go:2885`).
   - Never call `ts.Reader.SetReadOnlyAuthorizer(false)` while other goroutines can access `ts.Reader`. Do NOT acquire `ts.Reader.mu` externally before calling `SetReadOnlyAuthorizer`/`RegisterNativeTableWithOptimizer` (Go `sync.Mutex` is non-reentrant and would self-deadlock); instead use an internal `SQLiteConn` method that holds `c.mu` once, or route through `readerPool` slots.

### Phase 1 (P1): Security, Timeouts, Session Isolation & Lifecycle Hardening
1. **Transport & Auth Hardening (`C3`, `H1`, `H2`, `H4`):**
   - Implement server-side `SCRAM-SHA-256` in `authenticateClient` (`pooler.go:614`); default `RequireTLS=true` (`config.go:84`).
   - Enable `ssl = on` in `WriteTenantConfigs` (`agent.go:506`) and use mTLS between `air-gateway` and PG17 (`pooler.go:2351`, `client_session.go:254`).
   - Support PG `SSLRequest` (`80877103`) -> `'S'` -> `tls.Server` in `sqlite_server.go`.
   - Enforce `sniTenant == startupTenant` in `client_session.go:196` even when `database == "postgres"`.
   - Fail closed on empty `AIR_INTERNAL_TOKEN` in `admin_grpc.go`, `admin_http.go`, `mesh_ha.go`, `control/grpc.go`, and call `ValidateTenantID` in every `AdminGRPCServer` RPC.
2. **Mandatory Deadlines & Timeouts (`H5`):**
   - Set `SetReadDeadline`/`SetWriteDeadline` on all backend PG & Read Engine operations (`dialAndStartupCtx`, `execSimpleBackend`, `queryLSNBackend`, `relayUntilReadyWithHook`); tie `qctx.Done()` to closing `b.Conn`.
   - Default `ClientIdleTimeoutMS = 300000` (5m), `idle_in_transaction_session_timeout = 60000` (60s), `statement_timeout = 30000` (30s), and extended-query assembly timeout (`5s`).
   - Move `main.go:283` rejection write out of the `Accept()` loop into a bounded rejector worker pool.
3. **AST-Based Session Inspection & Transactional GUC Tracking (`H3`, `H7`, `H8`):**
   - Replace `^`-anchored regexes (`sql_inspect.go:5-24`) with `ParseSQLAST` (`sql_ast.go`) to detect multi-statement/commented `SET`/`RESET`/`PREPARE`/`DEALLOCATE`/`LISTEN`/`CREATE TEMP TABLE`/`SET ROLE`/`DECLARE CURSOR WITH HOLD`/`set_config`.
   - Reject SQL smuggling in `SET` values using strict AST/quoting validation; track `pendingSessionVars` inside transactions and discard on `ROLLBACK`/`'E'`; replay `sessionVars` in deterministic insertion order.
   - Fix `Close ('C')` / `DEALLOCATE ALL` / `rollbackParses()` (`pooler.go:1653-1808`) by updating `st.clientStmts`/`targetB.PreparedStmts` on observed `ParseComplete ('1')` / `CloseComplete ('3')`.
   - In `tenant_watermark.go:286-294`, treat `RouteReasonCapabilityFallback` as mutating (`true`); propagate `Generation` and `FencingEpoch` in `discovery.go`.
4. **Concurrency & ReadAdapter Lifecycle (`H6`, `H9`, `H10`, `H11`, `H12`, `H13`, `H14`, `M4`, `M5`):**
   - Add `readSem` (`maxReadBackends`) in `acquireReadBackend`/`releaseReadBackend`; wrap `wake()` in `singleflight.Group` per `TenantPool`.
   - In `sqlite_server.go`: store query-scoped `activeQueryCancel` in `s.sessions[pid]`; fix `splitSQLStatements`, `COPY TO STDOUT` escaping, `COPY FROM` drain, `handleBind` `plen < -1`, case-insensitive `SET SESSION/LOCAL`, `slot.catalogLSN` advancement only on full registration success, `sync.WaitGroup` drain in `DeleteTenantDB`, and `ctx.Done()`-aware lock acquisition. Remove per-query `SyncFromPrimary(context.Background())`.
   - Map accurate SQLSTATEs (`57014`, `53200`, `54000`, `42P01`, `42704`) and enforce `sqlite3_soft_heap_limit64` + `tenantUsed` pruning.

### Phase 2 (P2): Neon-Scale High-Connection Architecture (10,000–100,000+ Connections)

To scale `air` to Neon-class connection counts (10k–100k+ concurrent client connections per gateway tier with 100-connection PG17 compute cells):

```
Clients (10k–100k+ TLS 1.3 / SNI, SCRAM-SHA-256 or JWT)
   │
   ▼  [L4 Anycast / SNI-aware LB]
┌───────────────────────────────────────────────────────────────────────────┐
│ air-gateway (Stateless Edge Pooler Tier, N replicas)                      │
│  1. Netpoll / Epoll Reactor (EPOLLRDHUP, zero 25ms MSG_PEEK polling)      │
│  2. Pre-Auth Token Bucket + Bounded Async Rejector + TLS/SNI -> tenant_id │
│  3. Two-Stage Admission: Per-Tenant Wait Queue -> Fair DRR -> Global Pool │
│  4. Virtualized Prepared-Stmt Cache: sha256(sql + paramOIDs) + LRU/backend│
│  5. Singleflight Wake Coalescer + Bounded Cold-Start Hold Queue           │
│  6. O(1) CancelRouter: nodeID[31:20] + slot[19:0] in gwPID + rand secret  │
│  7. Pinning Containment: <=20% pool quota + idle-pinned eviction on Drain  │
└───────┬─────────────────────────────┬─────────────────────────┬───────────┘
        │ mTLS + SCRAM                │ mTLS + Signed Token     │ gRPC mTLS
        ▼                             ▼                         ▼
  PG17 Write Cell              air-read-engine            air-server (Control)
  (100 max_conns)              (push LSN watermark)       (singleflight wake)
```

Key architectural upgrades:
1. **Eliminate 25ms `MSG_PEEK` Polling (`D5`):** Replace `watchClientDisconnect` goroutine-per-query with `epoll`/`netpoll` `EPOLLRDHUP` (via `syscall.EpollWait` in a single shared poller goroutine or `cloudwego/netpoll`), cutting 400k syscalls/s at 10k active queries to event-driven zero-overhead wakeups.
2. **Global Virtualized Prepared-Statement Cache:** Key `BackendConn.PreparedStmts` by `sha256(normalizedSQL + paramOIDs)` (bounded LRU, e.g., 256 per backend) instead of `clientID`. 10,000 clients running the same parameterized query share **1** backend prepared statement, eliminating PG backend memory bloat.
3. **Two-Stage Admission & Deficit Round-Robin (DRR) Scheduling:** Decouple client socket admission (up to 100k idle/multiplexed connections with 16KB slab buffers) from backend checkout (`PoolMaxBackends` per tenant, `MaxAggregateBackends` global). Per-tenant bounded wait queues feed a DRR scheduler so noisy tenants cannot starve others.
4. **O(1) `CancelRouter` (`M3`):** Encode `gatewayNodeID` (12 bits) + `localConnSlot` (20 bits) in `gwPID` with a `crypto/rand` 32-bit `gwSecret` (no deterministic fallback), routing `CancelRequest` directly to the owning peer in O(1) instead of `O(N_peers)` sequential gRPC broadcast, protected by a per-IP token bucket.
5. **Zero-RTT Healthy Checkout & Dirty-Flagged Reset (`M2`):** Skip `execSimpleBackend(b, "")` when a backend was used within `< 5s` (relying on `EPOLLRDHUP`/TCP keepalive). Track whether a client actually mutated GUCs/temp state; only run `RESET ALL; DEALLOCATE ALL;` (or `DISCARD ALL;`) when dirty.
6. **Push-Based LSN/Watermark Streaming & Pinning Containment (`D4`, `M2`):** Stream replica/pageserver `replay_lsn` over gRPC/heartbeat instead of synchronous `SELECT pg_last_wal_replay_lsn()` per query; cap `sessionPinned` connections per tenant (e.g., 20% of `PoolMaxBackends`) and evict idle pinned sessions on `RequestDrain`.

---

## 4. Verification & Rollout Gates

Every phase MUST pass these independent gates before advancing:
1. **Race & Unit Suite:**
   - `go test -race ./cmd/air-gateway/... ./internal/gateway/...`
   - `go test -race ./cmd/air-read-engine/... ./internal/readadapter/...`
2. **Mandatory New Regression Tests:**
   - **P0:** (a) Concurrent client disconnect + backend I/O error under `-race` (`C1`); (b) unauthenticated `air-read-engine` rejection (`C2`); (c) saturated tenant vs healthy tenant global-slot fairness (`C5`); (d) pre-auth garbage tenant/user metrics cardinality cap (`C4`); (e) `Parse+Bind+Execute+Flush('H')` + disconnect dirty-backend test & `Sync` keeping `txStatus == 'E'` (`C6`); (f) `SET air.read_watermark = 'off'` / `DISCARD ALL` client bypass attempt (`C7`); (g) concurrent `refreshNativeCatalogWithSnap` + `Query` under `-race` (`C8`).
   - **P1:** (h) SNI `tenant_a` with `database=postgres user=tenant_b` rejection (`H2`); (i) multi-statement `SELECT 1; CREATE TEMP TABLE ...` & `BEGIN; SET ...; ROLLBACK;` (`H3`); (j) `SELECT custom_write_fn()` advancing `tenantWatermarkTracker` (`H8`); (k) `CancelRequest` cancelling only active query without closing session (`H9`).
   - **P2:** (l) 10,000+ concurrent client connections stress test (`pgbench`/custom Go loadgen) verifying RSS `< 180MiB`, zero goroutine leaks, and p99 checkout latency under tenant saturation.
3. **Rollout Strategy:** Deploy P0 behind targeted feature flags where needed (`AIR_ENFORCE_READ_ENGINE_AUTH`, `AIR_STRICT_SNI_BINDING`) with canary metrics (`auth_reject_total`, `watermark_bypass_blocked_total`, `slot_wait_timeout_total`) before enabling globally.
