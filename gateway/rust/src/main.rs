mod admin_grpc;
mod admin_http;
mod compact;
mod config;
mod control;
mod metering;
mod pgwire;
mod pool;
mod ratelimit;
mod scram;
mod sql_router;
mod unbuffered_tls;
mod write_governor;

use admin_grpc::{serve_admin_grpc, GatewayAdminImpl};
use admin_http::{spawn_admin_http, AdminHttpDeps, GatewayMetrics};
use compact::TenantInterner;
use config::GatewayConfig;
use control::{ControlClient, PageserverClient, ReadEngineClient};
use dashmap::DashMap;
use metering::MeteringLogger;
use pgwire::{
    build_auth_ok, build_auth_sasl, build_auth_sasl_continue, build_auth_sasl_final,
    build_backend_key_data, build_error_response, build_param_status, build_ready_for_query,
    parse_startup_params, read_pg_packet, validate_tenant_id, write_pg_packet, CANCEL_REQUEST_CODE,
    GSSENC_REQUEST_CODE, MAX_STARTUP_BYTES, PG_PROTOCOL_V3, SSL_REQUEST_CODE,
};
use pool::{BackendConn, CancelTarget, PoolManager};
use ratelimit::IpTokenBucketLimiter;
use rustls::pki_types::{CertificateDer, PrivateKeyDer};
use rustls::{ClientConfig, RootCertStore, ServerConfig};
use scram::ScramServer;
use sql_router::{decide_route, RouteTarget, RoutingMetrics, SessionRouteContext};
use std::collections::HashMap;
use std::fs::File;
use std::io::BufReader;
use std::net::IpAddr;
use std::sync::atomic::{AtomicU32, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::Semaphore;
use tokio_rustls::{TlsAcceptor, TlsConnector};
use unbuffered_tls::BufferPool;
use write_governor::{BufferBudget, WriteGovernor};

#[cfg(feature = "dhat-heap")]
#[global_allocator]
static ALLOC: dhat::Alloc = dhat::Alloc;

#[cfg(not(feature = "dhat-heap"))]
#[global_allocator]
static GLOBAL: mimalloc::MiMalloc = mimalloc::MiMalloc;

struct GatewayState {
    cfg: GatewayConfig,
    tls_server_cfg: Arc<ServerConfig>,
    tls_acceptor: TlsAcceptor,
    io_buf_pool: Arc<BufferPool>,
    interner: TenantInterner,
    control: ControlClient,
    read_engine: Option<ReadEngineClient>,
    pool: Arc<PoolManager>,
    metrics: Arc<GatewayMetrics>,
    routing: Arc<RoutingMetrics>,
    write_gov: Arc<WriteGovernor>,
    buf_budget: Arc<BufferBudget>,
    metering: Arc<MeteringLogger>,
    pre_auth_limiter: IpTokenBucketLimiter,
    tenant_clients: DashMap<String, usize>,
    tenant_max_conns: Arc<DashMap<String, usize>>,
    tls_handshake_sem: Semaphore,
    next_gw_pid: AtomicU32,
}

fn load_certs(path: &str) -> Result<Vec<CertificateDer<'static>>, Box<dyn std::error::Error>> {
    let f = File::open(path)?;
    let mut reader = BufReader::new(f);
    let certs: Vec<_> = rustls_pemfile::certs(&mut reader).collect::<Result<_, _>>()?;
    Ok(certs)
}

fn load_private_key(path: &str) -> Result<PrivateKeyDer<'static>, Box<dyn std::error::Error>> {
    let f = File::open(path)?;
    let mut reader = BufReader::new(f);
    let key = rustls_pemfile::private_key(&mut reader)?
        .ok_or("no private key found in PEM file")?;
    Ok(key)
}

fn parse_sni_tenant(sni: &str) -> Option<&str> {
    let trimmed = sni.trim();
    if trimmed.is_empty() || trimmed.parse::<IpAddr>().is_ok() {
        return None;
    }
    let dot = trimmed.find('.')?;
    if dot == 0 {
        return None;
    }
    Some(&trimmed[..dot])
}

fn extract_tenant<'a>(sni: &'a str, params: &'a HashMap<String, String>) -> Option<&'a str> {
    if let Some(db) = params.get("database").map(|s| s.trim()) {
        if !db.is_empty() && db != "postgres" {
            return Some(db);
        }
    }
    if let Some(user) = params.get("user").map(|s| s.trim()) {
        if !user.is_empty() && !user.eq_ignore_ascii_case("postgres") && user != "app_user" {
            return Some(user);
        }
    }
    parse_sni_tenant(sni)
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    #[cfg(feature = "dhat-heap")]
    let dhat_profiler = Arc::new(parking_lot::Mutex::new(Some(
        dhat::Profiler::builder()
            .file_name("/tmp/dhat-heap.json")
            .build(),
    )));

    let _ = rustls::crypto::ring::default_provider().install_default();
    let cfg = GatewayConfig::from_env().map_err(|e| format!("invalid config: {}", e))?;

    // Server TLS config (for incoming PostgreSQL clients)
    let certs = load_certs(&cfg.tls_cert_path)?;
    let key = load_private_key(&cfg.tls_key_path)?;
    let mut server_cfg = ServerConfig::builder()
        .with_no_client_auth()
        .with_single_cert(certs, key)?;
    server_cfg.session_storage = Arc::new(rustls::server::NoServerSessionStorage {});
    server_cfg.max_fragment_size = Some(4096);
    let tls_server_cfg = Arc::new(server_cfg);
    let tls_acceptor = TlsAcceptor::from(tls_server_cfg.clone());

    let io_pool_size: usize = std::env::var("AIR_IO_BUF_POOL_SIZE")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(256);
    let io_buf_pool = BufferPool::new(io_pool_size);

    // Backend TLS config (verify-full against CA)
    let mut root_store = RootCertStore::empty();
    if !cfg.backend_tls_ca.is_empty() {
        for c in load_certs(&cfg.backend_tls_ca)? {
            root_store.add(c)?;
        }
    }
    let client_cfg = ClientConfig::builder()
        .with_root_certificates(root_store)
        .with_no_client_auth();
    let tls_connector = TlsConnector::from(Arc::new(client_cfg));

    // Control plane gRPC client (mesh mTLS + internal token)
    let control = ControlClient::connect(
        &cfg.db_grpc_addr,
        cfg.internal_token.clone(),
        cfg.backend_host.clone(),
        &cfg.mesh_tls_ca,
        &cfg.mesh_tls_cert,
        &cfg.mesh_tls_key,
    )
    .await
    .map_err(|e| format!("ControlClient::connect failed: {}", e))?;

    for i in 0..15 {
        if control.sync_initial().await.is_ok() {
            break;
        }
        if i == 14 {
            eprintln!("[air-rust-gateway] warning: initial ListDatabases failed, continuing with WatchTenantChanges");
        } else {
            tokio::time::sleep(Duration::from_secs(1)).await;
        }
    }
    control.spawn_background_tasks();

    let read_engine = if !cfg.read_engine_grpc_addr.is_empty() {
        match ReadEngineClient::connect(
            &cfg.read_engine_grpc_addr,
            cfg.internal_token.clone(),
            &cfg.mesh_tls_ca,
            &cfg.mesh_tls_cert,
            &cfg.mesh_tls_key,
        )
        .await
        {
            Ok(re) => {
                re.spawn_lsn_watcher();
                Some(re)
            }
            Err(e) => {
                eprintln!("[air-rust-gateway] read-engine gRPC warning: {}", e);
                None
            }
        }
    } else {
        None
    };

    let pageserver = if !cfg.pageserver_grpc_addr.is_empty() {
        match PageserverClient::connect(
            &cfg.pageserver_grpc_addr,
            cfg.internal_token.clone(),
            &cfg.mesh_tls_ca,
            &cfg.mesh_tls_cert,
            &cfg.mesh_tls_key,
        )
        .await
        {
            Ok(ps) => Some(ps),
            Err(e) => {
                eprintln!("[air-rust-gateway] pageserver gRPC warning: {}", e);
                None
            }
        }
    } else {
        None
    };

    let pool = Arc::new(PoolManager::new(
        tls_connector,
        cfg.max_aggregate_backends,
        cfg.pool_max_backends,
    ));
    let metrics = GatewayMetrics::new(cfg.cordoned_on_start);
    let routing = Arc::new(RoutingMetrics::default());
    let write_gov = WriteGovernor::new(
        cfg.write_governor_enabled,
        cfg.write_max_global,
        cfg.write_max_per_tenant,
        cfg.write_queue_max,
        cfg.write_queue_timeout_ms,
    );
    let buf_budget = Arc::new(BufferBudget::new(cfg.write_buffer_global_max));
    let metering = MeteringLogger::start(
        cfg.billing_enabled,
        &cfg.metering_log_dir,
        cfg.metering_max_file_bytes,
    );
    let tenant_max_conns = Arc::new(DashMap::with_capacity(1024));

    let admin_deps = Arc::new(AdminHttpDeps {
        internal_token: cfg.internal_token.clone(),
        allow_insecure_no_token: cfg.allow_insecure_no_token,
        control: control.clone(),
        pool: pool.clone(),
        metrics: metrics.clone(),
        routing: routing.clone(),
        write_gov: write_gov.clone(),
        buf_budget: buf_budget.clone(),
        metering: metering.clone(),
        read_engine: read_engine.clone(),
        pageserver: pageserver.clone(),
        io_buf_pool: Some(io_buf_pool.clone()),
        #[cfg(feature = "dhat-heap")]
        dhat_profiler: dhat_profiler.clone(),
    });
    spawn_admin_http(cfg.admin_addr.clone(), admin_deps.clone(), false);
    if !cfg.private_http_addr.is_empty() {
        spawn_admin_http(cfg.private_http_addr.clone(), admin_deps, true);
    }

    if !cfg.admin_grpc_addr.is_empty() {
        let admin_svc = GatewayAdminImpl {
            internal_token: cfg.internal_token.clone(),
            allow_insecure_no_token: cfg.allow_insecure_no_token,
            control: control.clone(),
            pool: pool.clone(),
            write_gov: write_gov.clone(),
            tenant_max_conns: tenant_max_conns.clone(),
            read_engine: read_engine.clone(),
            pageserver,
            default_backend_host: cfg.backend_host.clone(),
            default_re_host: cfg.read_engine_host.clone(),
            default_re_port: cfg.read_engine_port,
        };
        let addr = cfg.admin_grpc_addr.clone();
        let ca = cfg.mesh_tls_ca.clone();
        let cert = cfg.mesh_tls_cert.clone();
        let mkey = cfg.mesh_tls_key.clone();
        tokio::spawn(async move {
            if let Err(e) = serve_admin_grpc(addr, admin_svc, ca, cert, mkey).await {
                eprintln!("[air-rust-gateway] GatewayAdmin gRPC error: {}", e);
            }
        });
    }

    let pool_reap = pool.clone();
    let idle_ttl = cfg.pool_idle_timeout_sec;
    tokio::spawn(async move {
        let mut t = tokio::time::interval(Duration::from_secs(30));
        loop {
            t.tick().await;
            pool_reap.evict_expired_idle(idle_ttl);
        }
    });

    let state = Arc::new(GatewayState {
        pre_auth_limiter: IpTokenBucketLimiter::new(
            cfg.pre_auth_rate_per_sec,
            cfg.pre_auth_burst,
            cfg.pre_auth_max_tracked_ips,
        ),
        cfg,
        tls_server_cfg,
        tls_acceptor,
        io_buf_pool,
        interner: TenantInterner::new(),
        control,
        read_engine,
        pool,
        metrics,
        routing,
        write_gov,
        buf_budget,
        metering,
        tenant_clients: DashMap::with_capacity(1024),
        tenant_max_conns,
        tls_handshake_sem: Semaphore::new(64),
        next_gw_pid: AtomicU32::new(1000),
    });

    // Print exact Rust struct/future sizes for Task 1.5 [A] measurements
    eprintln!(
        "[air-rust-gateway] sizes: ServerConnection={} B, UnbufferedServerConnection={} B, TlsStream={} B, UnbufferedTlsConn={} B, ClientGuard={} B, CompactClientGuard={} B",
        std::mem::size_of::<rustls::ServerConnection>(),
        std::mem::size_of::<rustls::server::UnbufferedServerConnection>(),
        std::mem::size_of::<tokio_rustls::server::TlsStream<TcpStream>>(),
        std::mem::size_of::<unbuffered_tls::UnbufferedTlsConn>(),
        std::mem::size_of::<ClientGuard>(),
        std::mem::size_of::<CompactClientGuard>(),
    );

    let listener = TcpListener::bind(&state.cfg.gateway_addr).await?;
    eprintln!(
        "[air-rust-gateway] listening on {} (max_clients={}, max_agg_backends={}, unbuffered={}, compact={}, small_buf={}, no_sockbuf_cap={}, io_pool={})",
        state.cfg.gateway_addr,
        state.cfg.max_client_conns,
        state.cfg.max_aggregate_backends,
        cfg!(feature = "unbuffered-tls"),
        cfg!(feature = "compact-idle"),
        cfg!(feature = "small-rustls-buf"),
        cfg!(feature = "no-sockbuf-cap"),
        io_pool_size,
    );

    let shutdown_state = state.clone();
    #[cfg(feature = "dhat-heap")]
    let dhat_sig = dhat_profiler.clone();
    tokio::spawn(async move {
        let _ = tokio::signal::ctrl_c().await;
        shutdown_state.metrics.cordoned.store(true, Ordering::Relaxed);
        shutdown_state.metrics.shutting_down.store(true, Ordering::Relaxed);
        #[cfg(feature = "dhat-heap")]
        {
            let _ = dhat_sig.lock().take();
        }
        std::process::exit(0);
    });

    let mut printed_fut_size = false;
    loop {
        let (tcp, peer) = match listener.accept().await {
            Ok(v) => v,
            Err(_) => continue,
        };
        let _ = tcp.set_nodelay(true);
        #[cfg(not(feature = "no-sockbuf-cap"))]
        {
            let sock_ref = socket2::SockRef::from(&tcp);
            let _ = sock_ref.set_recv_buffer_size(8192);
            let _ = sock_ref.set_send_buffer_size(8192);
        }

        if !state.pre_auth_limiter.allow(peer.ip()) {
            state.metrics.rate_limited.fetch_add(1, Ordering::Relaxed);
            tokio::spawn(async move {
                let mut s = tcp;
                let _ = s
                    .write_all(&build_error_response(
                        "FATAL",
                        "53300",
                        "rate limit exceeded",
                    ))
                    .await;
            });
            continue;
        }

        let cur = state.metrics.active_clients.fetch_add(1, Ordering::Relaxed);
        state.metrics.total_connections.fetch_add(1, Ordering::Relaxed);
        if cur >= state.cfg.max_client_conns {
            state.metrics.active_clients.fetch_sub(1, Ordering::Relaxed);
            tokio::spawn(async move {
                let mut s = tcp;
                let _ = s
                    .write_all(&build_error_response(
                        "FATAL",
                        "53300",
                        "sorry, too many clients already",
                    ))
                    .await;
            });
            continue;
        }

        let st = state.clone();
        #[cfg(feature = "unbuffered-tls")]
        {
            let fut = handle_client_unbuffered(tcp, st);
            if !printed_fut_size {
                eprintln!(
                    "[air-rust-gateway] size_of_val(handle_client_unbuffered) = {} B",
                    std::mem::size_of_val(&fut)
                );
                printed_fut_size = true;
            }
            tokio::spawn(fut);
        }
        #[cfg(all(not(feature = "unbuffered-tls"), feature = "compact-idle"))]
        {
            let fut = handle_client_compact(tcp, st);
            if !printed_fut_size {
                eprintln!(
                    "[air-rust-gateway] size_of_val(handle_client_compact) = {} B",
                    std::mem::size_of_val(&fut)
                );
                printed_fut_size = true;
            }
            tokio::spawn(fut);
        }
        #[cfg(all(not(feature = "unbuffered-tls"), not(feature = "compact-idle")))]
        {
            let fut = handle_client(tcp, st);
            if !printed_fut_size {
                eprintln!(
                    "[air-rust-gateway] size_of_val(handle_client) = {} B",
                    std::mem::size_of_val(&fut)
                );
                printed_fut_size = true;
            }
            tokio::spawn(fut);
        }
    }
}

struct ClientGuard {
    state: Arc<GatewayState>,
    tenant: Option<String>,
}

impl Drop for ClientGuard {
    fn drop(&mut self) {
        self.state
            .metrics
            .active_clients
            .fetch_sub(1, Ordering::Relaxed);
        if let Some(tid) = &self.tenant {
            if let Some(mut v) = self.state.tenant_clients.get_mut(tid) {
                if *v > 0 {
                    *v -= 1;
                }
            }
        }
    }
}

#[allow(dead_code)]
struct CompactClientGuard {
    state: Arc<GatewayState>,
    tenant_id: u32,
    registered: bool,
}

impl Drop for CompactClientGuard {
    fn drop(&mut self) {
        self.state
            .metrics
            .active_clients
            .fetch_sub(1, Ordering::Relaxed);
        if self.registered {
            let tid = self.state.interner.resolve(self.tenant_id);
            if let Some(mut v) = self.state.tenant_clients.get_mut(tid.as_ref()) {
                if *v > 0 {
                    *v -= 1;
                }
            }
        }
    }
}

// ============================================================================
// DEFAULT PRODUCTION PATH (tokio-rustls buffered ServerConnection)
// ============================================================================

#[allow(dead_code)]
async fn handle_client(mut tcp: TcpStream, state: Arc<GatewayState>) {
    let mut guard = ClientGuard {
        state: state.clone(),
        tenant: None,
    };
    let auth_timeout = Duration::from_millis(state.cfg.auth_timeout_ms.max(1000));

    let mut hdr = [0u8; 8];
    if tokio::time::timeout(auth_timeout, tcp.read_exact(&mut hdr))
        .await
        .is_err()
    {
        state.metrics.timeouts.fetch_add(1, Ordering::Relaxed);
        return;
    }
    let mut msg_len = u32::from_be_bytes([hdr[0], hdr[1], hdr[2], hdr[3]]) as usize;
    let mut code = u32::from_be_bytes([hdr[4], hdr[5], hdr[6], hdr[7]]);

    if msg_len == 8 && code == GSSENC_REQUEST_CODE {
        if tcp.write_all(b"N").await.is_err() {
            return;
        }
        if tokio::time::timeout(auth_timeout, tcp.read_exact(&mut hdr))
            .await
            .is_err()
        {
            return;
        }
        msg_len = u32::from_be_bytes([hdr[0], hdr[1], hdr[2], hdr[3]]) as usize;
        code = u32::from_be_bytes([hdr[4], hdr[5], hdr[6], hdr[7]]);
    }

    if msg_len == 16 && code == CANCEL_REQUEST_CODE {
        let mut cancel_body = [0u8; 8];
        if tcp.read_exact(&mut cancel_body).await.is_ok() {
            let gw_pid = u32::from_be_bytes([
                cancel_body[0],
                cancel_body[1],
                cancel_body[2],
                cancel_body[3],
            ]);
            let gw_secret = u32::from_be_bytes([
                cancel_body[4],
                cancel_body[5],
                cancel_body[6],
                cancel_body[7],
            ]);
            state.pool.send_cancel(gw_pid, gw_secret).await;
        }
        return;
    }

    if msg_len == 8 && code == SSL_REQUEST_CODE {
        if tcp.write_all(b"S").await.is_err() {
            return;
        }
        let permit = state.tls_handshake_sem.acquire().await.ok();
        let tls_res = tokio::time::timeout(auth_timeout, state.tls_acceptor.accept(tcp)).await;
        drop(permit);
        let Ok(Ok(mut tls)) = tls_res else {
            state.metrics.protocol_errors.fetch_add(1, Ordering::Relaxed);
            return;
        };
        #[cfg(feature = "small-rustls-buf")]
        {
            tls.get_mut().1.set_buffer_limit(Some(4096));
        }
        let sni_host = tls.get_ref().1.server_name().unwrap_or("").to_string();

        if tokio::time::timeout(auth_timeout, tls.read_exact(&mut hdr))
            .await
            .is_err()
        {
            return;
        }
        msg_len = u32::from_be_bytes([hdr[0], hdr[1], hdr[2], hdr[3]]) as usize;
        code = u32::from_be_bytes([hdr[4], hdr[5], hdr[6], hdr[7]]);

        if msg_len == 16 && code == CANCEL_REQUEST_CODE {
            let mut cancel_body = [0u8; 8];
            if tls.read_exact(&mut cancel_body).await.is_ok() {
                let gw_pid = u32::from_be_bytes([
                    cancel_body[0],
                    cancel_body[1],
                    cancel_body[2],
                    cancel_body[3],
                ]);
                let gw_secret = u32::from_be_bytes([
                    cancel_body[4],
                    cancel_body[5],
                    cancel_body[6],
                    cancel_body[7],
                ]);
                state.pool.send_cancel(gw_pid, gw_secret).await;
            }
            return;
        }
        serve_authenticated(tls, msg_len, code, sni_host, true, state, &mut guard).await;
    } else if state.cfg.require_tls {
        state.metrics.auth_failures.fetch_add(1, Ordering::Relaxed);
        let _ = tcp
            .write_all(&build_error_response(
                "FATAL",
                "28000",
                "SSL/TLS connection is required",
            ))
            .await;
    } else {
        serve_authenticated(tcp, msg_len, code, String::new(), false, state, &mut guard).await;
    }
}

// ============================================================================
// COMPACT-IDLE PATH (split Box::pin handshake, u32 interned tenant, no per-conn timeout)
// ============================================================================

#[cfg(all(not(feature = "unbuffered-tls"), feature = "compact-idle"))]
async fn handle_client_compact(tcp: TcpStream, state: Arc<GatewayState>) {
    let mut guard = CompactClientGuard {
        state: state.clone(),
        tenant_id: 0,
        registered: false,
    };
    let res = Box::pin(handshake_buffered_compact(tcp, &state, &mut guard)).await;
    let Some((tls, tenant_id, gw_pid, gw_secret)) = res else {
        return;
    };
    // Handshake future (ScramServer, params HashMap, sni_host) is now completely dropped!
    idle_loop_buffered_compact(tls, tenant_id, gw_pid, gw_secret, state).await;
}

#[cfg(all(not(feature = "unbuffered-tls"), feature = "compact-idle"))]
async fn handshake_buffered_compact(
    mut tcp: TcpStream,
    state: &Arc<GatewayState>,
    guard: &mut CompactClientGuard,
) -> Option<(tokio_rustls::server::TlsStream<TcpStream>, u32, u32, u32)> {
    let auth_timeout = Duration::from_millis(state.cfg.auth_timeout_ms.max(1000));
    let mut hdr = [0u8; 8];
    tokio::time::timeout(auth_timeout, tcp.read_exact(&mut hdr))
        .await
        .ok()?
        .ok()?;
    let mut msg_len = u32::from_be_bytes([hdr[0], hdr[1], hdr[2], hdr[3]]) as usize;
    let mut code = u32::from_be_bytes([hdr[4], hdr[5], hdr[6], hdr[7]]);

    if msg_len == 8 && code == GSSENC_REQUEST_CODE {
        tcp.write_all(b"N").await.ok()?;
        tokio::time::timeout(auth_timeout, tcp.read_exact(&mut hdr))
            .await
            .ok()?
            .ok()?;
        msg_len = u32::from_be_bytes([hdr[0], hdr[1], hdr[2], hdr[3]]) as usize;
        code = u32::from_be_bytes([hdr[4], hdr[5], hdr[6], hdr[7]]);
    }
    if msg_len == 16 && code == CANCEL_REQUEST_CODE {
        let mut cb = [0u8; 8];
        if tcp.read_exact(&mut cb).await.is_ok() {
            state
                .pool
                .send_cancel(
                    u32::from_be_bytes([cb[0], cb[1], cb[2], cb[3]]),
                    u32::from_be_bytes([cb[4], cb[5], cb[6], cb[7]]),
                )
                .await;
        }
        return None;
    }
    if !(msg_len == 8 && code == SSL_REQUEST_CODE) {
        let _ = tcp
            .write_all(&build_error_response(
                "FATAL",
                "28000",
                "SSL/TLS connection is required",
            ))
            .await;
        return None;
    }
    tcp.write_all(b"S").await.ok()?;
    let permit = state.tls_handshake_sem.acquire().await.ok();
    let tls_res = tokio::time::timeout(auth_timeout, state.tls_acceptor.accept(tcp)).await;
    drop(permit);
    let mut tls = tls_res.ok()?.ok()?;
    #[cfg(feature = "small-rustls-buf")]
    {
        tls.get_mut().1.set_buffer_limit(Some(4096));
    }
    let sni_host = tls.get_ref().1.server_name().unwrap_or("").to_string();
    tokio::time::timeout(auth_timeout, tls.read_exact(&mut hdr))
        .await
        .ok()?
        .ok()?;
    msg_len = u32::from_be_bytes([hdr[0], hdr[1], hdr[2], hdr[3]]) as usize;
    code = u32::from_be_bytes([hdr[4], hdr[5], hdr[6], hdr[7]]);
    if msg_len == 16 && code == CANCEL_REQUEST_CODE {
        let mut cb = [0u8; 8];
        if tls.read_exact(&mut cb).await.is_ok() {
            state
                .pool
                .send_cancel(
                    u32::from_be_bytes([cb[0], cb[1], cb[2], cb[3]]),
                    u32::from_be_bytes([cb[4], cb[5], cb[6], cb[7]]),
                )
                .await;
        }
        return None;
    }
    if code != PG_PROTOCOL_V3 || !(8..=MAX_STARTUP_BYTES).contains(&msg_len) {
        return None;
    }
    let mut body = vec![0u8; msg_len - 8];
    if !body.is_empty() {
        tls.read_exact(&mut body).await.ok()?;
    }
    let params = parse_startup_params(&body);
    drop(body);
    let db = extract_tenant(&sni_host, &params)?.to_string();
    if !validate_tenant_id(&db) {
        return None;
    }
    let user = params.get("user").map(|s| s.trim()).unwrap_or("");
    if user.is_empty() || user.eq_ignore_ascii_case("postgres") || (user != db && user != "app_user")
    {
        let _ = tls
            .write_all(&build_error_response(
                "FATAL",
                "28000",
                "user is not permitted through tenant gateway",
            ))
            .await;
        return None;
    }
    if state.cfg.strict_sni_binding && !sni_host.is_empty() {
        if let Some(sni_t) = parse_sni_tenant(&sni_host) {
            if sni_t != db {
                let _ = tls
                    .write_all(&build_error_response("FATAL", "28000", "SNI mismatch"))
                    .await;
                return None;
            }
        }
    }
    drop(sni_host);
    drop(params);

    let tid_u32 = state.interner.intern(&db);
    {
        let mut entry = state.tenant_clients.entry(db.clone()).or_insert(0);
        if *entry >= state.cfg.max_tenant_client_conns {
            let _ = tls
                .write_all(&build_error_response("FATAL", "53300", "too many connections"))
                .await;
            return None;
        }
        *entry += 1;
        guard.tenant_id = tid_u32;
        guard.registered = true;
    }

    let route = state.control.resolve_and_wake(&db).await.ok()?;
    tls.write_all(&build_auth_sasl()).await.ok()?;
    let (mtype, sasl_init) = read_pg_packet(&mut tls).await.ok()?;
    if mtype != b'p' {
        return None;
    }
    let nul = sasl_init.iter().position(|&b| b == 0)?;
    if std::str::from_utf8(&sasl_init[..nul]).unwrap_or("") != "SCRAM-SHA-256"
        || nul + 5 > sasl_init.len()
    {
        return None;
    }
    let init_len = u32::from_be_bytes([
        sasl_init[nul + 1],
        sasl_init[nul + 2],
        sasl_init[nul + 3],
        sasl_init[nul + 4],
    ]) as usize;
    let client_first = std::str::from_utf8(sasl_init.get(nul + 5..nul + 5 + init_len)?).ok()?;
    let scram = ScramServer::start(client_first, &route.app_password).ok()?;
    tls.write_all(&build_auth_sasl_continue(&scram.server_first))
        .await
        .ok()?;
    let (mtype, sasl_resp) = read_pg_packet(&mut tls).await.ok()?;
    if mtype != b'p' {
        return None;
    }
    let server_final = scram
        .verify_final(std::str::from_utf8(&sasl_resp).unwrap_or(""))
        .ok()?;

    let gw_pid = state.next_gw_pid.fetch_add(1, Ordering::Relaxed);
    let mut sb = [0u8; 4];
    getrandom::getrandom(&mut sb).unwrap_or(());
    let gw_secret = u32::from_be_bytes(sb);

    let mut greeting = Vec::with_capacity(256);
    greeting.extend_from_slice(&build_auth_sasl_final(&server_final));
    greeting.extend_from_slice(&build_auth_ok());
    greeting.extend_from_slice(&build_param_status("server_version", "17.0"));
    greeting.extend_from_slice(&build_param_status("client_encoding", "UTF8"));
    greeting.extend_from_slice(&build_param_status("DateStyle", "ISO, MDY"));
    greeting.extend_from_slice(&build_backend_key_data(gw_pid, gw_secret));
    greeting.extend_from_slice(&build_ready_for_query(b'I'));
    tls.write_all(&greeting).await.ok()?;
    Some((tls, tid_u32, gw_pid, gw_secret))
}

#[cfg(all(not(feature = "unbuffered-tls"), feature = "compact-idle"))]
async fn idle_loop_buffered_compact(
    mut client: tokio_rustls::server::TlsStream<TcpStream>,
    tenant_id: u32,
    gw_pid: u32,
    gw_secret: u32,
    state: Arc<GatewayState>,
) {
    let mut attached: Option<BackendConn> = None;
    let mut attached_permit: Option<tokio::sync::OwnedSemaphorePermit> = None;
    let mut prepared_stmts: Option<HashMap<String, Vec<u8>>> = None;

    loop {
        let Ok((mtype, mbody)) = read_pg_packet(&mut client).await else {
            if let Some(b) = attached.take() {
                state.pool.cancel_map.remove(&(gw_pid, gw_secret));
                state.pool.release(b, true);
            }
            return;
        };
        if mtype == b'X' {
            if let Some(b) = attached.take() {
                state.pool.cancel_map.remove(&(gw_pid, gw_secret));
                state.pool.release(b, true);
            }
            return;
        }
        let db = state.interner.resolve(tenant_id);
        if attached.is_none() {
            let Ok(cur_route) = state.control.resolve_and_wake(&db).await else {
                let _ = client
                    .write_all(&build_error_response("FATAL", "57P01", "tenant unavailable"))
                    .await;
                return;
            };
            let sem = state.pool.tenant_semaphore(&db);
            let Ok(permit) = sem.acquire_owned().await else {
                return;
            };
            let b = match state.write_gov.acquire(&db).await {
                Ok(_wg) => match state.pool.acquire(&cur_route).await {
                    Ok(b) => b,
                    Err(e) => {
                        let _ = client
                            .write_all(&build_error_response("ERROR", "08006", &e))
                            .await;
                        let _ = client.write_all(&build_ready_for_query(b'I')).await;
                        continue;
                    }
                },
                Err(e) => {
                    let _ = client
                        .write_all(&build_error_response("ERROR", "53300", &e))
                        .await;
                    let _ = client.write_all(&build_ready_for_query(b'I')).await;
                    continue;
                }
            };
            state.pool.cancel_map.insert(
                (gw_pid, gw_secret),
                CancelTarget {
                    host: b.host.clone(),
                    port: b.port,
                    backend_pid: b.backend_pid,
                    backend_secret: b.backend_secret,
                },
            );
            attached = Some(b);
            attached_permit = Some(permit);
        }
        let Some(b) = attached.as_mut() else {
            continue;
        };
        let skip = handle_prepared_sync(&mut client, b, &mut prepared_stmts, mtype, &mbody).await;
        if !skip && write_pg_packet(&mut b.stream, mtype, &mbody).await.is_err() {
            let bad = attached.take().unwrap();
            state.pool.cancel_map.remove(&(gw_pid, gw_secret));
            state.pool.release(bad, true);
            attached_permit.take();
            continue;
        }
        if mtype == b'Q' || mtype == b'S' || mtype == b'H' {
            let _ = b.stream.flush().await;
            let mut tx_status = b'I';
            let mut backend_err = false;
            loop {
                match read_pg_packet(&mut b.stream).await {
                    Ok((bm, bbody)) => {
                        if write_pg_packet(&mut client, bm, &bbody).await.is_err() {
                            backend_err = true;
                            break;
                        }
                        if bm == b'Z' {
                            if !bbody.is_empty() {
                                tx_status = bbody[0];
                            }
                            break;
                        }
                    }
                    Err(_) => {
                        backend_err = true;
                        break;
                    }
                }
            }
            let _ = client.flush().await;
            if backend_err {
                let bad = attached.take().unwrap();
                state.pool.cancel_map.remove(&(gw_pid, gw_secret));
                state.pool.release(bad, true);
                attached_permit.take();
                return;
            }
            if tx_status == b'I' {
                let clean = attached.take().unwrap();
                state.pool.cancel_map.remove(&(gw_pid, gw_secret));
                state.pool.release(clean, false);
                attached_permit.take();
            }
        }
    }
}

// ============================================================================
// UNBUFFERED-TLS PATH (zero idle I/O buffers via UnbufferedServerConnection + BufferPool)
// ============================================================================

#[cfg(feature = "unbuffered-tls")]
async fn handle_client_unbuffered(tcp: TcpStream, state: Arc<GatewayState>) {
    let mut guard = CompactClientGuard {
        state: state.clone(),
        tenant_id: 0,
        registered: false,
    };
    let res = Box::pin(handshake_unbuffered(tcp, &state, &mut guard)).await;
    let Some((tls, tenant_id, gw_pid, gw_secret)) = res else {
        return;
    };
    idle_loop_unbuffered(tls, tenant_id, gw_pid, gw_secret, state).await;
}

#[cfg(feature = "unbuffered-tls")]
async fn handshake_unbuffered(
    mut tcp: TcpStream,
    state: &Arc<GatewayState>,
    guard: &mut CompactClientGuard,
) -> Option<(unbuffered_tls::UnbufferedTlsConn, u32, u32, u32)> {
    let auth_timeout = Duration::from_millis(state.cfg.auth_timeout_ms.max(1000));
    let mut hdr = [0u8; 8];
    tokio::time::timeout(auth_timeout, tcp.read_exact(&mut hdr))
        .await
        .ok()?
        .ok()?;
    let mut msg_len = u32::from_be_bytes([hdr[0], hdr[1], hdr[2], hdr[3]]) as usize;
    let mut code = u32::from_be_bytes([hdr[4], hdr[5], hdr[6], hdr[7]]);

    if msg_len == 8 && code == GSSENC_REQUEST_CODE {
        tcp.write_all(b"N").await.ok()?;
        tokio::time::timeout(auth_timeout, tcp.read_exact(&mut hdr))
            .await
            .ok()?
            .ok()?;
        msg_len = u32::from_be_bytes([hdr[0], hdr[1], hdr[2], hdr[3]]) as usize;
        code = u32::from_be_bytes([hdr[4], hdr[5], hdr[6], hdr[7]]);
    }
    if msg_len == 16 && code == CANCEL_REQUEST_CODE {
        let mut cb = [0u8; 8];
        if tcp.read_exact(&mut cb).await.is_ok() {
            state
                .pool
                .send_cancel(
                    u32::from_be_bytes([cb[0], cb[1], cb[2], cb[3]]),
                    u32::from_be_bytes([cb[4], cb[5], cb[6], cb[7]]),
                )
                .await;
        }
        return None;
    }
    if !(msg_len == 8 && code == SSL_REQUEST_CODE) {
        state.metrics.auth_failures.fetch_add(1, Ordering::Relaxed);
        let _ = tcp
            .write_all(&build_error_response(
                "FATAL",
                "28000",
                "SSL/TLS connection is required",
            ))
            .await;
        return None;
    }
    tcp.write_all(b"S").await.ok()?;

    let permit = state.tls_handshake_sem.acquire().await.ok();
    let tls_res = tokio::time::timeout(
        auth_timeout,
        unbuffered_tls::UnbufferedTlsConn::accept(
            tcp,
            state.tls_server_cfg.clone(),
            &state.io_buf_pool,
        ),
    )
    .await;
    drop(permit);
    let (mut tls, sni_host) = tls_res.ok()?.ok()?;

    tokio::time::timeout(auth_timeout, tls.read_exact(&mut hdr, &state.io_buf_pool))
        .await
        .ok()?
        .ok()?;
    msg_len = u32::from_be_bytes([hdr[0], hdr[1], hdr[2], hdr[3]]) as usize;
    code = u32::from_be_bytes([hdr[4], hdr[5], hdr[6], hdr[7]]);
    if msg_len == 16 && code == CANCEL_REQUEST_CODE {
        let mut cb = [0u8; 8];
        if tls.read_exact(&mut cb, &state.io_buf_pool).await.is_ok() {
            state
                .pool
                .send_cancel(
                    u32::from_be_bytes([cb[0], cb[1], cb[2], cb[3]]),
                    u32::from_be_bytes([cb[4], cb[5], cb[6], cb[7]]),
                )
                .await;
        }
        return None;
    }
    if code != PG_PROTOCOL_V3 || !(8..=MAX_STARTUP_BYTES).contains(&msg_len) {
        return None;
    }
    let mut body = vec![0u8; msg_len - 8];
    if !body.is_empty() {
        tls.read_exact(&mut body, &state.io_buf_pool).await.ok()?;
    }
    let params = parse_startup_params(&body);
    drop(body);
    let db = extract_tenant(&sni_host, &params)?.to_string();
    if !validate_tenant_id(&db) {
        return None;
    }
    let user = params.get("user").map(|s| s.trim()).unwrap_or("");
    if user.is_empty() || user.eq_ignore_ascii_case("postgres") || (user != db && user != "app_user")
    {
        state.metrics.auth_failures.fetch_add(1, Ordering::Relaxed);
        let _ = tls
            .write_all(
                &build_error_response(
                    "FATAL",
                    "28000",
                    "user is not permitted through tenant gateway",
                ),
                &state.io_buf_pool,
            )
            .await;
        return None;
    }
    if state.cfg.strict_sni_binding && !sni_host.is_empty() {
        if let Some(sni_t) = parse_sni_tenant(&sni_host) {
            if sni_t != db {
                state.metrics.auth_failures.fetch_add(1, Ordering::Relaxed);
                let _ = tls
                    .write_all(
                        &build_error_response("FATAL", "28000", "SNI mismatch"),
                        &state.io_buf_pool,
                    )
                    .await;
                return None;
            }
        }
    }
    drop(sni_host);
    drop(params);

    let tid_u32 = state.interner.intern(&db);
    {
        let mut entry = state.tenant_clients.entry(db.clone()).or_insert(0);
        if *entry >= state.cfg.max_tenant_client_conns {
            let _ = tls
                .write_all(
                    &build_error_response("FATAL", "53300", "too many connections"),
                    &state.io_buf_pool,
                )
                .await;
            return None;
        }
        *entry += 1;
        guard.tenant_id = tid_u32;
        guard.registered = true;
    }

    let route = match state.control.resolve_and_wake(&db).await {
        Ok(r) => r,
        Err(_) => {
            state.metrics.auth_failures.fetch_add(1, Ordering::Relaxed);
            let _ = tls
                .write_all(
                    &build_error_response("FATAL", "28000", "authentication failed"),
                    &state.io_buf_pool,
                )
                .await;
            return None;
        }
    };

    tls.write_all(&build_auth_sasl(), &state.io_buf_pool)
        .await
        .ok()?;
    let (mtype, sasl_init) = tls.read_pg_packet(&state.io_buf_pool).await.ok()?;
    if mtype != b'p' {
        return None;
    }
    let nul = sasl_init.iter().position(|&b| b == 0)?;
    if std::str::from_utf8(&sasl_init[..nul]).unwrap_or("") != "SCRAM-SHA-256"
        || nul + 5 > sasl_init.len()
    {
        return None;
    }
    let init_len = u32::from_be_bytes([
        sasl_init[nul + 1],
        sasl_init[nul + 2],
        sasl_init[nul + 3],
        sasl_init[nul + 4],
    ]) as usize;
    let client_first = std::str::from_utf8(sasl_init.get(nul + 5..nul + 5 + init_len)?).ok()?;
    let scram = ScramServer::start(client_first, &route.app_password).ok()?;
    tls.write_all(
        &build_auth_sasl_continue(&scram.server_first),
        &state.io_buf_pool,
    )
    .await
    .ok()?;
    let (mtype, sasl_resp) = tls.read_pg_packet(&state.io_buf_pool).await.ok()?;
    if mtype != b'p' {
        return None;
    }
    let Ok(server_final) = scram.verify_final(std::str::from_utf8(&sasl_resp).unwrap_or("")) else {
        state.metrics.auth_failures.fetch_add(1, Ordering::Relaxed);
        let _ = tls
            .write_all(
                &build_error_response("FATAL", "28P01", "password authentication failed"),
                &state.io_buf_pool,
            )
            .await;
        return None;
    };

    let gw_pid = state.next_gw_pid.fetch_add(1, Ordering::Relaxed);
    let mut sb = [0u8; 4];
    getrandom::getrandom(&mut sb).unwrap_or(());
    let gw_secret = u32::from_be_bytes(sb);

    let mut greeting = Vec::with_capacity(256);
    greeting.extend_from_slice(&build_auth_sasl_final(&server_final));
    greeting.extend_from_slice(&build_auth_ok());
    greeting.extend_from_slice(&build_param_status("server_version", "17.0"));
    greeting.extend_from_slice(&build_param_status("client_encoding", "UTF8"));
    greeting.extend_from_slice(&build_param_status("DateStyle", "ISO, MDY"));
    greeting.extend_from_slice(&build_backend_key_data(gw_pid, gw_secret));
    greeting.extend_from_slice(&build_ready_for_query(b'I'));
    tls.write_all(&greeting, &state.io_buf_pool).await.ok()?;
    Some((tls, tid_u32, gw_pid, gw_secret))
}

#[cfg(feature = "unbuffered-tls")]
async fn idle_loop_unbuffered(
    mut client: unbuffered_tls::UnbufferedTlsConn,
    tenant_id: u32,
    gw_pid: u32,
    gw_secret: u32,
    state: Arc<GatewayState>,
) {
    let mut attached: Option<BackendConn> = None;
    let mut attached_permit: Option<tokio::sync::OwnedSemaphorePermit> = None;
    let mut prepared_stmts: Option<HashMap<String, Vec<u8>>> = None;

    loop {
        let Ok((mtype, mbody)) = client.read_pg_packet(&state.io_buf_pool).await else {
            if let Some(b) = attached.take() {
                state.pool.cancel_map.remove(&(gw_pid, gw_secret));
                state.pool.release(b, true);
            }
            return;
        };
        if mtype == b'X' {
            if let Some(b) = attached.take() {
                state.pool.cancel_map.remove(&(gw_pid, gw_secret));
                state.pool.release(b, true);
            }
            return;
        }
        let db = state.interner.resolve(tenant_id);
        if attached.is_none() {
            let Ok(cur_route) = state.control.resolve_and_wake(&db).await else {
                let _ = client
                    .write_all(
                        &build_error_response("FATAL", "57P01", "tenant unavailable"),
                        &state.io_buf_pool,
                    )
                    .await;
                return;
            };
            let sem = state.pool.tenant_semaphore(&db);
            let Ok(permit) = sem.acquire_owned().await else {
                return;
            };
            let b = match state.write_gov.acquire(&db).await {
                Ok(_wg) => match state.pool.acquire(&cur_route).await {
                    Ok(b) => b,
                    Err(e) => {
                        let _ = client
                            .write_all(&build_error_response("ERROR", "08006", &e), &state.io_buf_pool)
                            .await;
                        let _ = client
                            .write_all(&build_ready_for_query(b'I'), &state.io_buf_pool)
                            .await;
                        continue;
                    }
                },
                Err(e) => {
                    let _ = client
                        .write_all(&build_error_response("ERROR", "53300", &e), &state.io_buf_pool)
                        .await;
                    let _ = client
                        .write_all(&build_ready_for_query(b'I'), &state.io_buf_pool)
                        .await;
                    continue;
                }
            };
            state.pool.cancel_map.insert(
                (gw_pid, gw_secret),
                CancelTarget {
                    host: b.host.clone(),
                    port: b.port,
                    backend_pid: b.backend_pid,
                    backend_secret: b.backend_secret,
                },
            );
            attached = Some(b);
            attached_permit = Some(permit);
        }
        let Some(b) = attached.as_mut() else {
            continue;
        };

        let mut skip_forward = false;
        if mtype == b'P' {
            if let Some(nul) = mbody.iter().position(|&x| x == 0) {
                let name = String::from_utf8_lossy(&mbody[..nul]).into_owned();
                if !name.is_empty() {
                    prepared_stmts
                        .get_or_insert_with(HashMap::new)
                        .insert(name.clone(), mbody.clone());
                    if let Some(existing) = b.prepared.get(&name) {
                        if existing == &mbody {
                            let _ = client.write_pg_packet(b'1', &[], &state.io_buf_pool).await;
                            skip_forward = true;
                        } else {
                            let mut cls = Vec::with_capacity(name.len() + 2);
                            cls.push(b'S');
                            cls.extend_from_slice(name.as_bytes());
                            cls.push(0);
                            let _ = write_pg_packet(&mut b.stream, b'C', &cls).await;
                            let _ = write_pg_packet(&mut b.stream, b'S', &[]).await;
                            let _ = b.stream.flush().await;
                            loop {
                                match read_pg_packet(&mut b.stream).await {
                                    Ok((bm, _)) if bm == b'Z' => break,
                                    Ok(_) => continue,
                                    Err(_) => break,
                                }
                            }
                            b.prepared.insert(name, mbody.clone());
                        }
                    } else {
                        b.prepared.insert(name, mbody.clone());
                    }
                }
            }
        } else if mtype == b'B' {
            if let Some(p_nul) = mbody.iter().position(|&x| x == 0) {
                let rest = &mbody[p_nul + 1..];
                if let Some(s_nul) = rest.iter().position(|&x| x == 0) {
                    let stmt_name = String::from_utf8_lossy(&rest[..s_nul]).into_owned();
                    if !stmt_name.is_empty() && !b.prepared.contains_key(&stmt_name) {
                        if let Some(map) = &prepared_stmts {
                            if let Some(parse_body) = map.get(&stmt_name) {
                                let _ = write_pg_packet(&mut b.stream, b'P', parse_body).await;
                                let _ = write_pg_packet(&mut b.stream, b'S', &[]).await;
                                let _ = b.stream.flush().await;
                                loop {
                                    match read_pg_packet(&mut b.stream).await {
                                        Ok((bm, _)) if bm == b'Z' => break,
                                        Ok(_) => continue,
                                        Err(_) => break,
                                    }
                                }
                                b.prepared.insert(stmt_name, parse_body.clone());
                            }
                        }
                    }
                }
            }
        } else if mtype == b'C' && !mbody.is_empty() && mbody[0] == b'S' {
            if let Some(nul) = mbody[1..].iter().position(|&x| x == 0) {
                let name = String::from_utf8_lossy(&mbody[1..1 + nul]).into_owned();
                if !name.is_empty() {
                    b.prepared.remove(&name);
                }
            }
        }

        if !skip_forward && write_pg_packet(&mut b.stream, mtype, &mbody).await.is_err() {
            let bad = attached.take().unwrap();
            state.pool.cancel_map.remove(&(gw_pid, gw_secret));
            state.pool.release(bad, true);
            attached_permit.take();
            continue;
        }
        if mtype == b'Q' || mtype == b'S' || mtype == b'H' {
            let _ = b.stream.flush().await;
            let mut tx_status = b'I';
            let mut backend_err = false;
            loop {
                match read_pg_packet(&mut b.stream).await {
                    Ok((bm, bbody)) => {
                        if client
                            .write_pg_packet(bm, &bbody, &state.io_buf_pool)
                            .await
                            .is_err()
                        {
                            backend_err = true;
                            break;
                        }
                        if bm == b'Z' {
                            if !bbody.is_empty() {
                                tx_status = bbody[0];
                            }
                            break;
                        }
                    }
                    Err(_) => {
                        backend_err = true;
                        break;
                    }
                }
            }
            let _ = client.flush().await;
            if backend_err {
                let bad = attached.take().unwrap();
                state.pool.cancel_map.remove(&(gw_pid, gw_secret));
                state.pool.release(bad, true);
                attached_permit.take();
                return;
            }
            if tx_status == b'I' {
                let clean = attached.take().unwrap();
                state.pool.cancel_map.remove(&(gw_pid, gw_secret));
                state.pool.release(clean, false);
                attached_permit.take();
            }
        }
    }
}

#[allow(dead_code)]
async fn handle_prepared_sync<S: AsyncWrite + Unpin>(
    client: &mut S,
    b: &mut BackendConn,
    prepared_stmts: &mut Option<HashMap<String, Vec<u8>>>,
    mtype: u8,
    mbody: &[u8],
) -> bool {
    let mut skip_forward = false;
    if mtype == b'P' {
        if let Some(nul) = mbody.iter().position(|&x| x == 0) {
            let name = String::from_utf8_lossy(&mbody[..nul]).into_owned();
            if !name.is_empty() {
                prepared_stmts
                    .get_or_insert_with(HashMap::new)
                    .insert(name.clone(), mbody.to_vec());
                if let Some(existing) = b.prepared.get(&name) {
                    if existing.as_slice() == mbody {
                        let _ = write_pg_packet(client, b'1', &[]).await;
                        skip_forward = true;
                    } else {
                        let mut cls = Vec::with_capacity(name.len() + 2);
                        cls.push(b'S');
                        cls.extend_from_slice(name.as_bytes());
                        cls.push(0);
                        let _ = write_pg_packet(&mut b.stream, b'C', &cls).await;
                        let _ = write_pg_packet(&mut b.stream, b'S', &[]).await;
                        let _ = b.stream.flush().await;
                        loop {
                            match read_pg_packet(&mut b.stream).await {
                                Ok((bm, _)) if bm == b'Z' => break,
                                Ok(_) => continue,
                                Err(_) => break,
                            }
                        }
                        b.prepared.insert(name, mbody.to_vec());
                    }
                } else {
                    b.prepared.insert(name, mbody.to_vec());
                }
            }
        }
    } else if mtype == b'B' {
        if let Some(p_nul) = mbody.iter().position(|&x| x == 0) {
            let rest = &mbody[p_nul + 1..];
            if let Some(s_nul) = rest.iter().position(|&x| x == 0) {
                let stmt_name = String::from_utf8_lossy(&rest[..s_nul]).into_owned();
                if !stmt_name.is_empty() && !b.prepared.contains_key(&stmt_name) {
                    if let Some(map) = prepared_stmts.as_ref() {
                        if let Some(parse_body) = map.get(&stmt_name) {
                            let _ = write_pg_packet(&mut b.stream, b'P', parse_body).await;
                            let _ = write_pg_packet(&mut b.stream, b'S', &[]).await;
                            let _ = b.stream.flush().await;
                            loop {
                                match read_pg_packet(&mut b.stream).await {
                                    Ok((bm, _)) if bm == b'Z' => break,
                                    Ok(_) => continue,
                                    Err(_) => break,
                                }
                            }
                            b.prepared.insert(stmt_name, parse_body.clone());
                        }
                    }
                }
            }
        }
    } else if mtype == b'C' && !mbody.is_empty() && mbody[0] == b'S' {
        if let Some(nul) = mbody[1..].iter().position(|&x| x == 0) {
            let name = String::from_utf8_lossy(&mbody[1..1 + nul]).into_owned();
            if !name.is_empty() {
                b.prepared.remove(&name);
            }
        }
    }
    skip_forward
}

#[allow(dead_code)]
async fn serve_authenticated<S: AsyncRead + AsyncWrite + Unpin>(
    mut client: S,
    msg_len: usize,
    code: u32,
    sni_host: String,
    _tls_negotiated: bool,
    state: Arc<GatewayState>,
    guard: &mut ClientGuard,
) {
    if state.metrics.cordoned.load(Ordering::Relaxed) {
        let _ = client
            .write_all(&build_error_response(
                "FATAL",
                "57P03",
                "gateway is cordoned and not accepting new connections",
            ))
            .await;
        return;
    }
    if code != PG_PROTOCOL_V3 || !(8..=MAX_STARTUP_BYTES).contains(&msg_len) {
        state.metrics.protocol_errors.fetch_add(1, Ordering::Relaxed);
        let _ = client
            .write_all(&build_error_response(
                "FATAL",
                "08P01",
                "invalid startup packet",
            ))
            .await;
        return;
    }
    let mut body = vec![0u8; msg_len - 8];
    if !body.is_empty() && client.read_exact(&mut body).await.is_err() {
        return;
    }
    let params = parse_startup_params(&body);
    drop(body);

    let Some(tenant_id_ref) = extract_tenant(&sni_host, &params) else {
        state.metrics.auth_failures.fetch_add(1, Ordering::Relaxed);
        let _ = client
            .write_all(&build_error_response(
                "FATAL",
                "28000",
                "missing or invalid tenant identifier",
            ))
            .await;
        return;
    };
    let db = tenant_id_ref.to_string();
    if !validate_tenant_id(&db) {
        state.metrics.auth_failures.fetch_add(1, Ordering::Relaxed);
        let _ = client
            .write_all(&build_error_response(
                "FATAL",
                "28000",
                "invalid tenant identifier",
            ))
            .await;
        return;
    }

    let user = params.get("user").map(|s| s.trim()).unwrap_or("");
    if user.is_empty()
        || user.eq_ignore_ascii_case("postgres")
        || (user != db && user != "app_user")
    {
        state.metrics.auth_failures.fetch_add(1, Ordering::Relaxed);
        let _ = client
            .write_all(&build_error_response(
                "FATAL",
                "28000",
                "user is not permitted through tenant gateway",
            ))
            .await;
        return;
    }

    if state.cfg.strict_sni_binding && !sni_host.is_empty() {
        if let Some(sni_t) = parse_sni_tenant(&sni_host) {
            if sni_t != db {
                state.metrics.auth_failures.fetch_add(1, Ordering::Relaxed);
                let _ = client
                    .write_all(&build_error_response(
                        "FATAL",
                        "28000",
                        "SNI tenant does not match StartupMessage tenant",
                    ))
                    .await;
                return;
            }
        }
    }

    let tenant_limit = state
        .tenant_max_conns
        .get(&db)
        .map(|v| *v)
        .unwrap_or(state.cfg.max_tenant_client_conns);
    {
        let mut entry = state.tenant_clients.entry(db.clone()).or_insert(0);
        if *entry >= tenant_limit {
            let _ = client
                .write_all(&build_error_response(
                    "FATAL",
                    "53300",
                    "too many connections for tenant",
                ))
                .await;
            return;
        }
        *entry += 1;
        guard.tenant = Some(db.clone());
    }

    let route = match state.control.resolve_and_wake(&db).await {
        Ok(r) => r,
        Err(_) => {
            state.metrics.auth_failures.fetch_add(1, Ordering::Relaxed);
            let _ = client
                .write_all(&build_error_response(
                    "FATAL",
                    "28000",
                    "authentication failed",
                ))
                .await;
            return;
        }
    };

    if client.write_all(&build_auth_sasl()).await.is_err() {
        return;
    }
    let Ok((mtype, sasl_init)) = read_pg_packet(&mut client).await else {
        return;
    };
    if mtype != b'p' {
        return;
    }
    let Some(nul) = sasl_init.iter().position(|&b| b == 0) else {
        return;
    };
    let mech = std::str::from_utf8(&sasl_init[..nul]).unwrap_or("");
    if mech != "SCRAM-SHA-256" || nul + 5 > sasl_init.len() {
        let _ = client
            .write_all(&build_error_response(
                "FATAL",
                "28P01",
                "unsupported SASL mechanism",
            ))
            .await;
        return;
    }
    let init_len = u32::from_be_bytes([
        sasl_init[nul + 1],
        sasl_init[nul + 2],
        sasl_init[nul + 3],
        sasl_init[nul + 4],
    ]) as usize;
    if nul + 5 + init_len > sasl_init.len() {
        return;
    }
    let client_first = std::str::from_utf8(&sasl_init[nul + 5..nul + 5 + init_len]).unwrap_or("");
    let Ok(scram) = ScramServer::start(client_first, &route.app_password) else {
        state.metrics.auth_failures.fetch_add(1, Ordering::Relaxed);
        let _ = client
            .write_all(&build_error_response(
                "FATAL",
                "28P01",
                "SASL authentication failed",
            ))
            .await;
        return;
    };
    if client
        .write_all(&build_auth_sasl_continue(&scram.server_first))
        .await
        .is_err()
    {
        return;
    }

    let Ok((mtype, sasl_resp)) = read_pg_packet(&mut client).await else {
        return;
    };
    if mtype != b'p' {
        return;
    }
    let client_final = std::str::from_utf8(&sasl_resp).unwrap_or("");
    let Ok(server_final) = scram.verify_final(client_final) else {
        state.metrics.auth_failures.fetch_add(1, Ordering::Relaxed);
        let _ = client
            .write_all(&build_error_response(
                "FATAL",
                "28P01",
                "password authentication failed",
            ))
            .await;
        return;
    };

    let gw_pid = state.next_gw_pid.fetch_add(1, Ordering::Relaxed);
    let mut secret_bytes = [0u8; 4];
    getrandom::getrandom(&mut secret_bytes).unwrap_or(());
    let gw_secret = u32::from_be_bytes(secret_bytes);

    let mut greeting = Vec::with_capacity(256);
    greeting.extend_from_slice(&build_auth_sasl_final(&server_final));
    greeting.extend_from_slice(&build_auth_ok());
    greeting.extend_from_slice(&build_param_status("server_version", "17.0"));
    greeting.extend_from_slice(&build_param_status("client_encoding", "UTF8"));
    greeting.extend_from_slice(&build_param_status("DateStyle", "ISO, MDY"));
    greeting.extend_from_slice(&build_backend_key_data(gw_pid, gw_secret));
    greeting.extend_from_slice(&build_ready_for_query(b'I'));
    if client.write_all(&greeting).await.is_err() {
        return;
    }
    drop(greeting);

    let mut attached: Option<BackendConn> = None;
    let mut attached_permit: Option<tokio::sync::OwnedSemaphorePermit> = None;
    let mut prepared_stmts: Option<HashMap<String, Vec<u8>>> = None;
    let mut session_write_lsn: u64 = 0;

    let idle_dur = if state.cfg.client_idle_timeout_ms > 0 {
        Some(Duration::from_millis(state.cfg.client_idle_timeout_ms))
    } else {
        None
    };

    loop {
        let pkt_res = if let Some(d) = idle_dur {
            match tokio::time::timeout(d, read_pg_packet(&mut client)).await {
                Ok(r) => r,
                Err(_) => {
                    state.metrics.timeouts.fetch_add(1, Ordering::Relaxed);
                    if let Some(b) = attached.take() {
                        state.pool.cancel_map.remove(&(gw_pid, gw_secret));
                        state.pool.release(b, true);
                    }
                    return;
                }
            }
        } else {
            read_pg_packet(&mut client).await
        };

        let (mtype, mbody) = match pkt_res {
            Ok(v) => v,
            Err(_) => {
                if let Some(b) = attached.take() {
                    state.pool.cancel_map.remove(&(gw_pid, gw_secret));
                    state.pool.release(b, true);
                }
                return;
            }
        };

        if mtype == b'X' {
            if let Some(b) = attached.take() {
                state.pool.cancel_map.remove(&(gw_pid, gw_secret));
                state.pool.release(b, true);
            }
            return;
        }

        let pkt_bytes = 5 + mbody.len();
        if pkt_bytes > state.cfg.write_buffer_session_max || !state.buf_budget.try_reserve(pkt_bytes)
        {
            state.metrics.protocol_errors.fetch_add(1, Ordering::Relaxed);
            let _ = client
                .write_all(&build_error_response(
                    "FATAL",
                    "54000",
                    "query buffer budget exceeded",
                ))
                .await;
            if let Some(b) = attached.take() {
                state.pool.cancel_map.remove(&(gw_pid, gw_secret));
                state.pool.release(b, true);
            }
            return;
        }

        let op_start = Instant::now();
        let mut target_label: &'static str = "write_engine";

        if attached.is_none() {
            let cur_route = match state.control.resolve_and_wake(&db).await {
                Ok(r) => r,
                Err(_) => {
                    state.buf_budget.release(pkt_bytes);
                    let _ = client
                        .write_all(&build_error_response(
                            "FATAL",
                            "57P01",
                            "tenant unavailable",
                        ))
                        .await;
                    return;
                }
            };

            let mut use_read_engine = false;
            if mtype == b'Q' && state.cfg.read_engine_port > 0 {
                if let Some(re) = &state.read_engine {
                    let sql = std::str::from_utf8(&mbody)
                        .unwrap_or("")
                        .trim_end_matches('\0');
                    let re_lsn = re.lsns.get(&db).map(|v| *v).unwrap_or(0);
                    let rctx = SessionRouteContext {
                        in_transaction: false,
                        tx_has_writes: false,
                        session_pinned: false,
                        read_engine_healthy: re.healthy.load(Ordering::Relaxed),
                        session_write_lsn,
                        read_engine_lsn: re_lsn,
                    };
                    if decide_route(sql, &rctx, &state.routing) == RouteTarget::ReadEngine {
                        use_read_engine = true;
                        target_label = "read_engine";
                    }
                }
            } else {
                state.routing.write_routed.fetch_add(1, Ordering::Relaxed);
            }

            let sem = state.pool.tenant_semaphore(&db);
            let Ok(permit) = sem.acquire_owned().await else {
                state.buf_budget.release(pkt_bytes);
                return;
            };

            let b_res = if use_read_engine {
                match state
                    .pool
                    .acquire_read_engine(
                        &db,
                        &state.cfg.read_engine_host,
                        state.cfg.read_engine_port,
                        &cur_route.app_password,
                    )
                    .await
                {
                    Ok(b) => Ok(b),
                    Err(_) => {
                        state
                            .routing
                            .fallbacks_to_write
                            .fetch_add(1, Ordering::Relaxed);
                        target_label = "write_engine";
                        state.pool.acquire(&cur_route).await
                    }
                }
            } else {
                match state.write_gov.acquire(&db).await {
                    Ok(_wg_permit) => state.pool.acquire(&cur_route).await,
                    Err(e) => Err(e),
                }
            };

            let b = match b_res {
                Ok(b) => b,
                Err(e) => {
                    state.buf_budget.release(pkt_bytes);
                    let _ = client
                        .write_all(&build_error_response("ERROR", "08006", &e))
                        .await;
                    let _ = client.write_all(&build_ready_for_query(b'I')).await;
                    continue;
                }
            };
            state.pool.cancel_map.insert(
                (gw_pid, gw_secret),
                CancelTarget {
                    host: b.host.clone(),
                    port: b.port,
                    backend_pid: b.backend_pid,
                    backend_secret: b.backend_secret,
                },
            );
            attached = Some(b);
            attached_permit = Some(permit);
        }

        let Some(b) = attached.as_mut() else {
            state.buf_budget.release(pkt_bytes);
            continue;
        };

        let skip_forward =
            handle_prepared_sync(&mut client, b, &mut prepared_stmts, mtype, &mbody).await;

        if !skip_forward && write_pg_packet(&mut b.stream, mtype, &mbody).await.is_err() {
            state.buf_budget.release(pkt_bytes);
            let bad = attached.take().unwrap();
            state.pool.cancel_map.remove(&(gw_pid, gw_secret));
            state.pool.release(bad, true);
            attached_permit.take();
            let _ = client
                .write_all(&build_error_response("ERROR", "08006", "backend write failed"))
                .await;
            let _ = client.write_all(&build_ready_for_query(b'I')).await;
            continue;
        }
        state.buf_budget.release(pkt_bytes);

        if mtype == b'Q' || mtype == b'S' || mtype == b'H' {
            let _ = b.stream.flush().await;
            let mut tx_status = b'I';
            let mut backend_err = false;
            let mut query_ok = true;
            loop {
                match read_pg_packet(&mut b.stream).await {
                    Ok((bm, bbody)) => {
                        if bm == b'E' {
                            query_ok = false;
                        }
                        if write_pg_packet(&mut client, bm, &bbody).await.is_err() {
                            backend_err = true;
                            break;
                        }
                        if bm == b'Z' {
                            if !bbody.is_empty() {
                                tx_status = bbody[0];
                            }
                            break;
                        }
                    }
                    Err(_) => {
                        backend_err = true;
                        break;
                    }
                }
            }
            let _ = client.flush().await;
            state.metering.record(
                &db,
                target_label,
                op_start.elapsed().as_micros() as u64,
                !backend_err && query_ok,
            );

            if backend_err {
                let bad = attached.take().unwrap();
                state.pool.cancel_map.remove(&(gw_pid, gw_secret));
                state.pool.release(bad, true);
                attached_permit.take();
                return;
            }

            if tx_status == b'I' {
                if target_label == "write_engine" {
                    session_write_lsn = session_write_lsn.saturating_add(1);
                }
                let clean = attached.take().unwrap();
                state.pool.cancel_map.remove(&(gw_pid, gw_secret));
                state.pool.release(clean, false);
                attached_permit.take();
            }
        }
    }
}
