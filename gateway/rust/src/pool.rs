use crate::control::TenantRoute;
use crate::pgwire::{
    build_startup_message, read_pg_packet, write_pg_packet, SSL_REQUEST_CODE,
};
use crate::scram::ScramClient;
use dashmap::DashMap;
use parking_lot::Mutex;
use rustls::pki_types::ServerName;
use std::collections::{HashMap, VecDeque};
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio::sync::Semaphore;
use tokio_rustls::client::TlsStream;
use tokio_rustls::TlsConnector;

pub enum BackendStream {
    Tls(TlsStream<TcpStream>),
    #[cfg(feature = "backend-plaintext")]
    Plain(TcpStream),
}

impl AsyncRead for BackendStream {
    fn poll_read(
        self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
        buf: &mut tokio::io::ReadBuf<'_>,
    ) -> std::task::Poll<std::io::Result<()>> {
        match self.get_mut() {
            BackendStream::Tls(s) => std::pin::Pin::new(s).poll_read(cx, buf),
            #[cfg(feature = "backend-plaintext")]
            BackendStream::Plain(s) => std::pin::Pin::new(s).poll_read(cx, buf),
        }
    }
}

impl AsyncWrite for BackendStream {
    fn poll_write(
        self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
        buf: &[u8],
    ) -> std::task::Poll<std::io::Result<usize>> {
        match self.get_mut() {
            BackendStream::Tls(s) => std::pin::Pin::new(s).poll_write(cx, buf),
            #[cfg(feature = "backend-plaintext")]
            BackendStream::Plain(s) => std::pin::Pin::new(s).poll_write(cx, buf),
        }
    }

    fn poll_flush(
        self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<std::io::Result<()>> {
        match self.get_mut() {
            BackendStream::Tls(s) => std::pin::Pin::new(s).poll_flush(cx),
            #[cfg(feature = "backend-plaintext")]
            BackendStream::Plain(s) => std::pin::Pin::new(s).poll_flush(cx),
        }
    }

    fn poll_shutdown(
        self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<std::io::Result<()>> {
        match self.get_mut() {
            BackendStream::Tls(s) => std::pin::Pin::new(s).poll_shutdown(cx),
            #[cfg(feature = "backend-plaintext")]
            BackendStream::Plain(s) => std::pin::Pin::new(s).poll_shutdown(cx),
        }
    }
}

pub struct BackendConn {
    pub stream: BackendStream,
    pub backend_pid: u32,
    pub backend_secret: u32,
    pub last_used: Instant,
    pub tenant_id: String,
    pub host: String,
    pub port: u16,
    pub prepared: HashMap<String, Vec<u8>>,
}

#[derive(Clone, Debug)]
pub struct CancelTarget {
    pub host: String,
    pub port: u16,
    pub backend_pid: u32,
    pub backend_secret: u32,
}

pub struct PoolManager {
    tls_connector: TlsConnector,
    max_aggregate_backends: usize,
    max_per_tenant_backends: usize,
    total_backends: AtomicUsize,
    idle: Mutex<HashMap<String, VecDeque<BackendConn>>>,
    tenant_sems: DashMap<String, Arc<Semaphore>>,
    pub cancel_map: DashMap<(u32, u32), CancelTarget>,
    pub opens: AtomicU64,
    pub open_us: AtomicU64,
    pub hits: AtomicU64,
    pub misses: AtomicU64,
    pub evictions: AtomicU64,
    #[cfg(feature = "backend-plaintext")]
    pub disable_tls: bool,
}

impl PoolManager {
    pub fn new(
        tls_connector: TlsConnector,
        max_aggregate_backends: usize,
        max_per_tenant_backends: usize,
    ) -> Self {
        Self {
            tls_connector,
            max_aggregate_backends,
            max_per_tenant_backends,
            total_backends: AtomicUsize::new(0),
            idle: Mutex::new(HashMap::with_capacity(1024)),
            tenant_sems: DashMap::with_capacity(1024),
            cancel_map: DashMap::with_capacity(1024),
            opens: AtomicU64::new(0),
            open_us: AtomicU64::new(0),
            hits: AtomicU64::new(0),
            misses: AtomicU64::new(0),
            evictions: AtomicU64::new(0),
            #[cfg(feature = "backend-plaintext")]
            disable_tls: std::env::var("AIR_BACKEND_TLS_DISABLE")
                .map(|v| v == "1" || v.eq_ignore_ascii_case("true"))
                .unwrap_or(false),
        }
    }

    pub fn tenant_semaphore(&self, tid: &str) -> Arc<Semaphore> {
        if let Some(s) = self.tenant_sems.get(tid) {
            return s.clone();
        }
        self.tenant_sems
            .entry(tid.to_string())
            .or_insert_with(|| Arc::new(Semaphore::new(self.max_per_tenant_backends)))
            .clone()
    }

    pub async fn acquire(&self, route: &TenantRoute) -> Result<BackendConn, String> {
        // 1. Try popping an idle backend for this tenant
        {
            let mut guard = self.idle.lock();
            if let Some(q) = guard.get_mut(&route.tenant_id) {
                while let Some(conn) = q.pop_back() {
                    if conn.last_used.elapsed() < Duration::from_secs(300) {
                        self.hits.fetch_add(1, Ordering::Relaxed);
                        return Ok(conn);
                    } else {
                        self.total_backends.fetch_sub(1, Ordering::Relaxed);
                        drop(conn);
                    }
                }
            }
        }
        self.misses.fetch_add(1, Ordering::Relaxed);

        // 2. Evict oldest idle backend across all tenants if at aggregate cap
        if self.total_backends.load(Ordering::Relaxed) >= self.max_aggregate_backends {
            let mut guard = self.idle.lock();
            let mut oldest_key: Option<String> = None;
            let mut oldest_time = Instant::now();
            for (k, q) in guard.iter() {
                if let Some(front) = q.front() {
                    if front.last_used < oldest_time {
                        oldest_time = front.last_used;
                        oldest_key = Some(k.clone());
                    }
                }
            }
            if let Some(k) = oldest_key {
                if let Some(q) = guard.get_mut(&k) {
                    if let Some(evicted) = q.pop_front() {
                        self.total_backends.fetch_sub(1, Ordering::Relaxed);
                        self.evictions.fetch_add(1, Ordering::Relaxed);
                        drop(evicted);
                    }
                }
            }
        }

        // 3. Dial new backend connection
        let t0 = Instant::now();
        let conn = self.dial_backend(route).await?;
        self.opens.fetch_add(1, Ordering::Relaxed);
        self.open_us
            .fetch_add(t0.elapsed().as_micros() as u64, Ordering::Relaxed);
        self.total_backends.fetch_add(1, Ordering::Relaxed);
        Ok(conn)
    }

    pub fn release(&self, mut conn: BackendConn, dirty: bool) {
        if dirty {
            self.total_backends.fetch_sub(1, Ordering::Relaxed);
            return;
        }
        conn.last_used = Instant::now();
        let tid = conn.tenant_id.clone();
        let mut guard = self.idle.lock();
        let q = guard.entry(tid).or_default();
        if q.len() >= self.max_per_tenant_backends {
            self.total_backends.fetch_sub(1, Ordering::Relaxed);
            return;
        }
        q.push_back(conn);
    }

    async fn dial_backend(&self, route: &TenantRoute) -> Result<BackendConn, String> {
        let addr = format!("{}:{}", route.host, route.port);
        let mut tcp = TcpStream::connect(&addr)
            .await
            .map_err(|e| format!("backend tcp connect: {}", e))?;
        let _ = tcp.set_nodelay(true);

        #[allow(unused_mut)]
        let mut stream: BackendStream;
        #[cfg(feature = "backend-plaintext")]
        let skip_tls = self.disable_tls;
        #[cfg(not(feature = "backend-plaintext"))]
        let skip_tls = false;

        if skip_tls {
            #[cfg(feature = "backend-plaintext")]
            {
                stream = BackendStream::Plain(tcp);
            }
            #[cfg(not(feature = "backend-plaintext"))]
            unreachable!();
        } else {
            // PostgreSQL SSLRequest
            let mut ssl_req = [0u8; 8];
            ssl_req[..4].copy_from_slice(&8u32.to_be_bytes());
            ssl_req[4..8].copy_from_slice(&SSL_REQUEST_CODE.to_be_bytes());
            tcp.write_all(&ssl_req)
                .await
                .map_err(|e| format!("backend SSLRequest write: {}", e))?;

            let mut resp = [0u8; 1];
            tcp.read_exact(&mut resp)
                .await
                .map_err(|e| format!("backend SSLRequest read: {}", e))?;
            if resp[0] != b'S' {
                return Err("backend refused TLS".into());
            }

            let server_name = ServerName::try_from(route.host.clone())
                .map_err(|_| format!("invalid backend server name {}", route.host))?;
            let tls_s = self
                .tls_connector
                .connect(server_name, tcp)
                .await
                .map_err(|e| format!("backend TLS handshake: {}", e))?;
            stream = BackendStream::Tls(tls_s);
        }

        // StartupMessage
        let startup = build_startup_message(&route.tenant_id, &route.tenant_id);
        stream
            .write_all(&startup)
            .await
            .map_err(|e| format!("backend startup write: {}", e))?;

        let mut scram: Option<ScramClient> = None;
        let mut backend_pid = 0u32;
        let mut backend_secret = 0u32;

        loop {
            let (mtype, body) = read_pg_packet(&mut stream)
                .await
                .map_err(|e| format!("backend auth read: {}", e))?;
            match mtype {
                b'R' => {
                    if body.len() < 4 {
                        return Err("malformed Auth packet".into());
                    }
                    let auth_type = u32::from_be_bytes([body[0], body[1], body[2], body[3]]);
                    match auth_type {
                        0 => {} // AuthenticationOk
                        10 => {
                            // AuthenticationSASL
                            let sc = ScramClient::new(&route.tenant_id, &route.app_password);
                            let cf = sc.client_first();
                            let mut init_body = Vec::with_capacity(32 + cf.len());
                            init_body.extend_from_slice(b"SCRAM-SHA-256\0");
                            init_body.extend_from_slice(&(cf.len() as u32).to_be_bytes());
                            init_body.extend_from_slice(cf.as_bytes());
                            write_pg_packet(&mut stream, b'p', &init_body)
                                .await
                                .map_err(|e| e.to_string())?;
                            scram = Some(sc);
                        }
                        11 => {
                            // SASLContinue
                            let server_first = std::str::from_utf8(&body[4..])
                                .map_err(|_| "invalid utf8 server-first")?;
                            let sc = scram.as_ref().ok_or("unexpected SASLContinue")?;
                            let client_final = sc.process_server_first(server_first)?;
                            write_pg_packet(&mut stream, b'p', client_final.as_bytes())
                                .await
                                .map_err(|e| e.to_string())?;
                        }
                        12 => {} // SASLFinal
                        other => return Err(format!("unsupported backend auth {}", other)),
                    }
                }
                b'K' => {
                    if body.len() >= 8 {
                        backend_pid = u32::from_be_bytes([body[0], body[1], body[2], body[3]]);
                        backend_secret = u32::from_be_bytes([body[4], body[5], body[6], body[7]]);
                    }
                }
                b'S' | b'N' => {}
                b'Z' => {
                    return Ok(BackendConn {
                        stream,
                        backend_pid,
                        backend_secret,
                        last_used: Instant::now(),
                        tenant_id: route.tenant_id.clone(),
                        host: route.host.clone(),
                        port: route.port,
                        prepared: HashMap::new(),
                    });
                }
                b'E' => return Err("backend auth error".into()),
                _ => {}
            }
        }
    }

    pub async fn send_cancel(&self, gw_pid: u32, gw_secret: u32) {
        let Some(target) = self.cancel_map.get(&(gw_pid, gw_secret)).map(|v| v.clone()) else {
            return;
        };
        let addr = format!("{}:{}", target.host, target.port);
        if let Ok(mut tcp) = TcpStream::connect(&addr).await {
            let mut pkt = [0u8; 16];
            pkt[0..4].copy_from_slice(&16u32.to_be_bytes());
            pkt[4..8].copy_from_slice(&80877102u32.to_be_bytes());
            pkt[8..12].copy_from_slice(&target.backend_pid.to_be_bytes());
            pkt[12..16].copy_from_slice(&target.backend_secret.to_be_bytes());
            let _ = tcp.write_all(&pkt).await;
            let _ = tcp.flush().await;
        }
    }

    pub fn backend_count(&self) -> usize {
        self.total_backends.load(Ordering::Relaxed)
    }

    pub fn drain_tenant(&self, tid: &str) {
        let mut guard = self.idle.lock();
        if let Some(mut q) = guard.remove(tid) {
            let n = q.len();
            q.clear();
            self.total_backends.fetch_sub(n, Ordering::Relaxed);
        }
    }

    pub fn evict_expired_idle(&self, max_idle_secs: u64) {
        let ttl = Duration::from_secs(max_idle_secs.max(10));
        let mut guard = self.idle.lock();
        let mut removed = 0usize;
        guard.retain(|_, q| {
            while let Some(front) = q.front() {
                if front.last_used.elapsed() >= ttl {
                    q.pop_front();
                    removed += 1;
                } else {
                    break;
                }
            }
            !q.is_empty()
        });
        if removed > 0 {
            self.total_backends.fetch_sub(removed, Ordering::Relaxed);
        }
    }

    pub async fn acquire_read_engine(
        &self,
        tenant_id: &str,
        re_host: &str,
        re_port: u16,
        app_password: &str,
    ) -> Result<BackendConn, String> {
        let re_key = format!("__re__:{}", tenant_id);
        {
            let mut guard = self.idle.lock();
            if let Some(q) = guard.get_mut(&re_key) {
                while let Some(conn) = q.pop_back() {
                    if conn.last_used.elapsed() < Duration::from_secs(60) {
                        return Ok(conn);
                    }
                    self.total_backends.fetch_sub(1, Ordering::Relaxed);
                }
            }
        }
        let route = TenantRoute {
            tenant_id: tenant_id.to_string(),
            state: "ACTIVE".to_string(),
            host: re_host.to_string(),
            port: re_port,
            app_password: app_password.to_string(),
            generation: String::new(),
        };
        let mut conn = self.dial_backend(&route).await?;
        conn.tenant_id = re_key;
        self.total_backends.fetch_add(1, Ordering::Relaxed);
        Ok(conn)
    }
}
