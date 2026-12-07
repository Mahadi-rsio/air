use crate::control::{ControlClient, PageserverClient, ReadEngineClient};
use crate::metering::MeteringLogger;
use crate::pool::PoolManager;
use crate::sql_router::RoutingMetrics;
use crate::write_governor::{BufferBudget, WriteGovernor};
use serde::Serialize;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::Arc;
use subtle::ConstantTimeEq;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;

pub struct GatewayMetrics {
    pub active_clients: AtomicUsize,
    pub total_connections: AtomicU64,
    pub auth_failures: AtomicU64,
    pub protocol_errors: AtomicU64,
    pub timeouts: AtomicU64,
    pub rate_limited: AtomicU64,
    pub cordoned: AtomicBool,
    pub shutting_down: AtomicBool,
}

impl GatewayMetrics {
    pub fn new(cordoned_on_start: bool) -> Arc<Self> {
        Arc::new(Self {
            active_clients: AtomicUsize::new(0),
            total_connections: AtomicU64::new(0),
            auth_failures: AtomicU64::new(0),
            protocol_errors: AtomicU64::new(0),
            timeouts: AtomicU64::new(0),
            rate_limited: AtomicU64::new(0),
            cordoned: AtomicBool::new(cordoned_on_start),
            shutting_down: AtomicBool::new(false),
        })
    }
}

#[derive(Serialize)]
struct ReadinessReport {
    ready: bool,
    cordoned: bool,
    shutting_down: bool,
    discovery_synced: bool,
    metering_healthy: bool,
    read_engine_healthy: bool,
    pageserver_healthy: bool,
}

pub struct AdminHttpDeps {
    pub internal_token: String,
    pub allow_insecure_no_token: bool,
    pub control: ControlClient,
    pub pool: Arc<PoolManager>,
    pub metrics: Arc<GatewayMetrics>,
    pub routing: Arc<RoutingMetrics>,
    pub write_gov: Arc<WriteGovernor>,
    pub buf_budget: Arc<BufferBudget>,
    pub metering: Arc<MeteringLogger>,
    pub read_engine: Option<ReadEngineClient>,
    pub pageserver: Option<PageserverClient>,
    pub io_buf_pool: Option<Arc<crate::unbuffered_tls::BufferPool>>,
    #[cfg(feature = "dhat-heap")]
    pub dhat_profiler: Arc<parking_lot::Mutex<Option<dhat::Profiler>>>,
}

impl AdminHttpDeps {
    fn is_authorized(&self, req_str: &str) -> bool {
        if self.internal_token.is_empty() {
            return self.allow_insecure_no_token;
        }
        for line in req_str.lines() {
            if let Some((k, v)) = line.split_once(':') {
                let kl = k.trim().to_ascii_lowercase();
                let val = v.trim();
                if kl == "x-air-internal-token" || kl == "x-internal-token" {
                    if val.as_bytes().ct_eq(self.internal_token.as_bytes()).unwrap_u8() == 1 {
                        return true;
                    }
                } else if kl == "authorization" {
                    if let Some(tok) = val.strip_prefix("Bearer ").or_else(|| val.strip_prefix("bearer ")) {
                        if tok.trim().as_bytes().ct_eq(self.internal_token.as_bytes()).unwrap_u8() == 1 {
                            return true;
                        }
                    }
                }
            }
        }
        false
    }
}

pub fn spawn_admin_http(addr: String, deps: Arc<AdminHttpDeps>, require_auth_all: bool) {
    tokio::spawn(async move {
        let Ok(ln) = TcpListener::bind(&addr).await else {
            eprintln!("[air-rust-gateway] failed to bind admin HTTP on {}", addr);
            return;
        };
        eprintln!("[air-rust-gateway] admin HTTP listening on {}", addr);
        loop {
            let Ok((mut s, _)) = ln.accept().await else {
                continue;
            };
            let d = deps.clone();
            tokio::spawn(async move {
                let mut buf = [0u8; 4096];
                let Ok(n) = s.read(&mut buf).await else {
                    return;
                };
                let req = String::from_utf8_lossy(&buf[..n]);
                let first_line = req.lines().next().unwrap_or("");
                let mut parts = first_line.split_whitespace();
                let method = parts.next().unwrap_or("GET");
                let path = parts.next().unwrap_or("/").split('?').next().unwrap_or("/");

                let (status, ctype, body) = match (method, path) {
                    ("GET", "/healthz") => (
                        "200 OK",
                        "application/json",
                        "{\"status\":\"ok\"}\n".to_string(),
                    ),
                    ("GET", "/readyz") => {
                        let re_ok = if let Some(re) = &d.read_engine {
                            re.health().await
                        } else {
                            true
                        };
                        let ps_ok = if let Some(ps) = &d.pageserver {
                            ps.health().await
                        } else {
                            true
                        };
                        let cordoned = d.metrics.cordoned.load(Ordering::Relaxed);
                        let shutting_down = d.metrics.shutting_down.load(Ordering::Relaxed);
                        let synced = d.control.synced.load(Ordering::Relaxed);
                        let met_ok = d.metering.is_healthy();
                        let ready = !cordoned && !shutting_down && synced && met_ok;
                        let rep = ReadinessReport {
                            ready,
                            cordoned,
                            shutting_down,
                            discovery_synced: synced,
                            metering_healthy: met_ok,
                            read_engine_healthy: re_ok,
                            pageserver_healthy: ps_ok,
                        };
                        let st = if ready {
                            "200 OK"
                        } else {
                            "503 Service Unavailable"
                        };
                        (st, "application/json", serde_json::to_string(&rep).unwrap_or_default() + "\n")
                    }
                    ("GET", "/metrics") => {
                        let (wg_active, wg_queued, wg_enq, wg_rej, wg_to) = d.write_gov.snapshot();
                        let (bp_borrows, bp_waits, bp_wait_us, bp_peak) = d
                            .io_buf_pool
                            .as_ref()
                            .map(|p| {
                                (
                                    p.borrows.load(Ordering::Relaxed),
                                    p.waits.load(Ordering::Relaxed),
                                    p.wait_us.load(Ordering::Relaxed),
                                    p.peak_in_use.load(Ordering::Relaxed),
                                )
                            })
                            .unwrap_or((0, 0, 0, 0));
                        let txt = format!(
                            "air_gateway_active_clients {}\n\
                             air_gateway_total_connections {}\n\
                             air_gateway_auth_failures {}\n\
                             air_gateway_protocol_errors {}\n\
                             air_gateway_rate_limited {}\n\
                             air_gateway_backends {}\n\
                             air_gateway_backend_opens_total {}\n\
                             air_gateway_backend_open_us_total {}\n\
                             air_gateway_pool_hits_total {}\n\
                             air_gateway_pool_misses_total {}\n\
                             air_gateway_pool_evictions_total {}\n\
                             air_gateway_routes {}\n\
                             air_gateway_write_active {}\n\
                             air_gateway_write_queued {}\n\
                             air_gateway_write_enqueued_total {}\n\
                             air_gateway_write_rejected_total {}\n\
                             air_gateway_write_timeouts_total {}\n\
                             air_gateway_write_wait_us_total {}\n\
                             air_gateway_buffer_used_bytes {}\n\
                             air_gateway_io_buf_pool_borrows_total {}\n\
                             air_gateway_io_buf_pool_waits_total {}\n\
                             air_gateway_io_buf_pool_wait_us_total {}\n\
                             air_gateway_io_buf_pool_peak_in_use {}\n\
                             air_gateway_read_routed_total {}\n\
                             air_gateway_write_routed_total {}\n\
                             air_gateway_read_fallbacks_total {}\n\
                             air_gateway_metering_recorded_total {}\n",
                            d.metrics.active_clients.load(Ordering::Relaxed),
                            d.metrics.total_connections.load(Ordering::Relaxed),
                            d.metrics.auth_failures.load(Ordering::Relaxed),
                            d.metrics.protocol_errors.load(Ordering::Relaxed),
                            d.metrics.rate_limited.load(Ordering::Relaxed),
                            d.pool.backend_count(),
                            d.pool.opens.load(Ordering::Relaxed),
                            d.pool.open_us.load(Ordering::Relaxed),
                            d.pool.hits.load(Ordering::Relaxed),
                            d.pool.misses.load(Ordering::Relaxed),
                            d.pool.evictions.load(Ordering::Relaxed),
                            d.control.routes.len(),
                            wg_active,
                            wg_queued,
                            wg_enq,
                            wg_rej,
                            wg_to,
                            d.write_gov.total_wait_us.load(Ordering::Relaxed),
                            d.buf_budget.used(),
                            bp_borrows,
                            bp_waits,
                            bp_wait_us,
                            bp_peak,
                            d.routing.read_routed.load(Ordering::Relaxed),
                            d.routing.write_routed.load(Ordering::Relaxed),
                            d.routing.fallbacks_to_write.load(Ordering::Relaxed),
                            d.metering.recorded.load(Ordering::Relaxed),
                        );
                        ("200 OK", "text/plain; version=0.0.4", txt)
                    }
                    ("POST", "/internal/dhat-dump") => {
                        #[cfg(feature = "dhat-heap")]
                        {
                            let _ = d.dhat_profiler.lock().take();
                            ("200 OK", "application/json", "{\"status\":\"dhat_dumped\"}\n".into())
                        }
                        #[cfg(not(feature = "dhat-heap"))]
                        ("404 Not Found", "application/json", "{\"error\":\"dhat not enabled\"}\n".into())
                    }
                    ("POST", "/internal/cordon") => {
                        if require_auth_all && !d.is_authorized(&req) {
                            ("401 Unauthorized", "application/json", "{\"error\":\"unauthorized\"}\n".into())
                        } else {
                            d.metrics.cordoned.store(true, Ordering::Relaxed);
                            ("200 OK", "application/json", "{\"status\":\"cordoned\"}\n".into())
                        }
                    }
                    ("POST", "/internal/uncordon") => {
                        if require_auth_all && !d.is_authorized(&req) {
                            ("401 Unauthorized", "application/json", "{\"error\":\"unauthorized\"}\n".into())
                        } else {
                            d.metrics.cordoned.store(false, Ordering::Relaxed);
                            ("200 OK", "application/json", "{\"status\":\"uncordoned\"}\n".into())
                        }
                    }
                    ("POST", "/internal/drain") => {
                        if require_auth_all && !d.is_authorized(&req) {
                            ("401 Unauthorized", "application/json", "{\"error\":\"unauthorized\"}\n".into())
                        } else {
                            d.metrics.cordoned.store(true, Ordering::Relaxed);
                            d.metrics.shutting_down.store(true, Ordering::Relaxed);
                            ("200 OK", "application/json", "{\"status\":\"draining\"}\n".into())
                        }
                    }
                    _ => ("404 Not Found", "application/json", "{\"error\":\"not found\"}\n".into()),
                };

                let resp = format!(
                    "HTTP/1.1 {}\r\nContent-Type: {}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                    status,
                    ctype,
                    body.len(),
                    body
                );
                let _ = s.write_all(resp.as_bytes()).await;
            });
        }
    });
}
