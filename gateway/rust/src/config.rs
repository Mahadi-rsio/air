use std::net::IpAddr;

#[derive(Clone, Debug)]
pub struct GatewayConfig {
    pub gateway_addr: String,
    pub admin_addr: String,
    pub private_http_addr: String,
    pub admin_grpc_addr: String,
    pub db_grpc_addr: String,
    pub read_engine_grpc_addr: String,
    pub read_engine_host: String,
    pub read_engine_port: u16,
    pub pageserver_grpc_addr: String,
    pub backend_host: String,
    pub internal_token: String,
    pub allow_insecure_no_token: bool,

    pub require_tls: bool,
    pub strict_sni_binding: bool,
    pub tls_cert_path: String,
    pub tls_key_path: String,
    pub mesh_tls_ca: String,
    pub mesh_tls_cert: String,
    pub mesh_tls_key: String,
    pub backend_tls_ca: String,

    pub pool_mode: bool,
    pub pool_max_backends: usize,
    pub max_aggregate_backends: usize,
    pub pool_idle_timeout_sec: u64,
    pub max_client_conns: usize,
    pub max_tenant_client_conns: usize,
    pub max_user_client_conns: usize,
    pub auth_timeout_ms: u64,
    pub client_idle_timeout_ms: u64,

    pub pre_auth_rate_per_sec: f64,
    pub pre_auth_burst: usize,
    pub pre_auth_max_tracked_ips: usize,

    pub write_governor_enabled: bool,
    pub write_max_global: usize,
    pub write_max_per_tenant: usize,
    pub write_queue_max: usize,
    pub write_queue_timeout_ms: u64,
    pub write_buffer_global_max: usize,
    pub write_buffer_session_max: usize,
    pub tenant_read_after_write: bool,

    pub billing_enabled: bool,
    pub metering_log_dir: String,
    pub metering_flush_interval_sec: u64,
    pub metering_max_file_bytes: usize,
    pub cordoned_on_start: bool,
    pub gateway_id: String,
    pub gateway_node_id: u16,
    pub worker_threads: usize,
}

fn env_or(k: &str, default: &str) -> String {
    std::env::var(k)
        .ok()
        .filter(|s| !s.is_empty())
        .unwrap_or_else(|| default.to_string())
}

fn env_bool(k: &str, default: bool) -> bool {
    match std::env::var(k) {
        Ok(v) if !v.is_empty() => matches!(v.trim().to_ascii_lowercase().as_str(), "1" | "true" | "yes"),
        _ => default,
    }
}

fn env_usize(k: &str, default: usize) -> usize {
    std::env::var(k)
        .ok()
        .and_then(|v| v.trim().parse().ok())
        .unwrap_or(default)
}

fn env_u64(k: &str, default: u64) -> u64 {
    std::env::var(k)
        .ok()
        .and_then(|v| v.trim().parse().ok())
        .unwrap_or(default)
}

fn env_f64(k: &str, default: f64) -> f64 {
    std::env::var(k)
        .ok()
        .and_then(|v| v.trim().parse().ok())
        .unwrap_or(default)
}

pub fn is_loopback_addr(addr: &str) -> bool {
    if addr.is_empty() {
        return true;
    }
    let host = if let Some((h, _)) = addr.rsplit_once(':') {
        h.trim_matches(|c| c == '[' || c == ']')
    } else {
        addr.trim_matches(|c| c == '[' || c == ']')
    };
    if host.eq_ignore_ascii_case("localhost") {
        return true;
    }
    if let Ok(ip) = host.parse::<IpAddr>() {
        return ip.is_loopback();
    }
    false
}

impl GatewayConfig {
    pub fn from_env() -> Result<Self, String> {
        let cfg = Self {
            gateway_addr: env_or("AIR_GATEWAY_ADDR", "0.0.0.0:5432"),
            admin_addr: env_or("AIR_GATEWAY_ADMIN_ADDR", "127.0.0.1:8081"),
            private_http_addr: std::env::var("AIR_GATEWAY_PRIVATE_HTTP_ADDR").unwrap_or_default(),
            admin_grpc_addr: std::env::var("AIR_GATEWAY_ADMIN_GRPC_ADDR").unwrap_or_default(),
            db_grpc_addr: env_or("AIR_DB_GRPC_ADDR", "127.0.0.1:9090"),
            read_engine_grpc_addr: std::env::var("AIR_READ_ENGINE_GRPC_ADDR").unwrap_or_default(),
            read_engine_host: env_or("AIR_READ_ENGINE_HOST", "127.0.0.1"),
            read_engine_port: env_usize("AIR_READ_ENGINE_PORT", 0) as u16,
            pageserver_grpc_addr: std::env::var("AIR_PAGESERVER_GRPC_ADDR").unwrap_or_default(),
            backend_host: env_or("AIR_BACKEND_HOST", "127.0.0.1"),
            internal_token: std::env::var("AIR_INTERNAL_TOKEN").unwrap_or_default(),
            allow_insecure_no_token: env_bool("AIR_ALLOW_INSECURE_NO_INTERNAL_TOKEN", false),

            require_tls: env_bool("AIR_REQUIRE_TLS", true),
            strict_sni_binding: env_bool("AIR_STRICT_SNI_BINDING", true),
            tls_cert_path: env_or("AIR_TLS_CERT", "/run/air-tls/public.crt"),
            tls_key_path: env_or("AIR_TLS_KEY", "/run/air-tls/public.key"),
            mesh_tls_ca: std::env::var("AIR_MESH_TLS_CA").unwrap_or_default(),
            mesh_tls_cert: std::env::var("AIR_MESH_TLS_CERT").unwrap_or_default(),
            mesh_tls_key: std::env::var("AIR_MESH_TLS_KEY").unwrap_or_default(),
            backend_tls_ca: env_or(
                "AIR_BACKEND_TLS_CA",
                &std::env::var("AIR_MESH_TLS_CA").unwrap_or_default(),
            ),

            pool_mode: env_bool("AIR_POOL_MODE", true),
            pool_max_backends: env_usize("AIR_POOL_MAX_BACKENDS", 4),
            max_aggregate_backends: env_usize("AIR_MAX_AGGREGATE_BACKENDS", 512),
            pool_idle_timeout_sec: env_u64("AIR_POOL_IDLE_TIMEOUT", 300),
            max_client_conns: env_usize("AIR_MAX_CLIENT_CONNS", 16384),
            max_tenant_client_conns: env_usize("AIR_MAX_TENANT_CLIENT_CONNS", 10000),
            max_user_client_conns: env_usize("AIR_MAX_USER_CLIENT_CONNS", 0),
            auth_timeout_ms: env_u64("AIR_AUTH_TIMEOUT_MS", 5000),
            client_idle_timeout_ms: env_u64("AIR_CLIENT_IDLE_TIMEOUT_MS", 300_000),

            pre_auth_rate_per_sec: env_f64("AIR_PRE_AUTH_RATE_PER_SEC", 200.0),
            pre_auth_burst: env_usize("AIR_PRE_AUTH_BURST", 256),
            pre_auth_max_tracked_ips: env_usize("AIR_PRE_AUTH_MAX_TRACKED_IPS", 16384),

            write_governor_enabled: env_bool("AIR_WRITE_GOVERNOR_ENABLED", true),
            write_max_global: env_usize("AIR_WRITE_MAX_GLOBAL", 32),
            write_max_per_tenant: env_usize("AIR_WRITE_MAX_PER_TENANT", 8),
            write_queue_max: env_usize("AIR_WRITE_QUEUE_MAX", 256),
            write_queue_timeout_ms: env_u64("AIR_WRITE_QUEUE_TIMEOUT_MS", 5000),
            write_buffer_global_max: env_usize("AIR_WRITE_BUFFER_GLOBAL_MAX", 16 * 1024 * 1024),
            write_buffer_session_max: env_usize("AIR_WRITE_BUFFER_SESSION_MAX", 2 * 1024 * 1024),
            tenant_read_after_write: env_bool("AIR_TENANT_READ_AFTER_WRITE", false),

            billing_enabled: env_bool("AIR_BILLING_ENABLED", false),
            metering_log_dir: env_or("AIR_METERING_LOG_DIR", "/tmp/air-gateway-metering"),
            metering_flush_interval_sec: env_u64("AIR_METERING_FLUSH_INTERVAL_SEC", 30),
            metering_max_file_bytes: env_usize("AIR_METERING_MAX_FILE_BYTES", 10 * 1024 * 1024),
            cordoned_on_start: env_bool("AIR_CORDONED_ON_START", false),
            gateway_id: env_or("AIR_GATEWAY_ID", "air-rust-gateway-1"),
            gateway_node_id: env_usize("AIR_GATEWAY_NODE_ID", 1) as u16,
            worker_threads: env_usize("AIR_WORKER_THREADS", 1),
        };

        if !is_loopback_addr(&cfg.admin_addr) {
            return Err(format!(
                "AIR_GATEWAY_ADMIN_ADDR ({}) must listen on loopback",
                cfg.admin_addr
            ));
        }
        if cfg.internal_token.is_empty() && !cfg.allow_insecure_no_token {
            if !cfg.private_http_addr.is_empty() || !cfg.admin_grpc_addr.is_empty() {
                return Err("AIR_INTERNAL_TOKEN must be set for admin/private endpoints".into());
            }
        }
        Ok(cfg)
    }
}
