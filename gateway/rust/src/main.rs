mod control;
mod pgwire;
mod pool;
mod scram;

use control::ControlClient;
use dashmap::DashMap;
use pgwire::{
    build_auth_ok, build_auth_sasl, build_auth_sasl_continue, build_auth_sasl_final,
    build_backend_key_data, build_error_response, build_param_status, build_ready_for_query,
    parse_startup_params, read_pg_packet, validate_tenant_id, write_pg_packet, CANCEL_REQUEST_CODE,
    GSSENC_REQUEST_CODE, MAX_STARTUP_BYTES, PG_PROTOCOL_V3, SSL_REQUEST_CODE,
};
use pool::{BackendConn, CancelTarget, PoolManager};
use rustls::pki_types::{CertificateDer, PrivateKeyDer};
use rustls::{ClientConfig, RootCertStore, ServerConfig};
use scram::ScramServer;
use std::collections::HashMap;
use std::fs::File;
use std::io::BufReader;
use std::sync::atomic::{AtomicU32, AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::Duration;
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::Semaphore;
use tokio_rustls::{TlsAcceptor, TlsConnector};

#[global_allocator]
static GLOBAL: mimalloc::MiMalloc = mimalloc::MiMalloc;

struct GatewayState {
    tls_acceptor: TlsAcceptor,
    control: ControlClient,
    pool: PoolManager,
    max_client_conns: usize,
    max_tenant_conns: usize,
    active_clients: AtomicUsize,
    tenant_clients: DashMap<String, usize>,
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

fn env_or(k: &str, default: &str) -> String {
    std::env::var(k).unwrap_or_else(|_| default.to_string())
}

fn env_usize(k: &str, default: usize) -> usize {
    std::env::var(k)
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(default)
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let _ = rustls::crypto::ring::default_provider().install_default();
    let listen_addr = env_or("AIR_GATEWAY_ADDR", "0.0.0.0:5432");
    let grpc_addr = env_or("AIR_DB_GRPC_ADDR", "air-bench-control:9090");
    let backend_host = env_or("AIR_BACKEND_HOST", "air-pg-backend");
    let token = env_or("AIR_INTERNAL_TOKEN", "");
    if token.is_empty() {
        return Err("AIR_INTERNAL_TOKEN must be set".into());
    }

    let tls_cert = env_or("AIR_TLS_CERT", "/run/air-tls/gateway.crt");
    let tls_key = env_or("AIR_TLS_KEY", "/run/air-tls/gateway.key");
    let ca_path = env_or("AIR_MESH_TLS_CA", "/run/air-tls/ca.crt");
    let mesh_cert = env_or("AIR_MESH_TLS_CERT", "/run/air-tls/mesh-gateway.crt");
    let mesh_key = env_or("AIR_MESH_TLS_KEY", "/run/air-tls/mesh-gateway.key");

    let max_client_conns = env_usize("AIR_MAX_CLIENT_CONNS", 16384);
    let max_tenant_conns = env_usize("AIR_MAX_TENANT_CLIENT_CONNS", 1000);
    let max_agg_backends = env_usize("AIR_MAX_AGGREGATE_BACKENDS", 256);
    let max_per_tenant_backends = env_usize("AIR_POOL_MAX_BACKENDS", 4);

    // Server TLS config (for incoming PostgreSQL clients)
    let certs = load_certs(&tls_cert)?;
    let key = load_private_key(&tls_key)?;
    let mut server_cfg = ServerConfig::builder()
        .with_no_client_auth()
        .with_single_cert(certs, key)?;
    server_cfg.session_storage = Arc::new(rustls::server::NoServerSessionStorage {});
    server_cfg.max_fragment_size = Some(4096);
    let tls_acceptor = TlsAcceptor::from(Arc::new(server_cfg));

    // Backend TLS config (verify-full against local CA)
    let ca_certs = load_certs(&ca_path)?;
    let mut root_store = RootCertStore::empty();
    for c in ca_certs {
        root_store.add(c)?;
    }
    let client_cfg = ClientConfig::builder()
        .with_root_certificates(root_store)
        .with_no_client_auth();
    let tls_connector = TlsConnector::from(Arc::new(client_cfg));

    // Control plane gRPC client (mesh mTLS + internal token)
    let control = ControlClient::connect(
        &grpc_addr,
        token,
        backend_host,
        &ca_path,
        &mesh_cert,
        &mesh_key,
    )
    .await
    .map_err(|e| format!("ControlClient::connect failed: {}", e))?;

    for i in 0..15 {
        if control.sync_initial().await.is_ok() {
            break;
        }
        if i == 14 {
            return Err("initial ListDatabases failed".into());
        }
        tokio::time::sleep(Duration::from_secs(1)).await;
    }
    control.spawn_background_tasks();

    let state = Arc::new(GatewayState {
        tls_acceptor,
        control,
        pool: PoolManager::new(tls_connector, max_agg_backends, max_per_tenant_backends),
        max_client_conns,
        max_tenant_conns,
        active_clients: AtomicUsize::new(0),
        tenant_clients: DashMap::with_capacity(1024),
        tls_handshake_sem: Semaphore::new(64),
        next_gw_pid: AtomicU32::new(1000),
    });

    // Simple healthz TCP listener on 127.0.0.1:8081
    let admin_addr = env_or("AIR_GATEWAY_ADMIN_ADDR", "127.0.0.1:8081");
    let state_admin = state.clone();
    tokio::spawn(async move {
        if let Ok(adm_ln) = TcpListener::bind(&admin_addr).await {
            while let Ok((mut s, _)) = adm_ln.accept().await {
                let st = state_admin.clone();
                tokio::spawn(async move {
                    let mut buf = [0u8; 512];
                    let _ = s.read(&mut buf).await;
                    let body = format!(
                        "{{\"active_clients\":{},\"backends\":{},\"routes\":{}}}\n",
                        st.active_clients.load(Ordering::Relaxed),
                        st.pool.backend_count(),
                        st.control.routes.len()
                    );
                    let resp = format!(
                        "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                        body.len(),
                        body
                    );
                    let _ = s.write_all(resp.as_bytes()).await;
                });
            }
        }
    });

    let listener = TcpListener::bind(&listen_addr).await?;
    eprintln!(
        "[air-rust-gateway] listening on {} (max_clients={}, max_agg_backends={}, max_per_tenant={})",
        listen_addr, max_client_conns, max_agg_backends, max_per_tenant_backends
    );

    loop {
        let (tcp, _) = match listener.accept().await {
            Ok(v) => v,
            Err(_) => continue,
        };
        let _ = tcp.set_nodelay(true);
        let sock_ref = socket2::SockRef::from(&tcp);
        let _ = sock_ref.set_recv_buffer_size(8192);
        let _ = sock_ref.set_send_buffer_size(8192);

        let cur = state.active_clients.fetch_add(1, Ordering::Relaxed);
        if cur >= state.max_client_conns {
            state.active_clients.fetch_sub(1, Ordering::Relaxed);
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
        tokio::spawn(async move {
            handle_client(tcp, st).await;
        });
    }
}

struct ClientGuard {
    state: Arc<GatewayState>,
    tenant: Option<String>,
}

impl Drop for ClientGuard {
    fn drop(&mut self) {
        self.state.active_clients.fetch_sub(1, Ordering::Relaxed);
        if let Some(tid) = &self.tenant {
            if let Some(mut v) = self.state.tenant_clients.get_mut(tid) {
                if *v > 0 {
                    *v -= 1;
                }
            }
        }
    }
}

async fn handle_client(mut tcp: TcpStream, state: Arc<GatewayState>) {
    let mut guard = ClientGuard {
        state: state.clone(),
        tenant: None,
    };

    let mut hdr = [0u8; 8];
    if tokio::time::timeout(Duration::from_secs(5), tcp.read_exact(&mut hdr))
        .await
        .is_err()
    {
        return;
    }
    let mut msg_len = u32::from_be_bytes([hdr[0], hdr[1], hdr[2], hdr[3]]) as usize;
    let mut code = u32::from_be_bytes([hdr[4], hdr[5], hdr[6], hdr[7]]);

    if msg_len == 8 && code == GSSENC_REQUEST_CODE {
        if tcp.write_all(b"N").await.is_err() {
            return;
        }
        if tokio::time::timeout(Duration::from_secs(5), tcp.read_exact(&mut hdr))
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
        let tls_res =
            tokio::time::timeout(Duration::from_secs(5), state.tls_acceptor.accept(tcp)).await;
        drop(permit);
        let Ok(Ok(mut tls)) = tls_res else {
            return;
        };
        if tokio::time::timeout(Duration::from_secs(5), tls.read_exact(&mut hdr))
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
        serve_authenticated(tls, msg_len, code, state, &mut guard).await;
    } else {
        // Plaintext rejected
        let _ = tcp
            .write_all(&build_error_response(
                "FATAL",
                "28000",
                "SSL/TLS connection is required",
            ))
            .await;
    }
}

async fn serve_authenticated<S: AsyncRead + AsyncWrite + Unpin>(
    mut client: S,
    msg_len: usize,
    code: u32,
    state: Arc<GatewayState>,
    guard: &mut ClientGuard,
) {
    if code != PG_PROTOCOL_V3 || !(8..=MAX_STARTUP_BYTES).contains(&msg_len) {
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

    let db = params.get("database").map(|s| s.trim()).unwrap_or("");
    let user = params.get("user").map(|s| s.trim()).unwrap_or("");
    if db.is_empty() || !validate_tenant_id(db) || user != db {
        let _ = client
            .write_all(&build_error_response(
                "FATAL",
                "28000",
                "invalid tenant or cross-tenant access denied",
            ))
            .await;
        return;
    }

    // Tenant connection limit
    {
        let mut entry = state.tenant_clients.entry(db.to_string()).or_insert(0);
        if *entry >= state.max_tenant_conns {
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
        guard.tenant = Some(db.to_string());
    }

    let route = match state.control.resolve_and_wake(db).await {
        Ok(r) => r,
        Err(_) => {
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

    // SCRAM-SHA-256 authentication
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

    // Transaction-pooled loop: zero query buffers allocated while idle!
    let mut attached: Option<BackendConn> = None;
    let mut attached_permit: Option<tokio::sync::OwnedSemaphorePermit> = None;
    let mut prepared_stmts: Option<HashMap<String, Vec<u8>>> = None;

    loop {
        let (mtype, mbody) = match read_pg_packet(&mut client).await {
            Ok(v) => v,
            Err(_) => {
                // Client disconnected: if in transaction, discard backend so PG rolls back!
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

        // Acquire backend if not currently attached in a transaction
        if attached.is_none() {
            let cur_route = match state.control.resolve_and_wake(db).await {
                Ok(r) => r,
                Err(_) => {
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
            let sem = state.pool.tenant_semaphore(db);
            let Ok(permit) = sem.acquire_owned().await else {
                return;
            };
            let b = match state.pool.acquire(&cur_route).await {
                Ok(b) => b,
                Err(e) => {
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
            continue;
        };

        // Track named prepared statements per backend so pooled connections never hit 42P05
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
                            // Already prepared on this backend; reply ParseComplete directly
                            let _ = write_pg_packet(&mut client, b'1', &[]).await;
                            skip_forward = true;
                        } else {
                            // Close old statement on backend before re-preparing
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
            let _ = client
                .write_all(&build_error_response("ERROR", "08006", "backend write failed"))
                .await;
            let _ = client.write_all(&build_ready_for_query(b'I')).await;
            continue;
        }

        // For Simple Query ('Q') or Sync ('S') or Flush ('H'), read backend responses until ReadyForQuery ('Z')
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
