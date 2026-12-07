use dashmap::DashMap;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::Mutex;
use tonic::metadata::MetadataValue;
use tonic::transport::{Certificate, Channel, ClientTlsConfig, Identity};
use tonic::Request;

pub mod pb {
    tonic::include_proto!("air.db.v1");
}

pub mod readengine_pb {
    tonic::include_proto!("air.readengine.v1");
}

pub mod pageserver_pb {
    tonic::include_proto!("air.pageserver.v1");
}

use pageserver_pb::pageserver_service_client::PageserverServiceClient;
use pageserver_pb::{PageserverEmpty, PageserverTenantRequest};
use pb::air_db_control_client::AirDbControlClient;
use pb::{
    BatchTouchActivityRequest, ListDatabasesRequest, TenantEventType, TenantRequest,
    WatchTenantsRequest,
};
use readengine_pb::read_engine_service_client::ReadEngineServiceClient;
use readengine_pb::{ReadEngineEmpty, ReadEngineTenantRequest};

#[derive(Clone, Debug)]
pub struct TenantRoute {
    pub tenant_id: String,
    pub state: String,
    pub host: String,
    pub port: u16,
    pub app_password: String,
    pub generation: String,
}

#[derive(Clone)]
pub struct ControlClient {
    client: AirDbControlClient<Channel>,
    token: String,
    default_host: String,
    pub routes: Arc<DashMap<String, TenantRoute>>,
    pub synced: Arc<AtomicBool>,
    touch_set: Arc<Mutex<Vec<String>>>,
}

async fn dial_mesh_channel(
    addr: &str,
    ca_path: &str,
    cert_path: &str,
    key_path: &str,
) -> Result<Channel, Box<dyn std::error::Error + Send + Sync>> {
    let uri = if addr.starts_with("http") {
        addr.to_string()
    } else if !ca_path.is_empty() && !cert_path.is_empty() && !key_path.is_empty() {
        format!("https://{}", addr)
    } else {
        format!("http://{}", addr)
    };

    let mut ep = Channel::from_shared(uri)?.connect_timeout(Duration::from_secs(5));
    if !ca_path.is_empty() && !cert_path.is_empty() && !key_path.is_empty() {
        let ca_pem = std::fs::read(ca_path)?;
        let cert_pem = std::fs::read(cert_path)?;
        let key_pem = std::fs::read(key_path)?;
        let tls = ClientTlsConfig::new()
            .ca_certificate(Certificate::from_pem(ca_pem))
            .identity(Identity::from_pem(cert_pem, key_pem));
        ep = ep.tls_config(tls)?;
    }
    Ok(ep.connect().await?)
}

impl ControlClient {
    pub async fn connect(
        grpc_addr: &str,
        token: String,
        default_host: String,
        ca_path: &str,
        cert_path: &str,
        key_path: &str,
    ) -> Result<Self, Box<dyn std::error::Error + Send + Sync>> {
        let channel = dial_mesh_channel(grpc_addr, ca_path, cert_path, key_path).await?;
        Ok(Self {
            client: AirDbControlClient::new(channel),
            token,
            default_host,
            routes: Arc::new(DashMap::with_capacity(1024)),
            synced: Arc::new(AtomicBool::new(false)),
            touch_set: Arc::new(Mutex::new(Vec::with_capacity(256))),
        })
    }

    fn auth_req<T>(&self, msg: T) -> Request<T> {
        let mut req = Request::new(msg);
        if let Ok(val) = MetadataValue::try_from(self.token.as_str()) {
            req.metadata_mut().insert("x-air-internal-token", val);
        }
        req
    }

    pub async fn sync_initial(&self) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
        let mut c = self.client.clone();
        let resp = c
            .list_databases(self.auth_req(ListDatabasesRequest {
                account_id: String::new(),
            }))
            .await?
            .into_inner();
        for db in resp.databases {
            let tid = db.tenant_id;
            self.routes.insert(
                tid.clone(),
                TenantRoute {
                    tenant_id: tid,
                    state: db.state,
                    host: self.default_host.clone(),
                    port: db.direct_port as u16,
                    app_password: String::new(),
                    generation: String::new(),
                },
            );
        }
        self.synced.store(true, Ordering::Relaxed);
        Ok(())
    }

    pub fn spawn_background_tasks(&self) {
        let me = self.clone();
        tokio::spawn(async move {
            loop {
                let mut c = me.client.clone();
                let req = me.auth_req(WatchTenantsRequest { after_version: 0 });
                if let Ok(resp) = c.watch_tenant_changes(req).await {
                    let mut stream = resp.into_inner();
                    while let Ok(Some(ev)) = stream.message().await {
                        if let Some(r) = ev.route {
                            let tid = r.tenant_id.clone();
                            if ev.r#type == TenantEventType::TenantEventDelete as i32
                                || r.state == "PURGED"
                            {
                                me.routes.remove(&tid);
                            } else {
                                let host = if r.host.is_empty() {
                                    me.default_host.clone()
                                } else {
                                    r.host
                                };
                                me.routes.insert(
                                    tid.clone(),
                                    TenantRoute {
                                        tenant_id: tid,
                                        state: r.state,
                                        host,
                                        port: r.port as u16,
                                        app_password: r.app_password,
                                        generation: String::new(),
                                    },
                                );
                            }
                        }
                    }
                }
                tokio::time::sleep(Duration::from_millis(500)).await;
            }
        });

        let me2 = self.clone();
        tokio::spawn(async move {
            let mut interval = tokio::time::interval(Duration::from_secs(2));
            loop {
                interval.tick().await;
                let ids: Vec<String> = {
                    let mut guard = me2.touch_set.lock().await;
                    if guard.is_empty() {
                        continue;
                    }
                    let mut out = Vec::new();
                    std::mem::swap(&mut out, &mut *guard);
                    out.sort();
                    out.dedup();
                    out
                };
                let mut c = me2.client.clone();
                let _ = c
                    .batch_touch_activity(me2.auth_req(BatchTouchActivityRequest {
                        tenant_ids: ids,
                    }))
                    .await;
            }
        });
    }

    pub fn record_touch(&self, tid: &str) {
        if let Ok(mut guard) = self.touch_set.try_lock() {
            if guard.len() < 2048 {
                guard.push(tid.to_string());
            }
        }
    }

    pub async fn resolve_and_wake(&self, tid: &str) -> Result<TenantRoute, String> {
        if let Some(r) = self.routes.get(tid) {
            if r.state == "ACTIVE" && !r.app_password.is_empty() && r.port > 0 {
                self.record_touch(tid);
                return Ok(r.clone());
            }
            if r.state == "LOCKED" || r.state == "PURGED" {
                return Err(format!("tenant {} is {}", tid, r.state));
            }
        }

        let mut c = self.client.clone();
        let mut route = c
            .get_tenant_route(self.auth_req(TenantRequest {
                tenant_id: tid.to_string(),
            }))
            .await
            .map_err(|e| format!("GetTenantRoute failed: {}", e.message()))?
            .into_inner();

        if route.state == "SUSPENDED" {
            route = c
                .wake_tenant(self.auth_req(TenantRequest {
                    tenant_id: tid.to_string(),
                }))
                .await
                .map_err(|e| format!("WakeTenant failed: {}", e.message()))?
                .into_inner();
        }

        if route.state != "ACTIVE" || route.port <= 0 || route.app_password.is_empty() {
            return Err(format!("tenant {} unavailable (state={})", tid, route.state));
        }

        let host = if route.host.is_empty() {
            self.default_host.clone()
        } else {
            route.host
        };
        let entry = TenantRoute {
            tenant_id: tid.to_string(),
            state: route.state,
            host,
            port: route.port as u16,
            app_password: route.app_password,
            generation: String::new(),
        };
        self.routes.insert(tid.to_string(), entry.clone());
        self.record_touch(tid);
        Ok(entry)
    }
}

#[derive(Clone)]
pub struct ReadEngineClient {
    client: ReadEngineServiceClient<Channel>,
    token: String,
    pub lsns: Arc<DashMap<String, u64>>,
    pub healthy: Arc<AtomicBool>,
}

impl ReadEngineClient {
    pub async fn connect(
        addr: &str,
        token: String,
        ca_path: &str,
        cert_path: &str,
        key_path: &str,
    ) -> Result<Self, Box<dyn std::error::Error + Send + Sync>> {
        let ch = dial_mesh_channel(addr, ca_path, cert_path, key_path).await?;
        Ok(Self {
            client: ReadEngineServiceClient::new(ch),
            token,
            lsns: Arc::new(DashMap::with_capacity(512)),
            healthy: Arc::new(AtomicBool::new(true)),
        })
    }

    fn auth_req<T>(&self, msg: T) -> Request<T> {
        let mut req = Request::new(msg);
        if let Ok(val) = MetadataValue::try_from(self.token.as_str()) {
            req.metadata_mut().insert("x-air-internal-token", val);
        }
        req
    }

    pub async fn ensure_tenant(&self, tid: &str) -> Result<(), String> {
        let mut c = self.client.clone();
        c.ensure_tenant(self.auth_req(ReadEngineTenantRequest {
            tenant_id: tid.to_string(),
        }))
        .await
        .map_err(|e| e.message().to_string())?;
        Ok(())
    }

    pub fn spawn_lsn_watcher(&self) {
        let me = self.clone();
        tokio::spawn(async move {
            loop {
                let mut c = me.client.clone();
                if let Ok(resp) = c.watch_tenant_ls_ns(me.auth_req(ReadEngineEmpty {})).await {
                    me.healthy.store(true, Ordering::Relaxed);
                    let mut stream = resp.into_inner();
                    while let Ok(Some(upd)) = stream.message().await {
                        me.lsns.insert(upd.tenant_id, upd.lsn);
                    }
                } else {
                    me.healthy.store(false, Ordering::Relaxed);
                }
                tokio::time::sleep(Duration::from_secs(2)).await;
            }
        });
    }

    pub async fn health(&self) -> bool {
        let mut c = self.client.clone();
        let ok = c
            .health(self.auth_req(ReadEngineEmpty {}))
            .await
            .is_ok();
        self.healthy.store(ok, Ordering::Relaxed);
        ok
    }
}

#[derive(Clone)]
pub struct PageserverClient {
    client: PageserverServiceClient<Channel>,
    token: String,
}

impl PageserverClient {
    pub async fn connect(
        addr: &str,
        token: String,
        ca_path: &str,
        cert_path: &str,
        key_path: &str,
    ) -> Result<Self, Box<dyn std::error::Error + Send + Sync>> {
        let ch = dial_mesh_channel(addr, ca_path, cert_path, key_path).await?;
        Ok(Self {
            client: PageserverServiceClient::new(ch),
            token,
        })
    }

    fn auth_req<T>(&self, msg: T) -> Request<T> {
        let mut req = Request::new(msg);
        if let Ok(val) = MetadataValue::try_from(self.token.as_str()) {
            req.metadata_mut().insert("x-air-internal-token", val);
        }
        req
    }

    pub async fn health(&self) -> bool {
        let mut c = self.client.clone();
        c.health(self.auth_req(PageserverEmpty {})).await.is_ok()
    }

    pub async fn get_tenant_info(
        &self,
        tid: &str,
    ) -> Result<pageserver_pb::PageserverTenantInfoResponse, String> {
        let mut c = self.client.clone();
        c.get_tenant_info(self.auth_req(PageserverTenantRequest {
            tenant_id: tid.to_string(),
        }))
        .await
        .map(|r| r.into_inner())
        .map_err(|e| e.message().to_string())
    }
}
