use dashmap::DashMap;
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::Mutex;
use tonic::metadata::MetadataValue;
use tonic::transport::{Certificate, Channel, ClientTlsConfig, Identity};
use tonic::Request;

pub mod pb {
    tonic::include_proto!("air.db.v1");
}

use pb::air_db_control_client::AirDbControlClient;
use pb::{
    BatchTouchActivityRequest, ListDatabasesRequest, TenantEventType, TenantRequest,
    WatchTenantsRequest,
};

#[derive(Clone, Debug)]
pub struct TenantRoute {
    pub tenant_id: String,
    pub state: String,
    pub host: String,
    pub port: u16,
    pub app_password: String,
}

#[derive(Clone)]
pub struct ControlClient {
    client: AirDbControlClient<Channel>,
    token: String,
    default_host: String,
    pub routes: Arc<DashMap<String, TenantRoute>>,
    touch_set: Arc<Mutex<Vec<String>>>,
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
        let ca_pem = std::fs::read(ca_path)?;
        let cert_pem = std::fs::read(cert_path)?;
        let key_pem = std::fs::read(key_path)?;

        let tls = ClientTlsConfig::new()
            .ca_certificate(Certificate::from_pem(ca_pem))
            .identity(Identity::from_pem(cert_pem, key_pem));

        let uri = if grpc_addr.starts_with("http") {
            grpc_addr.to_string()
        } else {
            format!("https://{}", grpc_addr)
        };

        let channel = Channel::from_shared(uri)?
            .tls_config(tls)?
            .connect_timeout(Duration::from_secs(5))
            .connect()
            .await?;

        Ok(Self {
            client: AirDbControlClient::new(channel),
            token,
            default_host,
            routes: Arc::new(DashMap::with_capacity(1024)),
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
                },
            );
        }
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
        };
        self.routes.insert(tid.to_string(), entry.clone());
        self.record_touch(tid);
        Ok(entry)
    }
}
