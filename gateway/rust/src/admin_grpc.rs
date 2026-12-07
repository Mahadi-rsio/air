use crate::control::pb::gateway_admin_server::{GatewayAdmin, GatewayAdminServer};
use crate::control::pb::{
    DrainTenantRequest, NamespaceInfoResponse, NamespaceStatusResponse, RegisterNamespaceRequest,
    SetTenantLimitsRequest, StatusResponse, TenantRequest,
};
use crate::control::{ControlClient, PageserverClient, ReadEngineClient, TenantRoute};
use crate::pgwire::validate_tenant_id;
use crate::pool::PoolManager;
use crate::write_governor::WriteGovernor;
use dashmap::DashMap;
use std::sync::Arc;
use subtle::ConstantTimeEq;
use tonic::transport::{Certificate, Identity, Server, ServerTlsConfig};
use tonic::{Request, Response, Status};

pub struct GatewayAdminImpl {
    pub internal_token: String,
    pub allow_insecure_no_token: bool,
    pub control: ControlClient,
    pub pool: Arc<PoolManager>,
    pub write_gov: Arc<WriteGovernor>,
    pub tenant_max_conns: Arc<DashMap<String, usize>>,
    pub read_engine: Option<ReadEngineClient>,
    pub pageserver: Option<PageserverClient>,
    pub default_backend_host: String,
    pub default_re_host: String,
    pub default_re_port: u16,
}

impl GatewayAdminImpl {
    fn authorize<T>(&self, req: &Request<T>) -> Result<(), Status> {
        if self.internal_token.is_empty() {
            if self.allow_insecure_no_token {
                return Ok(());
            }
            return Err(Status::unauthenticated("internal token not configured"));
        }
        for key in ["x-air-internal-token", "x-internal-token"] {
            if let Some(val) = req.metadata().get(key) {
                if let Ok(s) = val.to_str() {
                    if s.trim()
                        .as_bytes()
                        .ct_eq(self.internal_token.as_bytes())
                        .unwrap_u8()
                        == 1
                    {
                        return Ok(());
                    }
                }
            }
        }
        Err(Status::unauthenticated("unauthorized"))
    }
}

#[tonic::async_trait]
impl GatewayAdmin for GatewayAdminImpl {
    async fn drain_tenant(
        &self,
        req: Request<DrainTenantRequest>,
    ) -> Result<Response<StatusResponse>, Status> {
        self.authorize(&req)?;
        let tid = req.get_ref().tenant_id.trim().to_string();
        if !validate_tenant_id(&tid) {
            return Err(Status::invalid_argument("invalid tenant_id"));
        }
        self.pool.drain_tenant(&tid);
        Ok(Response::new(StatusResponse {
            status: "drained".into(),
            tenant_id: tid,
        }))
    }

    async fn set_tenant_limits(
        &self,
        req: Request<SetTenantLimitsRequest>,
    ) -> Result<Response<StatusResponse>, Status> {
        self.authorize(&req)?;
        let r = req.get_ref();
        let tid = r.tenant_id.trim().to_string();
        if !validate_tenant_id(&tid) {
            return Err(Status::invalid_argument("invalid tenant_id"));
        }
        if r.max_client_conns <= 0 && r.max_backends <= 0 {
            return Err(Status::invalid_argument(
                "at least one positive limit is required",
            ));
        }
        if r.max_client_conns > 0 {
            self.tenant_max_conns
                .insert(tid.clone(), r.max_client_conns as usize);
        }
        if r.max_backends > 0 {
            self.write_gov
                .set_tenant_limit(&tid, r.max_backends as usize);
        }
        Ok(Response::new(StatusResponse {
            status: "updated".into(),
            tenant_id: tid,
        }))
    }

    async fn register_namespace(
        &self,
        req: Request<RegisterNamespaceRequest>,
    ) -> Result<Response<NamespaceStatusResponse>, Status> {
        self.authorize(&req)?;
        let r = req.get_ref();
        let tid = r.tenant_id.trim().to_string();
        if !validate_tenant_id(&tid) {
            return Err(Status::invalid_argument("invalid tenant_id"));
        }
        let state = if r.state.is_empty() {
            "ACTIVE".to_string()
        } else {
            r.state.clone()
        };
        let host = if r.host.is_empty() {
            self.default_backend_host.clone()
        } else {
            r.host.clone()
        };
        self.control.routes.insert(
            tid.clone(),
            TenantRoute {
                tenant_id: tid.clone(),
                state,
                host,
                port: r.port as u16,
                app_password: r.app_password.clone(),
                generation: r.pageserver_generation.clone(),
            },
        );
        let re_ok = if let Some(re) = &self.read_engine {
            re.ensure_tenant(&tid).await.is_ok()
        } else {
            false
        };
        let ps_ok = if let Some(ps) = &self.pageserver {
            ps.get_tenant_info(&tid).await.map(|i| i.exists).unwrap_or(false)
        } else {
            false
        };
        Ok(Response::new(NamespaceStatusResponse {
            status: "registered".into(),
            tenant_id: tid,
            air_connected: r.port > 0 && !r.app_password.is_empty(),
            read_engine_connected: re_ok,
            pageserver_connected: ps_ok,
        }))
    }

    async fn delete_namespace(
        &self,
        req: Request<TenantRequest>,
    ) -> Result<Response<StatusResponse>, Status> {
        self.authorize(&req)?;
        let tid = req.get_ref().tenant_id.trim().to_string();
        if !validate_tenant_id(&tid) {
            return Err(Status::invalid_argument("invalid tenant_id"));
        }
        self.pool.drain_tenant(&tid);
        self.control.routes.remove(&tid);
        Ok(Response::new(StatusResponse {
            status: "deleted".into(),
            tenant_id: tid,
        }))
    }

    async fn get_namespace(
        &self,
        req: Request<TenantRequest>,
    ) -> Result<Response<NamespaceInfoResponse>, Status> {
        self.authorize(&req)?;
        let tid = req.get_ref().tenant_id.trim().to_string();
        if !validate_tenant_id(&tid) {
            return Err(Status::invalid_argument("invalid tenant_id"));
        }
        let route = self.control.routes.get(&tid).map(|v| v.clone());
        let (ps_exists, ps_gen, ps_lsn) = if let Some(ps) = &self.pageserver {
            match ps.get_tenant_info(&tid).await {
                Ok(info) => (info.exists, info.generation, info.last_lsn),
                Err(_) => (false, String::new(), 0),
            }
        } else {
            (false, String::new(), 0)
        };
        Ok(Response::new(NamespaceInfoResponse {
            tenant_id: tid,
            state: route.as_ref().map(|r| r.state.clone()).unwrap_or_default(),
            air_host: route.as_ref().map(|r| r.host.clone()).unwrap_or_default(),
            air_port: route.as_ref().map(|r| r.port as i32).unwrap_or(0),
            read_engine_host: self.default_re_host.clone(),
            read_engine_port: self.default_re_port as i32,
            pageserver_exists: ps_exists,
            pageserver_generation: ps_gen,
            pageserver_last_lsn: ps_lsn,
        }))
    }
}

pub async fn serve_admin_grpc(
    addr: String,
    svc: GatewayAdminImpl,
    ca_path: String,
    cert_path: String,
    key_path: String,
) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    let sock_addr: std::net::SocketAddr = addr.parse()?;
    let mut builder = Server::builder();
    if !ca_path.is_empty() && !cert_path.is_empty() && !key_path.is_empty() {
        let ca_pem = std::fs::read(&ca_path)?;
        let cert_pem = std::fs::read(&cert_path)?;
        let key_pem = std::fs::read(&key_path)?;
        let tls = ServerTlsConfig::new()
            .client_ca_root(Certificate::from_pem(ca_pem))
            .identity(Identity::from_pem(cert_pem, key_pem));
        builder = builder.tls_config(tls)?;
    }
    eprintln!("[air-rust-gateway] GatewayAdmin gRPC listening on {}", addr);
    builder
        .add_service(GatewayAdminServer::new(svc))
        .serve(sock_addr)
        .await?;
    Ok(())
}
