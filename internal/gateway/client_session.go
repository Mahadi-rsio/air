package gateway

import (
	"context"
	"encoding/binary"
	"fmt"
	"io"
	"log"
	"net"
	"strings"
	"sync"
	"time"

	"google.golang.org/grpc/codes"
)

var defaultCancelLimiter = NewIPTokenBucketLimiter(50, 64, 16384)

func proxyBidirectional(client, backend net.Conn) {
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		buf := getSlab()
		defer putSlab(buf)
		_, _ = io.CopyBuffer(backend, client, *buf)
		_ = backend.Close()
		_ = client.Close()
	}()
	buf := getSlab()
	_, _ = io.CopyBuffer(client, backend, *buf)
	putSlab(buf)
	_ = backend.Close()
	_ = client.Close()
	wg.Wait()
}

func forwardCancelRequest(client net.Conn, cancelReg *CancelRegistry, cancelRouter *CancelRouter) {
	var remoteAddr string
	if ra := client.RemoteAddr(); ra != nil {
		remoteAddr = ra.String()
	}
	if cancelRouter != nil {
		if !cancelRouter.AllowCancel(remoteAddr) {
			return
		}
	} else if !defaultCancelLimiter.Allow(remoteAddr) {
		return
	}
	var cancelPayload [8]byte
	if _, err := io.ReadFull(client, cancelPayload[:]); err != nil {
		return
	}
	gwPID := binary.BigEndian.Uint32(cancelPayload[0:4])
	gwSecret := binary.BigEndian.Uint32(cancelPayload[4:8])
	if cancelRouter != nil {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		cancelRouter.ForwardCancel(ctx, gwPID, gwSecret)
		return
	}
	cancelReg.CancelSession(gwPID, gwSecret)
	target, ok := cancelReg.Lookup(gwPID, gwSecret)
	if !ok || target.Port <= 0 {
		return
	}
	if target.IsPGBackend {
		sendBackendCancelPG(target.Host, target.SockDir, target.Port, target.BackendPID, target.BackendSecret, target.TLS)
	} else {
		sendBackendCancel(target.Host, target.SockDir, target.Port, target.BackendPID, target.BackendSecret, target.TLS)
	}
}

// HandleClientConnection handles an accepted PostgreSQL client socket end-to-end:
//  1. Pre-startup GSSENCRequest / SSLRequest / CancelRequest handling
//  2. StartupMessage validation, tenant extraction & SNI consistency check
//  3. Per-tenant/per-user connection limit enforcement
//  4. Control Plane tenant resolution & SQLSTATE error mapping
//  5. Pooled serving (pool_mode=true) or direct bidirectional proxying
func HandleClientConnection(
	conn net.Conn,
	cfg Config,
	tlsCtx *TLSContext,
	discovery *TenantDiscovery,
	pools *PoolManager,
	metrics *MetricsRegistry,
	cancelReg *CancelRegistry,
) {
	HandleClientConnectionWithCancelRouter(conn, cfg, tlsCtx, discovery, pools, metrics, cancelReg, nil)
}

// HandleClientConnectionWithCancelRouter handles a client connection with optional cross-Gateway CancelRequest routing.
func HandleClientConnectionWithCancelRouter(
	conn net.Conn,
	cfg Config,
	tlsCtx *TLSContext,
	discovery *TenantDiscovery,
	pools *PoolManager,
	metrics *MetricsRegistry,
	cancelReg *CancelRegistry,
	cancelRouter *CancelRouter,
) {
	HandleClientConnectionWithLifecycle(conn, cfg, tlsCtx, discovery, pools, metrics, cancelReg, cancelRouter, nil)
}

// HandleClientConnectionWithLifecycle handles a client connection with optional cross-Gateway CancelRequest routing and lifecycle cordon checks.
func HandleClientConnectionWithLifecycle(
	conn net.Conn,
	cfg Config,
	tlsCtx *TLSContext,
	discovery *TenantDiscovery,
	pools *PoolManager,
	metrics *MetricsRegistry,
	cancelReg *CancelRegistry,
	cancelRouter *CancelRouter,
	lifecycle *GatewayLifecycle,
) {
	startup, ok := ReadClientStartup(conn, time.Now(), cfg, tlsCtx, metrics)
	if !ok {
		metrics.ReleaseGlobal()
		_ = conn.Close()
		return
	}
	ServeClientStartup(startup, cfg, discovery, pools, metrics, cancelReg, cancelRouter, lifecycle)
}

// ClientStartup holds the connection and first PostgreSQL header after optional TLS negotiation.
type ClientStartup struct {
	rawConn       net.Conn
	conn          net.Conn
	msgLen        uint32
	code          uint32
	sniHost       string
	tlsNegotiated bool
}

// ReadClientStartup negotiates TLS and reads the first PostgreSQL header.
// The caller owns conn and its admission slot until it hands startup to ServeClientStartup.
func ReadClientStartup(conn net.Conn, acceptedAt time.Time, cfg Config, tlsCtx *TLSContext, metrics *MetricsRegistry) (ClientStartup, bool) {
	rawConn := conn
	// Cap per-connection kernel TCP socket buffers to keep cgroup RAM low at high concurrency.
	if tc, ok := conn.(*net.TCPConn); ok {
		_ = tc.SetNoDelay(true)
		_ = tc.SetReadBuffer(16384)
		_ = tc.SetWriteBuffer(16384)
	}

	if cfg.AuthTimeoutMS > 0 {
		_ = conn.SetDeadline(acceptedAt.Add(time.Duration(cfg.AuthTimeoutMS) * time.Millisecond))
	}

	var hdr [8]byte
	if _, err := io.ReadFull(conn, hdr[:]); err != nil {
		metrics.RecordTimeout()
		return ClientStartup{}, false
	}
	msgLen := binary.BigEndian.Uint32(hdr[0:4])
	code := binary.BigEndian.Uint32(hdr[4:8])

	var sniHost string
	tlsNegotiated := false

	// Negotiate optional GSSENCRequest (declined) and SSLRequest (TLS upgrade).
	for pre := 0; pre < 2; pre++ {
		if msgLen == 8 && code == GSSENCRequestCode {
			if _, err := conn.Write([]byte{'N'}); err != nil {
				return ClientStartup{}, false
			}
		} else if msgLen == 8 && code == SSLRequestCode && !tlsNegotiated {
			if _, err := conn.Write([]byte{'S'}); err != nil {
				return ClientStartup{}, false
			}
			tlsConn, sni, err := tlsCtx.UpgradeConn(conn)
			if err != nil {
				metrics.RecordProtocolError()
				return ClientStartup{}, false
			}
			conn = newPeekableTLSConn(tlsConn)
			sniHost = sni
			tlsNegotiated = true
		} else {
			break
		}
		if _, err := io.ReadFull(conn, hdr[:]); err != nil {
			return ClientStartup{}, false
		}
		msgLen = binary.BigEndian.Uint32(hdr[0:4])
		code = binary.BigEndian.Uint32(hdr[4:8])
	}

	return ClientStartup{rawConn: rawConn, conn: conn, msgLen: msgLen, code: code, sniHost: sniHost, tlsNegotiated: tlsNegotiated}, true
}

// ServeClientStartup takes ownership of the connection and its gateway admission slot.
func ServeClientStartup(
	startup ClientStartup,
	cfg Config,
	discovery *TenantDiscovery,
	pools *PoolManager,
	metrics *MetricsRegistry,
	cancelReg *CancelRegistry,
	cancelRouter *CancelRouter,
	lifecycle *GatewayLifecycle,
) {
	defer metrics.ReleaseGlobal()
	defer startup.rawConn.Close()

	conn, msgLen, code := startup.conn, startup.msgLen, startup.code
	sniHost, tlsNegotiated := startup.sniHost, startup.tlsNegotiated
	if msgLen == 16 && code == CancelRequestCode {
		forwardCancelRequest(conn, cancelReg, cancelRouter)
		return
	}

	if lifecycle != nil && lifecycle.IsCordoned() {
		_, _ = conn.Write(BuildErrorResponse("FATAL", "57P03", "gateway is cordoned and not accepting new connections"))
		return
	}

	if cfg.RequireTLS && !tlsNegotiated {
		metrics.RecordAuthFailure()
		_, _ = conn.Write(BuildErrorResponse("FATAL", "28000", "SSL/TLS connection is required"))
		return
	}

	if msgLen < 8 || msgLen > MaxStartupMessageBytes {
		metrics.RecordProtocolError()
		_, _ = conn.Write(BuildErrorResponse("FATAL", "08P01", "StartupMessage length exceeds 8KB security limit"))
		return
	}

	if code != PGProtocolVersion3 {
		metrics.RecordProtocolError()
		_, _ = conn.Write(BuildErrorResponse("FATAL", "0A000", "unsupported frontend protocol version"))
		return
	}

	body := make([]byte, msgLen-8)
	if len(body) > 0 {
		if _, err := io.ReadFull(conn, body); err != nil {
			return
		}
	}

	params := ParseStartupParams(body)
	startupTenant := ExtractTenant(sniHost, params)
	if startupTenant == "" || !ValidateTenantID(startupTenant) {
		metrics.RecordAuthFailure()
		_, _ = conn.Write(BuildErrorResponse("FATAL", "28000", "missing or invalid tenant identifier"))
		return
	}

	reqUser := strings.TrimSpace(params["user"])
	if reqUser == "" || strings.EqualFold(reqUser, "postgres") || (cfg.PoolMode && reqUser != startupTenant && reqUser != "app_user") {
		metrics.RecordAuthFailure()
		_, _ = conn.Write(BuildErrorResponse("FATAL", "28000", fmt.Sprintf("user %q is not permitted through tenant gateway", reqUser)))
		return
	}

	if sniHost != "" && strictSNIBindingEnabled() {
		sniTenant := ParseSNITenant(sniHost)
		if sniTenant != "" && sniTenant != startupTenant {
			metrics.RecordAuthFailure()
			_, _ = conn.Write(BuildErrorResponse("FATAL", "28000",
				fmt.Sprintf("SNI tenant (%s) does not match StartupMessage tenant (%s)", sniTenant, startupTenant)))
			return
		}
	}

	var route TenantRoute
	var rpcCode codes.Code
	var err error
	if cfg.PoolMode {
		route, rpcCode, err = discovery.ResolveTenantNoWake(startupTenant)
	} else {
		route, rpcCode, err = discovery.ResolveTenant(startupTenant)
	}
	if err != nil {
		metrics.RecordAuthFailure()
		log.Printf("[air-gateway] routing failed tenant=%s grpc_code=%v err=%v", startupTenant, rpcCode, err)
		_, _ = conn.Write(BuildErrorResponse("FATAL", "28000", "authentication failed"))
		return
	}
	canServeSuspended := cfg.PoolMode && route.State == "SUSPENDED"
	if !canServeSuspended && (route.State != "ACTIVE" || route.Port <= 0) {
		metrics.RecordAuthFailure()
		log.Printf("[air-gateway] tenant unavailable tenant=%s state=%s port=%d", startupTenant, route.State, route.Port)
		_, _ = conn.Write(BuildErrorResponse("FATAL", "28000", "authentication failed"))
		return
	}

	if route.State == "ACTIVE" {
		discovery.TouchActivity(startupTenant)
	}

	acquired := false
	var releaseTenantOnce sync.Once
	defer func() {
		if acquired {
			releaseTenantOnce.Do(func() {
				metrics.ReleaseTenantUser(startupTenant, reqUser)
			})
		}
	}()

	if cfg.PoolMode {
		pool := pools.GetOrCreate(route, func() (TenantRoute, error) {
			return discovery.WakeTenant(startupTenant)
		})
		if cfg.AuthMethod != "" {
			pool.SetAuthMethod(cfg.AuthMethod)
		}
		if bTLS, bErr := cfg.BackendTLSConfig(); bErr == nil && bTLS != nil {
			pool.SetBackendTLS(bTLS)
		}
		pool.ServeClientWithPostAuth(conn, reqUser, route.AppPassword, func() {
			discovery.TouchActivity(startupTenant)
		}, metrics, cancelReg, cfg.ClientIdleTimeoutMS, func() error {
			if err := metrics.TryAcquireTenantUser(startupTenant, reqUser); err != nil {
				return err
			}
			acquired = true
			return nil
		})
		return
	}

	if err := metrics.TryAcquireTenantUser(startupTenant, reqUser); err != nil {
		_, _ = conn.Write(BuildErrorResponse("FATAL", "53300", err.Error()))
		return
	}
	acquired = true

	_ = conn.SetDeadline(time.Time{})
	backend, err := dialBackendSocket(route.Host, route.SockDir, route.Port)
	if err != nil {
		discovery.EvictCache(startupTenant)
		_, _ = conn.Write(BuildErrorResponse("FATAL", "08006", "failed to dial cell backend"))
		return
	}
	if bTLS, bErr := cfg.BackendTLSConfig(); bErr == nil && bTLS != nil {
		backend, err = dialPGBackendTLS(context.Background(), backend, route.Host, bTLS)
		if err != nil {
			discovery.EvictCache(startupTenant)
			_, _ = conn.Write(BuildErrorResponse("FATAL", "08006", "failed to negotiate TLS with cell backend"))
			return
		}
	}
	defer backend.Close()

	params["database"] = startupTenant
	if _, err := backend.Write(BuildStartupMessage(params)); err != nil {
		return
	}
	proxyBidirectional(conn, backend)
}
