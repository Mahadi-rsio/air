package main

import (
	"context"
	"crypto/subtle"
	"crypto/tls"
	"flag"
	"fmt"
	"io"
	"log"
	"net"
	"net/http"
	"os"
	"os/signal"
	"runtime/debug"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/Mahadi-rsio/air/internal/meshtransport"
	"github.com/Mahadi-rsio/air/internal/pb"
	"github.com/Mahadi-rsio/air/internal/readadapter"
	"github.com/Mahadi-rsio/air/internal/tenant"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

type Config struct {
	WireTLS                 *tls.Config
	GRPCAddr                string
	ListenHost              string
	PGPort                  int
	DataDir                 string
	SharedBuffers           string
	PrimaryConnInfo         string
	PageserverSocket        string
	PageserverGRPCAddr      string
	PageserverInternalToken string
	EnforceAuth             bool
	AllowInsecureNoAuth     bool
	CacheDir                string
	MetricsAddr             string
	Debug                   bool
}

func envBoolOr(key string, fallback bool) bool {
	v := strings.TrimSpace(strings.ToLower(os.Getenv(key)))
	switch v {
	case "1", "true", "yes", "on":
		return true
	case "0", "false", "no", "off":
		return false
	default:
		return fallback
	}
}

func envOr(key, fallback string) string {
	if v := strings.TrimSpace(os.Getenv(key)); v != "" {
		return v
	}
	return fallback
}

func envIntOr(key string, fallback int) int {
	if v := strings.TrimSpace(os.Getenv(key)); v != "" {
		if n, err := strconv.Atoi(v); err == nil && n > 0 {
			return n
		}
	}
	return fallback
}

func parseMemoryToKB(s string, fallbackKB int) int {
	s = strings.TrimSpace(strings.ToUpper(s))
	if strings.HasSuffix(s, "GB") {
		if n, err := strconv.Atoi(strings.TrimSuffix(s, "GB")); err == nil && n > 0 {
			return n * 1024 * 1024
		}
	}
	if strings.HasSuffix(s, "MB") {
		if n, err := strconv.Atoi(strings.TrimSuffix(s, "MB")); err == nil && n > 0 {
			return n * 1024
		}
	}
	if strings.HasSuffix(s, "KB") {
		if n, err := strconv.Atoi(strings.TrimSuffix(s, "KB")); err == nil && n > 0 {
			return n
		}
	}
	return fallbackKB
}

func loadConfig(args []string) Config {
	fs := flag.NewFlagSet("air-read-engine", flag.ContinueOnError)
	cfg := Config{}
	defaultHost := envOr("AIR_READ_ENGINE_HOST", envOr("AIR_READ_ENGINE_LISTEN_HOST", "127.0.0.1"))
	fs.StringVar(&cfg.GRPCAddr, "grpc-addr", envOr("AIR_READ_ENGINE_GRPC_ADDR", "127.0.0.1:9092"), "ReadEngineService gRPC listen address")
	fs.StringVar(&cfg.ListenHost, "listen-host", defaultHost, "Shared SQLite PG-wire listen address")
	fs.IntVar(&cfg.PGPort, "pg-port", envIntOr("AIR_READ_ENGINE_PG_PORT", 5433), "Shared SQLite PG-wire port for all tenants")
	fs.StringVar(&cfg.DataDir, "data-dir", envOr("AIR_READ_ENGINE_DATA_DIR", "/tmp/air-read-engine"), "Read engine data directory")
	fs.StringVar(&cfg.SharedBuffers, "shared-buffers", envOr("AIR_READ_ENGINE_SHARED_BUFFERS", "32MB"), "SQLite page cache size")
	fs.StringVar(&cfg.PrimaryConnInfo, "primary-conninfo", envOr("AIR_READ_ENGINE_PRIMARY_CONNINFO", ""), "Optional primary_conninfo for syncing from Write Engine")
	fs.StringVar(&cfg.PageserverSocket, "pageserver-socket", envOr("AIR_PAGESERVER_SOCKET", ""), "AIR Pageserver Unix socket path for native zero-sync storage reads")
	fs.StringVar(&cfg.PageserverGRPCAddr, "pageserver-grpc-addr", envOr("AIR_PAGESERVER_GRPC_ADDR", ""), "Standalone AIR Pageserver gRPC address")
	fs.StringVar(&cfg.PageserverInternalToken, "internal-token", envOr("AIR_INTERNAL_TOKEN", ""), "Shared internal token for Pageserver gRPC auth")
	fs.BoolVar(&cfg.EnforceAuth, "enforce-auth", envBoolOr("AIR_ENFORCE_READ_ENGINE_AUTH", false), "Require internal token authentication on PG-wire connections")
	fs.BoolVar(&cfg.AllowInsecureNoAuth, "allow-insecure-no-auth", envBoolOr("AIR_ALLOW_INSECURE_NO_AUTH", false), "Allow unauthenticated gRPC when AIR_INTERNAL_TOKEN is empty (dev/test only)")
	fs.StringVar(&cfg.CacheDir, "cache-dir", envOr("AIR_READ_ENGINE_CACHE_DIR", ""), "Optional local NVMe L2 page cache directory")
	fs.StringVar(&cfg.MetricsAddr, "metrics-addr", envOr("AIR_READ_ENGINE_METRICS_ADDR", "[::]:9102"), "Optional HTTP /metrics listen address")
	fs.BoolVar(&cfg.Debug, "debug", envBoolOr("AIR_READ_ENGINE_DEBUG", false), "Enable verbose debug logging")
	if err := fs.Parse(args); err != nil {
		log.Fatalf("parse flags: %v", err)
	}
	return cfg
}

type SharedReadEngine struct {
	cfg      Config
	mu       sync.Mutex
	sockDir  string
	state    string
	sqliteRe *readadapter.SQLiteReadServer
}

func isLoopbackListenAddr(addr string) bool {
	if addr == "" {
		return true
	}
	host, _, err := net.SplitHostPort(addr)
	if err != nil {
		host = addr
	}
	host = strings.Trim(strings.TrimSpace(host), "[]")
	if host == "" || host == "0.0.0.0" || host == "::" {
		return false
	}
	if strings.EqualFold(host, "localhost") {
		return true
	}
	ip := net.ParseIP(host)
	return ip != nil && ip.IsLoopback()
}

func detectReadEngineMemoryBytes() int64 {
	if mb := envIntOr("AIR_READ_ENGINE_MEMORY_MB", 0); mb > 0 {
		return int64(mb) * 1024 * 1024
	}
	if raw, err := os.ReadFile("/sys/fs/cgroup/memory.max"); err == nil {
		s := strings.TrimSpace(string(raw))
		if s != "" && s != "max" {
			if b, err := strconv.ParseInt(s, 10, 64); err == nil && b > 0 && b <= 64*1024*1024*1024 {
				return b
			}
		}
	}
	return 256 * 1024 * 1024
}

func NewSharedReadEngine(cfg Config) (*SharedReadEngine, error) {
	readadapter.SetDebugLogging(cfg.Debug)
	memLimitBytes := detectReadEngineMemoryBytes()
	if memLimitBytes < 64*1024*1024 {
		memLimitBytes = 64 * 1024 * 1024
	}
	debug.SetMemoryLimit((memLimitBytes * 55) / 100)
	globalExecLimit := (memLimitBytes * 35) / 100
	tenantExecLimit := globalExecLimit / 2
	if tenantExecLimit < 16*1024*1024 {
		tenantExecLimit = 16 * 1024 * 1024
	}
	queryExecLimit := tenantExecLimit / 2
	if queryExecLimit < 8*1024*1024 {
		queryExecLimit = 8 * 1024 * 1024
	}
	sq, err := readadapter.NewSQLiteReadServer(readadapter.SQLiteServerConfig{
		ListenHost:              cfg.ListenHost,
		WireTLS:                 cfg.WireTLS,
		PGPort:                  cfg.PGPort,
		DataDir:                 cfg.DataDir,
		PrimaryConnInfo:         cfg.PrimaryConnInfo,
		PageserverSocket:        cfg.PageserverSocket,
		PageserverGRPCAddr:      cfg.PageserverGRPCAddr,
		PageserverInternalToken: cfg.PageserverInternalToken,
		InternalToken:           cfg.PageserverInternalToken,
		EnforceAuth:             cfg.EnforceAuth,
		CacheDir:                cfg.CacheDir,
		CacheKB:                 parseMemoryToKB(cfg.SharedBuffers, 16384),
		GlobalMemoryLimitBytes:  globalExecLimit,
		TenantMemoryLimitBytes:  tenantExecLimit,
		QueryMemoryLimitBytes:   queryExecLimit,
		Debug:                   cfg.Debug,
	})
	if err != nil {
		return nil, err
	}
	return &SharedReadEngine{
		cfg:      cfg,
		sockDir:  sq.SockDir(),
		state:    "STOPPED",
		sqliteRe: sq,
	}, nil
}

func (re *SharedReadEngine) Start() error {
	re.mu.Lock()
	defer re.mu.Unlock()
	if re.state == "ACTIVE" {
		return nil
	}
	if err := re.sqliteRe.Start(); err != nil {
		return err
	}
	re.cfg.PGPort = re.sqliteRe.Port()
	re.sockDir = re.sqliteRe.SockDir()
	re.state = "ACTIVE"
	return nil
}

func (re *SharedReadEngine) Stop() error {
	re.mu.Lock()
	defer re.mu.Unlock()
	if re.state != "ACTIVE" {
		return nil
	}
	re.state = "STOPPED"
	return re.sqliteRe.Stop()
}

// EnsureTenantDB creates or registers the tenant database in the shared SQLite read engine.
func (re *SharedReadEngine) EnsureTenantDB(tenantID string) error {
	if tenantID == "" {
		return fmt.Errorf("tenant_id is required")
	}
	return re.sqliteRe.EnsureTenantDB(tenantID)
}

// DeleteTenantDB removes a tenant namespace from the shared SQLite read engine.
func (re *SharedReadEngine) DeleteTenantDB(tenantID string) error {
	if tenantID == "" {
		return fmt.Errorf("tenant_id is required")
	}
	return re.sqliteRe.DeleteTenantDB(tenantID)
}

type readEngineGRPCServer struct {
	pb.UnimplementedReadEngineServiceServer
	re                  *SharedReadEngine
	internalToken       string
	allowInsecureNoAuth bool
	shutdownCh          chan struct{}
}

func (s *readEngineGRPCServer) authorize(ctx context.Context) error {
	if s.internalToken == "" {
		if s.allowInsecureNoAuth {
			return nil
		}
		return status.Error(codes.Unauthenticated, "read-engine internal token not configured")
	}
	md, ok := metadata.FromIncomingContext(ctx)
	if !ok {
		return status.Error(codes.Unauthenticated, "missing metadata")
	}
	for _, key := range []string{"x-air-internal-token", "x-internal-token"} {
		for _, v := range md.Get(key) {
			if subtle.ConstantTimeCompare([]byte(strings.TrimSpace(v)), []byte(s.internalToken)) == 1 {
				return nil
			}
		}
	}
	return status.Error(codes.Unauthenticated, "unauthorized")
}

func (s *readEngineGRPCServer) authUnaryInterceptor(
	ctx context.Context,
	req any,
	info *grpc.UnaryServerInfo,
	handler grpc.UnaryHandler,
) (any, error) {
	start := time.Now()
	if err := s.authorize(ctx); err != nil {
		if s.re.cfg.Debug {
			log.Printf("[air-read-engine][DEBUG][grpc] method=%s auth=DENIED code=%s err=%v dur=%s",
				info.FullMethod, status.Code(err), err, time.Since(start))
		}
		return nil, err
	}
	resp, err := handler(ctx, req)
	if s.re.cfg.Debug {
		if err != nil {
			log.Printf("[air-read-engine][DEBUG][grpc] method=%s status=%s err=%v dur=%s",
				info.FullMethod, status.Code(err), err, time.Since(start))
		} else {
			log.Printf("[air-read-engine][DEBUG][grpc] method=%s status=OK dur=%s",
				info.FullMethod, time.Since(start))
		}
	}
	return resp, err
}

func (s *readEngineGRPCServer) authStreamInterceptor(
	srv any,
	ss grpc.ServerStream,
	info *grpc.StreamServerInfo,
	handler grpc.StreamHandler,
) error {
	if err := s.authorize(ss.Context()); err != nil {
		if s.re != nil && s.re.cfg.Debug {
			log.Printf("[air-read-engine][DEBUG][grpc-stream] method=%s auth=DENIED code=%s err=%v",
				info.FullMethod, status.Code(err), err)
		}
		return err
	}
	return handler(srv, ss)
}

func (s *readEngineGRPCServer) Health(_ context.Context, _ *pb.ReadEngineEmpty) (*pb.ReadEngineHealthResponse, error) {
	s.re.mu.Lock()
	state := s.re.state
	port := s.re.cfg.PGPort
	sockDir := s.re.sockDir
	s.re.mu.Unlock()
	allowed, blocked := s.re.sqliteRe.Stats()
	return &pb.ReadEngineHealthResponse{
		Status:         "ok",
		Service:        "air-read-engine",
		State:          state,
		Host:           s.re.cfg.ListenHost,
		PgPort:         int32(port),
		SockDir:        sockDir,
		QueriesAllowed: allowed,
		WritesBlocked:  blocked,
	}, nil
}

func (s *readEngineGRPCServer) EnsureTenant(_ context.Context, req *pb.ReadEngineTenantRequest) (*pb.ReadEngineTenantRouteResponse, error) {
	if err := tenant.ValidateID(req.GetTenantId()); err != nil {
		return nil, status.Error(codes.InvalidArgument, err.Error())
	}
	if err := s.re.EnsureTenantDB(req.GetTenantId()); err != nil {
		return nil, status.Error(codes.InvalidArgument, err.Error())
	}
	s.re.mu.Lock()
	port := s.re.cfg.PGPort
	sockDir := s.re.sockDir
	s.re.mu.Unlock()
	return &pb.ReadEngineTenantRouteResponse{
		TenantId: req.GetTenantId(),
		Engine:   "sqlite",
		Host:     s.re.cfg.ListenHost,
		PgPort:   int32(port),
		SockDir:  sockDir,
		State:    "ACTIVE",
	}, nil
}

func (s *readEngineGRPCServer) GetTenantRoute(_ context.Context, req *pb.ReadEngineTenantRequest) (*pb.ReadEngineTenantRouteResponse, error) {
	s.re.mu.Lock()
	port := s.re.cfg.PGPort
	sockDir := s.re.sockDir
	state := s.re.state
	s.re.mu.Unlock()
	return &pb.ReadEngineTenantRouteResponse{
		TenantId: req.GetTenantId(),
		Engine:   "sqlite",
		Host:     s.re.cfg.ListenHost,
		PgPort:   int32(port),
		SockDir:  sockDir,
		State:    state,
	}, nil
}

func (s *readEngineGRPCServer) DeleteTenant(_ context.Context, req *pb.ReadEngineTenantRequest) (*pb.ReadEngineStatusResponse, error) {
	if err := tenant.ValidateID(req.GetTenantId()); err != nil {
		return nil, status.Error(codes.InvalidArgument, err.Error())
	}
	if err := s.re.DeleteTenantDB(req.GetTenantId()); err != nil {
		return nil, status.Error(codes.InvalidArgument, err.Error())
	}
	return &pb.ReadEngineStatusResponse{
		TenantId: req.GetTenantId(),
		Status:   "deleted",
	}, nil
}

func (s *readEngineGRPCServer) ListTenants(_ context.Context, _ *pb.ReadEngineEmpty) (*pb.ReadEngineListTenantsResponse, error) {
	return &pb.ReadEngineListTenantsResponse{
		TenantIds: s.re.sqliteRe.Tenants(),
	}, nil
}

func (s *readEngineGRPCServer) SyncTenant(ctx context.Context, req *pb.SyncTenantRequest) (*pb.ReadEngineStatusResponse, error) {
	if err := tenant.ValidateID(req.GetTenantId()); err != nil {
		return nil, status.Error(codes.InvalidArgument, err.Error())
	}
	if req.GetPrimaryConninfo() != "" {
		if err := s.re.sqliteRe.SyncFromPrimary(ctx, req.GetTenantId(), req.GetPrimaryConninfo()); err != nil {
			return nil, status.Error(codes.Internal, err.Error())
		}
	} else if req.GetSql() != "" {
		lsn := readadapter.ParsePGLSN(req.GetLsn())
		if err := s.re.sqliteRe.ExecInternal(req.GetTenantId(), req.GetSql(), lsn); err != nil {
			return nil, status.Error(codes.Internal, err.Error())
		}
	}
	return &pb.ReadEngineStatusResponse{
		TenantId: req.GetTenantId(),
		Status:   "synced",
	}, nil
}

func (s *readEngineGRPCServer) WatchTenantLSNs(_ *pb.ReadEngineEmpty, stream pb.ReadEngineService_WatchTenantLSNsServer) error {
	if err := s.authorize(stream.Context()); err != nil {
		return err
	}
	if s.re == nil || s.re.sqliteRe == nil {
		return status.Error(codes.Unavailable, "read engine not initialized")
	}
	ch, unsub := s.re.sqliteRe.SubscribeLSNUpdates(256)
	defer unsub()

	for _, snap := range s.re.sqliteRe.SnapshotTenantLSNs() {
		if err := stream.Send(&pb.TenantLSNUpdate{
			TenantId:        snap.TenantID,
			Lsn:             snap.Lsn,
			TimestampUnixNs: snap.TimestampUnixNs,
		}); err != nil {
			return err
		}
	}

	ctx := stream.Context()
	for {
		select {
		case <-ctx.Done():
			return nil
		case <-s.shutdownCh:
			return nil
		case upd := <-ch:
			if err := stream.Send(&pb.TenantLSNUpdate{
				TenantId:        upd.TenantID,
				Lsn:             upd.Lsn,
				TimestampUnixNs: upd.TimestampUnixNs,
			}); err != nil {
				return err
			}
		}
	}
}

func gatewayListenerTLS(meshTLS *tls.Config) *tls.Config {
	cfg := meshTLS.Clone()
	cfg.VerifyConnection = func(state tls.ConnectionState) error {
		return state.PeerCertificates[0].VerifyHostname("air-gateway")
	}
	return cfg
}

func main() {
	cfg := loadConfig(os.Args[1:])
	if cfg.PageserverInternalToken == "" && (!isLoopbackListenAddr(cfg.GRPCAddr) || !isLoopbackListenAddr(cfg.MetricsAddr)) {
		log.Fatalf("[air-read-engine] AIR_INTERNAL_TOKEN must be set when listening on non-loopback addresses (grpc=%q metrics=%q)", cfg.GRPCAddr, cfg.MetricsAddr)
	}
	meshTLS, meshErr := meshtransport.LoadTLS()
	if meshErr == nil {
		meshErr = meshtransport.RequireForAddress(cfg.GRPCAddr, meshTLS)
	}
	if meshErr != nil {
		log.Fatal(meshErr)
	}
	if meshTLS == nil {
		log.Fatal("[air-read-engine] mesh TLS certificates are required for the SQL listener")
	}
	cfg.WireTLS = gatewayListenerTLS(meshTLS)
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	re, err := NewSharedReadEngine(cfg)
	if err != nil {
		log.Fatalf("init shared read engine: %v", err)
	}
	if err := re.Start(); err != nil {
		log.Fatalf("start shared read engine: %v", err)
	}
	log.Printf("[air-read-engine] shared read-only SQLite %s engine listening on %s:%d (sock=%s, cache=%s, pageserver_grpc=%q, debug=%v)",
		readadapter.SQLiteVersion(), cfg.ListenHost, re.cfg.PGPort, re.sockDir, cfg.SharedBuffers, cfg.PageserverGRPCAddr, cfg.Debug)
	if cfg.Debug {
		log.Printf("[air-read-engine][DEBUG][startup] grpc=%s data_dir=%s cache_dir=%q pageserver_socket=%q pageserver_grpc=%q primary_conninfo_set=%v internal_token_set=%v",
			cfg.GRPCAddr, cfg.DataDir, cfg.CacheDir, cfg.PageserverSocket, cfg.PageserverGRPCAddr,
			cfg.PrimaryConnInfo != "", cfg.PageserverInternalToken != "")
	}

	var grpcSrv *grpc.Server
	var reSvc *readEngineGRPCServer
	if cfg.GRPCAddr != "" {
		grpcLn, gErr := net.Listen("tcp", cfg.GRPCAddr)
		if gErr != nil {
			_ = re.Stop()
			log.Fatalf("grpc listen %s: %v", cfg.GRPCAddr, gErr)
		}
		reSvc = &readEngineGRPCServer{
			re:                  re,
			internalToken:       cfg.PageserverInternalToken,
			allowInsecureNoAuth: cfg.AllowInsecureNoAuth,
			shutdownCh:          make(chan struct{}),
		}
		opts := append(meshtransport.ServerOptions(meshTLS),
			grpc.UnaryInterceptor(reSvc.authUnaryInterceptor),
			grpc.StreamInterceptor(reSvc.authStreamInterceptor),
		)
		grpcSrv = grpc.NewServer(opts...)
		pb.RegisterReadEngineServiceServer(grpcSrv, reSvc)
		go func() {
			log.Printf("[air-read-engine] gRPC listening on %s", cfg.GRPCAddr)
			if err := grpcSrv.Serve(grpcLn); err != nil {
				log.Fatalf("grpc serve: %v", err)
			}
		}()
	}

	var metricsSrv *http.Server
	if cfg.MetricsAddr != "" {
		mux := http.NewServeMux()
		mux.HandleFunc("/metrics", func(w http.ResponseWriter, r *http.Request) {
			if cfg.PageserverInternalToken != "" {
				tok := strings.TrimSpace(r.Header.Get("X-Air-Internal-Token"))
				if tok == "" {
					tok = strings.TrimSpace(strings.TrimPrefix(r.Header.Get("Authorization"), "Bearer "))
				}
				if subtle.ConstantTimeCompare([]byte(tok), []byte(cfg.PageserverInternalToken)) != 1 {
					http.Error(w, "unauthorized", http.StatusUnauthorized)
					return
				}
			}
			w.Header().Set("Content-Type", "text/plain; version=0.0.4; charset=utf-8")
			w.Header().Set("Connection", "close")
			_, _ = io.WriteString(w, re.sqliteRe.PrometheusMetrics())
		})
		mux.HandleFunc("/healthz", func(w http.ResponseWriter, r *http.Request) {
			w.WriteHeader(http.StatusOK)
			_, _ = io.WriteString(w, "ok\n")
		})
		metricsSrv = &http.Server{
			Addr:              cfg.MetricsAddr,
			Handler:           mux,
			ReadHeaderTimeout: 5 * time.Second,
		}
		go func() {
			log.Printf("[air-read-engine] HTTP /metrics listening on %s", cfg.MetricsAddr)
			if err := metricsSrv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
				log.Printf("[air-read-engine] metrics server error: %v", err)
			}
		}()
	}

	<-ctx.Done()
	log.Printf("[air-read-engine] shutting down...")
	if metricsSrv != nil {
		mctx, mcancel := context.WithTimeout(context.Background(), 2*time.Second)
		_ = metricsSrv.Shutdown(mctx)
		mcancel()
	}
	if grpcSrv != nil {
		if reSvc != nil && reSvc.shutdownCh != nil {
			close(reSvc.shutdownCh)
		}
		grpcSrv.GracefulStop()
	}
	_ = re.Stop()
}
