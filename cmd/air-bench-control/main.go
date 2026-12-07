package main

import (
	"context"
	"crypto/subtle"
	"encoding/json"
	"flag"
	"fmt"
	"log"
	"net"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/Mahadi-rsio/air/internal/meshtransport"
	"github.com/Mahadi-rsio/air/internal/pb"
	"github.com/Mahadi-rsio/air/internal/tenant"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

type tenantRecord struct {
	TenantID    string
	AccountID   string
	State       string
	Host        string
	Port        int32
	AppPassword string
	Epoch       int64
}

type controlStore struct {
	mu          sync.RWMutex
	tenants     map[string]*tenantRecord
	version     atomic.Int64
	subscribers map[uint64]chan *pb.TenantChangeEvent
	subSeq      atomic.Uint64
	touchCount  atomic.Int64
}

func newControlStore(numTenants int, pgHost string, pgPort int32) *controlStore {
	s := &controlStore{
		tenants:     make(map[string]*tenantRecord, numTenants),
		subscribers: make(map[uint64]chan *pb.TenantChangeEvent),
	}
	for i := 0; i < numTenants; i++ {
		tid := fmt.Sprintf("tenant_%04d", i)
		s.tenants[tid] = &tenantRecord{
			TenantID:    tid,
			AccountID:   "acct_default",
			State:       "ACTIVE",
			Host:        pgHost,
			Port:        pgPort,
			AppPassword: fmt.Sprintf("air_pw_%04d_secret", i),
			Epoch:       1,
		}
	}
	s.version.Store(1)
	return s
}

func (s *controlStore) broadcast(ev *pb.TenantChangeEvent) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	for _, ch := range s.subscribers {
		select {
		case ch <- ev:
		default:
		}
	}
}

func (s *controlStore) setTenantState(tid, newState string) (*tenantRecord, error) {
	if err := tenant.ValidateID(tid); err != nil {
		return nil, err
	}
	s.mu.Lock()
	rec, ok := s.tenants[tid]
	if !ok {
		s.mu.Unlock()
		return nil, fmt.Errorf("tenant %s not found", tid)
	}
	rec.State = newState
	if newState == "ACTIVE" {
		rec.Epoch++
	}
	cp := *rec
	ver := s.version.Add(1)
	s.mu.Unlock()

	evType := pb.TenantEventType_TENANT_EVENT_UPSERT
	if newState == "PURGED" {
		evType = pb.TenantEventType_TENANT_EVENT_DELETE
	}
	s.broadcast(&pb.TenantChangeEvent{
		Version: ver,
		Type:    evType,
		Route: &pb.TenantRouteResponse{
			TenantId:    cp.TenantID,
			State:       cp.State,
			Host:        cp.Host,
			Port:        cp.Port,
			AppPassword: cp.AppPassword,
		},
		FencingEpoch:    cp.Epoch,
		EmittedAtUnixMs: time.Now().UnixMilli(),
	})
	return &cp, nil
}

func (s *controlStore) setTenantPassword(tid, newPass string) (*tenantRecord, error) {
	if err := tenant.ValidateID(tid); err != nil {
		return nil, err
	}
	s.mu.Lock()
	rec, ok := s.tenants[tid]
	if !ok {
		s.mu.Unlock()
		return nil, fmt.Errorf("tenant %s not found", tid)
	}
	rec.AppPassword = newPass
	cp := *rec
	ver := s.version.Add(1)
	s.mu.Unlock()

	s.broadcast(&pb.TenantChangeEvent{
		Version: ver,
		Type:    pb.TenantEventType_TENANT_EVENT_UPSERT,
		Route: &pb.TenantRouteResponse{
			TenantId:    cp.TenantID,
			State:       cp.State,
			Host:        cp.Host,
			Port:        cp.Port,
			AppPassword: cp.AppPassword,
		},
		FencingEpoch:    cp.Epoch,
		EmittedAtUnixMs: time.Now().UnixMilli(),
	})
	return &cp, nil
}

type benchControlServer struct {
	pb.UnimplementedAirDBControlServer
	store         *controlStore
	internalToken string
}

func (s *benchControlServer) authorize(ctx context.Context) error {
	if s.internalToken == "" {
		return status.Error(codes.Unauthenticated, "internal token not configured")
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

func (s *benchControlServer) unaryInterceptor(
	ctx context.Context,
	req any,
	_ *grpc.UnaryServerInfo,
	handler grpc.UnaryHandler,
) (any, error) {
	if err := s.authorize(ctx); err != nil {
		return nil, err
	}
	return handler(ctx, req)
}

func (s *benchControlServer) streamInterceptor(
	srv any,
	ss grpc.ServerStream,
	_ *grpc.StreamServerInfo,
	handler grpc.StreamHandler,
) error {
	if err := s.authorize(ss.Context()); err != nil {
		return err
	}
	return handler(srv, ss)
}

func (s *benchControlServer) GetTenantRoute(ctx context.Context, req *pb.TenantRequest) (*pb.TenantRouteResponse, error) {
	tid := strings.TrimSpace(req.GetTenantId())
	if err := tenant.ValidateID(tid); err != nil {
		return nil, status.Error(codes.InvalidArgument, err.Error())
	}
	s.store.mu.RLock()
	rec, ok := s.store.tenants[tid]
	if !ok {
		s.store.mu.RUnlock()
		return nil, status.Error(codes.NotFound, "tenant not found")
	}
	cp := *rec
	s.store.mu.RUnlock()

	return &pb.TenantRouteResponse{
		TenantId:    cp.TenantID,
		State:       cp.State,
		Host:        cp.Host,
		Port:        cp.Port,
		AppPassword: cp.AppPassword,
	}, nil
}

func (s *benchControlServer) WakeTenant(ctx context.Context, req *pb.TenantRequest) (*pb.TenantRouteResponse, error) {
	tid := strings.TrimSpace(req.GetTenantId())
	if err := tenant.ValidateID(tid); err != nil {
		return nil, status.Error(codes.InvalidArgument, err.Error())
	}
	s.store.mu.Lock()
	rec, ok := s.store.tenants[tid]
	if !ok {
		s.store.mu.Unlock()
		return nil, status.Error(codes.NotFound, "tenant not found")
	}
	if rec.State == "LOCKED" || rec.State == "PURGED" {
		st := rec.State
		s.store.mu.Unlock()
		return nil, status.Errorf(codes.FailedPrecondition, "cannot wake tenant in state %s", st)
	}
	changed := rec.State != "ACTIVE"
	rec.State = "ACTIVE"
	if changed {
		rec.Epoch++
	}
	cp := *rec
	s.store.mu.Unlock()

	if changed {
		ver := s.store.version.Add(1)
		s.store.broadcast(&pb.TenantChangeEvent{
			Version: ver,
			Type:    pb.TenantEventType_TENANT_EVENT_UPSERT,
			Route: &pb.TenantRouteResponse{
				TenantId:    cp.TenantID,
				State:       cp.State,
				Host:        cp.Host,
				Port:        cp.Port,
				AppPassword: cp.AppPassword,
			},
			FencingEpoch:    cp.Epoch,
			EmittedAtUnixMs: time.Now().UnixMilli(),
		})
	}
	return &pb.TenantRouteResponse{
		TenantId:    cp.TenantID,
		State:       cp.State,
		Host:        cp.Host,
		Port:        cp.Port,
		AppPassword: cp.AppPassword,
	}, nil
}

func (s *benchControlServer) TouchActivity(ctx context.Context, req *pb.TenantRequest) (*pb.Empty, error) {
	s.store.touchCount.Add(1)
	return &pb.Empty{}, nil
}

func (s *benchControlServer) BatchTouchActivity(ctx context.Context, req *pb.BatchTouchActivityRequest) (*pb.Empty, error) {
	s.store.touchCount.Add(int64(len(req.GetTenantIds())))
	return &pb.Empty{}, nil
}

func (s *benchControlServer) ListDatabases(ctx context.Context, req *pb.ListDatabasesRequest) (*pb.ListDatabasesResponse, error) {
	s.store.mu.RLock()
	dbs := make([]*pb.DatabaseInfo, 0, len(s.store.tenants))
	for _, rec := range s.store.tenants {
		dbs = append(dbs, &pb.DatabaseInfo{
			AccountId:    rec.AccountID,
			TenantId:     rec.TenantID,
			DirectPort:   rec.Port,
			FencingEpoch: rec.Epoch,
			State:        rec.State,
		})
	}
	ver := s.store.version.Load()
	s.store.mu.RUnlock()
	return &pb.ListDatabasesResponse{
		Databases:       dbs,
		SnapshotVersion: ver,
	}, nil
}

func (s *benchControlServer) WatchTenantChanges(req *pb.WatchTenantsRequest, stream pb.AirDBControl_WatchTenantChangesServer) error {
	id := s.store.subSeq.Add(1)
	ch := make(chan *pb.TenantChangeEvent, 256)
	s.store.mu.Lock()
	s.store.subscribers[id] = ch
	s.store.mu.Unlock()
	defer func() {
		s.store.mu.Lock()
		delete(s.store.subscribers, id)
		s.store.mu.Unlock()
	}()

	for {
		select {
		case <-stream.Context().Done():
			return stream.Context().Err()
		case ev := <-ch:
			if err := stream.Send(ev); err != nil {
				return err
			}
		}
	}
}

func main() {
	grpcAddr := flag.String("grpc-addr", envOr("AIR_GRPC_ADDR", "0.0.0.0:9090"), "gRPC listen address")
	httpAddr := flag.String("http-addr", envOr("AIR_HTTP_ADDR", "0.0.0.0:8080"), "Admin HTTP listen address")
	pgHost := flag.String("pg-host", envOr("AIR_BACKEND_HOST", "air-pg-backend"), "PostgreSQL backend host")
	pgPort := flag.Int("pg-port", 5432, "PostgreSQL backend port")
	numTenants := flag.Int("num-tenants", 1000, "Number of provisioned tenant databases")
	flag.Parse()

	token := os.Getenv("AIR_INTERNAL_TOKEN")
	if token == "" {
		log.Fatal("AIR_INTERNAL_TOKEN must be set")
	}

	meshTLS, err := meshtransport.LoadTLS()
	if err != nil {
		log.Fatalf("LoadTLS failed: %v", err)
	}
	if err := meshtransport.RequireForAddress(*grpcAddr, meshTLS); err != nil {
		log.Fatalf("RequireForAddress failed: %v", err)
	}

	store := newControlStore(*numTenants, *pgHost, int32(*pgPort))
	srvImpl := &benchControlServer{
		store:         store,
		internalToken: token,
	}

	opts := meshtransport.ServerOptions(meshTLS)
	opts = append(opts,
		grpc.UnaryInterceptor(srvImpl.unaryInterceptor),
		grpc.StreamInterceptor(srvImpl.streamInterceptor),
	)
	grpcSrv := grpc.NewServer(opts...)
	pb.RegisterAirDBControlServer(grpcSrv, srvImpl)

	ln, err := net.Listen("tcp", *grpcAddr)
	if err != nil {
		log.Fatalf("failed to listen gRPC on %s: %v", *grpcAddr, err)
	}

	mux := http.NewServeMux()
	mux.HandleFunc("/healthz", func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("ok\n"))
	})
	mux.HandleFunc("/admin/tenant/state", func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
			return
		}
		tid := r.URL.Query().Get("tenant_id")
		st := r.URL.Query().Get("state")
		rec, err := store.setTenantState(tid, st)
		if err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		_ = json.NewEncoder(w).Encode(rec)
	})
	mux.HandleFunc("/admin/tenant/password", func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
			return
		}
		tid := r.URL.Query().Get("tenant_id")
		pw := r.URL.Query().Get("password")
		rec, err := store.setTenantPassword(tid, pw)
		if err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		_ = json.NewEncoder(w).Encode(rec)
	})
	mux.HandleFunc("/admin/stats", func(w http.ResponseWriter, r *http.Request) {
		_ = json.NewEncoder(w).Encode(map[string]any{
			"tenants":     *numTenants,
			"version":     store.version.Load(),
			"touch_count": store.touchCount.Load(),
		})
	})

	httpSrv := &http.Server{Addr: *httpAddr, Handler: mux}
	go func() {
		log.Printf("[air-bench-control] HTTP admin listening on %s", *httpAddr)
		if err := httpSrv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			log.Fatalf("HTTP error: %v", err)
		}
	}()
	go func() {
		log.Printf("[air-bench-control] gRPC (mTLS=%v) listening on %s (tenants=%d, pg=%s:%d)",
			meshTLS != nil, *grpcAddr, *numTenants, *pgHost, *pgPort)
		if err := grpcSrv.Serve(ln); err != nil {
			log.Fatalf("gRPC error: %v", err)
		}
	}()

	sigCh := make(chan os.Signal, 2)
	signal.Notify(sigCh, syscall.SIGINT, syscall.SIGTERM)
	<-sigCh
	grpcSrv.GracefulStop()
	_ = httpSrv.Close()
}

func envOr(k, fallback string) string {
	if v := os.Getenv(k); v != "" {
		return v
	}
	return fallback
}
