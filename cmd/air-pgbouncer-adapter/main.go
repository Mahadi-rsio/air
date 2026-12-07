package main

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"log"
	"net"
	"net/http"
	_ "net/http/pprof"
	"os"
	"os/signal"
	"path/filepath"
	"regexp"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/Mahadi-rsio/air/internal/meshtransport"
	"github.com/Mahadi-rsio/air/internal/pb"
	"github.com/Mahadi-rsio/air/internal/tenant"
	"google.golang.org/grpc"
	"google.golang.org/grpc/metadata"
)

type routeEntry struct {
	TenantID    string
	State       string
	Host        string
	Port        int32
	AppPassword string
}

type adapterState struct {
	grpcAddr      string
	internalToken string
	backendHost   string
	runDir        string
	pgbPort       int
	poolSize      int
	maxDBConns    int

	client pb.AirDBControlClient
	conn   *grpc.ClientConn

	mu        sync.RWMutex
	routes    map[string]routeEntry
	dirtyIni  atomic.Bool
	reloadCh  chan struct{}
	killQueue chan string

	touchMu     sync.Mutex
	touchSet    map[string]struct{}
	authLookups atomic.Int64
	authErrors  atomic.Int64
	grpcLookups atomic.Int64
	grpcNanos   atomic.Int64
	reloads     atomic.Int64
}

func newAdapterState(grpcAddr, token, backendHost, runDir string, pgbPort, poolSize, maxDBConns int) *adapterState {
	return &adapterState{
		grpcAddr:      grpcAddr,
		internalToken: token,
		backendHost:   backendHost,
		runDir:        runDir,
		pgbPort:       pgbPort,
		poolSize:      poolSize,
		maxDBConns:    maxDBConns,
		routes:        make(map[string]routeEntry, 1024),
		reloadCh:      make(chan struct{}, 1),
		killQueue:     make(chan string, 256),
		touchSet:      make(map[string]struct{}, 256),
	}
}

func (a *adapterState) withCtx(parent context.Context, d time.Duration) (context.Context, context.CancelFunc) {
	ctx, cancel := context.WithTimeout(parent, d)
	if a.internalToken != "" {
		ctx = metadata.AppendToOutgoingContext(ctx, "x-air-internal-token", a.internalToken)
	}
	return ctx, cancel
}

func (a *adapterState) connectGRPC() error {
	dialOpt, err := meshtransport.DialOption(a.grpcAddr)
	if err != nil {
		return err
	}
	conn, err := grpc.NewClient(a.grpcAddr, dialOpt)
	if err != nil {
		return err
	}
	a.conn = conn
	a.client = pb.NewAirDBControlClient(conn)
	return nil
}

func (a *adapterState) syncInitial(ctx context.Context) error {
	cctx, cancel := a.withCtx(ctx, 15*time.Second)
	defer cancel()
	resp, err := a.client.ListDatabases(cctx, &pb.ListDatabasesRequest{})
	if err != nil {
		return err
	}
	a.mu.Lock()
	for _, db := range resp.GetDatabases() {
		tid := db.GetTenantId()
		if tenant.ValidateID(tid) != nil {
			continue
		}
		// Fetch password lazily on auth_query or via GetTenantRoute if needed;
		// keep route metadata ready for databases.ini.
		prev, hasPrev := a.routes[tid]
		pw := ""
		if hasPrev {
			pw = prev.AppPassword
		}
		a.routes[tid] = routeEntry{
			TenantID:    tid,
			State:       db.GetState(),
			Host:        a.backendHost,
			Port:        db.GetDirectPort(),
			AppPassword: pw,
		}
	}
	a.mu.Unlock()
	return a.writeDatabasesIni()
}

func (a *adapterState) writeDatabasesIni() error {
	a.mu.RLock()
	var buf bytes.Buffer
	fmt.Fprintf(&buf, "air_auth = host=%s port=6433 dbname=air_auth auth_user=air_auth_user\n", a.runDir)
	for _, r := range a.routes {
		if (r.State != "ACTIVE" && r.State != "SUSPENDED") || r.Port <= 0 {
			continue
		}
		host := r.Host
		if host == "" {
			host = a.backendHost
		}
		fmt.Fprintf(&buf, "%s = host=%s port=%d dbname=%s pool_size=%d max_db_connections=%d\n",
			r.TenantID, host, r.Port, r.TenantID, a.poolSize, a.maxDBConns)
	}
	a.mu.RUnlock()

	tmp := filepath.Join(a.runDir, "databases.ini.tmp")
	dst := filepath.Join(a.runDir, "databases.ini")
	if err := os.WriteFile(tmp, buf.Bytes(), 0644); err != nil {
		return err
	}
	return os.Rename(tmp, dst)
}

func (a *adapterState) triggerReload() {
	select {
	case a.reloadCh <- struct{}{}:
	default:
	}
}

func (a *adapterState) watchLoop(ctx context.Context) {
	for ctx.Err() == nil {
		wctx, cancel := a.withCtx(ctx, 24*time.Hour)
		stream, err := a.client.WatchTenantChanges(wctx, &pb.WatchTenantsRequest{})
		if err != nil {
			cancel()
			time.Sleep(1 * time.Second)
			continue
		}
		for {
			ev, err := stream.Recv()
			if err != nil {
				break
			}
			r := ev.GetRoute()
			if r == nil || tenant.ValidateID(r.GetTenantId()) != nil {
				continue
			}
			tid := r.GetTenantId()
			host := r.GetHost()
			if host == "" {
				host = a.backendHost
			}
			a.mu.Lock()
			if ev.GetType() == pb.TenantEventType_TENANT_EVENT_DELETE || r.GetState() == "PURGED" {
				delete(a.routes, tid)
			} else {
				a.routes[tid] = routeEntry{
					TenantID:    tid,
					State:       r.GetState(),
					Host:        host,
					Port:        r.GetPort(),
					AppPassword: r.GetAppPassword(),
				}
			}
			a.mu.Unlock()

			_ = a.writeDatabasesIni()
			a.triggerReload()
			switch r.GetState() {
			case "LOCKED", "PURGED":
				select {
				case a.killQueue <- fmt.Sprintf("KILL %s;", tid):
				default:
				}
			case "SUSPENDED":
				select {
				case a.killQueue <- fmt.Sprintf("KILL %s;", tid):
				default:
				}
				select {
				case a.killQueue <- fmt.Sprintf("RESUME %s;", tid):
				default:
				}
			case "ACTIVE":
				select {
				case a.killQueue <- fmt.Sprintf("RESUME %s;", tid):
				default:
				}
			}
		}
		cancel()
		time.Sleep(500 * time.Millisecond)
	}
}

func (a *adapterState) adminReloadLoop(ctx context.Context) {
	for {
		select {
		case <-ctx.Done():
			return
		case <-a.reloadCh:
			if err := a.execPgBouncerAdmin("RELOAD;"); err != nil {
				log.Printf("[air-pgbouncer-adapter] RELOAD warning: %v", err)
			} else {
				a.reloads.Add(1)
			}
		case cmd := <-a.killQueue:
			_ = a.execPgBouncerAdmin(cmd)
		}
	}
}

func (a *adapterState) touchLoop(ctx context.Context) {
	ticker := time.NewTicker(2 * time.Second)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			a.touchMu.Lock()
			if len(a.touchSet) == 0 {
				a.touchMu.Unlock()
				continue
			}
			ids := make([]string, 0, len(a.touchSet))
			for id := range a.touchSet {
				ids = append(ids, id)
			}
			clear(a.touchSet)
			a.touchMu.Unlock()

			cctx, cancel := a.withCtx(ctx, 5*time.Second)
			_, _ = a.client.BatchTouchActivity(cctx, &pb.BatchTouchActivityRequest{TenantIds: ids})
			cancel()
		}
	}
}

func (a *adapterState) recordTouch(tid string) {
	a.touchMu.Lock()
	a.touchSet[tid] = struct{}{}
	a.touchMu.Unlock()
}

func (a *adapterState) lookupTenantForAuth(ctx context.Context, tid string) (routeEntry, bool) {
	a.authLookups.Add(1)
	if err := tenant.ValidateID(tid); err != nil {
		return routeEntry{}, false
	}

	a.mu.RLock()
	cached, ok := a.routes[tid]
	a.mu.RUnlock()

	if ok && cached.State == "ACTIVE" && cached.AppPassword != "" && cached.Port > 0 {
		a.recordTouch(tid)
		return cached, true
	}

	// Query Control Plane via gRPC (with mesh mTLS + x-air-internal-token)
	start := time.Now()
	cctx, cancel := a.withCtx(ctx, 5*time.Second)
	defer cancel()
	resp, err := a.client.GetTenantRoute(cctx, &pb.TenantRequest{TenantId: tid})
	a.grpcLookups.Add(1)
	a.grpcNanos.Add(time.Since(start).Nanoseconds())
	if err != nil {
		a.authErrors.Add(1)
		return routeEntry{}, false
	}

	if resp.GetState() == "SUSPENDED" {
		wctx, wcancel := a.withCtx(ctx, 10*time.Second)
		wresp, werr := a.client.WakeTenant(wctx, &pb.TenantRequest{TenantId: tid})
		wcancel()
		if werr != nil {
			a.authErrors.Add(1)
			return routeEntry{}, false
		}
		resp = wresp
	}

	if resp.GetState() != "ACTIVE" || resp.GetPort() <= 0 || resp.GetAppPassword() == "" {
		return routeEntry{}, false
	}

	host := resp.GetHost()
	if host == "" {
		host = a.backendHost
	}
	entry := routeEntry{
		TenantID:    tid,
		State:       resp.GetState(),
		Host:        host,
		Port:        resp.GetPort(),
		AppPassword: resp.GetAppPassword(),
	}
	a.mu.Lock()
	needIni := !ok || cached.Host != entry.Host || cached.Port != entry.Port || cached.State != entry.State
	a.routes[tid] = entry
	a.mu.Unlock()

	if needIni {
		_ = a.writeDatabasesIni()
		a.triggerReload()
	}
	a.recordTouch(tid)
	return entry, true
}

// execPgBouncerAdmin connects to PgBouncer's Unix socket admin console and runs a command.
func (a *adapterState) execPgBouncerAdmin(cmd string) error {
	sockPath := filepath.Join(a.runDir, fmt.Sprintf(".s.PGSQL.%d", a.pgbPort))
	c, err := net.DialTimeout("unix", sockPath, 2*time.Second)
	if err != nil {
		return err
	}
	defer c.Close()
	_ = c.SetDeadline(time.Now().Add(3 * time.Second))

	// StartupMessage: user=pgbouncer database=pgbouncer
	if _, err := c.Write(buildStartupMsg("pgbouncer", "pgbouncer")); err != nil {
		return err
	}
	if err := drainUntilReady(c); err != nil {
		return err
	}
	if _, err := c.Write(buildPGMsg('Q', append([]byte(cmd), 0))); err != nil {
		return err
	}
	return drainUntilReady(c)
}

func drainUntilReady(r io.Reader) error {
	var hdr [5]byte
	for {
		if _, err := io.ReadFull(r, hdr[:]); err != nil {
			return err
		}
		mtype := hdr[0]
		mlen := int(binary.BigEndian.Uint32(hdr[1:5])) - 4
		var body []byte
		if mlen > 0 {
			body = make([]byte, mlen)
			if _, err := io.ReadFull(r, body); err != nil {
				return err
			}
		}
		if mtype == 'E' {
			return fmt.Errorf("pgbouncer admin error: %s", string(body))
		}
		if mtype == 'Z' {
			return nil
		}
	}
}

var quoteRe = regexp.MustCompile(`'([^']+)'`)

func (a *adapterState) serveAuthUnix(ctx context.Context) {
	sockPath := filepath.Join(a.runDir, ".s.PGSQL.6433")
	_ = os.Remove(sockPath)
	ln, err := net.Listen("unix", sockPath)
	if err != nil {
		log.Fatalf("[air-pgbouncer-adapter] failed to listen auth unix socket %s: %v", sockPath, err)
	}
	_ = os.Chmod(sockPath, 0660)
	go func() {
		<-ctx.Done()
		_ = ln.Close()
	}()
	log.Printf("[air-pgbouncer-adapter] auth_query PG server listening on %s", sockPath)

	for {
		conn, err := ln.Accept()
		if err != nil {
			if ctx.Err() != nil {
				return
			}
			continue
		}
		go a.handleAuthConn(ctx, conn)
	}
}

func (a *adapterState) handleAuthConn(ctx context.Context, conn net.Conn) {
	defer conn.Close()

	// Read StartupMessage
	var lenBuf [4]byte
	if _, err := io.ReadFull(conn, lenBuf[:]); err != nil {
		return
	}
	slen := int(binary.BigEndian.Uint32(lenBuf[:]))
	if slen < 8 || slen > 8192 {
		return
	}
	sbody := make([]byte, slen-4)
	if _, err := io.ReadFull(conn, sbody); err != nil {
		return
	}
	code := binary.BigEndian.Uint32(sbody[:4])
	if code == 80877103 { // SSLRequest -> decline on unix socket
		_, _ = conn.Write([]byte{'N'})
		if _, err := io.ReadFull(conn, lenBuf[:]); err != nil {
			return
		}
		slen = int(binary.BigEndian.Uint32(lenBuf[:]))
		if slen < 8 || slen > 8192 {
			return
		}
		sbody = make([]byte, slen-4)
		if _, err := io.ReadFull(conn, sbody); err != nil {
			return
		}
	}

	// Send AuthenticationOk + ReadyForQuery
	var initResp bytes.Buffer
	initResp.Write(buildPGMsg('R', []byte{0, 0, 0, 0}))
	initResp.Write(buildPGMsg('Z', []byte{'I'}))
	if _, err := conn.Write(initResp.Bytes()); err != nil {
		return
	}

	var hdr [5]byte
	var preparedParams [][]byte
	for {
		if _, err := io.ReadFull(conn, hdr[:]); err != nil {
			return
		}
		mtype := hdr[0]
		mlen := int(binary.BigEndian.Uint32(hdr[1:5])) - 4
		if mlen < 0 || mlen > 65536 {
			return
		}
		var body []byte
		if mlen > 0 {
			body = make([]byte, mlen)
			if _, err := io.ReadFull(conn, body); err != nil {
				return
			}
		}

		switch mtype {
		case 'X':
			return
		case 'Q':
			q := strings.TrimRight(string(body), "\x00")
			tid := ""
			if m := quoteRe.FindStringSubmatch(q); len(m) == 2 {
				tid = m[1]
			}
			a.writeAuthResult(ctx, conn, tid, false)
		case 'P':
			// ParseComplete
			_, _ = conn.Write(buildPGMsg('1', nil))
		case 'B':
			preparedParams = parseBindFirstParam(body)
			_, _ = conn.Write(buildPGMsg('2', nil))
		case 'D':
			// RowDescription for 2 text columns: usename, passwd
			_, _ = conn.Write(buildAuthRowDesc())
		case 'E':
			tid := ""
			if len(preparedParams) > 0 {
				tid = string(preparedParams[0])
			}
			a.writeAuthResult(ctx, conn, tid, true)
		case 'S':
			_, _ = conn.Write(buildPGMsg('Z', []byte{'I'}))
		}
	}
}

func parseBindFirstParam(body []byte) [][]byte {
	// Skip portal\0 and stmt\0
	off := 0
	for off < len(body) && body[off] != 0 {
		off++
	}
	off++
	for off < len(body) && body[off] != 0 {
		off++
	}
	off++
	if off+2 > len(body) {
		return nil
	}
	numFmt := int(binary.BigEndian.Uint16(body[off : off+2]))
	off += 2 + numFmt*2
	if off+2 > len(body) {
		return nil
	}
	numParams := int(binary.BigEndian.Uint16(body[off : off+2]))
	off += 2
	out := make([][]byte, 0, numParams)
	for i := 0; i < numParams && off+4 <= len(body); i++ {
		plen := int(int32(binary.BigEndian.Uint32(body[off : off+4])))
		off += 4
		if plen < 0 || off+plen > len(body) {
			out = append(out, nil)
			continue
		}
		out = append(out, body[off:off+plen])
		off += plen
	}
	return out
}

func (a *adapterState) writeAuthResult(ctx context.Context, conn net.Conn, tid string, extended bool) {
	var out bytes.Buffer
	if !extended {
		out.Write(buildAuthRowDesc())
	}
	entry, ok := a.lookupTenantForAuth(ctx, tid)
	if ok {
		out.Write(buildAuthDataRow(entry.TenantID, entry.AppPassword))
		out.Write(buildPGMsg('C', append([]byte("SELECT 1"), 0)))
	} else {
		out.Write(buildPGMsg('C', append([]byte("SELECT 0"), 0)))
	}
	if !extended {
		out.Write(buildPGMsg('Z', []byte{'I'}))
	}
	_, _ = conn.Write(out.Bytes())
}

func buildAuthRowDesc() []byte {
	var b bytes.Buffer
	_ = binary.Write(&b, binary.BigEndian, uint16(2))
	for _, col := range []string{"usename", "passwd"} {
		b.WriteString(col)
		b.WriteByte(0)
		_ = binary.Write(&b, binary.BigEndian, uint32(0))     // table OID
		_ = binary.Write(&b, binary.BigEndian, uint16(0))     // col attr
		_ = binary.Write(&b, binary.BigEndian, uint32(25))    // text OID
		_ = binary.Write(&b, binary.BigEndian, int16(-1))     // len
		_ = binary.Write(&b, binary.BigEndian, int32(-1))     // typmod
		_ = binary.Write(&b, binary.BigEndian, uint16(0))     // text format
	}
	return buildPGMsg('T', b.Bytes())
}

func buildAuthDataRow(user, pass string) []byte {
	var b bytes.Buffer
	_ = binary.Write(&b, binary.BigEndian, uint16(2))
	for _, v := range []string{user, pass} {
		_ = binary.Write(&b, binary.BigEndian, uint32(len(v)))
		b.WriteString(v)
	}
	return buildPGMsg('D', b.Bytes())
}

func buildPGMsg(mtype byte, body []byte) []byte {
	msg := make([]byte, 5+len(body))
	msg[0] = mtype
	binary.BigEndian.PutUint32(msg[1:5], uint32(4+len(body)))
	copy(msg[5:], body)
	return msg
}

func buildStartupMsg(user, db string) []byte {
	var body bytes.Buffer
	_ = binary.Write(&body, binary.BigEndian, uint32(196608))
	body.WriteString("user\x00")
	body.WriteString(user)
	body.WriteByte(0)
	body.WriteString("database\x00")
	body.WriteString(db)
	body.WriteByte(0)
	body.WriteByte(0)
	msg := make([]byte, 4+body.Len())
	binary.BigEndian.PutUint32(msg[0:4], uint32(len(msg)))
	copy(msg[4:], body.Bytes())
	return msg
}

func main() {
	grpcAddr := flag.String("grpc-addr", envOr("AIR_DB_GRPC_ADDR", "air-bench-control:9090"), "Control plane gRPC address")
	adminHTTP := flag.String("admin-http", envOr("AIR_GATEWAY_ADMIN_ADDR", "127.0.0.1:8081"), "Admin HTTP + pprof listen address")
	backendHost := flag.String("backend-host", envOr("AIR_BACKEND_HOST", "air-pg-backend"), "Default PG backend host")
	runDir := flag.String("run-dir", envOr("AIR_PGBOUNCER_RUN_DIR", "/var/run/air-pgbouncer"), "PgBouncer runtime dir")
	pgbPort := flag.Int("pgb-port", 5432, "PgBouncer listen port")
	poolSize := flag.Int("pool-size", 4, "Default per-tenant backend pool size")
	maxDBConns := flag.Int("max-db-conns", 8, "Max backend connections per tenant")
	flag.Parse()

	token := os.Getenv("AIR_INTERNAL_TOKEN")
	if token == "" {
		log.Fatal("AIR_INTERNAL_TOKEN must be set")
	}

	if err := os.MkdirAll(*runDir, 0755); err != nil {
		log.Fatalf("mkdir %s: %v", *runDir, err)
	}

	st := newAdapterState(*grpcAddr, token, *backendHost, *runDir, *pgbPort, *poolSize, *maxDBConns)
	if err := st.connectGRPC(); err != nil {
		log.Fatalf("connectGRPC failed: %v", err)
	}
	defer st.conn.Close()

	ctx, cancel := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer cancel()

	// Initial sync (retry briefly if control plane is starting)
	for i := 0; i < 15; i++ {
		if err := st.syncInitial(ctx); err == nil {
			break
		} else if i == 14 {
			log.Fatalf("initial ListDatabases sync failed: %v", err)
		}
		time.Sleep(1 * time.Second)
	}

	go st.serveAuthUnix(ctx)
	go st.watchLoop(ctx)
	go st.adminReloadLoop(ctx)
	go st.touchLoop(ctx)

	http.HandleFunc("/healthz", func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("ok\n"))
	})
	http.HandleFunc("/metrics", func(w http.ResponseWriter, r *http.Request) {
		var ms runtime.MemStats
		runtime.ReadMemStats(&ms)
		st.mu.RLock()
		routeCount := len(st.routes)
		st.mu.RUnlock()
		_ = json.NewEncoder(w).Encode(map[string]any{
			"routes":       routeCount,
			"auth_lookups": st.authLookups.Load(),
			"auth_errors":  st.authErrors.Load(),
			"grpc_lookups": st.grpcLookups.Load(),
			"grpc_ns":      st.grpcNanos.Load(),
			"reloads":      st.reloads.Load(),
			"go_heap_mb":   float64(ms.HeapAlloc) / (1024 * 1024),
			"go_sys_mb":    float64(ms.Sys) / (1024 * 1024),
			"goroutines":   runtime.NumGoroutine(),
		})
	})
	go func() {
		log.Printf("[air-pgbouncer-adapter] admin HTTP + pprof listening on %s", *adminHTTP)
		if err := http.ListenAndServe(*adminHTTP, nil); err != nil && err != http.ErrServerClosed {
			log.Printf("admin HTTP error: %v", err)
		}
	}()

	<-ctx.Done()
}

func envOr(k, fallback string) string {
	if v := os.Getenv(k); v != "" {
		return v
	}
	return fallback
}
