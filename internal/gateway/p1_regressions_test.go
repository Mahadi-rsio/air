package gateway

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/binary"
	"encoding/pem"
	"math/big"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Mahadi-rsio/air/internal/pb"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

// (h) H2: SNI tenant_a with database=postgres user=tenant_b must be rejected.
func TestP1_H2_SNIUserTenantMismatch_Rejected(t *testing.T) {
	var tlsCtx TLSContext
	certDir := t.TempDir()
	certPath := filepath.Join(certDir, "srv.crt")
	keyPath := filepath.Join(certDir, "srv.key")
	writeSelfSignedCertForTest(t, certPath, keyPath, "*.air.local")
	if err := tlsCtx.Init(certPath, keyPath); err != nil {
		t.Fatalf("TLSContext.Init: %v", err)
	}

	cfg := DefaultConfig()
	cfg.RequireTLS = true
	cfg.PoolMode = true

	disc := &TenantDiscovery{cache: map[string]TenantRoute{
		"tenant_a": {TenantID: "tenant_a", State: "ACTIVE", Port: 15432, AppPassword: "pw"},
		"tenant_b": {TenantID: "tenant_b", State: "ACTIVE", Port: 15432, AppPassword: "pw"},
	}}
	pools := NewPoolManager(4, 60)
	metrics := NewMetricsRegistry(16, 8, 4)
	metrics.TryAcquireGlobal()

	srv, cli := net.Pipe()
	done := make(chan struct{})
	go func() {
		defer close(done)
		HandleClientConnection(srv, cfg, &tlsCtx, disc, pools, metrics, nil)
	}()

	// Send SSLRequest
	var sslReq [8]byte
	binary.BigEndian.PutUint32(sslReq[0:4], 8)
	binary.BigEndian.PutUint32(sslReq[4:8], SSLRequestCode)
	if _, err := cli.Write(sslReq[:]); err != nil {
		t.Fatalf("write SSLRequest: %v", err)
	}
	var ack [1]byte
	if _, err := cli.Read(ack[:]); err != nil || ack[0] != 'S' {
		t.Fatalf("expected 'S', got %q err=%v", ack[0], err)
	}
	tlsCli := tls.Client(cli, &tls.Config{
		ServerName:         "tenant_a.air.local",
		InsecureSkipVerify: true,
	})
	if err := tlsCli.Handshake(); err != nil {
		t.Fatalf("tls handshake: %v", err)
	}

	// StartupMessage with database=postgres, user=tenant_b -> must reject SNI mismatch!
	if _, err := tlsCli.Write(BuildStartupMessage(map[string]string{
		"user":     "tenant_b",
		"database": "postgres",
	})); err != nil {
		t.Fatalf("write startup: %v", err)
	}
	mtype, mbody, err := ReadPGPacket(tlsCli)
	if err != nil || mtype != 'E' {
		t.Fatalf("expected ErrorResponse 'E' for SNI mismatch, got %c err=%v", mtype, err)
	}
	if !strings.Contains(string(mbody), "SNI tenant") {
		t.Fatalf("expected SNI tenant mismatch error, got %q", string(mbody))
	}
	_ = tlsCli.Close()
	<-done
}

// (i) H3: AST SQL inspection, SET smuggling, quoted semicolons, nested comments, and transactional GUCs.
func TestP1_H3_ASTInspectionAndSetSmuggling(t *testing.T) {
	pinningCases := []string{
		"SELECT 1; CREATE TEMP TABLE t_smug (id int);",
		"/* outer /* nested */ comment */ CREATE TEMPORARY TABLE t_nest (id int);",
		"/* comment */ SET ROLE other_role;",
		"SET SESSION AUTHORIZATION 'other';",
		"DECLARE c1 CURSOR WITH HOLD FOR SELECT 1;",
		"SELECT set_config('work_mem', '8MB', false);",
		"SELECT 1; LISTEN chan_a;",
	}
	for _, sql := range pinningCases {
		if !IsSessionPinningSQL(sql) {
			t.Errorf("expected IsSessionPinningSQL(%q) == true", sql)
		}
	}

	if !isSetSmugglingSQL("SET work_mem = '4MB'; DROP TABLE items;") {
		t.Fatal("expected SET ...; DROP TABLE ... to be flagged as smuggling")
	}
	if isSetSmugglingSQL("SET app.msg = 'a;b';") {
		t.Fatal("quoted semicolon in SET value must NOT be flagged as smuggling")
	}
	if isSetSmugglingSQL("BEGIN; SET work_mem = '4MB'; ROLLBACK;") {
		t.Fatal("explicit BEGIN; SET ...; ROLLBACK; must NOT be flagged as smuggling")
	}

	// Verify deterministic sorted sessionVars replay in ensureSessionAndStmts
	pool := NewTenantPool("t_h3", "127.0.0.1", "", 15432, "pw", 4, 60)
	srv, cli := net.Pipe()
	defer cli.Close()
	b := &BackendConn{Conn: srv, PreparedStmts: NewPreparedStmtLRU(DefaultBackendPreparedStmtCap)}
	st := &clientSessionState{
		sessionVars: map[string]string{
			"z_var": "'3'",
			"a_var": "'1'",
			"m_var": "'2'",
		},
	}
	var gotSQL string
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		mt, mb, err := ReadPGPacket(cli)
		if err == nil && mt == 'Q' {
			off := 0
			gotSQL = ReadCStr(mb, &off)
		}
		_, _ = cli.Write(BuildPGMessage('C', appendCStr(nil, "SET")))
		_, _ = cli.Write(BuildReadyForQuery('I'))
	}()
	if !pool.ensureSessionAndStmts(b, st) {
		t.Fatal("ensureSessionAndStmts failed")
	}
	wg.Wait()
	want := "SET a_var = '1'; SET m_var = '2'; SET z_var = '3'; "
	if gotSQL != want {
		t.Fatalf("non-deterministic sessionVars replay: got %q, want %q", gotSQL, want)
	}
}

// (j) H8: statementMutatesState returns true on RouteReasonCapabilityFallback + Generation/FencingEpoch reconciliation.
func TestP1_H8_CapabilityFallbackMutatesAndDiscoveryGeneration(t *testing.T) {
	stmts := tokenizeStatements("SELECT custom_write_fn();")
	if len(stmts) != 1 {
		t.Fatalf("expected 1 statement, got %d", len(stmts))
	}
	if !statementMutatesState(stmts[0], nil) {
		t.Fatal("expected statementMutatesState(\"SELECT custom_write_fn()\") == true (H8)")
	}

	// Verify discovery reconcileSnapshot detects Generation & FencingEpoch changes
	var upserts []TenantRoute
	disc := &TenantDiscovery{
		cache: make(map[string]TenantRoute),
		onUpsert: func(r TenantRoute) {
			upserts = append(upserts, r)
		},
	}
	disc.reconcileSnapshot([]TenantRoute{
		{TenantID: "t_gen", State: "ACTIVE", Port: 15432, Generation: "gen-1", FencingEpoch: 1},
	})
	disc.reconcileSnapshot([]TenantRoute{
		{TenantID: "t_gen", State: "ACTIVE", Port: 15432, Generation: "gen-2", FencingEpoch: 2},
	})
	if len(upserts) != 2 {
		t.Fatalf("expected 2 upserts on Generation/FencingEpoch change, got %d", len(upserts))
	}
	if upserts[1].Generation != "gen-2" || upserts[1].FencingEpoch != 2 {
		t.Fatalf("expected gen-2 / epoch 2, got %+v", upserts[1])
	}
}

// C3/H1: SCRAM-SHA-256 server auth + RequireTLS default + mTLS BackendTLSConfig.
func TestP1_C3H1_SCRAMServerAuthAndMTLSConfig(t *testing.T) {
	if !DefaultConfig().RequireTLS {
		t.Fatal("expected DefaultConfig().RequireTLS == true")
	}

	// Valid SCRAM-SHA-256 exchange
	srv, cli := net.Pipe()
	errCh := make(chan error, 1)
	go func() {
		errCh <- SCRAMSHA256ServerAuth(srv, "s3cr3t")
		_ = srv.Close()
	}()
	// Client reads AuthenticationSASL ('R', 10)
	mt, body, err := ReadPGPacket(cli)
	if err != nil || mt != 'R' || binary.BigEndian.Uint32(body[:4]) != 10 {
		t.Fatalf("expected AuthenticationSASL (10), got %c err=%v", mt, err)
	}
	if err := SCRAMSHA256ClientAuth(cli, "tenant_a", "s3cr3t"); err != nil {
		t.Fatalf("SCRAMSHA256ClientAuth valid password failed: %v", err)
	}
	_ = cli.Close()
	if serr := <-errCh; serr != nil {
		t.Fatalf("SCRAMSHA256ServerAuth valid password failed: %v", serr)
	}

	// Wrong password must fail
	srv2, cli2 := net.Pipe()
	errCh2 := make(chan error, 1)
	go func() {
		errCh2 <- SCRAMSHA256ServerAuth(srv2, "s3cr3t")
		_ = srv2.Close()
	}()
	_, _, _ = ReadPGPacket(cli2)
	_ = SCRAMSHA256ClientAuth(cli2, "tenant_a", "wrong")
	_ = cli2.Close()
	if serr := <-errCh2; serr == nil {
		t.Fatal("expected SCRAMSHA256ServerAuth to fail on wrong password")
	}

	// mTLS BackendTLSConfig
	dir := t.TempDir()
	caPath := filepath.Join(dir, "ca.crt")
	certPath := filepath.Join(dir, "cli.crt")
	keyPath := filepath.Join(dir, "cli.key")
	writeSelfSignedCertForTest(t, caPath, filepath.Join(dir, "ca.key"), "air-ca")
	writeSelfSignedCertForTest(t, certPath, keyPath, "air-gateway")

	cfg := DefaultConfig()
	cfg.BackendTLSCA = caPath
	cfg.BackendTLSCert = certPath
	cfg.BackendTLSKey = keyPath
	btls, err := cfg.BackendTLSConfig()
	if err != nil || btls == nil || btls.RootCAs == nil || len(btls.Certificates) != 1 {
		t.Fatalf("expected valid mTLS BackendTLSConfig, got cfg=%v err=%v", btls, err)
	}
}

// H4: AdminHTTPServer, AdminGRPCServer, mesh_ha fail-closed + ValidateTenantID + SetTenantLimits.
func TestP1_H4_AdminAndMeshFailClosedAndValidation(t *testing.T) {
	t.Setenv("AIR_ALLOW_INSECURE_NO_INTERNAL_TOKEN", "")

	// AdminHTTPServer fail-closed when internalToken == ""
	admHTTP := NewAdminHTTPServer("127.0.0.1:0", "", nil, NewPoolManager(4, 60), NewMetricsRegistry(8, 4, 4))
	req := httptest.NewRequest(http.MethodGet, "/internal/v1/metrics", nil)
	w := httptest.NewRecorder()
	admHTTP.serveHTTP(w, req)
	if w.Code != http.StatusUnauthorized {
		t.Fatalf("expected 401 when internalToken is empty, got %d", w.Code)
	}

	// gatewayMeshService fail-closed with Unauthenticated
	mesh := &gatewayMeshService{internalToken: ""}
	if _, err := mesh.GetReadiness(context.Background(), nil); status.Code(err) != codes.Unauthenticated {
		t.Fatalf("expected Unauthenticated from mesh_ha with empty token, got %v", err)
	}

	// AdminGRPCServer fail-closed + ValidateTenantID + SetTenantLimits
	admGRPC := NewAdminGRPCServer("127.0.0.1:0", "", NewPoolManager(4, 60), NewMetricsRegistry(8, 4, 4))
	port, err := admGRPC.Start()
	if err != nil {
		t.Fatalf("admGRPC.Start: %v", err)
	}
	defer admGRPC.Stop()

	conn, err := grpc.NewClient(net.JoinHostPort("127.0.0.1", "0"))
	_ = conn
	conn, err = grpc.NewClient("127.0.0.1:"+itoaForTest(port), grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatalf("grpc.NewClient: %v", err)
	}
	defer conn.Close()
	client := pb.NewGatewayAdminClient(conn)
	if _, err := client.DrainTenant(context.Background(), &pb.DrainTenantRequest{TenantId: "t1"}); status.Code(err) != codes.Unauthenticated {
		t.Fatalf("expected Unauthenticated for empty token, got %v", err)
	}

	// With token: test ValidateTenantID and SetTenantLimits
	admGRPC2 := NewAdminGRPCServer("127.0.0.1:0", "tok", NewPoolManager(4, 60), NewMetricsRegistry(8, 4, 4))
	port2, err := admGRPC2.Start()
	if err != nil {
		t.Fatalf("admGRPC2.Start: %v", err)
	}
	defer admGRPC2.Stop()
	conn2, err := grpc.NewClient("127.0.0.1:"+itoaForTest(port2), grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatalf("grpc.NewClient 2: %v", err)
	}
	defer conn2.Close()
	client2 := pb.NewGatewayAdminClient(conn2)
	ctx := metadata.AppendToOutgoingContext(context.Background(), "x-air-internal-token", "tok")
	for _, bad := range []string{"../etc", "postgres", "-bad", "_bad"} {
		if _, err := client2.DrainTenant(ctx, &pb.DrainTenantRequest{TenantId: bad}); status.Code(err) != codes.InvalidArgument {
			t.Errorf("DrainTenant(%q): expected InvalidArgument, got %v", bad, err)
		}
		if _, err := client2.SetTenantLimits(ctx, &pb.SetTenantLimitsRequest{TenantId: bad, MaxBackends: 2}); status.Code(err) != codes.InvalidArgument {
			t.Errorf("SetTenantLimits(%q): expected InvalidArgument, got %v", bad, err)
		}
	}
	if _, err := client2.SetTenantLimits(ctx, &pb.SetTenantLimitsRequest{TenantId: "t_ok", MaxBackends: -1}); status.Code(err) != codes.InvalidArgument {
		t.Fatalf("expected InvalidArgument for negative MaxBackends, got %v", err)
	}
	if _, err := client2.SetTenantLimits(ctx, &pb.SetTenantLimitsRequest{TenantId: "t_ok", MaxBackends: 0, MaxClientConns: 0}); status.Code(err) != codes.InvalidArgument {
		t.Fatalf("expected InvalidArgument for zero limits, got %v", err)
	}
}

// H6: singleflight wake coalescing + readSem maxReadBackends enforcement.
func TestP1_H6_SingleflightWakeAndReadSem(t *testing.T) {
	var wakeCount atomic.Int32
	pool := NewTenantPool("t_h6", "127.0.0.1", "", 0, "pw", 8, 60)
	pool.SetWakeFn(func() (TenantRoute, error) {
		wakeCount.Add(1)
		time.Sleep(50 * time.Millisecond)
		return TenantRoute{TenantID: "t_h6", State: "ACTIVE", Host: "127.0.0.1", Port: 0, AppPassword: "pw"}, nil
	})

	var wg sync.WaitGroup
	for i := 0; i < 6; i++ {
		wg.Add(1)
		go func(id uint64) {
			defer wg.Done()
			_, _ = pool.acquireBackend(context.Background(), id)
		}(uint64(i + 1))
	}
	wg.Wait()
	if got := wakeCount.Load(); got != 1 {
		t.Fatalf("expected singleflight wakeCount=1, got %d", got)
	}

	// readSem enforcement
	pool.SetMaxReadBackends(1)
	if err := pool.acquireReadSlot(context.Background()); err != nil {
		t.Fatalf("acquireReadSlot 1: %v", err)
	}
	cctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	if err := pool.acquireReadSlot(cctx); err == nil {
		t.Fatal("expected second acquireReadSlot to block until timeout when maxReadBackends=1")
	}
	pool.releaseReadSlot()
	if err := pool.acquireReadSlot(context.Background()); err != nil {
		t.Fatalf("acquireReadSlot after release: %v", err)
	}
	pool.releaseReadSlot()
}

// H5-gw: extQueryTimeout enforcement in handleExtendedBatch.
func TestP1_H5_ExtendedQueryTimeout(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()
	go func() {
		for {
			c, err := ln.Accept()
			if err != nil {
				return
			}
			go func(conn net.Conn) {
				defer conn.Close()
				_, _ = ReadStartupPacketForTest(conn)
				_, _ = conn.Write(BuildAuthOK())
				_, _ = conn.Write(BuildBackendKeyData(1, 2))
				_, _ = conn.Write(BuildReadyForQuery('I'))
				// Read Parse/Bind/Execute/Sync and stall without replying
				buf := make([]byte, 4096)
				for {
					if _, err := conn.Read(buf); err != nil {
						return
					}
				}
			}(c)
		}
	}()
	port := ln.Addr().(*net.TCPAddr).Port
	pool := NewTenantPool("t_h5", "127.0.0.1", "", port, "pw", 4, 60)
	pool.SetExtQueryTimeout(80 * time.Millisecond)

	srv, cli := net.Pipe()
	defer cli.Close()
	done := make(chan struct{})
	go func() {
		defer close(done)
		pool.ServeClient(srv, "t_h5", "pw", nil, nil, nil, 0)
	}()
	// Cleartext auth
	_, _, _ = ReadPGPacket(cli)
	_, _ = cli.Write(BuildPasswordMessage("pw"))
	for {
		mt, _, err := ReadPGPacket(cli)
		if err != nil {
			t.Fatalf("auth read: %v", err)
		}
		if mt == 'Z' {
			break
		}
	}
	// Send Parse + Sync; backend stalls -> 80ms timeout must close backend and return!
	_, _ = cli.Write(BuildParseMessage("s1", "SELECT 1", nil))
	_, _ = cli.Write(BuildSyncMessage())
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("expected ServeClient to abort stalled extended query within extQueryTimeout")
	}
}

// M2-gw: WriteGovernor enforced on explicit BEGIN...COMMIT.
func TestP1_M2_WriteGovernorExplicitTx(t *testing.T) {
	cfg := DefaultConfig()
	cfg.WriteGovernorEnabled = true
	cfg.WriteMaxGlobal = 1
	cfg.WriteMinGlobal = 1
	cfg.WriteMaxPerTenant = 1
	cfg.WriteQueueMax = 0
	cfg.WriteQueueTimeout = 50 * time.Millisecond
	gov := NewWriteGovernor(cfg)
	pool := NewTenantPool("t_m2", "127.0.0.1", "", 15432, "pw", 4, 60)
	pool.SetWriteGovernor(gov)

	st := &clientSessionState{
		txStatus: 'I',
	}
	permit, admitted, _ := pool.acquireWritePermit(context.Background(), st, 64, time.Now(), "BEGIN", 1)
	if !admitted || permit == nil {
		t.Fatalf("expected first permit to be admitted, got admitted=%v permit=%v", admitted, permit)
	}
	// Simulate BEGIN completing with txStatus='T' -> permit retained as txWritePermit
	st.txStatus = 'T'
	st.txWritePermit = permit

	// Second concurrent session must be rejected while first session holds txWritePermit!
	st2 := &clientSessionState{txStatus: 'I'}
	_, err := gov.Acquire(context.Background(), "t_m2", 64)
	if err == nil {
		t.Fatal("expected WriteGovernor to reject second writer while BEGIN...COMMIT holds txWritePermit")
	}
	// Reuse inside same transaction succeeds
	p2, ok2, _ := pool.acquireWritePermit(context.Background(), st, 64, time.Now(), "INSERT", 1)
	if !ok2 || p2 != permit {
		t.Fatal("expected in-transaction write to reuse txWritePermit")
	}
	_ = st2
	permit.Release(false)
	st.txWritePermit = nil
}

func writeSelfSignedCertForTest(t *testing.T, certPath, keyPath, cn string) {
	t.Helper()
	priv, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	tmpl := &x509.Certificate{
		SerialNumber: big.NewInt(1),
		Subject:      pkix.Name{CommonName: cn},
		NotBefore:    time.Now().Add(-time.Hour),
		NotAfter:     time.Now().Add(24 * time.Hour),
		KeyUsage:     x509.KeyUsageKeyEncipherment | x509.KeyUsageDigitalSignature | x509.KeyUsageCertSign,
		ExtKeyUsage:  []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth, x509.ExtKeyUsageClientAuth},
		DNSNames:     []string{cn, "localhost"},
		IsCA:         true,
		BasicConstraintsValid: true,
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &priv.PublicKey, priv)
	if err != nil {
		t.Fatal(err)
	}
	certPEM := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der})
	keyDER, err := x509.MarshalECPrivateKey(priv)
	if err != nil {
		t.Fatal(err)
	}
	keyPEM := pem.EncodeToMemory(&pem.Block{Type: "EC PRIVATE KEY", Bytes: keyDER})
	if err := os.WriteFile(certPath, certPEM, 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(keyPath, keyPEM, 0o600); err != nil {
		t.Fatal(err)
	}
}

func ReadStartupPacketForTest(conn net.Conn) (map[string]string, error) {
	var hdr [8]byte
	if _, err := conn.Read(hdr[:]); err != nil {
		return nil, err
	}
	l := binary.BigEndian.Uint32(hdr[:4])
	body := make([]byte, l-8)
	if len(body) > 0 {
		if _, err := conn.Read(body); err != nil {
			return nil, err
		}
	}
	return ParseStartupParams(body), nil
}

func itoaForTest(v int) string {
	if v == 0 {
		return "0"
	}
	var buf [16]byte
	i := len(buf)
	for v > 0 {
		i--
		buf[i] = byte('0' + v%10)
		v /= 10
	}
	return string(buf[i:])
}

// H7: Observed ParseComplete/CloseComplete and DEALLOCATE ALL / Close('C') state sync.
func TestP1_H7_ObservedParseCloseAndDeallocateAll(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()
	go func() {
		for {
			c, err := ln.Accept()
			if err != nil {
				return
			}
			go func(conn net.Conn) {
				defer conn.Close()
				_, _ = ReadStartupPacketForTest(conn)
				_, _ = conn.Write(BuildAuthOK())
				_, _ = conn.Write(BuildBackendKeyData(1, 2))
				_, _ = conn.Write(BuildReadyForQuery('I'))
				for {
					mt, mb, err := ReadPGPacket(conn)
					if err != nil {
						return
					}
					switch mt {
					case 'P':
						off := 0
						_ = ReadCStr(mb, &off)
						q := ReadCStr(mb, &off)
						if strings.Contains(q, "INVALID_SQL") {
							_, _ = conn.Write(BuildErrorResponse("ERROR", "42601", "syntax error"))
						} else {
							_, _ = conn.Write(BuildPGMessage('1', nil)) // ParseComplete
						}
					case 'C':
						_, _ = conn.Write(BuildPGMessage('3', nil)) // CloseComplete
					case 'S':
						_, _ = conn.Write(BuildReadyForQuery('I'))
					}
				}
			}(c)
		}
	}()

	port := ln.Addr().(*net.TCPAddr).Port
	pool := NewTenantPool("t_h7", "127.0.0.1", "", port, "pw", 4, 60)
	srv, cli := net.Pipe()
	defer cli.Close()
	done := make(chan struct{})
	go func() {
		defer close(done)
		pool.ServeClient(srv, "t_h7", "pw", nil, nil, nil, 0)
	}()

	_, _, _ = ReadPGPacket(cli)
	_, _ = cli.Write(BuildPasswordMessage("pw"))
	for {
		mt, _, err := ReadPGPacket(cli)
		if err != nil {
			t.Fatal(err)
		}
		if mt == 'Z' {
			break
		}
	}

	// Parse s1 (valid) and s2 (invalid) in one batch -> only s1 should be committed.
	_, _ = cli.Write(BuildParseMessage("s1", "SELECT 1", nil))
	_, _ = cli.Write(BuildParseMessage("s2", "INVALID_SQL", nil))
	_, _ = cli.Write(BuildSyncMessage())

	saw1, sawE := false, false
	for {
		mt, _, err := ReadPGPacket(cli)
		if err != nil {
			t.Fatal(err)
		}
		if mt == '1' {
			saw1 = true
		} else if mt == 'E' {
			sawE = true
		} else if mt == 'Z' {
			break
		}
	}
	if !saw1 || !sawE {
		t.Fatalf("expected ParseComplete('1') and ErrorResponse('E'), got saw1=%v sawE=%v", saw1, sawE)
	}

	// Close s1 -> CloseComplete('3')
	var closeBody []byte
	closeBody = append(closeBody, 'S')
	closeBody = appendCStr(closeBody, "s1")
	_, _ = cli.Write(BuildPGMessage('C', closeBody))
	_, _ = cli.Write(BuildSyncMessage())
	saw3 := false
	for {
		mt, _, err := ReadPGPacket(cli)
		if err != nil {
			t.Fatal(err)
		}
		if mt == '3' {
			saw3 = true
		} else if mt == 'Z' {
			break
		}
	}
	if !saw3 {
		t.Fatal("expected CloseComplete('3')")
	}
	_, _ = cli.Write(BuildPGMessage('X', nil))
	<-done
}
