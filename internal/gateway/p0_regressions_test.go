package gateway

import (
	"context"
	"encoding/binary"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// readPGErrorFields parses a PG ErrorResponse ('E') body into field code -> value.
func readPGErrorFields(body []byte) map[byte]string {
	fields := make(map[byte]string)
	i := 0
	for i < len(body) {
		code := body[i]
		i++
		if code == 0 {
			break
		}
		val := ReadCStr(body, &i)
		fields[code] = val
	}
	return fields
}

// --- (a) C1: Concurrent client disconnect + backend I/O error under -race ---

func TestP0_C1_BackendConnCloseIdempotentAndConcurrent(t *testing.T) {
	c1, c2 := net.Pipe()
	defer c2.Close()

	b := &BackendConn{
		Conn:          c1,
		PreparedStmts: NewPreparedStmtLRU(DefaultBackendPreparedStmtCap),
	}

	var wg sync.WaitGroup
	for i := 0; i < 32; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			b.Close()
			// Reading b.Conn concurrently must never panic or race with Close().
			if b.Conn == nil {
				t.Errorf("b.Conn must not be nilled by Close()")
			}
		}()
	}
	wg.Wait()
}

func TestP0_C1_ConcurrentDisconnectAndBackendIOError(t *testing.T) {
	for iter := 0; iter < 15; iter++ {
		ln, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatalf("listen backend: %v", err)
		}
		port := ln.Addr().(*net.TCPAddr).Port

		var backendAccepted sync.WaitGroup
		backendAccepted.Add(1)
		go func() {
			defer ln.Close()
			c, err := ln.Accept()
			if err != nil {
				backendAccepted.Done()
				return
			}
			defer c.Close()
			_, _, _, _ = readStartupPacket(c)
			_, _ = c.Write(BuildAuthOK())
			_, _ = c.Write(BuildBackendKeyData(100, 200))
			_, _ = c.Write(BuildReadyForQuery('I'))

			// Wait for simple query, then abruptly close backend socket to trigger I/O error.
			_, _, _ = ReadPGPacket(c)
			backendAccepted.Done()
			time.Sleep(5 * time.Millisecond)
			_ = c.Close()
		}()

		pool := NewTenantPool("t_c1", "127.0.0.1", "", port, "secret", 4, 60)

		gwLn, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatalf("listen gw: %v", err)
		}
		var srvWG sync.WaitGroup
		srvWG.Add(1)
		go func() {
			defer srvWG.Done()
			c, err := gwLn.Accept()
			if err != nil {
				return
			}
			defer c.Close()
			_, _, _, _ = readStartupPacket(c)
			pool.ServeClient(c, "app_user", "secret", nil, nil, nil, 0)
		}()

		cli := dialAndStartupClient(t, gwLn.Addr().String(), "t_c1", "app_user")
		if _, err := cli.Write(BuildSimpleQuery("SELECT 1")); err != nil {
			t.Fatalf("write query: %v", err)
		}

		// Concurrently close client socket while backend is about to fail I/O.
		backendAccepted.Wait()
		time.Sleep(5 * time.Millisecond)
		_ = cli.Close()

		srvWG.Wait()
		_ = gwLn.Close()
		pool.Close()
	}
}

// --- (c) C5: Saturated tenant vs healthy tenant global-slot fairness ---

func TestP0_C5_SaturatedTenantDoesNotStarveHealthyTenantGlobalSlots(t *testing.T) {
	pm := NewPoolManager(2, 60) // maxBackends=2 per tenant
	pm.SetAggregateMaxBackends(4)

	satPool := pm.GetOrCreate(TenantRoute{
		TenantID: "t_sat", State: "ACTIVE", Host: "127.0.0.1", Port: 15432, AppPassword: "pw",
	}, nil)
	healthyPool := pm.GetOrCreate(TenantRoute{
		TenantID: "t_healthy", State: "ACTIVE", Host: "127.0.0.1", Port: 15432, AppPassword: "pw",
	}, nil)
	defer pm.CloseAll()

	// Saturate t_sat's 2 per-tenant slots.
	for i := 0; i < 2; i++ {
		if err := satPool.acquireSlot(context.Background()); err != nil {
			t.Fatalf("satPool acquireSlot %d: %v", i, err)
		}
	}
	if got := pm.ActiveWriterBackends(); got != 2 {
		t.Fatalf("expected 2 active global backends, got %d", got)
	}

	// Queue 8 extra callers on saturated t_sat; they must block on per-tenant sem
	// WITHOUT consuming the remaining 2 global slots.
	var queuedWG sync.WaitGroup
	queueCtx, queueCancel := context.WithCancel(context.Background())
	defer queueCancel()
	for i := 0; i < 8; i++ {
		queuedWG.Add(1)
		go func() {
			defer queuedWG.Done()
			_ = satPool.acquireSlot(queueCtx)
		}()
	}

	// Give queued goroutines a moment to enter semCond.Wait().
	time.Sleep(40 * time.Millisecond)
	if got := pm.ActiveWriterBackends(); got != 2 {
		t.Fatalf("queued saturated tenant waiters consumed global slots: got %d, want 2", got)
	}

	// Healthy tenant must still be able to acquire both of its slots immediately.
	hCtx, hCancel := context.WithTimeout(context.Background(), 500*time.Millisecond)
	defer hCancel()
	for i := 0; i < 2; i++ {
		if err := healthyPool.acquireSlot(hCtx); err != nil {
			t.Fatalf("healthyPool starved by saturated tenant (slot %d): %v", i, err)
		}
	}
	if got := pm.ActiveWriterBackends(); got != 4 {
		t.Fatalf("expected 4 active global backends, got %d", got)
	}

	// Verify global-slot failure does not double-release global slots.
	thirdPool := pm.GetOrCreate(TenantRoute{
		TenantID: "t_third", State: "ACTIVE", Host: "127.0.0.1", Port: 15432, AppPassword: "pw",
	}, nil)
	failCtx, failCancel := context.WithTimeout(context.Background(), 30*time.Millisecond)
	defer failCancel()
	if err := thirdPool.acquireSlot(failCtx); err == nil {
		t.Fatalf("expected thirdPool.acquireSlot to fail when global slots full")
	}
	if got := pm.ActiveWriterBackends(); got != 4 {
		t.Fatalf("global slot count corrupted after failed acquire: got %d, want 4", got)
	}
	thirdPool.semMu.Lock()
	thirdActive := thirdPool.activeBackends
	thirdPool.semMu.Unlock()
	if thirdActive != 0 {
		t.Fatalf("expected thirdPool.activeBackends == 0 after rollback, got %d", thirdActive)
	}

	// Cleanup.
	queueCancel()
	queuedWG.Wait()
	healthyPool.releaseSlot()
	healthyPool.releaseSlot()
	satPool.releaseSlot()
	satPool.releaseSlot()
	if got := pm.ActiveWriterBackends(); got != 0 {
		t.Fatalf("expected 0 active global backends after release, got %d", got)
	}
}

// --- (d) C4 & M1: Metrics cardinality cap + unified pre-auth SQLSTATE ---

func TestP0_C4_MetricsCardinalityCapAndRejectionNonInsertion(t *testing.T) {
	reg := NewMetricsRegistry(100, 1, 1)
	reg.SetCardinalityLimits(3, 3, 50*time.Millisecond)

	// 1. Acquire 2 active tenants/users.
	if err := reg.TryAcquireTenantUser("t1", "u1"); err != nil {
		t.Fatalf("t1/u1: %v", err)
	}
	if err := reg.TryAcquireTenantUser("t2", "u2"); err != nil {
		t.Fatalf("t2/u2: %v", err)
	}

	// 2. Rejected connection on t1 (limit=1) with a new user u_rejected must NOT insert u_rejected.
	if err := reg.TryAcquireTenantUser("t1", "u_rejected"); err == nil {
		t.Fatal("expected tenant limit rejection for t1/u_rejected")
	}
	tc, uc := reg.TrackedCounts()
	if tc != 2 || uc != 2 {
		t.Fatalf("rejected connection inserted metrics entry: tenants=%d users=%d, want 2/2", tc, uc)
	}

	// 3. Fill 3rd slot with t3/u3, then release t1/u1 so t1/u1 is idle.
	if err := reg.TryAcquireTenantUser("t3", "u3"); err != nil {
		t.Fatalf("t3/u3: %v", err)
	}
	reg.ReleaseTenantUser("t1", "u1")

	// 4. Adding t4/u4 at capacity=3 must evict idle t1/u1 and stay capped at 3.
	if err := reg.TryAcquireTenantUser("t4", "u4"); err != nil {
		t.Fatalf("t4/u4 should evict idle t1/u1: %v", err)
	}
	tc, uc = reg.TrackedCounts()
	if tc != 3 || uc != 3 {
		t.Fatalf("expected cardinality capped at 3/3, got %d/%d", tc, uc)
	}

	// 5. When all 3 entries are active (none idle), a 4th must be rejected without exceeding cap.
	if err := reg.TryAcquireTenantUser("t5", "u5"); err == nil {
		t.Fatal("expected capacity rejection when all 3 entries are active")
	}
	tc, uc = reg.TrackedCounts()
	if tc != 3 || uc != 3 {
		t.Fatalf("expected cardinality capped at 3/3 after full rejection, got %d/%d", tc, uc)
	}

	// 6. Release t2/u2 and wait past TTL (50ms); ToJSON must evict expired idle entries.
	reg.ReleaseTenantUser("t2", "u2")
	time.Sleep(70 * time.Millisecond)
	_ = reg.ToJSON(nil, "", "")
	tc, uc = reg.TrackedCounts()
	if tc != 2 || uc != 2 {
		t.Fatalf("expected TTL eviction of idle t2/u2 leaving 2/2, got %d/%d", tc, uc)
	}
}

func TestP0_C4_M1_PreAuthFailuresUnifiedAndDoNotPolluteMetrics(t *testing.T) {
	cp := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case strings.Contains(r.URL.Path, "t_missing"):
			w.WriteHeader(http.StatusNotFound)
		case strings.Contains(r.URL.Path, "t_down"):
			w.WriteHeader(http.StatusServiceUnavailable)
		case strings.Contains(r.URL.Path, "t_prov"):
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{"tenant_id":"t_prov","state":"PROVISIONING","host":"127.0.0.1","port":15432,"app_password":"pw"}`))
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer cp.Close()

	cfg := DefaultConfig()
	cfg.ControlPlaneURL = cp.URL
	cfg.PoolMode = true
	cfg.RequireTLS = false
	cfg.AuthTimeoutMS = 2000

	disc, err := NewTenantDiscovery(cfg)
	if err != nil {
		t.Fatalf("NewTenantDiscovery: %v", err)
	}
	pools := NewPoolManager(4, 60)
	defer pools.CloseAll()
	metrics := NewMetricsRegistry(100, 10, 10)
	metrics.SetCardinalityLimits(5, 5, time.Minute)
	creg := NewCancelRegistry()

	sendStartup := func(tenant, user string) (byte, map[byte]string) {
		c1, c2 := net.Pipe()
		defer c1.Close()
		done := make(chan struct{})
		go func() {
			defer close(done)
			metrics.TryAcquireGlobal()
			HandleClientConnection(c2, cfg, nil, disc, pools, metrics, creg)
		}()

		startup := BuildStartupMessage(map[string]string{
			"user":     user,
			"database": tenant,
		})
		if _, err := c1.Write(startup); err != nil {
			t.Fatalf("write startup: %v", err)
		}
		mtype, mbody, err := ReadPGPacket(c1)
		if err != nil {
			t.Fatalf("read response for %s: %v", tenant, err)
		}
		_ = c1.Close()
		<-done
		return mtype, readPGErrorFields(mbody)
	}

	for _, tc := range []struct {
		tenant string
		user   string
	}{
		{"t_missing_1", "app_user"},
		{"t_down_2", "app_user"},
		{"t_prov_3", "app_user"},
		{"t_garbage_4", "app_user"},
		{"t_garbage_5", "app_user"},
		{"t_garbage_6", "app_user"},
		{"t_garbage_7", "app_user"},
	} {
		mtype, fields := sendStartup(tc.tenant, tc.user)
		if mtype != 'E' {
			t.Fatalf("tenant %s: expected ErrorResponse ('E'), got %q", tc.tenant, mtype)
		}
		if fields['C'] != "28000" {
			t.Fatalf("tenant %s: expected unified SQLSTATE 28000, got %q (msg=%q)", tc.tenant, fields['C'], fields['M'])
		}
		if fields['M'] != "authentication failed" {
			t.Fatalf("tenant %s: expected generic 'authentication failed' message, got %q", tc.tenant, fields['M'])
		}
	}

	// Pre-auth failures must NOT insert any tenant/user entries into MetricsRegistry.
	tcCount, ucCount := metrics.TrackedCounts()
	if tcCount != 0 || ucCount != 0 {
		t.Fatalf("pre-auth failures polluted metrics: tenants=%d users=%d, want 0/0", tcCount, ucCount)
	}
}

// --- (e) C6-gw: Parse+Bind+Execute+Flush('H') + disconnect marks backend dirty ---

func TestP0_C6_FlushDisconnectMarksBackendDirty(t *testing.T) {
	var acceptedConns atomic.Int32
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen mock pg: %v", err)
	}
	defer ln.Close()
	port := ln.Addr().(*net.TCPAddr).Port

	go func() {
		for {
			c, err := ln.Accept()
			if err != nil {
				return
			}
			go func(conn net.Conn) {
				defer conn.Close()
				isCancel, _, _, rerr := readStartupPacket(conn)
				if rerr != nil || isCancel {
					return
				}
				acceptedConns.Add(1)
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
						_, _ = conn.Write(BuildPGMessage('1', nil)) // ParseComplete
					case 'B':
						_, _ = conn.Write(BuildPGMessage('2', nil)) // BindComplete
					case 'E':
						_, _ = conn.Write(BuildPGMessage('C', appendCStr(nil, "SELECT 1")))
					case 'S':
						_, _ = conn.Write(BuildReadyForQuery('I'))
					case 'Q':
						_ = mb
						_, _ = conn.Write(BuildPGMessage('C', appendCStr(nil, "OK")))
						_, _ = conn.Write(BuildReadyForQuery('I'))
					}
				}
			}(c)
		}
	}()

	pool := NewTenantPool("t_c6", "127.0.0.1", "", port, "secret", 4, 60)
	defer pool.Close()

	gwLn, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen gw: %v", err)
	}
	defer gwLn.Close()

	go func() {
		for {
			c, err := gwLn.Accept()
			if err != nil {
				return
			}
			go func(conn net.Conn) {
				defer conn.Close()
				_, _, _, _ = readStartupPacket(conn)
				pool.ServeClient(conn, "app_user", "secret", nil, nil, nil, 0)
			}(c)
		}
	}()

	// Client 1 sends Parse + Bind + Execute + Flush ('H'), then disconnects without Sync ('S').
	cli1 := dialAndStartupClient(t, gwLn.Addr().String(), "t_c6", "app_user")
	var batch []byte
	batch = append(batch, BuildParseMessage("s1", "SELECT 1", nil)...)
	// Bind("", "s1", 0, 0, 0)
	var bindBody []byte
	bindBody = appendCStr(bindBody, "")
	bindBody = appendCStr(bindBody, "s1")
	bindBody = append(bindBody, 0, 0, 0, 0, 0, 0)
	batch = append(batch, BuildPGMessage('B', bindBody)...)
	// Execute("", 0)
	var execBody []byte
	execBody = appendCStr(execBody, "")
	execBody = binary.BigEndian.AppendUint32(execBody, 0)
	batch = append(batch, BuildPGMessage('E', execBody)...)
	// Flush ('H')
	batch = append(batch, BuildPGMessage('H', nil)...)

	if _, err := cli1.Write(batch); err != nil {
		t.Fatalf("write flush batch: %v", err)
	}
	// Read ParseComplete ('1'), BindComplete ('2'), CommandComplete ('C').
	for _, want := range []byte{'1', '2', 'C'} {
		mt, _, err := ReadPGPacket(cli1)
		if err != nil {
			t.Fatalf("read %c: %v", want, err)
		}
		if mt != want {
			t.Fatalf("expected %c, got %c", want, mt)
		}
	}
	// Disconnect without Sync ('S').
	_ = cli1.Close()

	// Wait briefly for ServeClient cleanup to complete.
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		pool.semMu.Lock()
		active := pool.activeBackends
		pool.semMu.Unlock()
		if active == 0 {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}

	pool.mu.Lock()
	idleCount := len(pool.idlePool)
	pool.mu.Unlock()
	if idleCount != 0 {
		t.Fatalf("dirty backend after Flush+disconnect was returned to idlePool (len=%d)", idleCount)
	}

	// Client 2 must open a brand new backend connection (acceptedConns == 2).
	cli2 := dialAndStartupClient(t, gwLn.Addr().String(), "t_c6", "app_user")
	defer cli2.Close()
	if _, err := cli2.Write(BuildSimpleQuery("SELECT 2")); err != nil {
		t.Fatalf("cli2 write: %v", err)
	}
	for {
		mt, _, err := ReadPGPacket(cli2)
		if err != nil {
			t.Fatalf("cli2 read: %v", err)
		}
		if mt == 'Z' {
			break
		}
	}
	if got := acceptedConns.Load(); got != 2 {
		t.Fatalf("expected cli2 to dial a fresh backend (acceptedConns=2), got %d", got)
	}
}

// --- (f) C7-gw: SET air.read_watermark = 'off' / DISCARD ALL bypass attempt ---

func TestP0_C7_ClientCannotOverrideReadWatermarkOrBypassViaDiscard(t *testing.T) {
	var reMu sync.Mutex
	var reQueries []string

	reLn, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen mock read engine: %v", err)
	}
	defer reLn.Close()
	rePort := reLn.Addr().(*net.TCPAddr).Port

	go func() {
		for {
			c, err := reLn.Accept()
			if err != nil {
				return
			}
			go func(conn net.Conn) {
				defer conn.Close()
				_, _, _, _ = readStartupPacket(conn)
				_, _ = conn.Write(BuildAuthOK())
				_, _ = conn.Write(BuildBackendKeyData(11, 22))
				_, _ = conn.Write(BuildReadyForQuery('I'))
				for {
					mt, mb, err := ReadPGPacket(conn)
					if err != nil {
						return
					}
					if mt == 'Q' {
						off := 0
						q := ReadCStr(mb, &off)
						reMu.Lock()
						reQueries = append(reQueries, q)
						reMu.Unlock()
						_, _ = conn.Write(BuildPGMessage('C', appendCStr(nil, "OK")))
						_, _ = conn.Write(BuildReadyForQuery('I'))
					}
				}
			}(c)
		}
	}()

	primLn, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen mock primary: %v", err)
	}
	defer primLn.Close()
	primPort := primLn.Addr().(*net.TCPAddr).Port

	go func() {
		for {
			c, err := primLn.Accept()
			if err != nil {
				return
			}
			go func(conn net.Conn) {
				defer conn.Close()
				_, _, _, _ = readStartupPacket(conn)
				_, _ = conn.Write(BuildAuthOK())
				_, _ = conn.Write(BuildBackendKeyData(33, 44))
				_, _ = conn.Write(BuildReadyForQuery('I'))
				for {
					mt, mb, err := ReadPGPacket(conn)
					if err != nil {
						return
					}
					if mt == 'Q' {
						off := 0
						q := ReadCStr(mb, &off)
						if strings.Contains(strings.ToLower(q), "pg_current_wal_lsn") {
							// Send 1xDataRow with LSN 0/1000000
							var row []byte
							row = binary.BigEndian.AppendUint16(row, 1)
							lsn := "0/1000000"
							row = binary.BigEndian.AppendUint32(row, uint32(len(lsn)))
							row = append(row, lsn...)
							_, _ = conn.Write(BuildPGMessage('D', row))
						}
						_, _ = conn.Write(BuildPGMessage('C', appendCStr(nil, "OK")))
						_, _ = conn.Write(BuildReadyForQuery('I'))
					}
				}
			}(c)
		}
	}()

	pool := NewTenantPool("t_c7", "127.0.0.1", "", primPort, "secret", 4, 60)
	pool.SetReadEngineEndpoint("127.0.0.1", "", rePort)
	pool.SetTenantReadAfterWrite(true)
	pool.watermark.ObservePrimaryBaseline(pool.watermark.GenSeq(), 0x1000000)
	defer pool.Close()

	gwLn, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen gw: %v", err)
	}
	defer gwLn.Close()

	go func() {
		for {
			c, err := gwLn.Accept()
			if err != nil {
				return
			}
			go func(conn net.Conn) {
				defer conn.Close()
				_, _, _, _ = readStartupPacket(conn)
				pool.ServeClient(conn, "app_user", "secret", nil, nil, nil, 0)
			}(c)
		}
	}()

	cli := dialAndStartupClient(t, gwLn.Addr().String(), "t_c7", "app_user")
	defer cli.Close()

	sendSimple := func(sql string) (sawErr bool, errFields map[byte]string) {
		if _, err := cli.Write(BuildSimpleQuery(sql)); err != nil {
			t.Fatalf("write %q: %v", sql, err)
		}
		for {
			mt, mb, err := ReadPGPacket(cli)
			if err != nil {
				t.Fatalf("read %q: %v", sql, err)
			}
			if mt == 'E' {
				sawErr = true
				errFields = readPGErrorFields(mb)
			}
			if mt == 'Z' {
				return sawErr, errFields
			}
		}
	}

	// 1. All client attempts to SET/RESET/set_config air.read_watermark must be rejected with 42501.
	for _, bypass := range []string{
		"SET air.read_watermark = 'off'",
		"SET SESSION air.read_watermark = 'off'",
		"SET LOCAL air.read_watermark TO 'off'",
		"SET AIR.READ_WATERMARK = '0'",
		"RESET air.read_watermark",
		"SELECT 1; SET air.read_watermark = 'off'",
		"SELECT set_config('air.read_watermark', 'off', false)",
		`SET /*c*/ "air.read_watermark" = 'off'`,
		"SET -- c\n air.read_watermark = 'off'",
		`RESET "air.read_watermark"`,
		"SELECT pg_catalog.set_config('air.read_watermark', 'off', false)",
	} {
		sawErr, fields := sendSimple(bypass)
		if !sawErr || fields['C'] != "42501" {
			t.Fatalf("expected 42501 rejection for %q, got sawErr=%v fields=%v", bypass, sawErr, fields)
		}
	}

	// 1b. Extended Query Parse + Sync attempts to mutate air.read_watermark must be rejected with 42501.
	for _, extBypass := range []string{
		"SET air.read_watermark = 'off'",
		`SET /*c*/ "air.read_watermark" = 'off'`,
		"SELECT set_config('air.read_watermark', 'off', false)",
	} {
		var pkt []byte
		pkt = append(pkt, BuildParseMessage("s_bypass", extBypass, nil)...)
		pkt = append(pkt, BuildPGMessage('S', nil)...)
		if _, err := cli.Write(pkt); err != nil {
			t.Fatalf("write extended %q: %v", extBypass, err)
		}
		var sawErr bool
		var errFields map[byte]string
		for {
			mt, mb, err := ReadPGPacket(cli)
			if err != nil {
				t.Fatalf("read extended %q: %v", extBypass, err)
			}
			if mt == 'E' {
				sawErr = true
				errFields = readPGErrorFields(mb)
			}
			if mt == 'Z' {
				break
			}
		}
		if !sawErr || errFields['C'] != "42501" {
			t.Fatalf("expected 42501 rejection for extended %q, got sawErr=%v fields=%v", extBypass, sawErr, errFields)
		}
	}

	// 2. Set a legitimate session var, then DISCARD ALL, then run a read query.
	if sawErr, _ := sendSimple("SET search_path = public"); sawErr {
		t.Fatal("SET search_path failed")
	}
	if sawErr, _ := sendSimple("DISCARD ALL"); sawErr {
		t.Fatal("DISCARD ALL failed")
	}
	if sawErr, _ := sendSimple("SELECT 42"); sawErr {
		t.Fatal("SELECT 42 failed")
	}

	// Verify read engine received the gateway-enforced SET air.read_watermark and never 'off'.
	reMu.Lock()
	defer reMu.Unlock()
	sawGatewayWatermark := false
	for _, q := range reQueries {
		if strings.Contains(strings.ToLower(q), "air.read_watermark") {
			if strings.Contains(strings.ToLower(q), "off") {
				t.Fatalf("client-injected watermark reached read engine: %q", q)
			}
			sawGatewayWatermark = true
		}
	}
	if !sawGatewayWatermark {
		t.Fatalf("expected gateway to enforce SET air.read_watermark on read engine, got queries=%v", reQueries)
	}
}
