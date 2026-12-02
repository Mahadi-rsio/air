package gateway

import (
	"context"
	"encoding/binary"
	"fmt"
	"net"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Mahadi-rsio/air/internal/readadapter"
	"github.com/jackc/pgx/v5"
)

func TestTenantWatermarkTracker_UnitInvariants(t *testing.T) {
	cfg := DefaultConfig()
	if cfg.TenantReadAfterWriteEnabled {
		t.Fatalf("expected TenantReadAfterWriteEnabled to default off")
	}
	if !cfg.CanOwnTenantWriteWatermark() {
		t.Fatalf("expected default single-gateway config to own tenant write watermark")
	}
	cfgPeers := LoadConfig([]string{"--tenant-read-after-write"})
	if !cfgPeers.TenantReadAfterWriteEnabled {
		t.Fatalf("expected --tenant-read-after-write to enable flag")
	}
	cfgPeers.GatewayPeers = []string{"peer-2:9093"}
	if cfgPeers.CanOwnTenantWriteWatermark() {
		t.Fatalf("expected multi-gateway peers to disallow single-gateway watermark ownership")
	}
	cfgDirect := LoadConfig([]string{"--tenant-read-after-write", "--direct-writes-allowed"})
	if cfgDirect.CanOwnTenantWriteWatermark() {
		t.Fatalf("expected --direct-writes-allowed to disallow single-gateway watermark ownership")
	}

	wm := newTenantWatermarkTracker("gen-1")
	// Empty/unknown watermark must NOT mean caught up.
	if _, _, ok := wm.ReadRequirement(); ok {
		t.Fatalf("expected unknown watermark to disallow Read Engine routing")
	}

	// Overlapping concurrent writers: A completing must NOT clear B's pending state.
	tokA := wm.BeginWrite()
	tokB := wm.BeginWrite()
	if _, _, ok := wm.ReadRequirement(); ok {
		t.Fatalf("expected pending writes to block Read Engine")
	}
	wm.CompleteCommit(&tokA, 0x02000000)
	if _, _, ok := wm.ReadRequirement(); ok {
		t.Fatalf("expected Writer A completing NOT to clear Writer B's pending state")
	}
	// Rollback of B releases B without advancing watermark.
	wm.AbortWrite(&tokB)
	gen, minLSN, ok := wm.ReadRequirement()
	if !ok || gen != "gen-1" || minLSN != 0x02000000 {
		t.Fatalf("expected gen-1@0x02000000 after B aborted, got gen=%q lsn=%X ok=%v", gen, minLSN, ok)
	}

	// Uncertain commit outcome stays sticky even if another writer commits cleanly.
	tokC := wm.BeginWrite()
	tokD := wm.BeginWrite()
	wm.MarkUncertain(&tokC)
	wm.CompleteCommit(&tokD, 0x03000000)
	if _, _, ok := wm.ReadRequirement(); ok {
		t.Fatalf("expected uncertain state to keep reads on primary even after another commit")
	}

	// Generation change resets state to unknown and ignores stale tokens.
	tokOld := wm.BeginWrite()
	wm.SetGeneration("gen-2")
	snap := wm.Snapshot()
	if snap.Known || snap.Uncertain || snap.PendingWrites != 0 || snap.WatermarkLSN != 0 || snap.Generation != "gen-2" {
		t.Fatalf("unexpected state after generation change: %+v", snap)
	}
	wm.CompleteCommit(&tokOld, 0x09000000)
	if wm.Snapshot().Known || wm.Snapshot().WatermarkLSN != 0 {
		t.Fatalf("stale generation token must not affect new generation")
	}
}

// rawMockPrimary is a lightweight PostgreSQL v3 primary mock for two-session RAW tests.
// It tracks exact primary SELECT/write counts, current value, current WAL LSN,
// explicit transaction state, and supports blocking a specific write via a hook.
type rawMockPrimary struct {
	ln   net.Listener
	port int

	mu             sync.Mutex
	currentVal     string
	currentLSN     uint64
	primarySelects atomic.Int64
	primaryWrites  atomic.Int64
	lsnQueries     atomic.Int64

	// Optional hook invoked when a write containing blockToken executes on primary.
	blockMu      sync.Mutex
	blockToken   string
	blockEntered chan struct{}
	blockRelease chan struct{}
}

func newRAWMockPrimary(t *testing.T, initialVal string, initialLSN uint64) *rawMockPrimary {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen mock primary: %v", err)
	}
	mp := &rawMockPrimary{
		ln:         ln,
		port:       ln.Addr().(*net.TCPAddr).Port,
		currentVal: initialVal,
		currentLSN: initialLSN,
	}
	go mp.acceptLoop()
	t.Cleanup(func() { _ = ln.Close() })
	return mp
}

func (mp *rawMockPrimary) setBlockOnWrite(token string) (entered chan struct{}, release chan struct{}) {
	entered = make(chan struct{}, 4)
	release = make(chan struct{})
	mp.blockMu.Lock()
	mp.blockToken = token
	mp.blockEntered = entered
	mp.blockRelease = release
	mp.blockMu.Unlock()
	return entered, release
}

func (mp *rawMockPrimary) clearBlockOnWrite() {
	mp.blockMu.Lock()
	mp.blockToken = ""
	mp.blockEntered = nil
	mp.blockRelease = nil
	mp.blockMu.Unlock()
}

func (mp *rawMockPrimary) maybeBlock(sql string) {
	mp.blockMu.Lock()
	tok := mp.blockToken
	entered := mp.blockEntered
	release := mp.blockRelease
	mp.blockMu.Unlock()
	if tok != "" && strings.Contains(sql, tok) {
		select {
		case entered <- struct{}{}:
		default:
		}
		<-release
	}
}

func (mp *rawMockPrimary) currentLSNStr() string {
	mp.mu.Lock()
	lsn := mp.currentLSN
	mp.mu.Unlock()
	return formatPGLSN(lsn)
}

func (mp *rawMockPrimary) getVal() string {
	mp.mu.Lock()
	v := mp.currentVal
	mp.mu.Unlock()
	return v
}

func (mp *rawMockPrimary) applyWriteValue(sql string) (string, uint64) {
	// Extract single-quoted string literal (e.g. UPDATE kv SET val = 'v2' ...)
	newVal := ""
	if i := strings.IndexByte(sql, '\''); i >= 0 {
		if j := strings.IndexByte(sql[i+1:], '\''); j >= 0 {
			newVal = sql[i+1 : i+1+j]
		}
	}
	mp.mu.Lock()
	if newVal != "" {
		mp.currentVal = newVal
	}
	mp.currentLSN += 0x01000000
	lsn := mp.currentLSN
	mp.mu.Unlock()
	mp.primaryWrites.Add(1)
	return newVal, lsn
}

func (mp *rawMockPrimary) acceptLoop() {
	for {
		c, err := mp.ln.Accept()
		if err != nil {
			return
		}
		go mp.serveConn(c)
	}
}

func writeSingleTextRow(conn net.Conn, colName, val string) {
	var td []byte
	td = appendBE16(td, 1)
	td = appendCStr(td, colName)
	td = appendBE32(td, 0)
	td = appendBE16(td, 0)
	td = appendBE32(td, 25) // TEXT OID
	td = appendBE16(td, 0xFFFF)
	td = appendBE32(td, 0xFFFFFFFF)
	td = appendBE16(td, 0)
	_, _ = conn.Write(BuildPGMessage('T', td))

	vb := []byte(val)
	var dr []byte
	dr = appendBE16(dr, 1)
	dr = appendBE32(dr, uint32(len(vb)))
	dr = append(dr, vb...)
	_, _ = conn.Write(BuildPGMessage('D', dr))
	_, _ = conn.Write(BuildPGMessage('C', appendCStr(nil, "SELECT 1")))
}

func (mp *rawMockPrimary) serveConn(conn net.Conn) {
	defer conn.Close()
	var lenBuf [4]byte
	if _, err := conn.Read(lenBuf[:]); err != nil {
		return
	}
	mlen := int(binary.BigEndian.Uint32(lenBuf[:]))
	if mlen > 4 {
		_, _ = conn.Read(make([]byte, mlen-4))
	}
	_, _ = conn.Write(BuildAuthOK())
	_, _ = conn.Write(BuildBackendKeyData(1001, 2002))
	_, _ = conn.Write(BuildReadyForQuery('I'))

	txStatus := byte('I')
	var pendingTxWriteSQL string
	stmts := make(map[string]string)
	portals := make(map[string]string)

	execSQL := func(sql string, sendRowDesc bool) {
		trimmed := strings.TrimSpace(sql)
		upper := strings.ToUpper(trimmed)
		switch {
		case trimmed == "":
			_, _ = conn.Write(BuildPGMessage('I', nil))
		case strings.HasPrefix(upper, "DISCARD"):
			clear(stmts)
			clear(portals)
			_, _ = conn.Write(BuildPGMessage('C', appendCStr(nil, "DISCARD ALL")))
		case strings.HasPrefix(upper, "BEGIN"):
			txStatus = 'T'
			pendingTxWriteSQL = ""
			_, _ = conn.Write(BuildPGMessage('C', appendCStr(nil, "BEGIN")))
		case strings.HasPrefix(upper, "ROLLBACK"):
			txStatus = 'I'
			pendingTxWriteSQL = ""
			_, _ = conn.Write(BuildPGMessage('C', appendCStr(nil, "ROLLBACK")))
		case strings.HasPrefix(upper, "COMMIT"):
			mp.maybeBlock(trimmed)
			if pendingTxWriteSQL != "" {
				mp.applyWriteValue(pendingTxWriteSQL)
				pendingTxWriteSQL = ""
			}
			txStatus = 'I'
			_, _ = conn.Write(BuildPGMessage('C', appendCStr(nil, "COMMIT")))
		case strings.Contains(upper, "PG_CURRENT_WAL_LSN"):
			mp.lsnQueries.Add(1)
			writeSingleTextRow(conn, "pg_current_wal_lsn", mp.currentLSNStr())
		case strings.HasPrefix(upper, "SELECT"):
			mp.primarySelects.Add(1)
			val := mp.getVal()
			if sendRowDesc {
				writeSingleTextRow(conn, "val", val)
			} else {
				vb := []byte(val)
				var dr []byte
				dr = appendBE16(dr, 1)
				dr = appendBE32(dr, uint32(len(vb)))
				dr = append(dr, vb...)
				_, _ = conn.Write(BuildPGMessage('D', dr))
				_, _ = conn.Write(BuildPGMessage('C', appendCStr(nil, "SELECT 1")))
			}
		default:
			mp.maybeBlock(trimmed)
			if txStatus == 'T' {
				pendingTxWriteSQL = trimmed
			} else {
				mp.applyWriteValue(trimmed)
			}
			_, _ = conn.Write(BuildPGMessage('C', appendCStr(nil, "UPDATE 1")))
		}
	}

	for {
		mtype, body, err := ReadPGPacket(conn)
		if err != nil || mtype == 'X' {
			return
		}
		switch mtype {
		case 'Q':
			q := ReadCStr(body, new(int))
			execSQL(q, true)
			_, _ = conn.Write(BuildReadyForQuery(txStatus))
		case 'P':
			off := 0
			sname := ReadCStr(body, &off)
			q := ReadCStr(body, &off)
			stmts[sname] = q
			_, _ = conn.Write(BuildPGMessage('1', nil))
		case 'B':
			off := 0
			pname := ReadCStr(body, &off)
			sname := ReadCStr(body, &off)
			portals[pname] = stmts[sname]
			_, _ = conn.Write(BuildPGMessage('2', nil))
		case 'D':
			if len(body) > 0 && body[0] == 'S' {
				// ParameterDescription (1 TEXT param) + RowDescription
				off := 1
				sname := ReadCStr(body, &off)
				q := stmts[sname]
				var pd []byte
				if strings.Contains(q, "$1") {
					pd = appendBE16(pd, 1)
					pd = appendBE32(pd, 23) // INT4 OID
				} else {
					pd = appendBE16(pd, 0)
				}
				_, _ = conn.Write(BuildPGMessage('t', pd))
				if strings.HasPrefix(strings.ToUpper(strings.TrimSpace(q)), "SELECT") {
					var td []byte
					td = appendBE16(td, 1)
					td = appendCStr(td, "val")
					td = appendBE32(td, 0)
					td = appendBE16(td, 0)
					td = appendBE32(td, 25)
					td = appendBE16(td, 0xFFFF)
					td = appendBE32(td, 0xFFFFFFFF)
					td = appendBE16(td, 0)
					_, _ = conn.Write(BuildPGMessage('T', td))
				} else {
					_, _ = conn.Write(BuildPGMessage('n', nil))
				}
			} else {
				off := 1
				pname := ReadCStr(body, &off)
				q := portals[pname]
				if strings.HasPrefix(strings.ToUpper(strings.TrimSpace(q)), "SELECT") {
					var td []byte
					td = appendBE16(td, 1)
					td = appendCStr(td, "val")
					td = appendBE32(td, 0)
					td = appendBE16(td, 0)
					td = appendBE32(td, 25)
					td = appendBE16(td, 0xFFFF)
					td = appendBE32(td, 0xFFFFFFFF)
					td = appendBE16(td, 0)
					_, _ = conn.Write(BuildPGMessage('T', td))
				} else {
					_, _ = conn.Write(BuildPGMessage('n', nil))
				}
			}
		case 'E':
			off := 0
			pname := ReadCStr(body, &off)
			execSQL(portals[pname], false)
		case 'C':
			_, _ = conn.Write(BuildPGMessage('3', nil))
		case 'S':
			_, _ = conn.Write(BuildReadyForQuery(txStatus))
		case 'H':
			// Flushed inline
		}
	}
}

type rawTestHarness struct {
	tenantID string
	primary  *rawMockPrimary
	readSrv  *readadapter.SQLiteReadServer
	pools    *PoolManager
	pool     *TenantPool
	gwAddr   string
}

func newRAWTestHarness(t *testing.T, rawEnabled bool, gen string) *rawTestHarness {
	t.Helper()
	const tenantID = "t_raw_test"

	readSrv, err := readadapter.NewSQLiteReadServer(readadapter.SQLiteServerConfig{
		ListenHost: "127.0.0.1",
		PGPort:     0,
		DataDir:    t.TempDir(),
	})
	if err != nil {
		t.Fatalf("NewSQLiteReadServer: %v", err)
	}
	if err := readSrv.Start(); err != nil {
		t.Fatalf("readSrv.Start: %v", err)
	}
	t.Cleanup(func() { _ = readSrv.Stop() })

	if err := readSrv.EnsureTenantDB(tenantID); err != nil {
		t.Fatalf("EnsureTenantDB: %v", err)
	}
	if gen != "" {
		if err := readSrv.SetTenantGeneration(tenantID, gen); err != nil {
			t.Fatalf("SetTenantGeneration: %v", err)
		}
	}
	if err := readSrv.ExecInternal(tenantID, `
		CREATE TABLE kv (id INT4 PRIMARY KEY, val TEXT);
		INSERT INTO kv VALUES (1, 'v1');
	`, 0x01000000); err != nil {
		t.Fatalf("ExecInternal seed: %v", err)
	}

	primary := newRAWMockPrimary(t, "v1", 0x01000000)

	pools := NewPoolManager(8, 60)
	pools.SetLazyLSN(true)
	pools.SetTenantReadAfterWrite(rawEnabled)
	pools.SetReadEngineEndpoint("127.0.0.1", "", readSrv.Port())
	t.Cleanup(pools.CloseAll)

	pool := pools.GetOrCreate(TenantRoute{
		TenantID:    tenantID,
		State:       "ACTIVE",
		Host:        "127.0.0.1",
		Port:        primary.port,
		AppPassword: "secret",
		Generation:  gen,
	}, nil)

	gwLn, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen gateway: %v", err)
	}
	t.Cleanup(func() { _ = gwLn.Close() })

	reg := NewMetricsRegistry(32, 32, 32)
	creg := NewCancelRegistry()
	go func() {
		for {
			c, err := gwLn.Accept()
			if err != nil {
				return
			}
			go func(conn net.Conn) {
				defer conn.Close()
				var lenBuf [4]byte
				if _, err := conn.Read(lenBuf[:]); err != nil {
					return
				}
				mlen := int(binary.BigEndian.Uint32(lenBuf[:]))
				if mlen > 4 {
					body := make([]byte, mlen-4)
					if _, err := conn.Read(body); err != nil {
						return
					}
				}
				pool.ServeClient(conn, "app_user", "secret", nil, reg, creg, 0)
			}(c)
		}
	}()

	return &rawTestHarness{
		tenantID: tenantID,
		primary:  primary,
		readSrv:  readSrv,
		pools:    pools,
		pool:     pool,
		gwAddr:   gwLn.Addr().String(),
	}
}

func (h *rawTestHarness) connect(t *testing.T) *pgx.Conn {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	dsn := fmt.Sprintf("postgres://app_user:secret@%s/%s?sslmode=disable", h.gwAddr, h.tenantID)
	conn, err := pgx.Connect(ctx, dsn)
	if err != nil {
		t.Fatalf("pgx.Connect: %v", err)
	}
	t.Cleanup(func() { _ = conn.Close(context.Background()) })
	return conn
}

func TestTenantRAW_TwoSessionSimpleAndExtended(t *testing.T) {
	h := newRAWTestHarness(t, true, "gen-1")
	ctx := context.Background()

	sessA := h.connect(t)
	sessB := h.connect(t)

	// --- Simple Query Path ---
	// 1. Session A commits a write via Simple Query protocol. Primary advances LSN to 0/02000000.
	if _, err := sessA.Exec(ctx, "UPDATE kv SET val = 'v2-simple' WHERE id = 1", pgx.QueryExecModeSimpleProtocol); err != nil {
		t.Fatalf("sessA simple UPDATE: %v", err)
	}
	if wm := h.pool.WatermarkSnapshot(); !wm.Known || wm.WatermarkLSN != 0x02000000 || wm.PendingWrites != 0 {
		t.Fatalf("expected published watermark 0/02000000 before client success, got %+v", wm)
	}

	// 2. While Read Engine is still at 0/01000000, Session B issues SELECT (Simple Query).
	// Must route to Primary and return 'v2-simple'.
	priBefore := h.primary.primarySelects.Load()
	reBefore, _ := h.readSrv.Stats()
	var got string
	if err := sessB.QueryRow(ctx, "SELECT val FROM kv WHERE id = 1", pgx.QueryExecModeSimpleProtocol).Scan(&got); err != nil {
		t.Fatalf("sessB simple SELECT while behind: %v", err)
	}
	if got != "v2-simple" {
		t.Fatalf("expected 'v2-simple' from primary, got %q", got)
	}
	if h.primary.primarySelects.Load() != priBefore+1 {
		t.Fatalf("expected primary to serve stale read (primarySelects before=%d after=%d)", priBefore, h.primary.primarySelects.Load())
	}
	if reAfter, _ := h.readSrv.Stats(); reAfter != reBefore {
		t.Fatalf("expected Read Engine NOT to serve stale read (reBefore=%d reAfter=%d)", reBefore, reAfter)
	}
	if h.pool.Snapshot().ReadBreakerOpen {
		t.Fatalf("snapshot-behind fallback must NOT trip read engine circuit breaker")
	}

	// 3. Let Read Engine catch up to 0/02000000 with the new value.
	if err := h.readSrv.ExecInternal(h.tenantID, "UPDATE kv SET val = 'v2-simple' WHERE id = 1", 0x02000000); err != nil {
		t.Fatalf("readSrv catch-up: %v", err)
	}

	// 4. Next eligible SELECT from Session B must be served by Read Engine.
	priBefore = h.primary.primarySelects.Load()
	reBefore, _ = h.readSrv.Stats()
	if err := sessB.QueryRow(ctx, "SELECT val FROM kv WHERE id = 1", pgx.QueryExecModeSimpleProtocol).Scan(&got); err != nil {
		t.Fatalf("sessB simple SELECT after catch-up: %v", err)
	}
	if got != "v2-simple" {
		t.Fatalf("expected 'v2-simple' from Read Engine, got %q", got)
	}
	if h.primary.primarySelects.Load() != priBefore {
		t.Fatalf("expected primary NOT to serve caught-up read")
	}
	if reAfter, _ := h.readSrv.Stats(); reAfter <= reBefore {
		t.Fatalf("expected Read Engine to serve caught-up read (reBefore=%d reAfter=%d)", reBefore, reAfter)
	}

	// --- Extended / Prepared Query Path ---
	// 5. Session A commits a write via Extended Query protocol. Primary advances LSN to 0/03000000.
	if _, err := sessA.Exec(ctx, "UPDATE kv SET val = 'v3-extended' WHERE id = 1", pgx.QueryExecModeExec); err != nil {
		t.Fatalf("sessA extended UPDATE: %v", err)
	}
	if wm := h.pool.WatermarkSnapshot(); !wm.Known || wm.WatermarkLSN != 0x03000000 || wm.PendingWrites != 0 {
		t.Fatalf("expected published watermark 0/03000000, got %+v", wm)
	}

	// 6. While Read Engine is still at 0/02000000, Session B issues parameterized SELECT (Extended).
	priBefore = h.primary.primarySelects.Load()
	reBefore, _ = h.readSrv.Stats()
	if err := sessB.QueryRow(ctx, "SELECT val FROM kv WHERE id = $1", 1).Scan(&got); err != nil {
		t.Fatalf("sessB extended SELECT while behind: %v", err)
	}
	if got != "v3-extended" {
		t.Fatalf("expected 'v3-extended' from primary, got %q", got)
	}
	if h.primary.primarySelects.Load() != priBefore+1 {
		t.Fatalf("expected primary to serve stale extended read")
	}
	if reAfter, _ := h.readSrv.Stats(); reAfter != reBefore {
		t.Fatalf("expected Read Engine NOT to serve stale extended read")
	}

	// 7. Let Read Engine catch up to 0/03000000.
	if err := h.readSrv.ExecInternal(h.tenantID, "UPDATE kv SET val = 'v3-extended' WHERE id = 1", 0x03000000); err != nil {
		t.Fatalf("readSrv catch-up v3: %v", err)
	}

	// 8. Next parameterized SELECT from Session B must be served by Read Engine.
	priBefore = h.primary.primarySelects.Load()
	reBefore, _ = h.readSrv.Stats()
	if err := sessB.QueryRow(ctx, "SELECT val FROM kv WHERE id = $1", 1).Scan(&got); err != nil {
		t.Fatalf("sessB extended SELECT after catch-up: %v", err)
	}
	if got != "v3-extended" {
		t.Fatalf("expected 'v3-extended' from Read Engine, got %q", got)
	}
	if h.primary.primarySelects.Load() != priBefore {
		t.Fatalf("expected primary NOT to serve caught-up extended read")
	}
	if reAfter, _ := h.readSrv.Stats(); reAfter <= reBefore {
		t.Fatalf("expected Read Engine to serve caught-up extended read")
	}
}

func TestTenantRAW_ExplicitTxCommitAndRollback(t *testing.T) {
	h := newRAWTestHarness(t, true, "gen-1")
	ctx := context.Background()

	sessA := h.connect(t)
	sessB := h.connect(t)

	// Seed baseline via first read (unknown watermark -> primary -> seeds 0/01000000).
	var got string
	if err := sessB.QueryRow(ctx, "SELECT val FROM kv WHERE id = 1", pgx.QueryExecModeSimpleProtocol).Scan(&got); err != nil || got != "v1" {
		t.Fatalf("initial baseline read: val=%q err=%v", got, err)
	}

	// Explicit transaction with ROLLBACK must NOT advance watermark or block Session B from Read Engine.
	if _, err := sessA.Exec(ctx, "BEGIN", pgx.QueryExecModeSimpleProtocol); err != nil {
		t.Fatalf("BEGIN: %v", err)
	}
	if _, err := sessA.Exec(ctx, "UPDATE kv SET val = 'rolled-back' WHERE id = 1", pgx.QueryExecModeSimpleProtocol); err != nil {
		t.Fatalf("UPDATE in tx: %v", err)
	}
	if _, err := sessA.Exec(ctx, "ROLLBACK", pgx.QueryExecModeSimpleProtocol); err != nil {
		t.Fatalf("ROLLBACK: %v", err)
	}

	priBefore := h.primary.primarySelects.Load()
	reBefore, _ := h.readSrv.Stats()
	if err := sessB.QueryRow(ctx, "SELECT val FROM kv WHERE id = 1", pgx.QueryExecModeSimpleProtocol).Scan(&got); err != nil || got != "v1" {
		t.Fatalf("sessB after rollback: val=%q err=%v", got, err)
	}
	if h.primary.primarySelects.Load() != priBefore || func() uint64 { a, _ := h.readSrv.Stats(); return a }() <= reBefore {
		t.Fatalf("expected Read Engine to serve read after rolled-back tx")
	}

	// Explicit transaction with COMMIT must advance watermark and force primary until Read Engine catches up.
	if _, err := sessA.Exec(ctx, "BEGIN", pgx.QueryExecModeSimpleProtocol); err != nil {
		t.Fatalf("BEGIN 2: %v", err)
	}
	if _, err := sessA.Exec(ctx, "UPDATE kv SET val = 'tx-committed' WHERE id = 1", pgx.QueryExecModeSimpleProtocol); err != nil {
		t.Fatalf("UPDATE in tx 2: %v", err)
	}
	if _, err := sessA.Exec(ctx, "COMMIT", pgx.QueryExecModeSimpleProtocol); err != nil {
		t.Fatalf("COMMIT: %v", err)
	}

	priBefore = h.primary.primarySelects.Load()
	if err := sessB.QueryRow(ctx, "SELECT val FROM kv WHERE id = 1", pgx.QueryExecModeSimpleProtocol).Scan(&got); err != nil || got != "tx-committed" {
		t.Fatalf("expected 'tx-committed' from primary after COMMIT, got %q err=%v", got, err)
	}
	if h.primary.primarySelects.Load() != priBefore+1 {
		t.Fatalf("expected primary to serve read after COMMIT while Read Engine behind")
	}
}

func TestTenantRAW_OverlappingWriters(t *testing.T) {
	h := newRAWTestHarness(t, true, "gen-1")
	ctx := context.Background()

	sessA := h.connect(t)
	sessB := h.connect(t)
	sessC := h.connect(t)

	// Block Writer A on primary.
	entered, release := h.primary.setBlockOnWrite("writer-a")
	defer h.primary.clearBlockOnWrite()

	doneA := make(chan error, 1)
	go func() {
		_, err := sessA.Exec(ctx, "UPDATE kv SET val = 'writer-a' WHERE id = 1", pgx.QueryExecModeSimpleProtocol)
		doneA <- err
	}()
	<-entered

	// Writer B commits while Writer A is still pending.
	if _, err := sessB.Exec(ctx, "UPDATE kv SET val = 'writer-b' WHERE id = 1", pgx.QueryExecModeSimpleProtocol); err != nil {
		t.Fatalf("sessB write: %v", err)
	}
	// Even if Read Engine catches up to Writer B's LSN (0/02000000), Writer A is still pending!
	if err := h.readSrv.ExecInternal(h.tenantID, "UPDATE kv SET val = 'writer-b' WHERE id = 1", 0x02000000); err != nil {
		t.Fatalf("readSrv catch-up writer-b: %v", err)
	}

	priBefore := h.primary.primarySelects.Load()
	reBefore, _ := h.readSrv.Stats()
	var got string
	if err := sessC.QueryRow(ctx, "SELECT val FROM kv WHERE id = 1", pgx.QueryExecModeSimpleProtocol).Scan(&got); err != nil {
		t.Fatalf("sessC SELECT during pending writer A: %v", err)
	}
	if h.primary.primarySelects.Load() != priBefore+1 {
		t.Fatalf("expected primary while Writer A is still pending")
	}
	if reAfter, _ := h.readSrv.Stats(); reAfter != reBefore {
		t.Fatalf("expected Read Engine NOT to serve read while Writer A is pending")
	}

	// Release Writer A -> commits at 0/03000000.
	close(release)
	if err := <-doneA; err != nil {
		t.Fatalf("writer A error: %v", err)
	}
	if err := h.readSrv.ExecInternal(h.tenantID, "UPDATE kv SET val = 'writer-a' WHERE id = 1", 0x03000000); err != nil {
		t.Fatalf("readSrv catch-up writer-a: %v", err)
	}

	priBefore = h.primary.primarySelects.Load()
	reBefore, _ = h.readSrv.Stats()
	if err := sessC.QueryRow(ctx, "SELECT val FROM kv WHERE id = 1", pgx.QueryExecModeSimpleProtocol).Scan(&got); err != nil || got != "writer-a" {
		t.Fatalf("sessC after both writers caught up: val=%q err=%v", got, err)
	}
	if h.primary.primarySelects.Load() != priBefore {
		t.Fatalf("expected primary NOT to serve read after all writers caught up")
	}
	if reAfter, _ := h.readSrv.Stats(); reAfter <= reBefore {
		t.Fatalf("expected Read Engine to serve read after all writers caught up")
	}
}

func TestTenantRAW_UncertainCommitOnDisconnect(t *testing.T) {
	h := newRAWTestHarness(t, true, "gen-1")
	ctx := context.Background()

	sessA := h.connect(t)
	sessB := h.connect(t)
	sessC := h.connect(t)

	entered, release := h.primary.setBlockOnWrite("disconnect-mid-write")
	defer func() {
		h.primary.clearBlockOnWrite()
		select {
		case <-release:
		default:
			close(release)
		}
	}()

	doneA := make(chan error, 1)
	go func() {
		_, err := sessA.Exec(ctx, "UPDATE kv SET val = 'disconnect-mid-write' WHERE id = 1", pgx.QueryExecModeSimpleProtocol)
		doneA <- err
	}()
	<-entered

	// Force-close Session A's TCP connection while its write is in flight on primary.
	_ = sessA.PgConn().Conn().Close()
	<-doneA

	// Wait briefly for gateway's disconnect handler to mark watermark uncertain.
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if h.pool.WatermarkSnapshot().Uncertain {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	if !h.pool.WatermarkSnapshot().Uncertain {
		t.Fatalf("expected watermark to become Uncertain after mid-write client disconnect, got %+v", h.pool.WatermarkSnapshot())
	}

	// Another writer committing cleanly must NOT clear Uncertain.
	close(release)
	if _, err := sessB.Exec(ctx, "UPDATE kv SET val = 'after-uncertain' WHERE id = 1", pgx.QueryExecModeSimpleProtocol); err != nil {
		t.Fatalf("sessB write: %v", err)
	}
	if !h.pool.WatermarkSnapshot().Uncertain {
		t.Fatalf("subsequent commit must NOT clear Uncertain state")
	}
	if err := h.readSrv.ExecInternal(h.tenantID, "UPDATE kv SET val = 'after-uncertain' WHERE id = 1", 0x05000000); err != nil {
		t.Fatalf("readSrv catch-up: %v", err)
	}

	priBefore := h.primary.primarySelects.Load()
	reBefore, _ := h.readSrv.Stats()
	var got string
	if err := sessC.QueryRow(ctx, "SELECT val FROM kv WHERE id = 1", pgx.QueryExecModeSimpleProtocol).Scan(&got); err != nil {
		t.Fatalf("sessC SELECT while uncertain: %v", err)
	}
	if h.primary.primarySelects.Load() != priBefore+1 {
		t.Fatalf("expected primary to serve read while commit outcome is uncertain")
	}
	if reAfter, _ := h.readSrv.Stats(); reAfter != reBefore {
		t.Fatalf("expected Read Engine NOT to serve read while commit outcome is uncertain")
	}
}

func TestTenantRAW_GenerationChangeAndUnknownWatermark(t *testing.T) {
	h := newRAWTestHarness(t, true, "gen-1")
	ctx := context.Background()

	sessB := h.connect(t)

	// 1. Fresh gateway has unknown watermark -> first read MUST go to primary (NOT Read Engine).
	priBefore := h.primary.primarySelects.Load()
	reBefore, _ := h.readSrv.Stats()
	var got string
	if err := sessB.QueryRow(ctx, "SELECT val FROM kv WHERE id = 1", pgx.QueryExecModeSimpleProtocol).Scan(&got); err != nil || got != "v1" {
		t.Fatalf("first read with unknown watermark: val=%q err=%v", got, err)
	}
	if h.primary.primarySelects.Load() != priBefore+1 {
		t.Fatalf("expected first read after startup (unknown watermark) to route to primary")
	}
	if reAfter, _ := h.readSrv.Stats(); reAfter != reBefore {
		t.Fatalf("expected Read Engine NOT to serve read when watermark is unknown")
	}

	// Baseline is now seeded at gen-1@0/01000000 -> second read routes to Read Engine.
	priBefore = h.primary.primarySelects.Load()
	reBefore, _ = h.readSrv.Stats()
	if err := sessB.QueryRow(ctx, "SELECT val FROM kv WHERE id = 1", pgx.QueryExecModeSimpleProtocol).Scan(&got); err != nil || got != "v1" {
		t.Fatalf("second read after baseline seeded: val=%q err=%v", got, err)
	}
	if h.primary.primarySelects.Load() != priBefore || func() uint64 { a, _ := h.readSrv.Stats(); return a }() <= reBefore {
		t.Fatalf("expected Read Engine to serve read after baseline seeded on gen-1")
	}

	// 2. Generation change resets watermark to unknown.
	h.pool.SetGeneration("gen-2")
	priBefore = h.primary.primarySelects.Load()
	reBefore, _ = h.readSrv.Stats()
	if err := sessB.QueryRow(ctx, "SELECT val FROM kv WHERE id = 1", pgx.QueryExecModeSimpleProtocol).Scan(&got); err != nil {
		t.Fatalf("read after gen-2 switch: %v", err)
	}
	if h.primary.primarySelects.Load() != priBefore+1 {
		t.Fatalf("expected primary immediately after generation change")
	}

	// Even after gen-2 baseline is seeded, Read Engine is still on gen-1 -> MUST fall back to primary!
	priBefore = h.primary.primarySelects.Load()
	reBefore, _ = h.readSrv.Stats()
	if err := sessB.QueryRow(ctx, "SELECT val FROM kv WHERE id = 1", pgx.QueryExecModeSimpleProtocol).Scan(&got); err != nil {
		t.Fatalf("read while Read Engine still on gen-1: %v", err)
	}
	if h.primary.primarySelects.Load() != priBefore+1 {
		t.Fatalf("expected primary while Read Engine generation mismatches gen-2")
	}
	if reAfter, _ := h.readSrv.Stats(); reAfter != reBefore {
		t.Fatalf("expected Read Engine on gen-1 NOT to serve gen-2 read")
	}

	// Once Read Engine switches to gen-2 at >= baseline LSN, reads route to Read Engine again.
	if err := h.readSrv.SetTenantGeneration(h.tenantID, "gen-2"); err != nil {
		t.Fatalf("readSrv SetTenantGeneration gen-2: %v", err)
	}
	priBefore = h.primary.primarySelects.Load()
	reBefore, _ = h.readSrv.Stats()
	if err := sessB.QueryRow(ctx, "SELECT val FROM kv WHERE id = 1", pgx.QueryExecModeSimpleProtocol).Scan(&got); err != nil {
		t.Fatalf("read after Read Engine switched to gen-2: %v", err)
	}
	if h.primary.primarySelects.Load() != priBefore || func() uint64 { a, _ := h.readSrv.Stats(); return a }() <= reBefore {
		t.Fatalf("expected Read Engine to serve read after catching up to gen-2")
	}
}

func TestTenantRAW_MultiGatewayAndDirectWriteGuard(t *testing.T) {
	h := newRAWTestHarness(t, true, "gen-1")
	ctx := context.Background()

	sessA := h.connect(t)
	sessB := h.connect(t)

	// Commit and catch up Read Engine.
	if _, err := sessA.Exec(ctx, "UPDATE kv SET val = 'v2' WHERE id = 1", pgx.QueryExecModeSimpleProtocol); err != nil {
		t.Fatalf("sessA write: %v", err)
	}
	if err := h.readSrv.ExecInternal(h.tenantID, "UPDATE kv SET val = 'v2' WHERE id = 1", 0x02000000); err != nil {
		t.Fatalf("readSrv catch-up: %v", err)
	}

	// Simulate multi-Gateway deployment (peerCount > 1): strict reads must stay on primary.
	h.pools.SetPeerCount(2)
	priBefore := h.primary.primarySelects.Load()
	reBefore, _ := h.readSrv.Stats()
	var got string
	if err := sessB.QueryRow(ctx, "SELECT val FROM kv WHERE id = 1", pgx.QueryExecModeSimpleProtocol).Scan(&got); err != nil || got != "v2" {
		t.Fatalf("sessB under multi-gateway: val=%q err=%v", got, err)
	}
	if h.primary.primarySelects.Load() != priBefore+1 {
		t.Fatalf("expected strict read to stay on primary in multi-gateway deployment")
	}
	if reAfter, _ := h.readSrv.Stats(); reAfter != reBefore {
		t.Fatalf("expected Read Engine NOT to serve strict read in multi-gateway deployment")
	}

	// Simulate single-Gateway but direct writes allowed: strict reads must stay on primary.
	h.pools.SetPeerCount(1)
	h.pools.SetSingleGatewayWriteOwnership(false)
	priBefore = h.primary.primarySelects.Load()
	if err := sessB.QueryRow(ctx, "SELECT val FROM kv WHERE id = 1", pgx.QueryExecModeSimpleProtocol).Scan(&got); err != nil || got != "v2" {
		t.Fatalf("sessB under direct-write deployment: val=%q err=%v", got, err)
	}
	if h.primary.primarySelects.Load() != priBefore+1 {
		t.Fatalf("expected strict read to stay on primary when direct writes are allowed")
	}
}

func TestTenantRAW_DisabledPreservesExistingBehavior(t *testing.T) {
	h := newRAWTestHarness(t, false, "gen-1")
	ctx := context.Background()

	sessA := h.connect(t)
	sessB := h.connect(t)

	// Session A writes on primary (flag OFF -> existing per-session routing).
	if _, err := sessA.Exec(ctx, "UPDATE kv SET val = 'v2-primary-only' WHERE id = 1", pgx.QueryExecModeSimpleProtocol); err != nil {
		t.Fatalf("sessA write: %v", err)
	}

	// Session B (independent session, sessionWriteLSN == 0) STILL routes to Read Engine
	// and gets 'v1' (existing behavior when feature flag is off).
	priBefore := h.primary.primarySelects.Load()
	reBefore, _ := h.readSrv.Stats()
	var got string
	if err := sessB.QueryRow(ctx, "SELECT val FROM kv WHERE id = 1", pgx.QueryExecModeSimpleProtocol).Scan(&got); err != nil {
		t.Fatalf("sessB read with flag off: %v", err)
	}
	if got != "v1" {
		t.Fatalf("expected existing Read Engine routing ('v1') when flag is off, got %q", got)
	}
	if h.primary.primarySelects.Load() != priBefore {
		t.Fatalf("expected primary NOT to be used by independent session when flag is off")
	}
	if reAfter, _ := h.readSrv.Stats(); reAfter <= reBefore {
		t.Fatalf("expected Read Engine to serve read when flag is off")
	}
}
