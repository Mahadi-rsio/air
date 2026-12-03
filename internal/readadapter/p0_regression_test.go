package readadapter

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"net"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/Mahadi-rsio/air/internal/pageserver"
	"github.com/jackc/pgx/v5"
)

func buildWireStartup(user, db string) []byte {
	var body bytes.Buffer
	_ = binary.Write(&body, binary.BigEndian, uint32(196608))
	body.WriteString("user")
	body.WriteByte(0)
	body.WriteString(user)
	body.WriteByte(0)
	body.WriteString("database")
	body.WriteByte(0)
	body.WriteString(db)
	body.WriteByte(0)
	body.WriteByte(0)
	var pkt bytes.Buffer
	_ = binary.Write(&pkt, binary.BigEndian, uint32(4+body.Len()))
	pkt.Write(body.Bytes())
	return pkt.Bytes()
}

func buildWireMsg(mtype byte, body []byte) []byte {
	var pkt bytes.Buffer
	pkt.WriteByte(mtype)
	_ = binary.Write(&pkt, binary.BigEndian, uint32(4+len(body)))
	pkt.Write(body)
	return pkt.Bytes()
}

func buildSimpleQueryMsg(sql string) []byte {
	var body bytes.Buffer
	body.WriteString(sql)
	body.WriteByte(0)
	return buildWireMsg('Q', body.Bytes())
}

func buildParseMsg(stmtName, sql string, oids ...uint32) []byte {
	var body bytes.Buffer
	body.WriteString(stmtName)
	body.WriteByte(0)
	body.WriteString(sql)
	body.WriteByte(0)
	_ = binary.Write(&body, binary.BigEndian, uint16(len(oids)))
	for _, oid := range oids {
		_ = binary.Write(&body, binary.BigEndian, oid)
	}
	return buildWireMsg('P', body.Bytes())
}

func buildBindMsg(portalName, stmtName string, resFormats []uint16) []byte {
	var body bytes.Buffer
	body.WriteString(portalName)
	body.WriteByte(0)
	body.WriteString(stmtName)
	body.WriteByte(0)
	_ = binary.Write(&body, binary.BigEndian, uint16(0)) // param format codes
	_ = binary.Write(&body, binary.BigEndian, uint16(0)) // param values
	_ = binary.Write(&body, binary.BigEndian, uint16(len(resFormats)))
	for _, f := range resFormats {
		_ = binary.Write(&body, binary.BigEndian, f)
	}
	return buildWireMsg('B', body.Bytes())
}

func buildDescribeMsg(kind byte, name string) []byte {
	var body bytes.Buffer
	body.WriteByte(kind)
	body.WriteString(name)
	body.WriteByte(0)
	return buildWireMsg('D', body.Bytes())
}

func buildExecuteMsg(portalName string, maxRows int32) []byte {
	var body bytes.Buffer
	body.WriteString(portalName)
	body.WriteByte(0)
	_ = binary.Write(&body, binary.BigEndian, uint32(maxRows))
	return buildWireMsg('E', body.Bytes())
}

func readWireUntilReady(t *testing.T, r io.Reader) (msgs []struct {
	typ  byte
	body []byte
}, readyStatus byte) {
	t.Helper()
	for {
		typ, body, err := readPGMsg(r)
		if err != nil {
			t.Fatalf("readPGMsg: %v", err)
		}
		if typ == 'Z' {
			if len(body) != 1 {
				t.Fatalf("ReadyForQuery invalid len %d", len(body))
			}
			return msgs, body[0]
		}
		msgs = append(msgs, struct {
			typ  byte
			body []byte
		}{typ: typ, body: body})
	}
}

// (e) C6-ra: Sync preserves txStatus='E', inExtendedError suppresses P/B/D/E/C until Sync,
// maxRows + PortalSuspended ('s'), and result format codes (binary vs text).
func TestP0_C6ra_ExtendedProtocolSyncErrorSuppressionMaxRowsAndFormats(t *testing.T) {
	srv, err := NewSQLiteReadServer(SQLiteServerConfig{
		ListenHost: "127.0.0.1",
		PGPort:     0,
		DataDir:    t.TempDir(),
	})
	if err != nil {
		t.Fatalf("NewSQLiteReadServer: %v", err)
	}
	if err := srv.Start(); err != nil {
		t.Fatalf("srv.Start: %v", err)
	}
	defer srv.Stop()

	const tenantID = "t_c6_wire"
	if err := srv.EnsureTenantDB(tenantID); err != nil {
		t.Fatalf("EnsureTenantDB: %v", err)
	}
	if err := srv.ExecInternal(tenantID, `
		CREATE TABLE items (id INT4 PRIMARY KEY, name TEXT);
		INSERT INTO items VALUES (1, 'alpha'), (2, 'beta'), (3, 'gamma');
	`, 0x01000000); err != nil {
		t.Fatalf("ExecInternal: %v", err)
	}

	conn, err := net.DialTimeout("tcp", fmt.Sprintf("127.0.0.1:%d", srv.Port()), 2*time.Second)
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	defer conn.Close()
	_ = conn.SetDeadline(time.Now().Add(5 * time.Second))

	if _, err := conn.Write(buildWireStartup("app", tenantID)); err != nil {
		t.Fatalf("write startup: %v", err)
	}
	_, status := readWireUntilReady(t, conn)
	if status != 'I' {
		t.Fatalf("expected initial ReadyForQuery 'I', got %q", status)
	}

	// 1. Start transaction -> txStatus 'T'
	if _, err := conn.Write(buildSimpleQueryMsg("BEGIN")); err != nil {
		t.Fatalf("write BEGIN: %v", err)
	}
	_, status = readWireUntilReady(t, conn)
	if status != 'T' {
		t.Fatalf("expected ReadyForQuery 'T' after BEGIN, got %q", status)
	}

	// 2. Pipeline: Parse(good) + Bind(missing stmt -> error) + Bind(good) + Execute(good) + Sync.
	// Bind(missing) must fail, Bind(good)/Execute(good) must be suppressed, and Sync must keep txStatus == 'E'.
	var pipeline bytes.Buffer
	pipeline.Write(buildParseMsg("s_good", "SELECT id, name FROM items ORDER BY id"))
	pipeline.Write(buildBindMsg("p_bad", "s_missing", nil))
	pipeline.Write(buildBindMsg("p_good", "s_good", nil))
	pipeline.Write(buildExecuteMsg("p_good", 0))
	pipeline.Write(buildWireMsg('S', nil))
	if _, err := conn.Write(pipeline.Bytes()); err != nil {
		t.Fatalf("write pipeline: %v", err)
	}

	msgs, status := readWireUntilReady(t, conn)
	if status != 'E' {
		t.Fatalf("expected Sync to preserve txStatus 'E', got %q", status)
	}
	if len(msgs) != 2 || msgs[0].typ != '1' || msgs[1].typ != 'E' {
		t.Fatalf("expected exactly [ParseComplete('1'), ErrorResponse('E')] with suppressed B/E, got %d msgs: %+v", len(msgs), msgs)
	}

	// 3. ROLLBACK clears txStatus back to 'I'.
	if _, err := conn.Write(buildSimpleQueryMsg("ROLLBACK")); err != nil {
		t.Fatalf("write ROLLBACK: %v", err)
	}
	_, status = readWireUntilReady(t, conn)
	if status != 'I' {
		t.Fatalf("expected ReadyForQuery 'I' after ROLLBACK, got %q", status)
	}

	// 4. Test Bind result format codes [1 (binary int4), 0 (text)] + Describe('P') + Execute(maxRows=2) + Execute(maxRows=2).
	var batch1 bytes.Buffer
	batch1.Write(buildParseMsg("s_sel", "SELECT id, name FROM items ORDER BY id"))
	batch1.Write(buildBindMsg("p_sel", "s_sel", []uint16{1, 0}))
	batch1.Write(buildDescribeMsg('P', "p_sel"))
	batch1.Write(buildExecuteMsg("p_sel", 2))
	batch1.Write(buildWireMsg('S', nil))
	if _, err := conn.Write(batch1.Bytes()); err != nil {
		t.Fatalf("write batch1: %v", err)
	}
	msgs, status = readWireUntilReady(t, conn)
	if status != 'I' {
		t.Fatalf("expected ReadyForQuery 'I', got %q", status)
	}
	// Expect: '1' (ParseComplete), '2' (BindComplete), 'T' (RowDescription), 'D', 'D', 's' (PortalSuspended)
	if len(msgs) != 6 || msgs[0].typ != '1' || msgs[1].typ != '2' || msgs[2].typ != 'T' || msgs[3].typ != 'D' || msgs[4].typ != 'D' || msgs[5].typ != 's' {
		var types []byte
		for _, m := range msgs {
			types = append(types, m.typ)
		}
		t.Fatalf("unexpected message sequence for maxRows=2: %q", string(types))
	}
	// Verify RowDescription format codes: col 0 = 1 (binary), col 1 = 0 (text)
	tdBody := msgs[2].body
	off := 2 // skip col count
	for col := 0; col < 2; col++ {
		_ = readCStringAdv(tdBody, &off)
		off += 4 + 2 + 4 + 2 + 4 // tableOID + attr + typeOID + len + typmod
		fmtCode := binary.BigEndian.Uint16(tdBody[off : off+2])
		off += 2
		wantFmt := uint16(0)
		if col == 0 {
			wantFmt = 1
		}
		if fmtCode != wantFmt {
			t.Fatalf("col %d RowDescription format=%d want=%d", col, fmtCode, wantFmt)
		}
	}
	// Verify first DataRow col 0 is 4-byte binary int32(1) and col 1 is text "alpha".
	dr := msgs[3].body
	c0Len := int32(binary.BigEndian.Uint32(dr[2:6]))
	if c0Len != 4 || int32(binary.BigEndian.Uint32(dr[6:10])) != 1 {
		t.Fatalf("expected 4-byte binary int32(1) in col 0, got len=%d val=%x", c0Len, dr[6:10])
	}
	c1Len := int32(binary.BigEndian.Uint32(dr[10:14]))
	if string(dr[14:14+c1Len]) != "alpha" {
		t.Fatalf("expected text 'alpha' in col 1, got %q", string(dr[14:14+c1Len]))
	}

	// Fetch remaining row with Execute(maxRows=2) -> 1 'D' + 'C' (CommandComplete)
	var batch2 bytes.Buffer
	batch2.Write(buildExecuteMsg("p_sel", 2))
	batch2.Write(buildWireMsg('S', nil))
	if _, err := conn.Write(batch2.Bytes()); err != nil {
		t.Fatalf("write batch2: %v", err)
	}
	msgs, status = readWireUntilReady(t, conn)
	if status != 'I' {
		t.Fatalf("expected ReadyForQuery 'I', got %q", status)
	}
	if len(msgs) != 2 || msgs[0].typ != 'D' || msgs[1].typ != 'C' {
		t.Fatalf("expected [DataRow, CommandComplete] for final page, got %d msgs", len(msgs))
	}

	// 5. Malformed Bind with plen < -1 must be rejected as 08P01 instead of treated as NULL.
	var badBind bytes.Buffer
	badBind.WriteString("p_bad")
	badBind.WriteByte(0)
	badBind.WriteString("s_sel")
	badBind.WriteByte(0)
	_ = binary.Write(&badBind, binary.BigEndian, uint16(0))          // param format codes
	_ = binary.Write(&badBind, binary.BigEndian, uint16(1))          // 1 param
	_ = binary.Write(&badBind, binary.BigEndian, uint32(0xfffffffe)) // plen = -2
	var badPipe bytes.Buffer
	badPipe.Write(buildWireMsg('B', badBind.Bytes()))
	badPipe.Write(buildWireMsg('S', nil))
	if _, err := conn.Write(badPipe.Bytes()); err != nil {
		t.Fatalf("write bad bind: %v", err)
	}
	msgs, _ = readWireUntilReady(t, conn)
	if len(msgs) != 1 || msgs[0].typ != 'E' || !bytes.Contains(msgs[0].body, []byte("08P01")) {
		t.Fatalf("expected 08P01 ErrorResponse for plen=-2, got %+v", msgs)
	}
}

// (f) C7-ra: Client cannot clear or downgrade air.read_watermark via SET 'off'/'0'/'', RESET, or DISCARD ALL.
func TestP0_C7ra_ReadWatermarkCannotBeBypassedByClient(t *testing.T) {
	srv, err := NewSQLiteReadServer(SQLiteServerConfig{
		ListenHost: "127.0.0.1",
		PGPort:     0,
		DataDir:    t.TempDir(),
	})
	if err != nil {
		t.Fatalf("NewSQLiteReadServer: %v", err)
	}
	if err := srv.Start(); err != nil {
		t.Fatalf("srv.Start: %v", err)
	}
	defer srv.Stop()

	const tenantID = "t_c7_wm"
	if err := srv.EnsureTenantDB(tenantID); err != nil {
		t.Fatalf("EnsureTenantDB: %v", err)
	}
	if err := srv.SetTenantGeneration(tenantID, "gen-1"); err != nil {
		t.Fatalf("SetTenantGeneration: %v", err)
	}
	if err := srv.ExecInternal(tenantID, `CREATE TABLE kv (id INT4 PRIMARY KEY, val TEXT); INSERT INTO kv VALUES (1, 'v1');`, 0x01000000); err != nil {
		t.Fatalf("ExecInternal: %v", err)
	}

	ctx := context.Background()
	dsn := fmt.Sprintf("postgres://app_user@127.0.0.1:%d/%s?sslmode=disable", srv.Port(), tenantID)
	conn, err := pgx.Connect(ctx, dsn)
	if err != nil {
		t.Fatalf("pgx.Connect: %v", err)
	}
	defer conn.Close(ctx)

	if _, err := conn.Exec(ctx, "SET air.read_watermark = 'gen-1@0/02000000'", pgx.QueryExecModeSimpleProtocol); err != nil {
		t.Fatalf("initial SET air.read_watermark: %v", err)
	}

	bypassStmts := []string{
		"SET air.read_watermark = 'off'",
		"SET air.read_watermark = '0'",
		"SET air.read_watermark = ''",
		"SET air.read_watermark = 'gen-1@0/01000000'",
		"SET air.read_watermark = 'gen-2@0/03000000'",
		"RESET air.read_watermark",
	}
	for _, stmt := range bypassStmts {
		if _, err := conn.Exec(ctx, stmt, pgx.QueryExecModeSimpleProtocol); err == nil {
			t.Fatalf("expected %q to be rejected", stmt)
		}
	}

	// RESET ALL and DISCARD ALL succeed as protocol statements but must NOT clear the watermark.
	for _, stmt := range []string{"RESET ALL", "DISCARD ALL"} {
		if _, err := conn.Exec(ctx, stmt, pgx.QueryExecModeSimpleProtocol); err != nil {
			t.Fatalf("%q failed: %v", stmt, err)
		}
		var val string
		err := conn.QueryRow(ctx, "SELECT val FROM kv WHERE id = 1", pgx.QueryExecModeSimpleProtocol).Scan(&val)
		if err == nil || !strings.Contains(err.Error(), SnapshotBehindPrefix) {
			t.Fatalf("expected %s after %q, got val=%q err=%v", SnapshotBehindPrefix, stmt, val, err)
		}
	}
}

// (g) C8: Concurrent RefreshNativeCatalogConn + Query under -race never leaks disabled authorizer.
func TestP0_C8_ConcurrentCatalogRefreshAndQueryRace(t *testing.T) {
	dbPath := filepath.Join(t.TempDir(), "c8.db")
	writer, err := OpenSQLiteConn(dbPath, false, 1024)
	if err != nil {
		t.Fatalf("OpenSQLiteConn writer: %v", err)
	}
	defer writer.Close()
	if err := writer.Exec("CREATE TABLE t (id INTEGER PRIMARY KEY); INSERT INTO t VALUES (1);"); err != nil {
		t.Fatalf("seed: %v", err)
	}

	reader, err := OpenSQLiteConn(dbPath, true, 1024)
	if err != nil {
		t.Fatalf("OpenSQLiteConn reader: %v", err)
	}
	defer reader.Close()

	var wg sync.WaitGroup
	stop := make(chan struct{})

	// Goroutine 1: repeatedly refresh catalog under single-lock RefreshNativeCatalogConn.
	wg.Add(1)
	go func() {
		defer wg.Done()
		for {
			select {
			case <-stop:
				return
			default:
			}
			_ = reader.RefreshNativeCatalogConn(func(
				execRaw func(string) error,
				_ func(string, string, DiscoveredTable, *Adapter, *CLOGResolver, *QueryOptimizer, *AdaptiveTracker) (uint64, error),
			) error {
				return execRaw("SELECT 1;")
			})
		}
	}()

	// Goroutines 2-4: concurrently run read queries and write attempts; writes must ALWAYS be denied.
	errCh := make(chan error, 8)
	for g := 0; g < 3; g++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; i < 50; i++ {
				res, qerr := reader.Query("SELECT id FROM t", nil)
				if qerr != nil {
					errCh <- fmt.Errorf("SELECT failed: %w", qerr)
					return
				}
				if len(res.Rows) != 1 {
					errCh <- fmt.Errorf("expected 1 row, got %d", len(res.Rows))
					return
				}
				_, werr := reader.Query("INSERT INTO t VALUES (99)", nil)
				if werr == nil {
					errCh <- fmt.Errorf("write succeeded on read-only conn during concurrent catalog refresh")
					return
				}
			}
		}()
	}

	time.Sleep(100 * time.Millisecond)
	close(stop)
	wg.Wait()
	close(errCh)
	for e := range errCh {
		t.Fatal(e)
	}
}

type c9EmptyGenBackend struct {
	gen string
}

func (b *c9EmptyGenBackend) GetTenantGeneration(string) string { return b.gen }
func (b *c9EmptyGenBackend) GetPageAtLSN(context.Context, string, pageserver.Key, uint64) ([]byte, error) {
	return nil, pageserver.ErrNotFound
}
func (b *c9EmptyGenBackend) GetPageBatch(context.Context, string, uint32, uint32, uint32, uint8, uint32, uint32, uint64) ([]byte, uint32, error) {
	return nil, 0, pageserver.ErrNotFound
}
func (b *c9EmptyGenBackend) GetRelSize(context.Context, string, uint32, uint32, uint32, uint8, uint64) (uint32, error) {
	return 0, pageserver.ErrNotFound
}
func (b *c9EmptyGenBackend) GetRelExists(context.Context, string, uint32, uint32, uint32, uint8, uint64) (bool, error) {
	return false, nil
}

// (c9) C9: SyncedLSN==0 fails with SnapshotBehindError (no globalLSN fallback),
// empty activeGen fails closed with ErrStaleGeneration, and Describe uses queryCtx.
func TestP0_C9_FailClosedLSNZeroEmptyGenAndDescribeQueryCtx(t *testing.T) {
	// 1. Adapter.validateGeneration fails closed when activeGen == "".
	adapter := NewAdapter(&c9EmptyGenBackend{gen: ""}, nil)
	if _, err := adapter.GetSnapshot(context.Background(), "t_c9", "gen-1"); !errors.Is(err, ErrStaleGeneration) {
		t.Fatalf("expected ErrStaleGeneration when activeGen is empty, got %v", err)
	}

	// 2. Non-native SQLiteReadServer with GlobalLSN > 0 but tenant SyncedLSN == 0 must return SnapshotBehindError.
	srv, err := NewSQLiteReadServer(SQLiteServerConfig{
		ListenHost: "127.0.0.1",
		PGPort:     0,
		DataDir:    t.TempDir(),
	})
	if err != nil {
		t.Fatalf("NewSQLiteReadServer: %v", err)
	}
	if err := srv.Start(); err != nil {
		t.Fatalf("srv.Start: %v", err)
	}
	defer srv.Stop()

	srv.SetGlobalLSN(0)
	const tenantID = "t_c9_lsn0"
	if err := srv.EnsureTenantDB(tenantID); err != nil {
		t.Fatalf("EnsureTenantDB: %v", err)
	}
	if err := srv.SetTenantGeneration(tenantID, "gen-1"); err != nil {
		t.Fatalf("SetTenantGeneration: %v", err)
	}
	if err := srv.ExecInternal(tenantID, `CREATE TABLE kv (id INT4 PRIMARY KEY, val TEXT);`, 0); err != nil {
		t.Fatalf("ExecInternal: %v", err)
	}
	srv.SetGlobalLSN(0x05000000)

	ctx := context.Background()
	dsn := fmt.Sprintf("postgres://app_user@127.0.0.1:%d/%s?sslmode=disable", srv.Port(), tenantID)
	conn, err := pgx.Connect(ctx, dsn)
	if err != nil {
		t.Fatalf("pgx.Connect: %v", err)
	}
	defer conn.Close(ctx)

	if _, err := conn.Exec(ctx, "SET air.read_watermark = 'gen-1@0/01000000'", pgx.QueryExecModeSimpleProtocol); err != nil {
		t.Fatalf("SET air.read_watermark: %v", err)
	}
	var val string
	err = conn.QueryRow(ctx, "SELECT val FROM kv WHERE id = 1", pgx.QueryExecModeSimpleProtocol).Scan(&val)
	if err == nil || !strings.Contains(err.Error(), SnapshotBehindPrefix) {
		t.Fatalf("expected %s when SyncedLSN==0 (no globalLSN fallback), got val=%q err=%v", SnapshotBehindPrefix, val, err)
	}

	// 3. Extended Describe('S') uses queryCtx() and rejects with SQLSTATE 40001 when watermark is behind.
	wconn, err := net.DialTimeout("tcp", fmt.Sprintf("127.0.0.1:%d", srv.Port()), 2*time.Second)
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	defer wconn.Close()
	_ = wconn.SetDeadline(time.Now().Add(5 * time.Second))

	if _, err := wconn.Write(buildWireStartup("app", tenantID)); err != nil {
		t.Fatalf("write startup: %v", err)
	}
	readWireUntilReady(t, wconn)

	if _, err := wconn.Write(buildSimpleQueryMsg("SET air.read_watermark = 'gen-1@0/05000000'")); err != nil {
		t.Fatalf("write SET: %v", err)
	}
	readWireUntilReady(t, wconn)

	var descPipe bytes.Buffer
	descPipe.Write(buildParseMsg("s_desc", "SELECT val FROM kv WHERE id = 1"))
	descPipe.Write(buildDescribeMsg('S', "s_desc"))
	descPipe.Write(buildWireMsg('S', nil))
	if _, err := wconn.Write(descPipe.Bytes()); err != nil {
		t.Fatalf("write Describe pipeline: %v", err)
	}
	msgs, _ := readWireUntilReady(t, wconn)
	found40001 := false
	for _, m := range msgs {
		if m.typ == 'E' && bytes.Contains(m.body, []byte("40001")) {
			found40001 = true
		}
	}
	if !found40001 {
		t.Fatalf("expected Describe('S') to fail with SQLSTATE 40001 when watermark behind, got %+v", msgs)
	}
}
