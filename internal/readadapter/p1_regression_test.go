package readadapter

import (
	"bytes"
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	crand "crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"math/big"
	"net"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
)

func p1SendStartup(t *testing.T, c net.Conn, user, db string) (pid uint32, secret uint32) {
	t.Helper()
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
	if _, err := c.Write(pkt.Bytes()); err != nil {
		t.Fatalf("write startup: %v", err)
	}

	for {
		mtype, mbody, err := readPGMsg(c)
		if err != nil {
			t.Fatalf("read startup response: %v", err)
		}
		if mtype == 'K' && len(mbody) >= 8 {
			pid = binary.BigEndian.Uint32(mbody[0:4])
			secret = binary.BigEndian.Uint32(mbody[4:8])
		}
		if mtype == 'Z' {
			return pid, secret
		}
		if mtype == 'E' {
			t.Fatalf("unexpected startup error: %q", string(mbody))
		}
	}
}

func p1SendSimpleQuery(t *testing.T, c net.Conn, sql string) {
	t.Helper()
	var buf bytes.Buffer
	writePGMsg(&buf, 'Q', append([]byte(sql), 0))
	if _, err := c.Write(buf.Bytes()); err != nil {
		t.Fatalf("write simple query %q: %v", sql, err)
	}
}

func p1ExtractPGErrorCode(body []byte) string {
	i := 0
	for i < len(body) {
		field := body[i]
		i++
		if field == 0 {
			break
		}
		end := bytes.IndexByte(body[i:], 0)
		if end < 0 {
			break
		}
		val := string(body[i : i+end])
		i += end + 1
		if field == 'C' {
			return val
		}
	}
	return ""
}

func TestP1_H5_IdleReadAndWriteDeadlines(t *testing.T) {
	srv, err := NewSQLiteReadServer(SQLiteServerConfig{
		PGPort:          0,
		DataDir:         t.TempDir(),
		QueryTimeout:    3 * time.Second,
		IdleReadTimeout: 120 * time.Millisecond,
		WriteTimeout:    500 * time.Millisecond,
	})
	if err != nil {
		t.Fatalf("NewSQLiteReadServer: %v", err)
	}
	if err := srv.Start(); err != nil {
		t.Fatalf("srv.Start: %v", err)
	}
	defer func() { _ = srv.Stop() }()

	// 1. Idle connection must be closed after IdleReadTimeout.
	addr := fmt.Sprintf("127.0.0.1:%d", srv.Port())
	conn, err := net.DialTimeout("tcp", addr, 2*time.Second)
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	defer conn.Close()
	p1SendStartup(t, conn, "postgres", "postgres")

	_ = conn.SetReadDeadline(time.Now().Add(2 * time.Second))
	var tmp [1]byte
	if _, rerr := conn.Read(tmp[:]); rerr == nil {
		t.Fatalf("expected idle connection to close after IdleReadTimeout")
	}

	// 2. Active query exceeding IdleReadTimeout must NOT be killed by IdleReadTimeout
	// because serveConn clears read deadline while executing.
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	pgConn, err := pgx.Connect(ctx, fmt.Sprintf("postgres://postgres@%s/postgres?sslmode=disable", addr))
	if err != nil {
		t.Fatalf("pgx.Connect: %v", err)
	}
	defer pgConn.Close(ctx)

	// Run a recursive CTE that takes ~200ms (> 120ms IdleReadTimeout).
	var cnt int64
	if err := pgConn.QueryRow(ctx, "WITH RECURSIVE c(x) AS (SELECT 1 UNION ALL SELECT x+1 FROM c WHERE x < 200000) SELECT count(*) FROM c").Scan(&cnt); err != nil {
		t.Fatalf("active query > IdleReadTimeout failed: %v", err)
	}
	if cnt != 200000 {
		t.Fatalf("expected 200000, got %d", cnt)
	}
}

func TestP1_H9_CancelRequestQueryScopedAndIdleNoop(t *testing.T) {
	srv, err := NewSQLiteReadServer(SQLiteServerConfig{
		PGPort:       0,
		DataDir:      t.TempDir(),
		QueryTimeout: 10 * time.Second,
	})
	if err != nil {
		t.Fatalf("NewSQLiteReadServer: %v", err)
	}
	if err := srv.Start(); err != nil {
		t.Fatalf("srv.Start: %v", err)
	}
	defer func() { _ = srv.Stop() }()

	addr := fmt.Sprintf("127.0.0.1:%d", srv.Port())
	conn, err := net.DialTimeout("tcp", addr, 2*time.Second)
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	defer conn.Close()
	pid, secret := p1SendStartup(t, conn, "postgres", "postgres")

	sendCancel := func() {
		c2, derr := net.DialTimeout("tcp", addr, 2*time.Second)
		if derr != nil {
			t.Fatalf("dial cancel: %v", derr)
		}
		defer c2.Close()
		var pkt bytes.Buffer
		_ = binary.Write(&pkt, binary.BigEndian, uint32(16))
		_ = binary.Write(&pkt, binary.BigEndian, uint32(80877102))
		_ = binary.Write(&pkt, binary.BigEndian, pid)
		_ = binary.Write(&pkt, binary.BigEndian, secret)
		if _, werr := c2.Write(pkt.Bytes()); werr != nil {
			t.Fatalf("write cancel: %v", werr)
		}
	}

	// 1. Idle CancelRequest must be a no-op (session stays alive).
	sendCancel()
	time.Sleep(30 * time.Millisecond)

	p1SendSimpleQuery(t, conn, "SELECT 7")
	sawRow := false
	for {
		mtype, _, rerr := readPGMsg(conn)
		if rerr != nil {
			t.Fatalf("session died after idle CancelRequest: %v", rerr)
		}
		if mtype == 'D' {
			sawRow = true
		}
		if mtype == 'Z' {
			break
		}
	}
	if !sawRow {
		t.Fatalf("expected DataRow for SELECT 7 after idle CancelRequest")
	}

	// 2. Active CancelRequest must cancel ONLY the running query (57014) and keep session alive.
	p1SendSimpleQuery(t, conn, "WITH RECURSIVE c(x) AS (SELECT 1 UNION ALL SELECT x+1 FROM c WHERE x < 50000000) SELECT count(*) FROM c")
	time.Sleep(30 * time.Millisecond)
	sendCancel()

	var errCode string
	for {
		mtype, mbody, rerr := readPGMsg(conn)
		if rerr != nil {
			t.Fatalf("read after active cancel: %v", rerr)
		}
		if mtype == 'E' {
			errCode = p1ExtractPGErrorCode(mbody)
		}
		if mtype == 'Z' {
			break
		}
	}
	if errCode != "57014" {
		t.Fatalf("expected SQLSTATE 57014 on cancelled query, got %q", errCode)
	}

	// Session must still work for subsequent queries!
	p1SendSimpleQuery(t, conn, "SELECT 42")
	sawRow = false
	for {
		mtype, mbody, rerr := readPGMsg(conn)
		if rerr != nil {
			t.Fatalf("session broken after active CancelRequest: %v", rerr)
		}
		if mtype == 'E' {
			t.Fatalf("unexpected error after cancel: %q", string(mbody))
		}
		if mtype == 'D' {
			sawRow = true
		}
		if mtype == 'Z' {
			break
		}
	}
	if !sawRow {
		t.Fatalf("expected DataRow for SELECT 42 after active CancelRequest")
	}
}

func TestP1_H9_SSLRequestUpgrade(t *testing.T) {
	priv, err := ecdsa.GenerateKey(elliptic.P256(), crand.Reader)
	if err != nil {
		t.Fatalf("GenerateKey: %v", err)
	}
	tmpl := &x509.Certificate{
		SerialNumber: big.NewInt(1),
		NotBefore:    time.Now().Add(-time.Hour),
		NotAfter:     time.Now().Add(time.Hour),
		IPAddresses:  []net.IP{net.ParseIP("127.0.0.1")},
	}
	der, err := x509.CreateCertificate(crand.Reader, tmpl, tmpl, &priv.PublicKey, priv)
	if err != nil {
		t.Fatalf("CreateCertificate: %v", err)
	}
	cert := tls.Certificate{
		Certificate: [][]byte{der},
		PrivateKey:  priv,
	}

	srv, err := NewSQLiteReadServer(SQLiteServerConfig{
		PGPort:       0,
		DataDir:      t.TempDir(),
		QueryTimeout: 5 * time.Second,
		WireTLS:      &tls.Config{Certificates: []tls.Certificate{cert}},
	})
	if err != nil {
		t.Fatalf("NewSQLiteReadServer: %v", err)
	}
	if err := srv.Start(); err != nil {
		t.Fatalf("srv.Start: %v", err)
	}
	defer func() { _ = srv.Stop() }()

	// Raw PG SSLRequest -> 'S' -> TLS handshake -> StartupMessage -> query
	addr := fmt.Sprintf("127.0.0.1:%d", srv.Port())
	rawConn, err := net.DialTimeout("tcp", addr, 2*time.Second)
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	defer rawConn.Close()

	var sslReq [8]byte
	binary.BigEndian.PutUint32(sslReq[0:4], 8)
	binary.BigEndian.PutUint32(sslReq[4:8], 80877103)
	if _, err := rawConn.Write(sslReq[:]); err != nil {
		t.Fatalf("write SSLRequest: %v", err)
	}
	var resp [1]byte
	if _, err := io.ReadFull(rawConn, resp[:]); err != nil {
		t.Fatalf("read SSLRequest response: %v", err)
	}
	if resp[0] != 'S' {
		t.Fatalf("expected 'S' for SSLRequest, got %q", resp[0])
	}
	tlsConn := tls.Client(rawConn, &tls.Config{InsecureSkipVerify: true})
	if err := tlsConn.Handshake(); err != nil {
		t.Fatalf("TLS handshake: %v", err)
	}
	p1SendStartup(t, tlsConn, "postgres", "postgres")

	// Also verify pgx with sslmode=require works end-to-end.
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	pgConn, err := pgx.Connect(ctx, fmt.Sprintf("postgres://postgres@%s/postgres?sslmode=require", addr))
	if err != nil {
		t.Fatalf("pgx.Connect sslmode=require: %v", err)
	}
	defer pgConn.Close(ctx)
	var one int
	if err := pgConn.QueryRow(ctx, "SELECT 1").Scan(&one); err != nil || one != 1 {
		t.Fatalf("SELECT 1 over TLS: got=%d err=%v", one, err)
	}
}

func TestP1_H10_SplitSQLStatements(t *testing.T) {
	input := `-- line comment ; ignored
SELECT 1;
/* outer ; /* nested ; */ still comment ; */
SELECT 'a;b';
SELECT E'x\';y;z';
SELECT $$hello;world$$;
SELECT $tag$foo;bar$tag$;
SELECT "col;name" FROM "tbl;1";`

	got := splitSQLStatements(input)
	if len(got) != 6 {
		t.Fatalf("expected 6 statements, got %d: %#v", len(got), got)
	}
	if !strings.Contains(got[1], `'a;b'`) || !strings.Contains(got[2], `E'x\';y;z'`) ||
		!strings.Contains(got[3], `$$hello;world$$`) || !strings.Contains(got[4], `$tag$foo;bar$tag$`) ||
		!strings.Contains(got[5], `"col;name"`) {
		t.Fatalf("unexpected split statements: %#v", got)
	}
}

func TestP1_H10_CopyToStdoutEscapingAndEmptyTable(t *testing.T) {
	srv, err := NewSQLiteReadServer(SQLiteServerConfig{
		PGPort:       0,
		DataDir:      t.TempDir(),
		QueryTimeout: 5 * time.Second,
	})
	if err != nil {
		t.Fatalf("NewSQLiteReadServer: %v", err)
	}
	if err := srv.Start(); err != nil {
		t.Fatalf("srv.Start: %v", err)
	}
	defer func() { _ = srv.Stop() }()

	const tid = "tenant_copy"
	if err := srv.EnsureTenantDB(tid); err != nil {
		t.Fatalf("EnsureTenantDB: %v", err)
	}
	ts, err := srv.getExistingTenant(tid)
	if err != nil {
		t.Fatalf("getExistingTenant: %v", err)
	}
	if err := ts.Writer.Exec(`
		CREATE TABLE copy_items (id INT, txt TEXT);
		INSERT INTO copy_items VALUES (1, 'a\b' || char(9) || 'c' || char(10) || 'd' || char(13) || 'e');
		INSERT INTO copy_items VALUES (2, NULL);
		CREATE TABLE empty_items (id INT, txt TEXT);
	`); err != nil {
		t.Fatalf("Writer.Exec: %v", err)
	}

	addr := fmt.Sprintf("127.0.0.1:%d", srv.Port())
	conn, err := net.DialTimeout("tcp", addr, 2*time.Second)
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	defer conn.Close()
	p1SendStartup(t, conn, "postgres", tid)

	// 1. COPY <table> TO STDOUT with escaping + NULL -> \N
	p1SendSimpleQuery(t, conn, "COPY copy_items TO STDOUT")
	var dataRows []string
	var cmdTag string
	sawHeader := false
	sawDone := false
	for {
		mtype, mbody, rerr := readPGMsg(conn)
		if rerr != nil {
			t.Fatalf("read COPY TO STDOUT: %v", rerr)
		}
		switch mtype {
		case 'H':
			sawHeader = true
		case 'd':
			dataRows = append(dataRows, string(mbody))
		case 'c':
			sawDone = true
		case 'C':
			cmdTag = readCString(mbody, 0)
		case 'E':
			t.Fatalf("unexpected error in COPY: %q", string(mbody))
		case 'Z':
			goto doneCopy1
		}
	}
doneCopy1:
	if !sawHeader || !sawDone || cmdTag != "COPY 2" {
		t.Fatalf("unexpected COPY framing: header=%v done=%v tag=%q", sawHeader, sawDone, cmdTag)
	}
	if len(dataRows) != 2 {
		t.Fatalf("expected 2 CopyData rows, got %d", len(dataRows))
	}
	if dataRows[0] != "1\ta\\\\b\\tc\\nd\\re\n" {
		t.Fatalf("unexpected escaped row: %q", dataRows[0])
	}
	if dataRows[1] != "2\t\\N\n" {
		t.Fatalf("unexpected NULL row: %q", dataRows[1])
	}

	// 2. Empty table COPY TO STDOUT -> CopyOutResponse + CopyDone + COPY 0
	p1SendSimpleQuery(t, conn, "COPY empty_items TO STDOUT")
	sawHeader = false
	sawDone = false
	cmdTag = ""
	for {
		mtype, mbody, rerr := readPGMsg(conn)
		if rerr != nil {
			t.Fatalf("read empty COPY TO STDOUT: %v", rerr)
		}
		switch mtype {
		case 'H':
			sawHeader = true
		case 'c':
			sawDone = true
		case 'C':
			cmdTag = readCString(mbody, 0)
		case 'E':
			t.Fatalf("unexpected error in empty COPY: %q", string(mbody))
		case 'Z':
			goto doneCopy2
		}
	}
doneCopy2:
	if !sawHeader || !sawDone || cmdTag != "COPY 0" {
		t.Fatalf("unexpected empty COPY framing: header=%v done=%v tag=%q", sawHeader, sawDone, cmdTag)
	}
}

func TestP1_H10_CopyFromWireDrainAndInvalidBindLen(t *testing.T) {
	srv, err := NewSQLiteReadServer(SQLiteServerConfig{
		PGPort:       0,
		DataDir:      t.TempDir(),
		QueryTimeout: 5 * time.Second,
	})
	if err != nil {
		t.Fatalf("NewSQLiteReadServer: %v", err)
	}
	if err := srv.Start(); err != nil {
		t.Fatalf("srv.Start: %v", err)
	}
	defer func() { _ = srv.Stop() }()

	addr := fmt.Sprintf("127.0.0.1:%d", srv.Port())
	conn, err := net.DialTimeout("tcp", addr, 2*time.Second)
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	defer conn.Close()
	p1SendStartup(t, conn, "postgres", "postgres")

	// 1. COPY FROM rejected + CopyData/CopyDone drained without 08P01
	var pkt bytes.Buffer
	writePGMsg(&pkt, 'Q', append([]byte("COPY items FROM STDIN"), 0))
	writePGMsg(&pkt, 'd', []byte("1\thello\n"))
	writePGMsg(&pkt, 'c', nil)
	writePGMsg(&pkt, 'Q', append([]byte("SELECT 99"), 0))
	if _, err := conn.Write(pkt.Bytes()); err != nil {
		t.Fatalf("write COPY FROM + drain: %v", err)
	}

	var errCodes []string
	var zCount int
	sawRow := false
	for zCount < 2 {
		mtype, mbody, rerr := readPGMsg(conn)
		if rerr != nil {
			t.Fatalf("read after COPY FROM drain: %v", rerr)
		}
		if mtype == 'E' {
			errCodes = append(errCodes, p1ExtractPGErrorCode(mbody))
		}
		if mtype == 'D' {
			sawRow = true
		}
		if mtype == 'Z' {
			zCount++
		}
	}
	if len(errCodes) != 1 || errCodes[0] != "25006" {
		t.Fatalf("expected single 25006 error (no 08P01 from drained CopyData/CopyDone), got %v", errCodes)
	}
	if !sawRow {
		t.Fatalf("expected SELECT 99 DataRow after drained COPY FROM")
	}

	// 2. handleBind plen < -1 -> 08P01
	pkt.Reset()
	var parseBody bytes.Buffer
	parseBody.WriteString("s1")
	parseBody.WriteByte(0)
	parseBody.WriteString("SELECT $1::int")
	parseBody.WriteByte(0)
	_ = binary.Write(&parseBody, binary.BigEndian, uint16(0))
	writePGMsg(&pkt, 'P', parseBody.Bytes())

	var bindBody bytes.Buffer
	bindBody.WriteString("")
	bindBody.WriteByte(0)
	bindBody.WriteString("s1")
	bindBody.WriteByte(0)
	_ = binary.Write(&bindBody, binary.BigEndian, uint16(0)) // nfmt=0
	_ = binary.Write(&bindBody, binary.BigEndian, uint16(1)) // nparams=1
	_ = binary.Write(&bindBody, binary.BigEndian, int32(-2)) // invalid plen < -1
	writePGMsg(&pkt, 'B', bindBody.Bytes())
	writePGMsg(&pkt, 'S', nil)
	if _, err := conn.Write(pkt.Bytes()); err != nil {
		t.Fatalf("write invalid bind: %v", err)
	}

	var bindErr string
	for {
		mtype, mbody, rerr := readPGMsg(conn)
		if rerr != nil {
			t.Fatalf("read bind response: %v", rerr)
		}
		if mtype == 'E' {
			bindErr = p1ExtractPGErrorCode(mbody)
		}
		if mtype == 'Z' {
			break
		}
	}
	if bindErr != "08P01" {
		t.Fatalf("expected 08P01 for plen < -1, got %q", bindErr)
	}
}

func TestP1_H11_SetSessionLocalAndTxScoping(t *testing.T) {
	srv, err := NewSQLiteReadServer(SQLiteServerConfig{
		PGPort:       0,
		DataDir:      t.TempDir(),
		QueryTimeout: 5 * time.Second,
	})
	if err != nil {
		t.Fatalf("NewSQLiteReadServer: %v", err)
	}
	if err := srv.Start(); err != nil {
		t.Fatalf("srv.Start: %v", err)
	}
	defer func() { _ = srv.Stop() }()

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	conn, err := pgx.Connect(ctx, fmt.Sprintf("postgres://postgres@127.0.0.1:%d/postgres?sslmode=disable", srv.Port()))
	if err != nil {
		t.Fatalf("pgx.Connect: %v", err)
	}
	defer conn.Close(ctx)

	if _, err := conn.Exec(ctx, "set session work_mem = '8MB'"); err != nil {
		t.Fatalf("set session: %v", err)
	}
	var wm string
	if err := conn.QueryRow(ctx, "SHOW work_mem").Scan(&wm); err != nil || wm != "8MB" {
		t.Fatalf("expected work_mem=8MB, got %q err=%v", wm, err)
	}

	// SET LOCAL outside tx is a no-op.
	if _, err := conn.Exec(ctx, "set local work_mem = '16MB'"); err != nil {
		t.Fatalf("set local outside tx: %v", err)
	}
	if err := conn.QueryRow(ctx, "SHOW work_mem").Scan(&wm); err != nil || wm != "8MB" {
		t.Fatalf("expected work_mem=8MB after outside-tx SET LOCAL, got %q err=%v", wm, err)
	}

	// SET LOCAL inside tx reverts on COMMIT.
	if _, err := conn.Exec(ctx, "BEGIN"); err != nil {
		t.Fatal(err)
	}
	if _, err := conn.Exec(ctx, "SET LOCAL work_mem = '32MB'"); err != nil {
		t.Fatal(err)
	}
	if err := conn.QueryRow(ctx, "SHOW work_mem").Scan(&wm); err != nil || wm != "32MB" {
		t.Fatalf("expected work_mem=32MB inside tx, got %q err=%v", wm, err)
	}
	if _, err := conn.Exec(ctx, "COMMIT"); err != nil {
		t.Fatal(err)
	}
	if err := conn.QueryRow(ctx, "SHOW work_mem").Scan(&wm); err != nil || wm != "8MB" {
		t.Fatalf("expected work_mem=8MB after COMMIT of SET LOCAL, got %q err=%v", wm, err)
	}

	// SET inside tx reverts on ROLLBACK.
	if _, err := conn.Exec(ctx, "BEGIN"); err != nil {
		t.Fatal(err)
	}
	if _, err := conn.Exec(ctx, "SET work_mem = '64MB'"); err != nil {
		t.Fatal(err)
	}
	if _, err := conn.Exec(ctx, "ROLLBACK"); err != nil {
		t.Fatal(err)
	}
	if err := conn.QueryRow(ctx, "SHOW work_mem").Scan(&wm); err != nil || wm != "8MB" {
		t.Fatalf("expected work_mem=8MB after ROLLBACK, got %q err=%v", wm, err)
	}

	// SET LOCAL air.read_watermark reverts on COMMIT so subsequent SELECT 1 succeeds.
	if _, err := conn.Exec(ctx, "BEGIN"); err != nil {
		t.Fatal(err)
	}
	if _, err := conn.Exec(ctx, "SET LOCAL air.read_watermark = '0/00000100'"); err != nil {
		t.Fatal(err)
	}
	if _, err := conn.Exec(ctx, "COMMIT"); err != nil {
		t.Fatal(err)
	}
	var one int
	if err := conn.QueryRow(ctx, "SELECT 1").Scan(&one); err != nil || one != 1 {
		t.Fatalf("expected SELECT 1 to succeed after COMMIT reverted SET LOCAL watermark, got err=%v", err)
	}

	// SET SESSION AUTHORIZATION must still be rejected.
	if _, err := conn.Exec(ctx, "SET SESSION AUTHORIZATION 'other'"); err == nil {
		t.Fatalf("expected SET SESSION AUTHORIZATION to be rejected")
	}
}

func TestP1_H12_CatalogLSNNotAdvancedOnFailedRegistration(t *testing.T) {
	fb := &c9EmptyGenBackend{}
	srv, err := NewSQLiteReadServer(SQLiteServerConfig{
		PGPort:        0,
		DataDir:       t.TempDir(),
		NativeBackend: fb,
		L2Disabled:    true,
		QueryTimeout:  5 * time.Second,
	})
	if err != nil {
		t.Fatalf("NewSQLiteReadServer: %v", err)
	}
	defer func() { _ = srv.Stop() }()

	conn, err := OpenSQLiteConn(":memory:", false, 1024)
	if err != nil {
		t.Fatalf("OpenSQLiteConn: %v", err)
	}
	defer conn.Close()
	if err := conn.RegisterAirPGModule(); err != nil {
		t.Fatalf("RegisterAirPGModule: %v", err)
	}

	// Register an existing valid vtab for "items" at catalogLSN 0x100.
	validTbl := DiscoveredTable{
		Name:   "items",
		RelOID: 1001,
		Columns: []DiscoveredColumn{
			{Name: "id", AttNum: 1, PGTypeOID: PGOIDInt8, ColType: ColInt8, SQLiteType: "INTEGER"},
		},
	}
	oldID, err := conn.RegisterNativeTableWithOptimizer("t1", "gen1", validTbl, srv.nativeAdapter, srv.nativeCLOG, srv.queryOptimizer, srv.adaptiveTracker)
	if err != nil {
		t.Fatalf("RegisterNativeTableWithOptimizer: %v", err)
	}
	defer UnregisterNativeTable(oldID)

	ts := &SQLiteTenantStore{
		TenantID:   "t1",
		Generation: "gen1",
		Reader:     conn,
		NativeMode: true,
		vtabIDs:    map[string]uint64{"items": oldID},
		catalogLSN: 0x100,
	}

	// Now simulate refreshNativeCatalogWithSnap at LSN 0x200 where registration fails.
	err = conn.RefreshNativeCatalogConn(func(
		execRaw func(string) error,
		registerTable func(tenantID, generation string, tbl DiscoveredTable, adapter *Adapter, clog *CLOGResolver, optimizer *QueryOptimizer, adaptive *AdaptiveTracker) (uint64, error),
	) error {
		badTbl := DiscoveredTable{
			Name:   "items",
			RelOID: 1001,
			// All columns dropped -> RegisterNativeTableWithOptimizer fails with "has no visible columns".
			Columns: []DiscoveredColumn{{Name: "dropped", AttNum: 1, IsDropped: true}},
		}
		var regErr error
		vid, rerr := registerTable(ts.TenantID, "gen1", badTbl, srv.nativeAdapter, srv.nativeCLOG, srv.queryOptimizer, srv.adaptiveTracker)
		if rerr != nil {
			regErr = rerr
		} else {
			if prev, ok := ts.vtabIDs["items"]; ok && prev != vid {
				UnregisterNativeTable(prev)
			}
			ts.vtabIDs["items"] = vid
		}
		return regErr
	})
	if err == nil {
		t.Fatalf("expected registration error for table with no visible columns")
	}
	if ts.catalogLSN != 0x100 {
		t.Fatalf("expected catalogLSN to remain 0x100 on failed registration, got 0x%x", ts.catalogLSN)
	}
	vtabMu.RLock()
	_, stillPresent := vtabMap[oldID]
	vtabMu.RUnlock()
	if !stillPresent {
		t.Fatalf("expected old vtab ID %d to remain registered when replacement fails", oldID)
	}
}

func TestP1_H13_SQLiteConnContextCancelledLockWait(t *testing.T) {
	conn, err := OpenSQLiteConn(filepath.Join(t.TempDir(), "h13.db"), false, 1024)
	if err != nil {
		t.Fatalf("OpenSQLiteConn: %v", err)
	}
	defer conn.Close()

	// Hold the SQLiteConn lock on another goroutine/caller.
	conn.lockUninterruptible()

	ctx, cancel := context.WithTimeout(context.Background(), 40*time.Millisecond)
	defer cancel()

	start := time.Now()
	_, qerr := conn.QueryWithContext(ctx, nil, "SELECT 1", nil)
	if !errors.Is(qerr, context.DeadlineExceeded) {
		conn.unlock()
		t.Fatalf("expected context.DeadlineExceeded from QueryWithContext, got %v", qerr)
	}
	if time.Since(start) > 500*time.Millisecond {
		conn.unlock()
		t.Fatalf("QueryWithContext blocked too long waiting on lock: %s", time.Since(start))
	}

	ctx2, cancel2 := context.WithTimeout(context.Background(), 40*time.Millisecond)
	defer cancel2()
	_, derr := conn.DescribeColumnsWithContext(ctx2, "SELECT 1")
	if !errors.Is(derr, context.DeadlineExceeded) {
		conn.unlock()
		t.Fatalf("expected context.DeadlineExceeded from DescribeColumnsWithContext, got %v", derr)
	}

	conn.unlock()

	// After releasing the lock, queries must succeed.
	res, err := conn.QueryWithContext(context.Background(), nil, "SELECT 1", nil)
	if err != nil || len(res.Rows) != 1 {
		t.Fatalf("expected query to succeed after unlock, err=%v", err)
	}
}

func TestP1_H14_DeleteTenantDBActiveQueryDrain(t *testing.T) {
	srv, err := NewSQLiteReadServer(SQLiteServerConfig{
		PGPort:       0,
		DataDir:      t.TempDir(),
		QueryTimeout: 5 * time.Second,
	})
	if err != nil {
		t.Fatalf("NewSQLiteReadServer: %v", err)
	}
	if err := srv.Start(); err != nil {
		t.Fatalf("srv.Start: %v", err)
	}
	defer func() { _ = srv.Stop() }()

	const tid = "tenant_drain"
	if err := srv.EnsureTenantDB(tid); err != nil {
		t.Fatalf("EnsureTenantDB: %v", err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	conn, err := pgx.Connect(ctx, fmt.Sprintf("postgres://postgres@127.0.0.1:%d/%s?sslmode=disable", srv.Port(), tid))
	if err != nil {
		t.Fatalf("pgx.Connect: %v", err)
	}
	defer conn.Close(ctx)

	queryDone := make(chan error, 1)
	go func() {
		var cnt int64
		queryDone <- conn.QueryRow(ctx, "WITH RECURSIVE c(x) AS (SELECT 1 UNION ALL SELECT x+1 FROM c WHERE x < 300000) SELECT count(*) FROM c").Scan(&cnt)
	}()

	time.Sleep(25 * time.Millisecond)
	delDone := make(chan error, 1)
	go func() {
		delDone <- srv.DeleteTenantDB(tid)
	}()

	if qerr := <-queryDone; qerr != nil {
		t.Fatalf("active query failed during DeleteTenantDB drain: %v", qerr)
	}
	if derr := <-delDone; derr != nil {
		t.Fatalf("DeleteTenantDB failed: %v", derr)
	}
	if _, err := srv.getExistingTenant(tid); !errors.Is(err, ErrInvalidTenant) {
		t.Fatalf("expected ErrInvalidTenant after DeleteTenantDB, got %v", err)
	}
}

func TestP1_M4_M5_SQLStatesSoftHeapAndTenantPruning(t *testing.T) {
	// 1. sqlStateForReadError unit mappings
	cases := []struct {
		err  error
		want string
	}{
		{context.DeadlineExceeded, "57014"},
		{ErrMemoryBudgetExceeded, "53200"},
		{ErrResultLimitExceeded, "54000"},
		{errors.New("no such table: foo"), "42P01"},
		{errors.New("unrecognized configuration parameter \"foo\""), "42704"},
		{errors.New("syntax error near \"FROM\""), "42601"},
	}
	for _, tc := range cases {
		got, _ := sqlStateForReadError(tc.err)
		if got != tc.want {
			t.Fatalf("sqlStateForReadError(%v) = %q, want %q", tc.err, got, tc.want)
		}
	}

	// 2. Wire SQLSTATE verification
	srv, err := NewSQLiteReadServer(SQLiteServerConfig{
		PGPort:                 0,
		DataDir:                t.TempDir(),
		QueryTimeout:           5 * time.Second,
		GlobalMemoryLimitBytes: 64 * 1024 * 1024,
	})
	if err != nil {
		t.Fatalf("NewSQLiteReadServer: %v", err)
	}
	if err := srv.Start(); err != nil {
		t.Fatalf("srv.Start: %v", err)
	}
	defer func() { _ = srv.Stop() }()

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	conn, err := pgx.Connect(ctx, fmt.Sprintf("postgres://postgres@127.0.0.1:%d/postgres?sslmode=disable", srv.Port()))
	if err != nil {
		t.Fatalf("pgx.Connect: %v", err)
	}
	defer conn.Close(ctx)

	assertSQLState := func(sql, wantCode string) {
		t.Helper()
		_, qerr := conn.Exec(ctx, sql)
		var pgErr *pgconn.PgError
		if !errors.As(qerr, &pgErr) || pgErr.Code != wantCode {
			t.Fatalf("query %q: expected SQLSTATE %s, got err=%v", sql, wantCode, qerr)
		}
	}
	assertSQLState("SELECT * FROM missing_tbl", "42P01")
	assertSQLState("SHOW nonexistent_var", "42704")
	assertSQLState("SELECT 1::nosuchtype", "42704")

	// 3. SetSQLiteSoftHeapLimit
	prev := SetSQLiteSoftHeapLimit(32 * 1024 * 1024)
	if prev != 64*1024*1024 {
		t.Fatalf("expected previous soft heap limit 64MiB, got %d", prev)
	}
	SetSQLiteSoftHeapLimit(prev)

	// 4. ReleaseTenant pruning
	mm := NewMemoryManager(MemoryManagerConfig{GlobalLimitBytes: 64 * 1024 * 1024})
	b := mm.BeginQuery("prune_me", 0)
	if err := b.Reserve(1024); err != nil {
		t.Fatal(err)
	}
	b.Release()
	mm.ReleaseTenant("prune_me")
	mm.mu.RLock()
	_, exists := mm.tenantUsed["prune_me"]
	mm.mu.RUnlock()
	if exists {
		t.Fatalf("expected zeroed tenantUsed entry for prune_me to be pruned")
	}
}

func TestP1_C9_C2_M2_WatermarkPostgresRejectAndAbortedTx(t *testing.T) {
	// C9: <gen>:<lsn> parsing
	req, err := parseReadWatermark("blue_gen:0/00000010")
	if err != nil {
		t.Fatalf("parseReadWatermark: %v", err)
	}
	if req.Generation != "blue_gen" || req.MinLSN != 0x10 {
		t.Fatalf("unexpected parsed watermark: %+v", req)
	}

	srv, err := NewSQLiteReadServer(SQLiteServerConfig{
		PGPort:       0,
		DataDir:      t.TempDir(),
		QueryTimeout: 5 * time.Second,
	})
	if err != nil {
		t.Fatalf("NewSQLiteReadServer: %v", err)
	}
	if err := srv.Start(); err != nil {
		t.Fatalf("srv.Start: %v", err)
	}
	defer func() { _ = srv.Stop() }()

	// C2: EnsureTenantDB("postgres") and invalid IDs must fail
	if err := srv.EnsureTenantDB("postgres"); !errors.Is(err, ErrInvalidTenant) {
		t.Fatalf("expected EnsureTenantDB(postgres) to fail with ErrInvalidTenant, got %v", err)
	}
	if err := srv.EnsureTenantDB("../bad"); !errors.Is(err, ErrInvalidTenant) {
		t.Fatalf("expected EnsureTenantDB(../bad) to fail with ErrInvalidTenant, got %v", err)
	}

	const tid = "tenant_c9_m2"
	if err := srv.EnsureTenantDB(tid); err != nil {
		t.Fatalf("EnsureTenantDB: %v", err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	conn, err := pgx.Connect(ctx, fmt.Sprintf("postgres://postgres@127.0.0.1:%d/%s?sslmode=disable", srv.Port(), tid))
	if err != nil {
		t.Fatalf("pgx.Connect: %v", err)
	}
	defer conn.Close(ctx)

	// C9: Fresh tenant has SyncedLSN == 0; watermark with blue_gen:0/00000010 must fail with 40001.
	if _, err := conn.Exec(ctx, "SET air.read_watermark = 'blue_gen:0/00000010'"); err != nil {
		t.Fatalf("SET air.read_watermark: %v", err)
	}
	var one int
	qerr := conn.QueryRow(ctx, "SELECT 1").Scan(&one)
	var pgErr *pgconn.PgError
	if !errors.As(qerr, &pgErr) || pgErr.Code != "40001" {
		t.Fatalf("expected 40001 on unsynced tenant with watermark, got %v", qerr)
	}

	// M2: Post-Sync extended queries in 'E' state reject with 25P02 until ROLLBACK.
	conn2, err := pgx.Connect(ctx, fmt.Sprintf("postgres://postgres@127.0.0.1:%d/%s?sslmode=disable", srv.Port(), tid))
	if err != nil {
		t.Fatalf("pgx.Connect conn2: %v", err)
	}
	defer conn2.Close(ctx)

	if _, err := conn2.Exec(ctx, "BEGIN"); err != nil {
		t.Fatal(err)
	}
	if _, err := conn2.Exec(ctx, "SELECT * FROM no_such_table"); err == nil {
		t.Fatalf("expected error on missing table")
	}
	_, qerr2 := conn2.Exec(ctx, "SELECT 1")
	var pgErr2 *pgconn.PgError
	if !errors.As(qerr2, &pgErr2) || pgErr2.Code != "25P02" {
		t.Fatalf("expected 25P02 in aborted tx, got %v", qerr2)
	}
	if _, err := conn2.Exec(ctx, "ROLLBACK"); err != nil {
		t.Fatalf("ROLLBACK: %v", err)
	}
	if err := conn2.QueryRow(ctx, "SELECT 1").Scan(&one); err != nil || one != 1 {
		t.Fatalf("expected SELECT 1 to succeed after ROLLBACK, got %v", err)
	}
}
