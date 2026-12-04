package control

import (
	"bytes"
	"context"
	"encoding/binary"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/Mahadi-rsio/air/internal/cell"
	"github.com/Mahadi-rsio/air/internal/crypto"
	"github.com/Mahadi-rsio/air/internal/pageserver"
	"github.com/jackc/pgx/v5"
)

func setupControlPageserverEnv(t *testing.T, evictOnSuspend bool) (string, *crypto.EnvelopeKMS, *cell.Agent, *ControlPlane, *pageserver.Pageserver) {
	t.Helper()
	if _, err := os.Stat("/usr/lib/postgresql/17/bin/postgres"); err != nil {
		t.Skip("PostgreSQL 17 binaries not installed")
	}
	ctx := context.Background()
	tmpDir, err := os.MkdirTemp("/tmp", "air-ps-int-")
	if err != nil {
		t.Fatalf("MkdirTemp: %v", err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(tmpDir) })

	kms, err := crypto.NewEnvelopeKMS()
	if err != nil {
		t.Fatalf("NewEnvelopeKMS: %v", err)
	}
	ag, err := cell.NewAgent(filepath.Join(tmpDir, "vol"), "/usr/lib/postgresql/17/bin", kms)
	if err != nil {
		t.Fatalf("NewAgent: %v", err)
	}
	t.Cleanup(func() { ag.Close() })

	cp, err := NewControlPlaneWithConfig(ctx, ControlPlaneConfig{
		MetaDir:        filepath.Join(tmpDir, "meta"),
		PGBinDir:       "/usr/lib/postgresql/17/bin",
		MetaPort:       freeTCPPort(t),
		Agent:          ag,
		KMS:            kms,
		EvictOnSuspend: evictOnSuspend,
		InternalToken:  "test-internal-tok",
	})
	if err != nil {
		t.Fatalf("NewControlPlaneWithConfig: %v", err)
	}
	t.Cleanup(func() { cp.Close() })

	ps, err := pageserver.New(pageserver.Config{
		SocketPath:    filepath.Join(tmpDir, "ps.sock"),
		LayerDir:      filepath.Join(tmpDir, "ps_layers"),
		CacheDir:      filepath.Join(tmpDir, "ps_cache"),
		CacheMaxBytes: 32 * 1024 * 1024,
		KMS:           kms,
	})
	if err != nil {
		t.Fatalf("pageserver.New: %v", err)
	}
	if err := ps.Start(ctx); err != nil {
		t.Fatalf("ps.Start: %v", err)
	}
	t.Cleanup(func() { ps.Close() })
	cp.SetPageserver(ps)

	return tmpDir, kms, ag, cp, ps
}

func TestProvisionReplaysTenantCatalogFromBootstrap(t *testing.T) {
	// The fixture's gRPC listener is local to the test and uses plaintext.
	t.Setenv("AIR_MESH_TLS_CA", "")
	t.Setenv("AIR_MESH_TLS_CERT", "")
	t.Setenv("AIR_MESH_TLS_KEY", "")
	tmpDir, _, ag, cp, ps := setupControlPageserverEnv(t, false)
	ag.SetPageserverConfig(true, filepath.Join(tmpDir, "ps.sock"), 64)
	if !ag.HasAirSmgr() {
		t.Skip("patched PostgreSQL 17 with air_smgr is required")
	}

	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	const token = "test-internal-tok"
	server := pageserver.NewGRPCServer(ps, token)
	go func() { _ = server.Serve(listener) }()
	t.Cleanup(server.Stop)
	client, err := NewGRPCPageserverClient(listener.Addr().String(), token)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = client.Close() })
	cp.SetPageserverClient(client)

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	const tenantID = "catalog_replay_tenant"
	if _, err := cp.ProvisionDatabase(ctx, "acct_catalog", "idem-catalog", tenantID); err != nil {
		t.Fatalf("provision tenant: %v", err)
	}
	t.Cleanup(func() { cp.stopWALReceiver(tenantID) })

	key := pageserver.RelBlockKey(1664, 0, 1262, 0, 0) // pg_database in a fresh cluster
	ticker := time.NewTicker(25 * time.Millisecond)
	defer ticker.Stop()
	var readErr error
	for {
		_, replayLSN, _ := ps.GetTenantInfo(tenantID)
		if replayLSN > 0 {
			page, err := ps.GetPageAtLSN(ctx, tenantID, key, replayLSN)
			readErr = err
			if err == nil && bytes.Contains(page, []byte(tenantID+"\x00")) {
				return
			}
		}
		select {
		case <-ctx.Done():
			t.Fatalf("tenant database missing from Pageserver pg_database at replay LSN %X (read error: %v)", replayLSN, readErr)
		case <-ticker.C:
		}
	}
}

func freeTCPPort(t *testing.T) int {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("freeTCPPort: %v", err)
	}
	defer ln.Close()
	return ln.Addr().(*net.TCPAddr).Port
}

func TestNeonServerlessLifecycleWithPageserver(t *testing.T) {
	if _, err := os.Stat("/usr/lib/postgresql/17/bin/postgres"); err != nil {
		t.Skip("PostgreSQL 17 binaries not installed")
	}

	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()

	// Note: Unix socket paths have a 107-byte sun_path limit on Linux.
	tmpDir, err := os.MkdirTemp("/tmp", "air-ps-e2e-")
	if err != nil {
		t.Fatalf("MkdirTemp: %v", err)
	}
	defer os.RemoveAll(tmpDir)

	kms, err := crypto.NewEnvelopeKMS()
	if err != nil {
		t.Fatalf("NewEnvelopeKMS: %v", err)
	}

	volDir := filepath.Join(tmpDir, "vol")
	ag, err := cell.NewAgent(volDir, "/usr/lib/postgresql/17/bin", kms)
	if err != nil {
		t.Fatalf("NewAgent: %v", err)
	}
	defer ag.Close()

	metaDir := filepath.Join(tmpDir, "meta")
	metaPort := freeTCPPort(t)
	cp, err := NewControlPlane(ctx, metaDir, "/usr/lib/postgresql/17/bin", metaPort, ag, kms)
	if err != nil {
		t.Fatalf("NewControlPlane: %v", err)
	}
	defer cp.Close()

	psSock := filepath.Join(tmpDir, "ps.sock")
	ps, err := pageserver.New(pageserver.Config{
		SocketPath:    psSock,
		LayerDir:      filepath.Join(tmpDir, "ps_layers"),
		CacheDir:      filepath.Join(tmpDir, "ps_cache"),
		CacheMaxBytes: 32 * 1024 * 1024,
		KMS:           kms,
	})
	if err != nil {
		t.Fatalf("pageserver.New: %v", err)
	}
	if err := ps.Start(ctx); err != nil {
		t.Fatalf("ps.Start: %v", err)
	}
	defer ps.Close()
	cp.SetPageserver(ps)

	const accountID = "acct_neon"
	const tenantID = "t_neon_e2e"
	resp, err := cp.ProvisionDatabase(ctx, accountID, "idem-neon-1", tenantID)
	if err != nil {
		t.Fatalf("ProvisionDatabase: %v", err)
	}
	if resp.State != "ACTIVE" {
		t.Fatalf("expected ACTIVE, got %s", resp.State)
	}

	tl := ps.EnsureTenant(tenantID, resp.FencingEpoch)
	initLSN := tl.LastLSN()
	if initLSN == 0 {
		t.Fatalf("expected bootstrapped initLSN > 0")
	}

	// Connect to the live tenant database as app_user and write data.
	dsn := fmt.Sprintf("postgres://app_user:%s@127.0.0.1:%d/%s?sslmode=disable", resp.Password, resp.DirectPort, resp.Database)
	conn, err := pgx.Connect(ctx, dsn)
	if err != nil {
		t.Fatalf("pgx.Connect tenant: %v", err)
	}
	if _, err := conn.Exec(ctx, `
		CREATE TABLE neon_items (id int PRIMARY KEY, payload text);
		INSERT INTO neon_items SELECT g, repeat('n', 200) FROM generate_series(1, 250) g;
	`); err != nil {
		conn.Close(ctx)
		t.Fatalf("create/insert neon_items: %v", err)
	}

	var dbOID, relNode uint32
	if err := conn.QueryRow(ctx, `
		SELECT (SELECT oid FROM pg_database WHERE datname = current_database())::int4,
		       pg_relation_filenode('neon_items')::int4
	`).Scan(&dbOID, &relNode); err != nil {
		conn.Close(ctx)
		t.Fatalf("query dbOID/relNode: %v", err)
	}
	conn.Close(ctx)

	// Wait for live WALReceiver to stream the CREATE/INSERT WAL records into Pageserver.
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		if tl.LastLSN() > initLSN {
			nblks, err := ps.GetRelSize(ctx, tenantID, 1663, dbOID, relNode, 0, tl.LastLSN())
			if err == nil && nblks > 0 {
				break
			}
		}
		time.Sleep(50 * time.Millisecond)
	}
	afterWriteLSN := tl.LastLSN()
	if afterWriteLSN <= initLSN {
		t.Fatalf("expected WALReceiver to advance LSN past %x, got %x", initLSN, afterWriteLSN)
	}

	// Query Pageserver over the real Unix socket (exact air_smgr wire protocol).
	c, err := net.Dial("unix", psSock)
	if err != nil {
		t.Fatalf("dial pageserver unix socket: %v", err)
	}
	req := make([]byte, pageserver.ReqHeaderSize)
	binary.LittleEndian.PutUint32(req[0:4], pageserver.ProtocolMagic)
	binary.LittleEndian.PutUint16(req[4:6], pageserver.ProtocolVersion)
	binary.LittleEndian.PutUint16(req[6:8], pageserver.OpGetRelSize)
	copy(req[8:72], tenantID)
	binary.LittleEndian.PutUint32(req[72:76], 1663)
	binary.LittleEndian.PutUint32(req[76:80], dbOID)
	binary.LittleEndian.PutUint32(req[80:84], relNode)
	req[84] = 0
	binary.LittleEndian.PutUint64(req[96:104], afterWriteLSN)
	if _, err := c.Write(req); err != nil {
		c.Close()
		t.Fatalf("write OpGetRelSize: %v", err)
	}
	hdr := make([]byte, pageserver.RespHeaderSize)
	if _, err := c.Read(hdr); err != nil {
		c.Close()
		t.Fatalf("read OpGetRelSize resp: %v", err)
	}
	c.Close()
	if status := binary.LittleEndian.Uint16(hdr[6:8]); status != pageserver.StatusOK {
		t.Fatalf("expected StatusOK from pageserver socket, got %d", status)
	}
	nblocks := binary.LittleEndian.Uint32(hdr[12:16])
	if nblocks == 0 {
		t.Fatalf("expected nblocks > 0 for neon_items via pageserver socket")
	}

	// Fetch block 0 of neon_items via OpGetPageAtLSN over the Unix socket.
	c2, err := net.Dial("unix", psSock)
	if err != nil {
		t.Fatalf("dial pageserver unix socket for page: %v", err)
	}
	req2 := make([]byte, pageserver.ReqHeaderSize)
	binary.LittleEndian.PutUint32(req2[0:4], pageserver.ProtocolMagic)
	binary.LittleEndian.PutUint16(req2[4:6], pageserver.ProtocolVersion)
	binary.LittleEndian.PutUint16(req2[6:8], pageserver.OpGetPageAtLSN)
	copy(req2[8:72], tenantID)
	binary.LittleEndian.PutUint32(req2[72:76], 1663)
	binary.LittleEndian.PutUint32(req2[76:80], dbOID)
	binary.LittleEndian.PutUint32(req2[80:84], relNode)
	req2[84] = 0
	binary.LittleEndian.PutUint32(req2[88:92], 0) // block 0
	binary.LittleEndian.PutUint32(req2[92:96], 1)
	binary.LittleEndian.PutUint64(req2[96:104], afterWriteLSN)
	if _, err := c2.Write(req2); err != nil {
		c2.Close()
		t.Fatalf("write OpGetPageAtLSN: %v", err)
	}
	hdr2 := make([]byte, pageserver.RespHeaderSize)
	if _, err := c2.Read(hdr2); err != nil {
		c2.Close()
		t.Fatalf("read OpGetPageAtLSN resp: %v", err)
	}
	if status := binary.LittleEndian.Uint16(hdr2[6:8]); status != pageserver.StatusOK {
		c2.Close()
		t.Fatalf("expected StatusOK for OpGetPageAtLSN, got %d", status)
	}
	payloadLen := binary.LittleEndian.Uint32(hdr2[8:12])
	if payloadLen != uint32(pageserver.PageSize) {
		c2.Close()
		t.Fatalf("expected 8192-byte page payload, got %d", payloadLen)
	}
	pageBuf := make([]byte, payloadLen)
	if _, err := c2.Read(pageBuf); err != nil {
		c2.Close()
		t.Fatalf("read page payload: %v", err)
	}
	c2.Close()

	// Suspend tenant (scale to zero): stops PG17, stops WALReceiver, flushes L0 layer to disk.
	if err := cp.SuspendTenant(ctx, tenantID, 5*time.Second, nil); err != nil {
		t.Fatalf("SuspendTenant: %v", err)
	}
	if tl.LayerCount() == 0 {
		t.Fatalf("expected at least 1 flushed layer after SuspendTenant")
	}

	// Wake tenant (scale from zero): restarts PG17, reconnects WALReceiver, accepts new writes.
	wakePort, _, wakePW, err := cp.WakeTenant(ctx, tenantID)
	if err != nil {
		t.Fatalf("WakeTenant: %v", err)
	}
	wakeDSN := fmt.Sprintf("postgres://app_user:%s@127.0.0.1:%d/%s?sslmode=disable", wakePW, wakePort, tenantID)
	conn2, err := pgx.Connect(ctx, wakeDSN)
	if err != nil {
		t.Fatalf("pgx.Connect after wake: %v", err)
	}
	if _, err := conn2.Exec(ctx, `INSERT INTO neon_items SELECT g, repeat('w', 200) FROM generate_series(251, 300) g`); err != nil {
		conn2.Close(ctx)
		t.Fatalf("insert after wake: %v", err)
	}
	var total int
	if err := conn2.QueryRow(ctx, `SELECT count(*) FROM neon_items`).Scan(&total); err != nil {
		conn2.Close(ctx)
		t.Fatalf("count after wake: %v", err)
	}
	conn2.Close(ctx)
	if total != 300 {
		t.Fatalf("expected 300 rows after wake, got %d", total)
	}

	deadline = time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		if tl.LastLSN() > afterWriteLSN {
			break
		}
		time.Sleep(50 * time.Millisecond)
	}
	if tl.LastLSN() <= afterWriteLSN {
		t.Fatalf("expected WALReceiver after wake to advance LSN past %x, got %x", afterWriteLSN, tl.LastLSN())
	}

	// Phase J: Suspend again, verify lightweight metadata skeleton (< 5 MB), evict local PGDATA,
	// and verify fast skeleton-only restore without relation files while Pageserver still serves blocks.
	if err := cp.SuspendTenant(ctx, tenantID, 5*time.Second, nil); err != nil {
		t.Fatalf("SuspendTenant (Phase J): %v", err)
	}
	if !ps.HasMetadataSkeleton(ctx, tenantID) {
		t.Fatalf("expected HasMetadataSkeleton to be true after SuspendTenant")
	}
	if err := ag.EvictTenantLocalData(tenantID); err != nil {
		t.Fatalf("EvictTenantLocalData: %v", err)
	}
	if ag.HasLocalPGData(tenantID) {
		t.Fatalf("expected HasLocalPGData to be false after eviction")
	}

	pgDataDir, err := ag.TenantPGDataDir(tenantID)
	if err != nil {
		t.Fatalf("TenantPGDataDir: %v", err)
	}
	wakeStart := time.Now()
	skelMeta, err := ps.RestoreMetadataSkeleton(ctx, tenantID, 1, pgDataDir)
	if err != nil {
		t.Fatalf("RestoreMetadataSkeleton: %v", err)
	}
	wakeElapsed := time.Since(wakeStart)
	t.Logf("Restored metadata skeleton in %v (%d files, %d compressed bytes)", wakeElapsed, skelMeta.FileCount, skelMeta.CompressedBytes)
	if skelMeta.CompressedBytes >= 5*1024*1024 {
		t.Fatalf("expected metadata skeleton < 5 MB, got %d bytes", skelMeta.CompressedBytes)
	}
	for _, rel := range []string{"PG_VERSION", "global/pg_control", "global/pg_filenode.map"} {
		if _, err := os.Stat(filepath.Join(pgDataDir, rel)); err != nil {
			t.Fatalf("expected %s in restored skeleton: %v", rel, err)
		}
	}
	evictedRelPath := filepath.Join(pgDataDir, "base", fmt.Sprintf("%d", dbOID), fmt.Sprintf("%d", relNode))
	if _, err := os.Stat(evictedRelPath); !os.IsNotExist(err) {
		t.Fatalf("expected relation file %s to be absent in skeleton-only restore", evictedRelPath)
	}
	servedBlocks, err := ps.GetRelSize(ctx, tenantID, 1663, dbOID, relNode, 0, tl.LastLSN())
	if err != nil || servedBlocks < 1 {
		t.Fatalf("expected Pageserver to serve evicted relation size >= 1, got %d (err=%v)", servedBlocks, err)
	}
}
