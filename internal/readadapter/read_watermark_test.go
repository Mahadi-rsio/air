package readadapter

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"

	"github.com/jackc/pgx/v5"
)

func TestParseReadWatermarkAndVerifySnapshot(t *testing.T) {
	req, err := parseReadWatermark("gen-1@0/02000000")
	if err != nil {
		t.Fatalf("parseReadWatermark: %v", err)
	}
	if req.Generation != "gen-1" || req.MinLSN != 0x02000000 {
		t.Fatalf("unexpected parsed watermark: %+v", req)
	}

	// Clearing watermark
	reqClear, err := parseReadWatermark("")
	if err != nil || reqClear.Generation != "" || reqClear.MinLSN != 0 {
		t.Fatalf("expected empty watermark, got %+v err=%v", reqClear, err)
	}

	// Sentinel LSNs (0 and ^uint64(0)) must NEVER satisfy MinLSN > 0.
	if err := verifySnapshotMeetsWatermark(req, "gen-1", 0); !errors.Is(err, ErrSnapshotBehind) {
		t.Fatalf("expected ErrSnapshotBehind for actualLSN=0, got %v", err)
	}
	if err := verifySnapshotMeetsWatermark(req, "gen-1", ^uint64(0)); !errors.Is(err, ErrSnapshotBehind) {
		t.Fatalf("expected ErrSnapshotBehind for sentinel ^uint64(0), got %v", err)
	}
	if err := verifySnapshotMeetsWatermark(req, "gen-1", 0x01FFFFFF); !errors.Is(err, ErrSnapshotBehind) {
		t.Fatalf("expected ErrSnapshotBehind for lagging LSN, got %v", err)
	}
	if err := verifySnapshotMeetsWatermark(req, "gen-2", 0x03000000); !errors.Is(err, ErrSnapshotBehind) {
		t.Fatalf("expected ErrSnapshotBehind for generation mismatch, got %v", err)
	}
	if err := verifySnapshotMeetsWatermark(req, "gen-1", 0x02000000); err != nil {
		t.Fatalf("expected exact watermark match to succeed, got %v", err)
	}
	if err := verifySnapshotMeetsWatermark(req, "gen-1", 0x03000000); err != nil {
		t.Fatalf("expected ahead LSN to succeed, got %v", err)
	}
}

func TestSQLiteReadServer_EnforcesSnapshotWatermarkSimpleAndExtended(t *testing.T) {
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

	const tenantID = "t_wm_check"
	if err := srv.EnsureTenantDB(tenantID); err != nil {
		t.Fatalf("EnsureTenantDB: %v", err)
	}
	if err := srv.SetTenantGeneration(tenantID, "gen-1"); err != nil {
		t.Fatalf("SetTenantGeneration: %v", err)
	}
	if err := srv.ExecInternal(tenantID, `
		CREATE TABLE kv (id INT4 PRIMARY KEY, val TEXT);
		INSERT INTO kv VALUES (1, 'v1');
	`, 0x01000000); err != nil {
		t.Fatalf("ExecInternal seed: %v", err)
	}

	ctx := context.Background()
	dsn := fmt.Sprintf("postgres://app_user@127.0.0.1:%d/%s?sslmode=disable", srv.Port(), tenantID)
	conn, err := pgx.Connect(ctx, dsn)
	if err != nil {
		t.Fatalf("pgx.Connect: %v", err)
	}
	defer conn.Close(ctx)

	// Set watermark ahead of Read Engine's 0/01000000.
	if _, err := conn.Exec(ctx, "SET air.read_watermark = 'gen-1@0/02000000'", pgx.QueryExecModeSimpleProtocol); err != nil {
		t.Fatalf("SET air.read_watermark: %v", err)
	}

	// Simple query must be rejected with AIR_SNAPSHOT_BEHIND.
	var val string
	err = conn.QueryRow(ctx, "SELECT val FROM kv WHERE id = 1", pgx.QueryExecModeSimpleProtocol).Scan(&val)
	if err == nil || !strings.Contains(err.Error(), SnapshotBehindPrefix) {
		t.Fatalf("expected %s on simple query while behind, got val=%q err=%v", SnapshotBehindPrefix, val, err)
	}

	// Extended query must also be rejected with AIR_SNAPSHOT_BEHIND.
	err = conn.QueryRow(ctx, "SELECT val FROM kv WHERE id = $1", 1).Scan(&val)
	if err == nil || !strings.Contains(err.Error(), SnapshotBehindPrefix) {
		t.Fatalf("expected %s on extended query while behind, got val=%q err=%v", SnapshotBehindPrefix, val, err)
	}

	// Advance Read Engine to 0/02000000 with updated value.
	if err := srv.ExecInternal(tenantID, `UPDATE kv SET val = 'v2' WHERE id = 1`, 0x02000000); err != nil {
		t.Fatalf("ExecInternal update: %v", err)
	}

	// Now both simple and extended queries succeed and return 'v2'.
	if err := conn.QueryRow(ctx, "SELECT val FROM kv WHERE id = 1", pgx.QueryExecModeSimpleProtocol).Scan(&val); err != nil || val != "v2" {
		t.Fatalf("expected 'v2' on simple query after catch-up, got val=%q err=%v", val, err)
	}
	if err := conn.QueryRow(ctx, "SELECT val FROM kv WHERE id = $1", 1).Scan(&val); err != nil || val != "v2" {
		t.Fatalf("expected 'v2' on extended query after catch-up, got val=%q err=%v", val, err)
	}

	// Generation mismatch must be rejected even though LSN >= required (on a fresh session).
	conn2, err := pgx.Connect(ctx, dsn)
	if err != nil {
		t.Fatalf("pgx.Connect conn2: %v", err)
	}
	defer conn2.Close(ctx)
	if _, err := conn2.Exec(ctx, "SET air.read_watermark = 'gen-2@0/02000000'", pgx.QueryExecModeSimpleProtocol); err != nil {
		t.Fatalf("SET air.read_watermark gen-2: %v", err)
	}
	err = conn2.QueryRow(ctx, "SELECT val FROM kv WHERE id = 1", pgx.QueryExecModeSimpleProtocol).Scan(&val)
	if err == nil || !strings.Contains(err.Error(), SnapshotBehindPrefix) {
		t.Fatalf("expected %s on generation mismatch, got val=%q err=%v", SnapshotBehindPrefix, val, err)
	}

	// DISCARD ALL must NOT clear the watermark requirement.
	if _, err := conn2.Exec(ctx, "DISCARD ALL", pgx.QueryExecModeSimpleProtocol); err != nil {
		t.Fatalf("DISCARD ALL: %v", err)
	}
	err = conn2.QueryRow(ctx, "SELECT val FROM kv WHERE id = 1", pgx.QueryExecModeSimpleProtocol).Scan(&val)
	if err == nil || !strings.Contains(err.Error(), SnapshotBehindPrefix) {
		t.Fatalf("expected %s to remain enforced after DISCARD ALL, got val=%q err=%v", SnapshotBehindPrefix, val, err)
	}
}
