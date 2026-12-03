package readadapter

import (
	"testing"
	"time"
)

func TestP2_6_SQLiteReadServer_LSNSubscribers(t *testing.T) {
	srv, err := NewSQLiteReadServer(SQLiteServerConfig{
		DataDir: t.TempDir(),
	})
	if err != nil {
		t.Fatalf("NewSQLiteReadServer: %v", err)
	}
	if err := srv.EnsureTenantDB("t_push_lsn"); err != nil {
		t.Fatalf("EnsureTenantDB: %v", err)
	}

	ch, unsub := srv.SubscribeLSNUpdates(16)
	defer unsub()

	wantLSN := ParsePGLSN("0/123456")
	if err := srv.ExecInternal("t_push_lsn", "CREATE TABLE IF NOT EXISTS items (id INT);", wantLSN); err != nil {
		t.Fatalf("ExecInternal: %v", err)
	}

	select {
	case upd := <-ch:
		if upd.TenantID != "t_push_lsn" || upd.Lsn != wantLSN {
			t.Fatalf("unexpected LSN update: %+v, want tenant=t_push_lsn lsn=%d", upd, wantLSN)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for TenantLSNUpdate")
	}

	snaps := srv.SnapshotTenantLSNs()
	if len(snaps) != 1 || snaps[0].TenantID != "t_push_lsn" || snaps[0].Lsn != wantLSN {
		t.Fatalf("unexpected SnapshotTenantLSNs: %+v", snaps)
	}
}
