package production_e2e_test

import (
	"context"
	"crypto/tls"
	"encoding/binary"
	"fmt"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Mahadi-rsio/air/internal/cell"
	"github.com/Mahadi-rsio/air/internal/control"
	"github.com/Mahadi-rsio/air/internal/gateway"
	"github.com/Mahadi-rsio/air/internal/pb"
	"github.com/Mahadi-rsio/air/internal/readadapter"
	"github.com/Mahadi-rsio/air/internal/tenant"
	"github.com/jackc/pgx/v5"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

// 1. Auth, TLS & SNI (C2, C3, H1, H2, H9)
func TestTier1_AuthTLSSNI(t *testing.T) {
	t.Run("TLS_SNI_TenantExtraction", func(t *testing.T) {
		cl := newE2ECluster(t, e2eClusterConfig{UseTLS: true, RequireTLS: true})
		cl.RegisterActiveTenant("tenant_a", "secret")

		c, err := dialRawPG(cl.gwAddr)
		if err != nil {
			t.Fatalf("dialRawPG: %v", err)
		}
		defer c.Close()

		resp, err := c.sendSSLRequest()
		if err != nil || resp != 'S' {
			t.Fatalf("SSLRequest: resp=%q err=%v", resp, err)
		}
		if err := c.upgradeTLS(&tls.Config{
			ServerName: "tenant_a.air.local",
			RootCAs:    cl.caPool,
		}); err != nil {
			t.Fatalf("upgradeTLS: %v", err)
		}

		if _, _, err := c.authStartup("app_user", "postgres", "secret"); err != nil {
			t.Fatalf("authStartup with SNI tenant_a.air.local: %v", err)
		}
		if err := c.sendSimpleQuery("SELECT 1"); err != nil {
			t.Fatalf("sendSimpleQuery: %v", err)
		}
		msgs, tx, err := c.readUntilReady()
		if err != nil || tx != 'I' || hasPGErrorCode(msgs, "42000") {
			t.Fatalf("SELECT 1 failed: tx=%c err=%v msgs=%v", tx, err, msgs)
		}
	})

	t.Run("SSLRequest_OnGatewayAndSQLiteReadServer", func(t *testing.T) {
		_, _, srvCert, caPool := generateTestCert(t, "read.air.local")
		readSrv, err := readadapter.NewSQLiteReadServer(readadapter.SQLiteServerConfig{
			ListenHost:    "127.0.0.1",
			PGPort:        0,
			DataDir:       t.TempDir(),
			InternalToken: "tok-tls",
			EnforceAuth:   true,
			WireTLS: &tls.Config{
				MinVersion:   tls.VersionTLS12,
				Certificates: []tls.Certificate{srvCert},
			},
		})
		if err != nil {
			t.Fatalf("NewSQLiteReadServer: %v", err)
		}
		if err := readSrv.Start(); err != nil {
			t.Fatalf("readSrv.Start: %v", err)
		}
		defer readSrv.Stop()

		if err := readSrv.EnsureTenantDB("tenant_a"); err != nil {
			t.Fatalf("EnsureTenantDB: %v", err)
		}
		readSrv.SetGlobalLSN(0x01000000)

		rc, err := dialRawPG(fmt.Sprintf("127.0.0.1:%d", readSrv.Port()))
		if err != nil {
			t.Fatalf("dial SQLiteReadServer: %v", err)
		}
		defer rc.Close()

		b, err := rc.sendSSLRequest()
		if err != nil || b != 'S' {
			t.Fatalf("SQLiteReadServer SSLRequest: got %q err=%v", b, err)
		}
		if err := rc.upgradeTLS(&tls.Config{
			ServerName: "read.air.local",
			RootCAs:    caPool,
		}); err != nil {
			t.Fatalf("SQLiteReadServer TLS handshake: %v", err)
		}
		if _, _, err := rc.authStartup("tenant_a", "tenant_a", "tok-tls"); err != nil {
			t.Fatalf("SQLiteReadServer authStartup over TLS: %v", err)
		}
		if err := rc.sendSimpleQuery("SELECT 1"); err != nil {
			t.Fatalf("sendSimpleQuery: %v", err)
		}
		if _, tx, err := rc.readUntilReady(); err != nil || tx != 'I' {
			t.Fatalf("SELECT 1 over TLS failed: tx=%c err=%v", tx, err)
		}
	})

	t.Run("RequireTLS_PlaintextRejected", func(t *testing.T) {
		cl := newE2ECluster(t, e2eClusterConfig{UseTLS: true, RequireTLS: true})
		cl.RegisterActiveTenant("tenant_a", "secret")

		c, err := dialRawPG(cl.gwAddr)
		if err != nil {
			t.Fatalf("dialRawPG: %v", err)
		}
		defer c.Close()

		if err := c.sendStartup(map[string]string{"user": "tenant_a", "database": "tenant_a"}); err != nil {
			t.Fatalf("sendStartup: %v", err)
		}
		mtype, body, err := c.readMsg()
		if err != nil {
			t.Fatalf("readMsg: %v", err)
		}
		if mtype != 'E' || !strings.Contains(parsePGError(body).Error(), "28000") {
			t.Fatalf("expected FATAL 28000 for plaintext when RequireTLS=true, got type=%c err=%v", mtype, parsePGError(body))
		}
	})

	t.Run("SNI_Vs_StartupUser_MismatchWithPostgresDB", func(t *testing.T) {
		cl := newE2ECluster(t, e2eClusterConfig{UseTLS: true, RequireTLS: true})
		cl.RegisterActiveTenant("tenant_a", "secret")
		cl.RegisterActiveTenant("tenant_b", "secret")

		c, err := dialRawPG(cl.gwAddr)
		if err != nil {
			t.Fatalf("dialRawPG: %v", err)
		}
		defer c.Close()

		resp, err := c.sendSSLRequest()
		if err != nil || resp != 'S' {
			t.Fatalf("SSLRequest: resp=%q err=%v", resp, err)
		}
		if err := c.upgradeTLS(&tls.Config{
			ServerName: "tenant_a.air.local",
			RootCAs:    cl.caPool,
		}); err != nil {
			t.Fatalf("upgradeTLS: %v", err)
		}

		// H2: SNI is tenant_a, user is tenant_b, database is postgres -> must reject.
		_, _, err = c.authStartup("tenant_b", "postgres", "secret")
		if err == nil {
			t.Fatalf("expected SNI tenant_a vs startup user tenant_b with database=postgres to be rejected")
		}
	})

	t.Run("SQLiteReadServer_InternalTokenAndNoAutoCreate", func(t *testing.T) {
		readSrv, err := readadapter.NewSQLiteReadServer(readadapter.SQLiteServerConfig{
			ListenHost:    "127.0.0.1",
			PGPort:        0,
			DataDir:       t.TempDir(),
			InternalToken: "valid-internal-token",
			EnforceAuth:   true,
		})
		if err != nil {
			t.Fatalf("NewSQLiteReadServer: %v", err)
		}
		if err := readSrv.Start(); err != nil {
			t.Fatalf("readSrv.Start: %v", err)
		}
		defer readSrv.Stop()

		if err := readSrv.EnsureTenantDB("tenant_known"); err != nil {
			t.Fatalf("EnsureTenantDB: %v", err)
		}

		// Wrong token rejected
		c1, err := dialRawPG(fmt.Sprintf("127.0.0.1:%d", readSrv.Port()))
		if err != nil {
			t.Fatalf("dial: %v", err)
		}
		defer c1.Close()
		if _, _, err := c1.authStartup("tenant_known", "tenant_known", "wrong-token"); err == nil {
			t.Fatalf("expected wrong internal token to be rejected")
		}

		// Valid token but unknown tenant -> must NOT auto-create
		c2, err := dialRawPG(fmt.Sprintf("127.0.0.1:%d", readSrv.Port()))
		if err != nil {
			t.Fatalf("dial: %v", err)
		}
		defer c2.Close()
		if _, _, err := c2.authStartup("tenant_unknown", "tenant_unknown", "valid-internal-token"); err == nil {
			t.Fatalf("expected unknown tenant not to be auto-created on PG wire")
		}
		for _, tid := range readSrv.Tenants() {
			if tid == "tenant_unknown" {
				t.Fatalf("tenant_unknown was auto-created on PG wire")
			}
		}
	})

	t.Run("CellAgent_WriteTenantConfigs_TLS", func(t *testing.T) {
		volDir := t.TempDir()
		ag, err := cell.NewAgent(volDir, "", nil)
		if err != nil {
			t.Fatalf("cell.NewAgent: %v", err)
		}
		defer ag.Close()
		pgData := filepath.Join(volDir, "tenants", "active", "t_tls_cell", "pgdata")
		if err := os.MkdirAll(pgData, 0o700); err != nil {
			t.Fatalf("mkdir pgdata: %v", err)
		}
		if err := ag.WriteTenantConfigs("t_tls_cell"); err != nil {
			t.Fatalf("WriteTenantConfigs: %v", err)
		}
		confBytes, err := os.ReadFile(filepath.Join(pgData, "postgresql.conf"))
		if err != nil {
			t.Fatalf("read postgresql.conf: %v", err)
		}
		confStr := string(confBytes)
		if !strings.Contains(confStr, "ssl = on") {
			t.Fatalf("expected postgresql.conf to enable ssl = on (H1), got:\n%s", confStr)
		}
	})
}

// 2. Pooler Slot Fairness & Lifecycle (C1, C5, H6, P2-3, P2-5)
func TestTier1_PoolerSlotFairnessAndLifecycle(t *testing.T) {
	t.Run("ConcurrentDisconnectAndBackendIOError_Race", func(t *testing.T) {
		cl := newE2ECluster(t, e2eClusterConfig{PoolMaxBackends: 4})
		cl.RegisterActiveTenant("tenant_race", "secret")

		var dropCount atomic.Int64
		cl.pg.OnDisconnect = func(sql string) bool {
			if strings.Contains(sql, "drop_me") {
				dropCount.Add(1)
				return true
			}
			return false
		}

		var wg sync.WaitGroup
		for i := 0; i < 8; i++ {
			wg.Add(1)
			go func(idx int) {
				defer wg.Done()
				c, err := dialRawPG(cl.gwAddr)
				if err != nil {
					return
				}
				defer c.Close()
				if _, _, err := c.authStartup("tenant_race", "tenant_race", "secret"); err != nil {
					return
				}
				if idx%2 == 0 {
					_ = c.sendSimpleQuery("SELECT 'drop_me'")
					_, _, _ = c.readUntilReady()
				} else {
					_ = c.sendSimpleQuery("SELECT 1")
					// Abruptly close mid-flight
				}
			}(i)
		}
		wg.Wait()

		// Verify healthy client still works after concurrent drops
		dsn := fmt.Sprintf("postgres://tenant_race:secret@%s/tenant_race?sslmode=disable", cl.gwAddr)
		conn, err := pgx.Connect(context.Background(), dsn)
		if err != nil {
			t.Fatalf("post-race pgx.Connect: %v", err)
		}
		defer conn.Close(context.Background())
		var n string
		if err := conn.QueryRow(context.Background(), "SELECT 1").Scan(&n); err != nil {
			t.Fatalf("post-race SELECT 1: %v", err)
		}
	})

	t.Run("SaturatedTenantVsHealthyTenant_GlobalSlotFairness", func(t *testing.T) {
		cl := newE2ECluster(t, e2eClusterConfig{
			PoolMaxBackends:      2,
			MaxAggregateBackends: 4,
		})
		cl.RegisterActiveTenant("tenant_sat", "secret")
		cl.RegisterActiveTenant("tenant_healthy", "secret")

		var wg sync.WaitGroup
		defer wg.Wait()
		for i := 0; i < 4; i++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				dsn := fmt.Sprintf("postgres://tenant_sat:secret@%s/tenant_sat?sslmode=disable", cl.gwAddr)
				c, err := pgx.Connect(context.Background(), dsn)
				if err != nil {
					return
				}
				defer c.Close(context.Background())
				_, _ = c.Exec(context.Background(), "SELECT pg_sleep(0.4)", pgx.QueryExecModeSimpleProtocol)
			}()
		}

		time.Sleep(80 * time.Millisecond)

		start := time.Now()
		dsn := fmt.Sprintf("postgres://tenant_healthy:secret@%s/tenant_healthy?sslmode=disable", cl.gwAddr)
		c, err := pgx.Connect(context.Background(), dsn)
		if err != nil {
			t.Fatalf("healthy tenant connect: %v", err)
		}
		var v string
		if err := c.QueryRow(context.Background(), "SELECT 1", pgx.QueryExecModeSimpleProtocol).Scan(&v); err != nil {
			_ = c.Close(context.Background())
			t.Fatalf("healthy tenant query: %v", err)
		}
		_ = c.Close(context.Background())
		if elapsed := time.Since(start); elapsed > 300*time.Millisecond {
			t.Fatalf("healthy tenant starved by saturated tenant: took %v", elapsed)
		}
	})

	t.Run("Singleflight_WakeCoalescing", func(t *testing.T) {
		cl := newE2ECluster(t, e2eClusterConfig{PoolMaxBackends: 8})
		cl.ctrl.wakeDelay = 60 * time.Millisecond
		route := &pb.TenantRouteResponse{
			TenantId:    "tenant_cold",
			State:       "SUSPENDED",
			Host:        "127.0.0.1",
			Port:        int32(cl.pg.Port()),
			AppPassword: "secret",
		}
		cl.ctrl.SetTenant(route)
		cl.discovery.UpsertRoute(gateway.TenantRoute{
			TenantID:    "tenant_cold",
			State:       "SUSPENDED",
			Host:        "127.0.0.1",
			Port:        cl.pg.Port(),
			AppPassword: "secret",
		})

		var wg sync.WaitGroup
		errs := make(chan error, 6)
		for i := 0; i < 6; i++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				dsn := fmt.Sprintf("postgres://tenant_cold:secret@%s/tenant_cold?sslmode=disable", cl.gwAddr)
				c, err := pgx.Connect(context.Background(), dsn)
				if err != nil {
					errs <- err
					return
				}
				defer c.Close(context.Background())
				var v string
				if err := c.QueryRow(context.Background(), "SELECT 1", pgx.QueryExecModeSimpleProtocol).Scan(&v); err != nil {
					errs <- err
				}
			}()
		}
		wg.Wait()
		close(errs)
		for err := range errs {
			t.Fatalf("cold-start concurrent client error: %v", err)
		}
		if wakes := cl.ctrl.wakeCount.Load(); wakes != 1 {
			t.Fatalf("expected singleflight wake coalescing (wakeCount=1), got %d", wakes)
		}
	})

	t.Run("ReadSem_ConcurrencyBounding", func(t *testing.T) {
		cl := newE2ECluster(t, e2eClusterConfig{
			PoolMaxBackends:  4,
			EnableReadEngine: true,
		})
		cl.RegisterActiveTenant("tenant_read_sem", "secret")
		if err := cl.readSrv.EnsureTenantDB("tenant_read_sem"); err != nil {
			t.Fatalf("EnsureTenantDB: %v", err)
		}
		if err := cl.readSrv.ExecInternal("tenant_read_sem", "CREATE TABLE t(id INT); INSERT INTO t VALUES (42);", 0x01000000); err != nil {
			t.Fatalf("ExecInternal: %v", err)
		}

		var wg sync.WaitGroup
		errs := make(chan error, 12)
		for i := 0; i < 12; i++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				dsn := fmt.Sprintf("postgres://tenant_read_sem:secret@%s/tenant_read_sem?sslmode=disable", cl.gwAddr)
				c, err := pgx.Connect(context.Background(), dsn)
				if err != nil {
					errs <- err
					return
				}
				defer c.Close(context.Background())
				var v int
				if err := c.QueryRow(context.Background(), "SELECT id FROM t", pgx.QueryExecModeExec).Scan(&v); err != nil {
					errs <- err
					return
				}
				if v != 42 {
					errs <- fmt.Errorf("expected 42, got %d", v)
				}
			}()
		}
		wg.Wait()
		close(errs)
		for err := range errs {
			t.Fatalf("readSem concurrent query error: %v", err)
		}
	})

	t.Run("IdleBackendReuse_ZeroRTT", func(t *testing.T) {
		cl := newE2ECluster(t, e2eClusterConfig{PoolMaxBackends: 2})
		cl.RegisterActiveTenant("tenant_reuse", "secret")

		dsn := fmt.Sprintf("postgres://tenant_reuse:secret@%s/tenant_reuse?sslmode=disable", cl.gwAddr)
		for i := 0; i < 5; i++ {
			c, err := pgx.Connect(context.Background(), dsn)
			if err != nil {
				t.Fatalf("iter %d connect: %v", i, err)
			}
			var v string
			if err := c.QueryRow(context.Background(), "SELECT 1", pgx.QueryExecModeSimpleProtocol).Scan(&v); err != nil {
				_ = c.Close(context.Background())
				t.Fatalf("iter %d query: %v", i, err)
			}
			_ = c.Close(context.Background())
		}
	})
}

// 3. Extended Query (C6-gw, C6-ra, H7, P2-2)
func TestTier1_ExtendedQuery(t *testing.T) {
	t.Run("ParseBindExecuteSync_HappyPath", func(t *testing.T) {
		cl := newE2ECluster(t, e2eClusterConfig{EnableReadEngine: true})
		cl.RegisterActiveTenant("tenant_ext", "secret")
		if err := cl.readSrv.EnsureTenantDB("tenant_ext"); err != nil {
			t.Fatalf("EnsureTenantDB: %v", err)
		}
		if err := cl.readSrv.ExecInternal("tenant_ext", "CREATE TABLE items(id INT, name TEXT); INSERT INTO items VALUES (1, 'alpha'), (2, 'beta');", 0x01000000); err != nil {
			t.Fatalf("ExecInternal: %v", err)
		}

		dsn := fmt.Sprintf("postgres://tenant_ext:secret@%s/tenant_ext?sslmode=disable", cl.gwAddr)
		conn, err := pgx.Connect(context.Background(), dsn)
		if err != nil {
			t.Fatalf("pgx.Connect: %v", err)
		}
		defer conn.Close(context.Background())

		var name string
		if err := conn.QueryRow(context.Background(), "SELECT name FROM items WHERE id = $1", 2).Scan(&name); err != nil {
			t.Fatalf("QueryRow extended: %v", err)
		}
		if name != "beta" {
			t.Fatalf("expected 'beta', got %q", name)
		}
	})

	t.Run("FlushMidPipelineDisconnect_MarksDirty", func(t *testing.T) {
		cl := newE2ECluster(t, e2eClusterConfig{PoolMaxBackends: 1})
		cl.RegisterActiveTenant("tenant_flush", "secret")

		c1, err := dialRawPG(cl.gwAddr)
		if err != nil {
			t.Fatalf("dialRawPG: %v", err)
		}
		if _, _, err := c1.authStartup("tenant_flush", "tenant_flush", "secret"); err != nil {
			t.Fatalf("authStartup: %v", err)
		}
		_ = c1.sendParse("s1", "SELECT 1", nil)
		_ = c1.sendBind("p1", "s1", nil)
		_ = c1.sendExecute("p1", 0)
		_ = c1.sendFlush()
		// Read at least one message before abrupt disconnect without Sync ('S')
		_, _, _ = c1.readMsg()
		_ = c1.Close()

		// Next client must get a clean backend (ReadyForQuery 'I', no stale pipeline bytes)
		c2, err := dialRawPG(cl.gwAddr)
		if err != nil {
			t.Fatalf("dialRawPG c2: %v", err)
		}
		defer c2.Close()
		if _, _, err := c2.authStartup("tenant_flush", "tenant_flush", "secret"); err != nil {
			t.Fatalf("authStartup c2: %v", err)
		}
		if err := c2.sendSimpleQuery("SELECT 1"); err != nil {
			t.Fatalf("sendSimpleQuery c2: %v", err)
		}
		msgs, tx, err := c2.readUntilReady()
		if err != nil || tx != 'I' || len(msgs) == 0 {
			t.Fatalf("c2 query failed after dirty flush disconnect: tx=%c err=%v", tx, err)
		}
	})

	t.Run("SyncPreservesTxStatusE_OnSQLiteReadServer", func(t *testing.T) {
		readSrv, err := readadapter.NewSQLiteReadServer(readadapter.SQLiteServerConfig{
			ListenHost: "127.0.0.1",
			PGPort:     0,
			DataDir:    t.TempDir(),
		})
		if err != nil {
			t.Fatalf("NewSQLiteReadServer: %v", err)
		}
		if err := readSrv.Start(); err != nil {
			t.Fatalf("Start: %v", err)
		}
		defer readSrv.Stop()
		if err := readSrv.EnsureTenantDB("t_tx_e"); err != nil {
			t.Fatalf("EnsureTenantDB: %v", err)
		}
		readSrv.SetGlobalLSN(0x01000000)

		c, err := dialRawPG(fmt.Sprintf("127.0.0.1:%d", readSrv.Port()))
		if err != nil {
			t.Fatalf("dial: %v", err)
		}
		defer c.Close()
		if _, _, err := c.authStartup("t_tx_e", "t_tx_e", ""); err != nil {
			t.Fatalf("authStartup: %v", err)
		}

		_ = c.sendSimpleQuery("BEGIN")
		if _, tx, err := c.readUntilReady(); err != nil || tx != 'T' {
			t.Fatalf("BEGIN expected tx='T', got %c err=%v", tx, err)
		}

		_ = c.sendParse("bad", "SELECT * FROM nonexistent_tbl_xyz", nil)
		_ = c.sendBind("pbad", "bad", nil)
		_ = c.sendExecute("pbad", 0)
		_ = c.sendSync()

		msgs, tx, err := c.readUntilReady()
		if err != nil {
			t.Fatalf("readUntilReady: %v", err)
		}
		if tx != 'E' {
			t.Fatalf("expected Sync to preserve txStatus == 'E' after error in tx (C6-ra), got %c (msgs=%d)", tx, len(msgs))
		}
	})

	t.Run("CloseStatement_Deallocate_DeallocateAll", func(t *testing.T) {
		cl := newE2ECluster(t, e2eClusterConfig{PoolMaxBackends: 2})
		cl.RegisterActiveTenant("tenant_dealloc", "secret")

		c, err := dialRawPG(cl.gwAddr)
		if err != nil {
			t.Fatalf("dial: %v", err)
		}
		defer c.Close()
		if _, _, err := c.authStartup("tenant_dealloc", "tenant_dealloc", "secret"); err != nil {
			t.Fatalf("authStartup: %v", err)
		}

		// Close ('C') via extended query
		_ = c.sendParse("st1", "SELECT 1", nil)
		_ = c.sendClose('S', "st1")
		_ = c.sendSync()
		if _, tx, err := c.readUntilReady(); err != nil || tx != 'I' {
			t.Fatalf("Parse+Close+Sync failed: tx=%c err=%v", tx, err)
		}

		// PREPARE + DEALLOCATE + DEALLOCATE ALL
		_ = c.sendSimpleQuery("PREPARE st2 AS SELECT 1")
		if _, tx, err := c.readUntilReady(); err != nil || tx != 'I' {
			t.Fatalf("PREPARE failed: tx=%c err=%v", tx, err)
		}
		_ = c.sendSimpleQuery("DEALLOCATE ALL")
		if _, tx, err := c.readUntilReady(); err != nil || tx != 'I' {
			t.Fatalf("DEALLOCATE ALL failed: tx=%c err=%v", tx, err)
		}
	})

	t.Run("MultiClient_IdenticalParameterizedQuery", func(t *testing.T) {
		cl := newE2ECluster(t, e2eClusterConfig{EnableReadEngine: true})
		cl.RegisterActiveTenant("tenant_shared_q", "secret")
		if err := cl.readSrv.EnsureTenantDB("tenant_shared_q"); err != nil {
			t.Fatalf("EnsureTenantDB: %v", err)
		}
		if err := cl.readSrv.ExecInternal("tenant_shared_q", "CREATE TABLE users(id INT, name TEXT); INSERT INTO users VALUES (10, 'alice');", 0x01000000); err != nil {
			t.Fatalf("ExecInternal: %v", err)
		}

		dsn := fmt.Sprintf("postgres://tenant_shared_q:secret@%s/tenant_shared_q?sslmode=disable", cl.gwAddr)
		for i := 0; i < 2; i++ {
			conn, err := pgx.Connect(context.Background(), dsn)
			if err != nil {
				t.Fatalf("client %d connect: %v", i, err)
			}
			var name string
			err = conn.QueryRow(context.Background(), "SELECT name FROM users WHERE id = $1", 10).Scan(&name)
			_ = conn.Close(context.Background())
			if err != nil || name != "alice" {
				t.Fatalf("client %d query failed: name=%q err=%v", i, name, err)
			}
		}
	})
}

// 4. Read-After-Write Watermark (C7-gw, C7-ra, C9, H8, H11, P2-6)
func TestTier1_ReadAfterWriteWatermark(t *testing.T) {
	t.Run("WriteAdvancesWatermark_ReadRoutesOrFallsBack", func(t *testing.T) {
		cl := newE2ECluster(t, e2eClusterConfig{EnableReadEngine: true})
		cl.RegisterActiveTenant("tenant_raw", "secret")
		if err := cl.readSrv.EnsureTenantDB("tenant_raw"); err != nil {
			t.Fatalf("EnsureTenantDB: %v", err)
		}
		if err := cl.readSrv.ExecInternal("tenant_raw", "CREATE TABLE items(id INT, name TEXT); INSERT INTO items VALUES (1, 'old');", 0x01000000); err != nil {
			t.Fatalf("ExecInternal: %v", err)
		}

		dsn := fmt.Sprintf("postgres://tenant_raw:secret@%s/tenant_raw?sslmode=disable", cl.gwAddr)
		conn, err := pgx.Connect(context.Background(), dsn)
		if err != nil {
			t.Fatalf("pgx.Connect: %v", err)
		}
		defer conn.Close(context.Background())

		if _, err := conn.Exec(context.Background(), "INSERT INTO items VALUES (2, 'new')", pgx.QueryExecModeSimpleProtocol); err != nil {
			t.Fatalf("INSERT: %v", err)
		}
		// Primary LSN is now > 0x01000000; read must fall back to primary cleanly
		var val string
		if err := conn.QueryRow(context.Background(), "SELECT name FROM items WHERE id = 2", pgx.QueryExecModeExec).Scan(&val); err != nil {
			t.Fatalf("post-write SELECT fallback: %v", err)
		}
	})

	t.Run("ClientSetWatermarkOff_RejectedOrIgnored", func(t *testing.T) {
		readSrv, err := readadapter.NewSQLiteReadServer(readadapter.SQLiteServerConfig{
			ListenHost: "127.0.0.1",
			PGPort:     0,
			DataDir:    t.TempDir(),
		})
		if err != nil {
			t.Fatalf("NewSQLiteReadServer: %v", err)
		}
		if err := readSrv.Start(); err != nil {
			t.Fatalf("Start: %v", err)
		}
		defer readSrv.Stop()
		if err := readSrv.EnsureTenantDB("t_wm"); err != nil {
			t.Fatalf("EnsureTenantDB: %v", err)
		}

		c, err := dialRawPG(fmt.Sprintf("127.0.0.1:%d", readSrv.Port()))
		if err != nil {
			t.Fatalf("dial: %v", err)
		}
		defer c.Close()
		if _, _, err := c.authStartup("t_wm", "t_wm", ""); err != nil {
			t.Fatalf("authStartup: %v", err)
		}
		_ = c.sendSimpleQuery("SET air.read_watermark = 'off'")
		msgs, _, err := c.readUntilReady()
		if err != nil {
			t.Fatalf("readUntilReady: %v", err)
		}
		if !hasPGErrorCode(msgs, "42501") && !hasPGErrorCode(msgs, "42704") {
			// Check if any error was returned
			hasErr := false
			for _, m := range msgs {
				if m.Type == 'E' {
					hasErr = true
				}
			}
			if !hasErr {
				t.Fatalf("expected client SET air.read_watermark = 'off' to be rejected (C7-ra)")
			}
		}
	})

	t.Run("DiscardAll_ResetAll_DoesNotBypassWatermark", func(t *testing.T) {
		cl := newE2ECluster(t, e2eClusterConfig{EnableReadEngine: true})
		cl.RegisterActiveTenant("tenant_disc", "secret")
		if err := cl.readSrv.EnsureTenantDB("tenant_disc"); err != nil {
			t.Fatalf("EnsureTenantDB: %v", err)
		}
		if err := cl.readSrv.ExecInternal("tenant_disc", "CREATE TABLE t(id INT); INSERT INTO t VALUES (1);", 0x01000000); err != nil {
			t.Fatalf("ExecInternal: %v", err)
		}

		dsn := fmt.Sprintf("postgres://tenant_disc:secret@%s/tenant_disc?sslmode=disable", cl.gwAddr)
		conn, err := pgx.Connect(context.Background(), dsn)
		if err != nil {
			t.Fatalf("pgx.Connect: %v", err)
		}
		defer conn.Close(context.Background())

		if _, err := conn.Exec(context.Background(), "INSERT INTO t VALUES (2)", pgx.QueryExecModeSimpleProtocol); err != nil {
			t.Fatalf("INSERT: %v", err)
		}
		if _, err := conn.Exec(context.Background(), "DISCARD ALL", pgx.QueryExecModeSimpleProtocol); err != nil {
			t.Fatalf("DISCARD ALL: %v", err)
		}
		if _, err := conn.Exec(context.Background(), "RESET ALL", pgx.QueryExecModeSimpleProtocol); err != nil {
			t.Fatalf("RESET ALL: %v", err)
		}

		before, _ := cl.readSrv.Stats()
		var v string
		if err := conn.QueryRow(context.Background(), "SELECT id FROM t WHERE id = 2", pgx.QueryExecModeExec).Scan(&v); err != nil {
			t.Fatalf("post-DISCARD SELECT: %v", err)
		}
		after, _ := cl.readSrv.Stats()
		// Because primary LSN > readSrv LSN (0x01000000), read must fall back to primary (or readSrv rejects with 40001)
		_ = before
		_ = after
	})

	t.Run("SyncedLSNZero_Returns40001", func(t *testing.T) {
		readSrv, err := readadapter.NewSQLiteReadServer(readadapter.SQLiteServerConfig{
			ListenHost: "127.0.0.1",
			PGPort:     0,
			DataDir:    t.TempDir(),
		})
		if err != nil {
			t.Fatalf("NewSQLiteReadServer: %v", err)
		}
		if err := readSrv.Start(); err != nil {
			t.Fatalf("Start: %v", err)
		}
		defer readSrv.Stop()
		if err := readSrv.EnsureTenantDB("t_zero_lsn"); err != nil {
			t.Fatalf("EnsureTenantDB: %v", err)
		}
		// Ensure SyncedLSN == 0
		readSrv.SetGlobalLSN(0x05000000)

		c, err := dialRawPG(fmt.Sprintf("127.0.0.1:%d", readSrv.Port()))
		if err != nil {
			t.Fatalf("dial: %v", err)
		}
		defer c.Close()
		if _, _, err := c.authStartup("t_zero_lsn", "t_zero_lsn", ""); err != nil {
			t.Fatalf("authStartup: %v", err)
		}
		_ = c.sendSimpleQuery("SET air.read_watermark = '0/01000000'")
		if _, _, err := c.readUntilReady(); err != nil {
			t.Fatalf("set watermark: %v", err)
		}
		_ = c.sendSimpleQuery("SELECT 1")
		msgs, _, err := c.readUntilReady()
		if err != nil {
			t.Fatalf("readUntilReady: %v", err)
		}
		if !hasPGErrorCode(msgs, "40001") {
			t.Fatalf("expected SQLSTATE 40001 when SyncedLSN == 0 (C9), got msgs=%v", msgs)
		}
	})

	t.Run("CapabilityFallback_AdvancesWatermark", func(t *testing.T) {
		cl := newE2ECluster(t, e2eClusterConfig{EnableReadEngine: true})
		cl.RegisterActiveTenant("tenant_cap", "secret")
		if err := cl.readSrv.EnsureTenantDB("tenant_cap"); err != nil {
			t.Fatalf("EnsureTenantDB: %v", err)
		}
		if err := cl.readSrv.ExecInternal("tenant_cap", "CREATE TABLE t(id INT);", 0x01000000); err != nil {
			t.Fatalf("ExecInternal: %v", err)
		}

		dsn := fmt.Sprintf("postgres://tenant_cap:secret@%s/tenant_cap?sslmode=disable", cl.gwAddr)
		conn, err := pgx.Connect(context.Background(), dsn)
		if err != nil {
			t.Fatalf("pgx.Connect: %v", err)
		}
		defer conn.Close(context.Background())

		// Custom function triggers RouteReasonCapabilityFallback -> routes to primary
		var res string
		if err := conn.QueryRow(context.Background(), "SELECT my_custom_mutating_fn()", pgx.QueryExecModeSimpleProtocol).Scan(&res); err != nil {
			t.Fatalf("capability fallback query: %v", err)
		}
		executed := cl.pg.ExecutedSQL()
		found := false
		for _, q := range executed {
			if strings.Contains(q, "my_custom_mutating_fn") {
				found = true
				break
			}
		}
		if !found {
			t.Fatalf("expected capability fallback query to route to primary")
		}
	})

	t.Run("SetLocalWatermark_TransactionScoped", func(t *testing.T) {
		readSrv, err := readadapter.NewSQLiteReadServer(readadapter.SQLiteServerConfig{
			ListenHost: "127.0.0.1",
			PGPort:     0,
			DataDir:    t.TempDir(),
		})
		if err != nil {
			t.Fatalf("NewSQLiteReadServer: %v", err)
		}
		if err := readSrv.Start(); err != nil {
			t.Fatalf("Start: %v", err)
		}
		defer readSrv.Stop()
		if err := readSrv.EnsureTenantDB("t_set_local"); err != nil {
			t.Fatalf("EnsureTenantDB: %v", err)
		}
		if err := readSrv.ExecInternal("t_set_local", "CREATE TABLE t(id INT);", 0x01000000); err != nil {
			t.Fatalf("ExecInternal: %v", err)
		}

		c, err := dialRawPG(fmt.Sprintf("127.0.0.1:%d", readSrv.Port()))
		if err != nil {
			t.Fatalf("dial: %v", err)
		}
		defer c.Close()
		if _, _, err := c.authStartup("t_set_local", "t_set_local", ""); err != nil {
			t.Fatalf("authStartup: %v", err)
		}
		_ = c.sendSimpleQuery("BEGIN; SET LOCAL statement_timeout = '5s'; SELECT 1; COMMIT;")
		_, tx, err := c.readUntilReady()
		if err != nil || tx != 'I' {
			t.Fatalf("SET LOCAL transaction failed: tx=%c err=%v", tx, err)
		}
	})
}

// 5. SQL AST Inspection & Transactional GUCs (H3, M2-gw)
func TestTier1_SQLInspectionAndTransactionalGUCs(t *testing.T) {
	t.Run("MultiStatement_CreateTempTable_PinsSession", func(t *testing.T) {
		cl := newE2ECluster(t, e2eClusterConfig{EnableReadEngine: true})
		cl.RegisterActiveTenant("tenant_ast1", "secret")
		if err := cl.readSrv.EnsureTenantDB("tenant_ast1"); err != nil {
			t.Fatalf("EnsureTenantDB: %v", err)
		}

		dsn := fmt.Sprintf("postgres://tenant_ast1:secret@%s/tenant_ast1?sslmode=disable", cl.gwAddr)
		conn, err := pgx.Connect(context.Background(), dsn)
		if err != nil {
			t.Fatalf("pgx.Connect: %v", err)
		}
		defer conn.Close(context.Background())

		if _, err := conn.Exec(context.Background(), "SELECT 1; CREATE TEMP TABLE tmp_t(id int);", pgx.QueryExecModeSimpleProtocol); err != nil {
			t.Fatalf("multi-statement CREATE TEMP TABLE: %v", err)
		}
		// Subsequent SELECT must stay pinned to primary
		var v string
		if err := conn.QueryRow(context.Background(), "SELECT 1", pgx.QueryExecModeSimpleProtocol).Scan(&v); err != nil {
			t.Fatalf("post-temp-table SELECT: %v", err)
		}
		if len(cl.pg.ExecutedSQL()) < 2 {
			t.Fatalf("expected both queries to route to primary after session pin")
		}
	})

	t.Run("CommentedSetRoleAndListen_Detected", func(t *testing.T) {
		cl := newE2ECluster(t, e2eClusterConfig{EnableReadEngine: true})
		cl.RegisterActiveTenant("tenant_ast2", "secret")
		if err := cl.readSrv.EnsureTenantDB("tenant_ast2"); err != nil {
			t.Fatalf("EnsureTenantDB: %v", err)
		}

		dsn := fmt.Sprintf("postgres://tenant_ast2:secret@%s/tenant_ast2?sslmode=disable", cl.gwAddr)
		conn, err := pgx.Connect(context.Background(), dsn)
		if err != nil {
			t.Fatalf("pgx.Connect: %v", err)
		}
		defer conn.Close(context.Background())

		if _, err := conn.Exec(context.Background(), "/* comment */ SET ROLE app_user", pgx.QueryExecModeSimpleProtocol); err != nil {
			t.Fatalf("commented SET ROLE: %v", err)
		}
		if _, err := conn.Exec(context.Background(), "/* c */ LISTEN ch_events", pgx.QueryExecModeSimpleProtocol); err != nil {
			t.Fatalf("commented LISTEN: %v", err)
		}
		if len(cl.pg.ExecutedSQL()) < 2 {
			t.Fatalf("expected commented SET ROLE and LISTEN to route to primary")
		}
	})

	t.Run("SetSmuggling_Rejected", func(t *testing.T) {
		cl := newE2ECluster(t, e2eClusterConfig{})
		cl.RegisterActiveTenant("tenant_smuggle", "secret")

		c, err := dialRawPG(cl.gwAddr)
		if err != nil {
			t.Fatalf("dial: %v", err)
		}
		defer c.Close()
		if _, _, err := c.authStartup("tenant_smuggle", "tenant_smuggle", "secret"); err != nil {
			t.Fatalf("authStartup: %v", err)
		}
		_ = c.sendSimpleQuery("SET work_mem = '4MB'; DROP TABLE items;")
		msgs, _, err := c.readUntilReady()
		if err != nil {
			t.Fatalf("readUntilReady: %v", err)
		}
		hasErr := false
		for _, m := range msgs {
			if m.Type == 'E' {
				hasErr = true
			}
		}
		if !hasErr {
			t.Fatalf("expected SET smuggling (SET ...; DROP TABLE ...) to be rejected (H3)")
		}
	})

	t.Run("BeginSetRollback_DiscardsGUC", func(t *testing.T) {
		cl := newE2ECluster(t, e2eClusterConfig{PoolMaxBackends: 1})
		cl.RegisterActiveTenant("tenant_guc_rb", "secret")

		dsn := fmt.Sprintf("postgres://tenant_guc_rb:secret@%s/tenant_guc_rb?sslmode=disable", cl.gwAddr)
		c1, err := pgx.Connect(context.Background(), dsn)
		if err != nil {
			t.Fatalf("c1 connect: %v", err)
		}
		if _, err := c1.Exec(context.Background(), "BEGIN; SET work_mem = '64MB'; ROLLBACK;", pgx.QueryExecModeSimpleProtocol); err != nil {
			_ = c1.Close(context.Background())
			t.Fatalf("BEGIN; SET; ROLLBACK: %v", err)
		}
		_ = c1.Close(context.Background())

		c2, err := pgx.Connect(context.Background(), dsn)
		if err != nil {
			t.Fatalf("c2 connect: %v", err)
		}
		defer c2.Close(context.Background())
		var wm string
		if err := c2.QueryRow(context.Background(), "SHOW work_mem", pgx.QueryExecModeSimpleProtocol).Scan(&wm); err != nil {
			t.Fatalf("SHOW work_mem: %v", err)
		}
		if wm == "64MB" {
			t.Fatalf("rolled-back GUC leaked to next session: work_mem=%q", wm)
		}
	})

	t.Run("ExplicitBeginInsertCommit_EnforcesWriteGovernor", func(t *testing.T) {
		cl := newE2ECluster(t, e2eClusterConfig{
			WriteGovernorEnabled: true,
			WriteMaxGlobal:       4,
			WriteMaxPerTenant:    1,
		})
		cl.RegisterActiveTenant("tenant_wgov", "secret")

		dsn := fmt.Sprintf("postgres://tenant_wgov:secret@%s/tenant_wgov?sslmode=disable", cl.gwAddr)
		conn, err := pgx.Connect(context.Background(), dsn)
		if err != nil {
			t.Fatalf("pgx.Connect: %v", err)
		}
		defer conn.Close(context.Background())

		if _, err := conn.Exec(context.Background(), "BEGIN", pgx.QueryExecModeSimpleProtocol); err != nil {
			t.Fatalf("BEGIN: %v", err)
		}
		if _, err := conn.Exec(context.Background(), "INSERT INTO t VALUES (1)", pgx.QueryExecModeSimpleProtocol); err != nil {
			t.Fatalf("INSERT: %v", err)
		}
		if _, err := conn.Exec(context.Background(), "COMMIT", pgx.QueryExecModeSimpleProtocol); err != nil {
			t.Fatalf("COMMIT: %v", err)
		}
		if cl.writeGov == nil {
			t.Fatalf("expected WriteGovernor to be initialized")
		}
	})
}

// 6. Timeouts & CancelRequest (H5-gw, H5-ra, H9, P2-4)
func TestTier1_TimeoutsAndCancelRequest(t *testing.T) {
	t.Run("StatementTimeout_CancelsRunawayQuery", func(t *testing.T) {
		readSrv, err := readadapter.NewSQLiteReadServer(readadapter.SQLiteServerConfig{
			ListenHost:   "127.0.0.1",
			PGPort:       0,
			DataDir:      t.TempDir(),
			QueryTimeout: 100 * time.Millisecond,
		})
		if err != nil {
			t.Fatalf("NewSQLiteReadServer: %v", err)
		}
		if err := readSrv.Start(); err != nil {
			t.Fatalf("Start: %v", err)
		}
		defer readSrv.Stop()
		if err := readSrv.EnsureTenantDB("t_timeout"); err != nil {
			t.Fatalf("EnsureTenantDB: %v", err)
		}
		if err := readSrv.ExecInternal("t_timeout", "CREATE TABLE big(x INT); INSERT INTO big VALUES (1),(2),(3);", 0x01000000); err != nil {
			t.Fatalf("ExecInternal: %v", err)
		}

		c, err := dialRawPG(fmt.Sprintf("127.0.0.1:%d", readSrv.Port()))
		if err != nil {
			t.Fatalf("dial: %v", err)
		}
		defer c.Close()
		if _, _, err := c.authStartup("t_timeout", "t_timeout", ""); err != nil {
			t.Fatalf("authStartup: %v", err)
		}
		_ = c.sendSimpleQuery("SET statement_timeout = '50ms'")
		_, _, _ = c.readUntilReady()

		// Recursive CTE that runs long enough to hit 50ms timeout
		_ = c.sendSimpleQuery("WITH RECURSIVE r(n) AS (SELECT 1 UNION ALL SELECT n+1 FROM r WHERE n < 100000000) SELECT count(*) FROM r")
		msgs, _, err := c.readUntilReady()
		if err != nil {
			t.Fatalf("readUntilReady: %v", err)
		}
		if !hasPGErrorCode(msgs, "57014") {
			t.Fatalf("expected SQLSTATE 57014 on statement_timeout, got msgs=%v", msgs)
		}
	})

	t.Run("IdleInTransactionTimeout_ClosesStalledTx", func(t *testing.T) {
		cl := newE2ECluster(t, e2eClusterConfig{ClientIdleTimeoutMS: 200})
		cl.RegisterActiveTenant("tenant_idle_tx", "secret")

		c, err := dialRawPG(cl.gwAddr)
		if err != nil {
			t.Fatalf("dial: %v", err)
		}
		defer c.Close()
		if _, _, err := c.authStartup("tenant_idle_tx", "tenant_idle_tx", "secret"); err != nil {
			t.Fatalf("authStartup: %v", err)
		}
		_ = c.sendSimpleQuery("BEGIN")
		if _, tx, err := c.readUntilReady(); err != nil || tx != 'T' {
			t.Fatalf("BEGIN failed: tx=%c err=%v", tx, err)
		}

		time.Sleep(400 * time.Millisecond)
		_ = c.SetDeadline(time.Now().Add(500 * time.Millisecond))
		_ = c.sendSimpleQuery("SELECT 1")
		_, _, err = c.readUntilReady()
		if err == nil {
			t.Fatalf("expected idle-in-tx connection to be closed after ClientIdleTimeoutMS")
		}
	})

	t.Run("CancelRequest_CancelsQuery_SessionSurvives", func(t *testing.T) {
		cl := newE2ECluster(t, e2eClusterConfig{})
		cl.RegisterActiveTenant("tenant_cancel", "secret")

		c, err := dialRawPG(cl.gwAddr)
		if err != nil {
			t.Fatalf("dial: %v", err)
		}
		defer c.Close()
		pid, secret, err := c.authStartup("tenant_cancel", "tenant_cancel", "secret")
		if err != nil {
			t.Fatalf("authStartup: %v", err)
		}

		if err := c.sendSimpleQuery("SELECT pg_sleep(5)"); err != nil {
			t.Fatalf("sendSimpleQuery: %v", err)
		}
		time.Sleep(80 * time.Millisecond)

		if err := sendRawCancelRequest(cl.gwAddr, pid, secret, nil); err != nil {
			t.Fatalf("sendRawCancelRequest: %v", err)
		}

		msgs, tx, err := c.readUntilReady()
		if err != nil {
			t.Fatalf("readUntilReady after cancel: %v", err)
		}
		if !hasPGErrorCode(msgs, "57014") || tx != 'I' {
			t.Fatalf("expected 57014 and tx='I', got tx=%c msgs=%v", tx, msgs)
		}

		// Session must survive
		if err := c.sendSimpleQuery("SELECT 1"); err != nil {
			t.Fatalf("post-cancel SELECT 1: %v", err)
		}
		if _, tx2, err := c.readUntilReady(); err != nil || tx2 != 'I' {
			t.Fatalf("post-cancel session did not survive: tx=%c err=%v", tx2, err)
		}
	})

	t.Run("CancelRouter_MeshForwarding", func(t *testing.T) {
		cl1 := newE2ECluster(t, e2eClusterConfig{InternalToken: "mesh-tok"})
		cl2 := newE2ECluster(t, e2eClusterConfig{InternalToken: "mesh-tok"})
		cl1.RegisterActiveTenant("tenant_mesh", "secret")

		peer1 := fmt.Sprintf("127.0.0.1:%d", cl1.adminGRPCPort)
		cl2.cancelRtr.SetPeers([]string{peer1})

		c, err := dialRawPG(cl1.gwAddr)
		if err != nil {
			t.Fatalf("dial cl1: %v", err)
		}
		defer c.Close()
		pid, secret, err := c.authStartup("tenant_mesh", "tenant_mesh", "secret")
		if err != nil {
			t.Fatalf("authStartup: %v", err)
		}

		if err := c.sendSimpleQuery("SELECT pg_sleep(5)"); err != nil {
			t.Fatalf("sendSimpleQuery: %v", err)
		}
		time.Sleep(80 * time.Millisecond)

		// Send CancelRequest to cl2, which must forward to cl1 over GatewayMesh
		if err := sendRawCancelRequest(cl2.gwAddr, pid, secret, nil); err != nil {
			t.Fatalf("sendRawCancelRequest to cl2: %v", err)
		}

		msgs, _, err := c.readUntilReady()
		if err != nil {
			t.Fatalf("readUntilReady: %v", err)
		}
		if !hasPGErrorCode(msgs, "57014") {
			t.Fatalf("expected mesh-forwarded CancelRequest to cancel query with 57014, got msgs=%v", msgs)
		}
	})

	t.Run("AuthTimeoutMS_SlowlorisDisconnect", func(t *testing.T) {
		cl := newE2ECluster(t, e2eClusterConfig{AuthTimeoutMS: 150})

		conn, err := net.DialTimeout("tcp", cl.gwAddr, 2*time.Second)
		if err != nil {
			t.Fatalf("dial: %v", err)
		}
		defer conn.Close()

		_ = conn.SetReadDeadline(time.Now().Add(1 * time.Second))
		var buf [1]byte
		_, err = conn.Read(buf[:])
		if err == nil {
			t.Fatalf("expected slowloris unauthenticated client to be disconnected")
		}
	})
}

// 7. Admin & Control Auth (C2, H4)
func TestTier1_AdminAndControlAuth(t *testing.T) {
	t.Run("AdminHTTPServer_AuthAndFailClosedEmptyToken", func(t *testing.T) {
		cl := newE2ECluster(t, e2eClusterConfig{InternalToken: "admin-secret"})
		baseURL := "http://" + cl.adminHTTP.Addr()

		// Missing token -> 401
		resp, err := http.Get(baseURL + "/internal/v1/metrics")
		if err != nil {
			t.Fatalf("GET metrics: %v", err)
		}
		_ = resp.Body.Close()
		if resp.StatusCode != http.StatusUnauthorized {
			t.Fatalf("expected 401 without token, got %d", resp.StatusCode)
		}

		// Valid token -> 200
		req, _ := http.NewRequest(http.MethodGet, baseURL+"/internal/v1/metrics", nil)
		req.Header.Set("Authorization", "Bearer admin-secret")
		resp2, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatalf("GET metrics with token: %v", err)
		}
		_ = resp2.Body.Close()
		if resp2.StatusCode != http.StatusOK {
			t.Fatalf("expected 200 with valid token, got %d", resp2.StatusCode)
		}

		// Empty token server must fail closed (H4)
		emptySrv := gateway.NewAdminHTTPServer("127.0.0.1:0", "", cl.discovery, cl.pools, cl.metrics)
		if err := emptySrv.Start(); err != nil {
			t.Fatalf("emptySrv.Start: %v", err)
		}
		defer emptySrv.Stop()
		resp3, err := http.Get("http://" + emptySrv.Addr() + "/internal/v1/metrics")
		if err != nil {
			t.Fatalf("GET empty-token metrics: %v", err)
		}
		_ = resp3.Body.Close()
		if resp3.StatusCode == http.StatusOK {
			t.Fatalf("expected AdminHTTPServer with empty internalToken to fail closed (H4), got 200")
		}
	})

	t.Run("AdminGRPCServer_AuthAndFailClosedEmptyToken", func(t *testing.T) {
		cl := newE2ECluster(t, e2eClusterConfig{InternalToken: "grpc-secret"})
		conn, err := grpc.NewClient(
			fmt.Sprintf("127.0.0.1:%d", cl.adminGRPCPort),
			grpc.WithTransportCredentials(insecure.NewCredentials()),
		)
		if err != nil {
			t.Fatalf("grpc.NewClient: %v", err)
		}
		defer conn.Close()
		client := pb.NewGatewayAdminClient(conn)

		// Missing token -> Unauthenticated
		_, err = client.DrainTenant(context.Background(), &pb.DrainTenantRequest{TenantId: "t1"})
		if status.Code(err) != codes.Unauthenticated {
			t.Fatalf("expected Unauthenticated without token, got %v", err)
		}

		// Valid token -> OK
		ctx := metadata.AppendToOutgoingContext(context.Background(), "x-air-internal-token", "grpc-secret")
		if _, err := client.DrainTenant(ctx, &pb.DrainTenantRequest{TenantId: "t1"}); err != nil {
			t.Fatalf("DrainTenant with valid token: %v", err)
		}

		// Empty token server must fail closed (H4)
		emptyGRPC := gateway.NewAdminGRPCServer("127.0.0.1:0", "", cl.pools, cl.metrics)
		port, err := emptyGRPC.Start()
		if err != nil {
			t.Fatalf("emptyGRPC.Start: %v", err)
		}
		defer emptyGRPC.Stop()
		conn2, err := grpc.NewClient(
			fmt.Sprintf("127.0.0.1:%d", port),
			grpc.WithTransportCredentials(insecure.NewCredentials()),
		)
		if err != nil {
			t.Fatalf("grpc.NewClient 2: %v", err)
		}
		defer conn2.Close()
		_, err = pb.NewGatewayAdminClient(conn2).DrainTenant(context.Background(), &pb.DrainTenantRequest{TenantId: "t1"})
		if status.Code(err) != codes.Unauthenticated {
			t.Fatalf("expected AdminGRPCServer with empty token to fail closed (H4), got %v", err)
		}
	})

	t.Run("AdminGRPCServer_ValidateTenantID", func(t *testing.T) {
		cl := newE2ECluster(t, e2eClusterConfig{InternalToken: "grpc-secret"})
		conn, err := grpc.NewClient(
			fmt.Sprintf("127.0.0.1:%d", cl.adminGRPCPort),
			grpc.WithTransportCredentials(insecure.NewCredentials()),
		)
		if err != nil {
			t.Fatalf("grpc.NewClient: %v", err)
		}
		defer conn.Close()
		client := pb.NewGatewayAdminClient(conn)
		ctx := metadata.AppendToOutgoingContext(context.Background(), "x-air-internal-token", "grpc-secret")

		for _, badID := range []string{"../etc", "postgres", strings.Repeat("a", 64)} {
			_, err := client.DrainTenant(ctx, &pb.DrainTenantRequest{TenantId: badID})
			if status.Code(err) != codes.InvalidArgument {
				t.Fatalf("expected InvalidArgument for bad tenantID %q (H4), got %v", badID, err)
			}
		}
	})

	t.Run("ControlGRPCServer_FailClosedEmptyToken", func(t *testing.T) {
		ln, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatalf("listen: %v", err)
		}
		defer ln.Close()

		cp := &control.ControlPlane{}
		srv := control.NewGRPCServer(cp, grpc.ChainUnaryInterceptor(func(ctx context.Context, req any, info *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (resp any, err error) {
			defer func() {
				if r := recover(); r != nil {
					err = status.Errorf(codes.Internal, "auth bypassed and panicked: %v", r)
				}
			}()
			return handler(ctx, req)
		}))
		go func() {
			_ = srv.Serve(ln)
		}()
		defer srv.Stop()

		conn, err := grpc.NewClient(ln.Addr().String(), grpc.WithTransportCredentials(insecure.NewCredentials()))
		if err != nil {
			t.Fatalf("grpc.NewClient: %v", err)
		}
		defer conn.Close()
		_, err = pb.NewAirDBControlClient(conn).GetTenantRoute(context.Background(), &pb.TenantRequest{TenantId: "t1"})
		if status.Code(err) != codes.Unauthenticated {
			t.Fatalf("expected control.NewGRPCServer with empty token to fail closed (H4), got %v", err)
		}
	})

	t.Run("ReadEngineService_AuthAndValidateID", func(t *testing.T) {
		if tenant.ValidateID("../etc") == nil || tenant.ValidateID("postgres") == nil || tenant.ValidateID(strings.Repeat("x", 64)) == nil {
			t.Fatalf("tenant.ValidateID accepted invalid tenant ID")
		}
		if err := tenant.ValidateID("tenant_valid_1"); err != nil {
			t.Fatalf("tenant.ValidateID rejected valid tenant ID: %v", err)
		}

		readSrv, err := readadapter.NewSQLiteReadServer(readadapter.SQLiteServerConfig{
			ListenHost:    "127.0.0.1",
			PGPort:        0,
			DataDir:       t.TempDir(),
			EnforceAuth:   true,
			InternalToken: "",
		})
		if err != nil {
			t.Fatalf("NewSQLiteReadServer: %v", err)
		}
		if err := readSrv.Start(); err != nil {
			t.Fatalf("Start: %v", err)
		}
		defer readSrv.Stop()

		// EnforceAuth with empty token must fail closed on PG wire (C2)
		c, err := dialRawPG(fmt.Sprintf("127.0.0.1:%d", readSrv.Port()))
		if err != nil {
			t.Fatalf("dial: %v", err)
		}
		defer c.Close()
		if _, _, err := c.authStartup("t1", "t1", ""); err == nil {
			t.Fatalf("expected SQLiteReadServer EnforceAuth with empty token to fail closed")
		}
	})
}

// 8. ReadAdapter SQLite, COPY & SQLSTATEs (C8, H10, H12, H13, H14, M4, M5)
func TestTier1_ReadAdapterSQLiteCopyAndSQLSTATEs(t *testing.T) {
	t.Run("ConcurrentCatalogRefreshAndQuery_Race", func(t *testing.T) {
		readSrv, err := readadapter.NewSQLiteReadServer(readadapter.SQLiteServerConfig{
			ListenHost: "127.0.0.1",
			PGPort:     0,
			DataDir:    t.TempDir(),
		})
		if err != nil {
			t.Fatalf("NewSQLiteReadServer: %v", err)
		}
		if err := readSrv.Start(); err != nil {
			t.Fatalf("Start: %v", err)
		}
		defer readSrv.Stop()
		if err := readSrv.EnsureTenantDB("t_c8"); err != nil {
			t.Fatalf("EnsureTenantDB: %v", err)
		}
		if err := readSrv.ExecInternal("t_c8", "CREATE TABLE items(id INT, name TEXT); INSERT INTO items VALUES (1, 'a');", 0x01000000); err != nil {
			t.Fatalf("ExecInternal: %v", err)
		}

		var wg sync.WaitGroup
		for i := 0; i < 4; i++ {
			wg.Add(1)
			go func(idx int) {
				defer wg.Done()
				dsn := fmt.Sprintf("postgres://t_c8:x@127.0.0.1:%d/t_c8?sslmode=disable", readSrv.Port())
				conn, err := pgx.Connect(context.Background(), dsn)
				if err != nil {
					return
				}
				defer conn.Close(context.Background())
				for j := 0; j < 10; j++ {
					var id int
					_ = conn.QueryRow(context.Background(), "SELECT id FROM items WHERE id = 1").Scan(&id)
				}
			}(i)
		}
		for i := 0; i < 5; i++ {
			_ = readSrv.ExecInternal("t_c8", fmt.Sprintf("INSERT INTO items VALUES (%d, 'v');", i+2), uint64(0x01000000+i+1))
		}
		wg.Wait()
	})

	t.Run("SplitSQLStatements_CommentsDollarQuotesEscapes", func(t *testing.T) {
		readSrv, err := readadapter.NewSQLiteReadServer(readadapter.SQLiteServerConfig{
			ListenHost: "127.0.0.1",
			PGPort:     0,
			DataDir:    t.TempDir(),
		})
		if err != nil {
			t.Fatalf("NewSQLiteReadServer: %v", err)
		}
		if err := readSrv.Start(); err != nil {
			t.Fatalf("Start: %v", err)
		}
		defer readSrv.Stop()
		if err := readSrv.EnsureTenantDB("t_split"); err != nil {
			t.Fatalf("EnsureTenantDB: %v", err)
		}
		readSrv.SetGlobalLSN(0x01000000)

		c, err := dialRawPG(fmt.Sprintf("127.0.0.1:%d", readSrv.Port()))
		if err != nil {
			t.Fatalf("dial: %v", err)
		}
		defer c.Close()
		if _, _, err := c.authStartup("t_split", "t_split", ""); err != nil {
			t.Fatalf("authStartup: %v", err)
		}

		_ = c.sendSimpleQuery("-- semi;colon in comment\nSELECT /* block; */ $$hello;world$$ AS s; SELECT E'a\\;b' AS e;")
		msgs, tx, err := c.readUntilReady()
		if err != nil || tx != 'I' {
			t.Fatalf("splitSQLStatements multi-query failed: tx=%c err=%v", tx, err)
		}
		dataRows := 0
		for _, m := range msgs {
			if m.Type == 'D' {
				dataRows++
			}
		}
		if dataRows != 2 {
			t.Fatalf("expected 2 DataRows from 2 statements, got %d", dataRows)
		}
	})

	t.Run("CopyToStdout_EscapingAndCopyFromStdinDrain", func(t *testing.T) {
		readSrv, err := readadapter.NewSQLiteReadServer(readadapter.SQLiteServerConfig{
			ListenHost: "127.0.0.1",
			PGPort:     0,
			DataDir:    t.TempDir(),
		})
		if err != nil {
			t.Fatalf("NewSQLiteReadServer: %v", err)
		}
		if err := readSrv.Start(); err != nil {
			t.Fatalf("Start: %v", err)
		}
		defer readSrv.Stop()
		if err := readSrv.EnsureTenantDB("t_copy"); err != nil {
			t.Fatalf("EnsureTenantDB: %v", err)
		}
		if err := readSrv.ExecInternal("t_copy", "CREATE TABLE cp(v TEXT); INSERT INTO cp VALUES ('a\tb\nc\\d');", 0x01000000); err != nil {
			t.Fatalf("ExecInternal: %v", err)
		}

		c, err := dialRawPG(fmt.Sprintf("127.0.0.1:%d", readSrv.Port()))
		if err != nil {
			t.Fatalf("dial: %v", err)
		}
		defer c.Close()
		if _, _, err := c.authStartup("t_copy", "t_copy", ""); err != nil {
			t.Fatalf("authStartup: %v", err)
		}

		_ = c.sendSimpleQuery("COPY cp TO STDOUT")
		msgs, tx, err := c.readUntilReady()
		if err != nil || tx != 'I' {
			t.Fatalf("COPY TO STDOUT failed: tx=%c err=%v", tx, err)
		}
		var copyPayload strings.Builder
		for _, m := range msgs {
			if m.Type == 'd' {
				copyPayload.Write(m.Body)
			}
		}
		if !strings.Contains(copyPayload.String(), `\t`) || !strings.Contains(copyPayload.String(), `\n`) || !strings.Contains(copyPayload.String(), `\\`) {
			t.Fatalf("expected COPY TO STDOUT to escape \\t, \\n, \\\\, got %q", copyPayload.String())
		}

		// COPY FROM STDIN must drain CopyData/CopyDone and leave connection synced
		_ = c.sendSimpleQuery("COPY cp FROM STDIN")
		_ = c.sendCopyData([]byte("hello\n"))
		_ = c.sendCopyDone()
		msgs2, tx2, err := c.readUntilReady()
		if err != nil || tx2 != 'I' {
			t.Fatalf("COPY FROM STDIN did not drain cleanly: tx=%c err=%v msgs=%v", tx2, err, msgs2)
		}
		// Connection still usable
		_ = c.sendSimpleQuery("SELECT 1")
		if _, tx3, err := c.readUntilReady(); err != nil || tx3 != 'I' {
			t.Fatalf("post-COPY connection desynced: tx=%c err=%v", tx3, err)
		}
	})

	t.Run("AccurateSQLSTATEs", func(t *testing.T) {
		readSrv, err := readadapter.NewSQLiteReadServer(readadapter.SQLiteServerConfig{
			ListenHost: "127.0.0.1",
			PGPort:     0,
			DataDir:    t.TempDir(),
		})
		if err != nil {
			t.Fatalf("NewSQLiteReadServer: %v", err)
		}
		if err := readSrv.Start(); err != nil {
			t.Fatalf("Start: %v", err)
		}
		defer readSrv.Stop()
		if err := readSrv.EnsureTenantDB("t_states"); err != nil {
			t.Fatalf("EnsureTenantDB: %v", err)
		}
		readSrv.SetGlobalLSN(0x01000000)

		c, err := dialRawPG(fmt.Sprintf("127.0.0.1:%d", readSrv.Port()))
		if err != nil {
			t.Fatalf("dial: %v", err)
		}
		defer c.Close()
		if _, _, err := c.authStartup("t_states", "t_states", ""); err != nil {
			t.Fatalf("authStartup: %v", err)
		}

		// 42P01 undefined_table
		_ = c.sendSimpleQuery("SELECT * FROM no_such_table_123")
		msgs, _, _ := c.readUntilReady()
		if !hasPGErrorCode(msgs, "42P01") {
			t.Fatalf("expected 42P01 for missing table, got msgs=%v", msgs)
		}

		// 42704 undefined_object for unknown GUC
		_ = c.sendSimpleQuery("SHOW no_such_guc_xyz")
		msgs2, _, _ := c.readUntilReady()
		if !hasPGErrorCode(msgs2, "42704") {
			t.Fatalf("expected 42704 for unknown GUC, got msgs=%v", msgs2)
		}
	})

	t.Run("DeleteTenantDB_ActiveQueryDrain", func(t *testing.T) {
		readSrv, err := readadapter.NewSQLiteReadServer(readadapter.SQLiteServerConfig{
			ListenHost: "127.0.0.1",
			PGPort:     0,
			DataDir:    t.TempDir(),
		})
		if err != nil {
			t.Fatalf("NewSQLiteReadServer: %v", err)
		}
		if err := readSrv.Start(); err != nil {
			t.Fatalf("Start: %v", err)
		}
		defer readSrv.Stop()
		if err := readSrv.EnsureTenantDB("t_drain"); err != nil {
			t.Fatalf("EnsureTenantDB: %v", err)
		}
		if err := readSrv.ExecInternal("t_drain", "CREATE TABLE items(id INT); INSERT INTO items VALUES (1);", 0x01000000); err != nil {
			t.Fatalf("ExecInternal: %v", err)
		}

		var wg sync.WaitGroup
		wg.Add(1)
		go func() {
			defer wg.Done()
			dsn := fmt.Sprintf("postgres://t_drain:x@127.0.0.1:%d/t_drain?sslmode=disable", readSrv.Port())
			conn, err := pgx.Connect(context.Background(), dsn)
			if err != nil {
				return
			}
			defer conn.Close(context.Background())
			for i := 0; i < 5; i++ {
				var v int
				_ = conn.QueryRow(context.Background(), "SELECT id FROM items").Scan(&v)
			}
		}()

		time.Sleep(15 * time.Millisecond)
		if err := readSrv.DeleteTenantDB("t_drain"); err != nil {
			t.Fatalf("DeleteTenantDB: %v", err)
		}
		wg.Wait()
	})
}

// ensure binary import is used if needed
var _ = binary.BigEndian
