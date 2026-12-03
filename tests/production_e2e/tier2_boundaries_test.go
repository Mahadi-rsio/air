package production_e2e_test

import (
	"context"
	"encoding/binary"
	"fmt"
	"net"
	"net/http"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/Mahadi-rsio/air/internal/control"
	"github.com/Mahadi-rsio/air/internal/gateway"
	"github.com/Mahadi-rsio/air/internal/pb"
	"github.com/Mahadi-rsio/air/internal/readadapter"
	"github.com/Mahadi-rsio/air/internal/tenant"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

// 1. Auth, TLS & SNI Boundaries (C2, C3, C4, M1, H1, H2, H9)
func TestTier2_AuthTLSSNI_Boundaries(t *testing.T) {
	t.Run("OversizedStartupMessage_RejectedCleanly", func(t *testing.T) {
		cl := newE2ECluster(t, e2eClusterConfig{})
		cl.RegisterActiveTenant("t_oversize", "secret")

		c, err := dialRawPG(cl.gwAddr)
		if err != nil {
			t.Fatalf("dialRawPG: %v", err)
		}
		defer c.Close()

		// Send StartupMessage with length > MaxStartupMessageBytes (8192)
		pkt := make([]byte, 8200)
		binary.BigEndian.PutUint32(pkt[0:4], uint32(len(pkt)))
		binary.BigEndian.PutUint32(pkt[4:8], pgProtocolV3)
		copy(pkt[8:], "user\x00app\x00database\x00t_oversize\x00padding\x00")
		_, _ = c.conn.Write(pkt)

		_ = c.SetDeadline(time.Now().Add(2 * time.Second))
		mtype, body, rerr := c.readMsg()
		if rerr == nil && mtype != 'E' {
			t.Fatalf("expected error or EOF for oversized StartupMessage, got type=%q body=%q", mtype, body)
		}

		// Gateway must remain healthy for subsequent valid connections.
		okClient, err := dialRawPG(cl.gwAddr)
		if err != nil {
			t.Fatalf("dialRawPG healthy: %v", err)
		}
		defer okClient.Close()
		if _, _, err := okClient.authStartup("t_oversize", "t_oversize", "secret"); err != nil {
			t.Fatalf("healthy client failed after oversized startup: %v", err)
		}
	})

	t.Run("EmptyStartupMessage_UnifiedPreAuthSQLSTATE", func(t *testing.T) {
		cl := newE2ECluster(t, e2eClusterConfig{})
		cl.RegisterActiveTenant("t_empty_startup", "secret")

		c, err := dialRawPG(cl.gwAddr)
		if err != nil {
			t.Fatalf("dialRawPG: %v", err)
		}
		defer c.Close()

		if err := c.sendStartup(map[string]string{}); err != nil {
			t.Fatalf("sendStartup: %v", err)
		}
		_ = c.SetDeadline(time.Now().Add(2 * time.Second))
		mtype, body, err := c.readMsg()
		if err != nil {
			t.Fatalf("expected PG ErrorResponse for empty StartupMessage, got EOF/err: %v", err)
		}
		if mtype != 'E' {
			t.Fatalf("expected 'E' ErrorResponse, got %q", mtype)
		}
		perr := parsePGError(body).Error()
		if !strings.Contains(perr, "28000") && !strings.Contains(perr, "28P01") {
			t.Fatalf("expected unified pre-auth SQLSTATE 28000/28P01, got %s", perr)
		}
	})

	t.Run("PreAuthGarbageTenants_NoMetricsCardinalityLeak", func(t *testing.T) {
		cl := newE2ECluster(t, e2eClusterConfig{})

		const garbageCount = 120
		for i := 0; i < garbageCount; i++ {
			c, err := dialRawPG(cl.gwAddr)
			if err != nil {
				t.Fatalf("dialRawPG(%d): %v", i, err)
			}
			garbageTenant := fmt.Sprintf("garbage_tenant_%03d_xyz", i)
			garbageUser := fmt.Sprintf("garbage_user_%03d_abc", i)
			_ = c.sendStartup(map[string]string{"user": garbageUser, "database": garbageTenant})
			_ = c.SetDeadline(time.Now().Add(1 * time.Second))
			_, _, _ = c.readMsg()
			_ = c.Close()
		}

		jsonMetrics := cl.metrics.ToJSON(cl.pools.Snapshots(), "", "")
		promMetrics := cl.metrics.ToPrometheus(cl.pools.Snapshots())
		for i := 0; i < garbageCount; i++ {
			needle := fmt.Sprintf("garbage_tenant_%03d_xyz", i)
			if strings.Contains(jsonMetrics, needle) || strings.Contains(promMetrics, needle) {
				t.Fatalf("C4/M1 violation: unauthenticated garbage tenant %q leaked into MetricsRegistry", needle)
			}
			userNeedle := fmt.Sprintf("garbage_user_%03d_abc", i)
			if strings.Contains(jsonMetrics, userNeedle) || strings.Contains(promMetrics, userNeedle) {
				t.Fatalf("C4/M1 violation: unauthenticated garbage user %q leaked into MetricsRegistry", userNeedle)
			}
		}
	})

	t.Run("ValidateTenantID_BoundaryLengthsAndReserved", func(t *testing.T) {
		if err := tenant.ValidateID("a"); err != nil {
			t.Fatalf("1-char tenant ID should be valid: %v", err)
		}
		valid63 := strings.Repeat("a", 63)
		if err := tenant.ValidateID(valid63); err != nil {
			t.Fatalf("63-char tenant ID should be valid: %v", err)
		}
		invalid64 := strings.Repeat("a", 64)
		if err := tenant.ValidateID(invalid64); err == nil {
			t.Fatalf("64-char tenant ID should be invalid")
		}
		for _, bad := range []string{"", "a..b", "../etc", "postgres", "POSTGRES", "Postgres", "-starts-dash", "_starts_under"} {
			if err := tenant.ValidateID(bad); err == nil {
				t.Fatalf("expected tenant.ValidateID(%q) to fail", bad)
			}
		}
	})

	t.Run("MalformedSSLAndGSSENCCodes_NoPanic", func(t *testing.T) {
		cl := newE2ECluster(t, e2eClusterConfig{UseTLS: true})
		cl.RegisterActiveTenant("t_gss", "secret")

		// Unknown startup code (80877199)
		c1, err := dialRawPG(cl.gwAddr)
		if err != nil {
			t.Fatalf("dialRawPG: %v", err)
		}
		var pkt [8]byte
		binary.BigEndian.PutUint32(pkt[0:4], 8)
		binary.BigEndian.PutUint32(pkt[4:8], 80877199)
		_, _ = c1.conn.Write(pkt[:])
		_ = c1.SetDeadline(time.Now().Add(1 * time.Second))
		_, _, _ = c1.readMsg()
		_ = c1.Close()

		// GSSENCRequest (80877104) followed by valid startup
		c2, err := dialRawPG(cl.gwAddr)
		if err != nil {
			t.Fatalf("dialRawPG: %v", err)
		}
		defer c2.Close()
		binary.BigEndian.PutUint32(pkt[0:4], 8)
		binary.BigEndian.PutUint32(pkt[4:8], 80877104)
		if _, err := c2.conn.Write(pkt[:]); err != nil {
			t.Fatalf("write GSSENCRequest: %v", err)
		}
		_ = c2.SetDeadline(time.Now().Add(2 * time.Second))
		b, err := c2.r.ReadByte()
		if err != nil {
			t.Fatalf("read GSSENC response: %v", err)
		}
		if b != 'N' {
			t.Fatalf("expected 'N' for GSSENCRequest, got %q", b)
		}
		if _, _, err := c2.authStartup("t_gss", "t_gss", "secret"); err != nil {
			t.Fatalf("authStartup after GSSENC 'N' failed: %v", err)
		}
	})
}

// 2. Pooler Boundaries (C1, C5, H6, P2-5)
func TestTier2_Pooler_Boundaries(t *testing.T) {
	t.Run("PoolMaxBackends1_ConcurrentWaiterDisconnect", func(t *testing.T) {
		cl := newE2ECluster(t, e2eClusterConfig{PoolMaxBackends: 1})
		cl.RegisterActiveTenant("t_pool1", "secret")

		// Client 1 holds the single backend inside an open transaction.
		c1, err := dialRawPG(cl.gwAddr)
		if err != nil {
			t.Fatalf("dial c1: %v", err)
		}
		defer c1.Close()
		if _, _, err := c1.authStartup("t_pool1", "t_pool1", "secret"); err != nil {
			t.Fatalf("c1 auth: %v", err)
		}
		_ = c1.sendSimpleQuery("BEGIN; SELECT 1;")
		if _, tx, err := c1.readUntilReady(); err != nil || tx != 'T' {
			t.Fatalf("c1 BEGIN failed: tx=%c err=%v", tx, err)
		}

		// Client 2 waits for the single backend, then cancels/closes its socket.
		c2, err := dialRawPG(cl.gwAddr)
		if err != nil {
			t.Fatalf("dial c2: %v", err)
		}
		if _, _, err := c2.authStartup("t_pool1", "t_pool1", "secret"); err != nil {
			t.Fatalf("c2 auth: %v", err)
		}
		_ = c2.sendSimpleQuery("SELECT 1")
		time.Sleep(40 * time.Millisecond)
		_ = c2.Close()

		// Client 1 commits and releases the backend.
		_ = c1.sendSimpleQuery("COMMIT")
		if _, tx, err := c1.readUntilReady(); err != nil || tx != 'I' {
			t.Fatalf("c1 COMMIT failed: tx=%c err=%v", tx, err)
		}

		// Client 3 must acquire the backend cleanly without slot leak.
		c3, err := dialRawPG(cl.gwAddr)
		if err != nil {
			t.Fatalf("dial c3: %v", err)
		}
		defer c3.Close()
		if _, _, err := c3.authStartup("t_pool1", "t_pool1", "secret"); err != nil {
			t.Fatalf("c3 auth: %v", err)
		}
		_ = c3.sendSimpleQuery("SELECT 1")
		if _, tx, err := c3.readUntilReady(); err != nil || tx != 'I' {
			t.Fatalf("c3 SELECT 1 failed: tx=%c err=%v", tx, err)
		}
	})

	t.Run("MaxAggregateBackends_TenantANoStarvationForTenantB", func(t *testing.T) {
		cl := newE2ECluster(t, e2eClusterConfig{
			PoolMaxBackends:      4,
			MaxAggregateBackends: 4,
		})
		cl.RegisterActiveTenant("tenant_a", "secret")
		cl.RegisterActiveTenant("tenant_b", "secret")

		// Tenant A opens 3 active transactions (leaving aggregate capacity for Tenant B).
		var aClients []*rawPGClient
		for i := 0; i < 3; i++ {
			c, err := dialRawPG(cl.gwAddr)
			if err != nil {
				t.Fatalf("dial tenant_a[%d]: %v", i, err)
			}
			defer c.Close()
			if _, _, err := c.authStartup("tenant_a", "tenant_a", "secret"); err != nil {
				t.Fatalf("auth tenant_a[%d]: %v", i, err)
			}
			_ = c.sendSimpleQuery("BEGIN; SELECT 1;")
			if _, tx, err := c.readUntilReady(); err != nil || tx != 'T' {
				t.Fatalf("tenant_a[%d] BEGIN failed: tx=%c err=%v", i, tx, err)
			}
			aClients = append(aClients, c)
		}

		// Tenant B must still succeed immediately on its own fair/remaining slot.
		cb, err := dialRawPG(cl.gwAddr)
		if err != nil {
			t.Fatalf("dial tenant_b: %v", err)
		}
		defer cb.Close()
		if _, _, err := cb.authStartup("tenant_b", "tenant_b", "secret"); err != nil {
			t.Fatalf("auth tenant_b: %v", err)
		}
		_ = cb.SetDeadline(time.Now().Add(2 * time.Second))
		_ = cb.sendSimpleQuery("SELECT 1")
		if _, tx, err := cb.readUntilReady(); err != nil || tx != 'I' {
			t.Fatalf("tenant_b starved under aggregate limit: tx=%c err=%v", tx, err)
		}

		for _, c := range aClients {
			_ = c.sendSimpleQuery("COMMIT")
			_, _, _ = c.readUntilReady()
		}
	})

	t.Run("EvictExpiredIdle_ZeroIdleTimeout_ActiveVsIdle", func(t *testing.T) {
		pg := newMockPG17Server(t, "trust", "", nil)
		defer pg.Close()

		pool := gateway.NewTenantPool("t_evict", "127.0.0.1", "", pg.Port(), "", 4, 0)
		defer pool.Close()

		// Empty pool eviction returns 0.
		if evicted := pool.EvictExpiredIdle(); evicted != 0 {
			t.Fatalf("expected 0 evicted on empty pool, got %d", evicted)
		}

		// Run a query through e2eCluster to populate an idle backend, then evict.
		cl := newE2ECluster(t, e2eClusterConfig{PoolMaxBackends: 2})
		cl.RegisterActiveTenant("t_evict_e2e", "secret")

		c, err := dialRawPG(cl.gwAddr)
		if err != nil {
			t.Fatalf("dial: %v", err)
		}
		if _, _, err := c.authStartup("t_evict_e2e", "t_evict_e2e", "secret"); err != nil {
			t.Fatalf("auth: %v", err)
		}
		_ = c.sendSimpleQuery("SELECT 1")
		if _, _, err := c.readUntilReady(); err != nil {
			t.Fatalf("SELECT 1: %v", err)
		}
		_ = c.sendTerminate()
		_ = c.Close()

		// Wait briefly for backend to return to idlePool, then call EvictExpiredIdle.
		time.Sleep(30 * time.Millisecond)
		_ = cl.pools.EvictExpiredIdle()
	})

	t.Run("AbruptTCPReset_MidStartupBeforeAuthOK", func(t *testing.T) {
		cl := newE2ECluster(t, e2eClusterConfig{})
		cl.RegisterActiveTenant("t_rst", "secret")

		for i := 0; i < 5; i++ {
			c, err := dialRawPG(cl.gwAddr)
			if err != nil {
				t.Fatalf("dial(%d): %v", i, err)
			}
			if tc, ok := c.conn.(*net.TCPConn); ok {
				_ = tc.SetLinger(0)
			}
			_ = c.sendStartup(map[string]string{"user": "t_rst", "database": "t_rst"})
			_ = c.Close()
		}

		// Subsequent normal client must succeed cleanly.
		okc, err := dialRawPG(cl.gwAddr)
		if err != nil {
			t.Fatalf("dial okc: %v", err)
		}
		defer okc.Close()
		if _, _, err := okc.authStartup("t_rst", "t_rst", "secret"); err != nil {
			t.Fatalf("authStartup after abrupt resets: %v", err)
		}
		_ = okc.sendSimpleQuery("SELECT 1")
		if _, tx, err := okc.readUntilReady(); err != nil || tx != 'I' {
			t.Fatalf("SELECT 1 failed: tx=%c err=%v", tx, err)
		}
	})

	t.Run("RequestDrain_ZeroTimeout_ActiveVsIdle", func(t *testing.T) {
		cl := newE2ECluster(t, e2eClusterConfig{PoolMaxBackends: 2})
		cl.RegisterActiveTenant("t_drain_b", "secret")

		c, err := dialRawPG(cl.gwAddr)
		if err != nil {
			t.Fatalf("dial: %v", err)
		}
		defer c.Close()
		if _, _, err := c.authStartup("t_drain_b", "t_drain_b", "secret"); err != nil {
			t.Fatalf("auth: %v", err)
		}
		_ = c.sendSimpleQuery("BEGIN; SELECT 1;")
		if _, tx, err := c.readUntilReady(); err != nil || tx != 'T' {
			t.Fatalf("BEGIN failed: tx=%c err=%v", tx, err)
		}

		// Active transaction must veto a 0ms drain.
		if err := cl.pools.RequestDrain("t_drain_b", 0); err == nil {
			t.Fatalf("expected RequestDrain(0) to be vetoed while transaction is active")
		}

		// Commit and let backend become idle; RequestDrain(50ms) should succeed.
		_ = c.sendSimpleQuery("COMMIT")
		if _, tx, err := c.readUntilReady(); err != nil || tx != 'I' {
			t.Fatalf("COMMIT failed: tx=%c err=%v", tx, err)
		}
		time.Sleep(20 * time.Millisecond)
		if err := cl.pools.RequestDrain("t_drain_b", 50*time.Millisecond); err != nil {
			t.Fatalf("expected RequestDrain(50ms) on idle pool to succeed, got %v", err)
		}
		cl.pools.GetOrCreate(gateway.TenantRoute{TenantID: "t_drain_b"}, nil).CancelDrain()
	})
}

// 3. Extended Query Boundaries (C6-gw, C6-ra, H7, H10)
func TestTier2_ExtendedQuery_Boundaries(t *testing.T) {
	t.Run("Bind_NegativeParamLenLessThanMinusOne_MustError", func(t *testing.T) {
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
		if err := readSrv.EnsureTenantDB("t_bind_neg"); err != nil {
			t.Fatalf("EnsureTenantDB: %v", err)
		}
		readSrv.SetGlobalLSN(0x01000000)

		for _, badLen := range []int32{-2, -999} {
			c, err := dialRawPG(fmt.Sprintf("127.0.0.1:%d", readSrv.Port()))
			if err != nil {
				t.Fatalf("dial: %v", err)
			}
			if _, _, err := c.authStartup("t_bind_neg", "t_bind_neg", ""); err != nil {
				c.Close()
				t.Fatalf("authStartup: %v", err)
			}
			_ = c.sendParse("s1", "SELECT $1::text", []uint32{25})

			// Manually build Bind with invalid parameter length (plen < -1)
			var bbody []byte
			bbody = append(bbody, 0) // portal ""
			bbody = append(bbody, "s1"...)
			bbody = append(bbody, 0)
			bbody = append(bbody, be16Bytes(0)...) // 0 param format codes
			bbody = append(bbody, be16Bytes(1)...) // 1 param
			bbody = append(bbody, be32Bytes(uint32(badLen))...)
			bbody = append(bbody, be16Bytes(0)...) // 0 result format codes
			_, _ = c.conn.Write(buildPGMsg('B', bbody))
			_ = c.sendSync()

			msgs, _, err := c.readUntilReady()
			c.Close()
			if err != nil {
				t.Fatalf("readUntilReady(plen=%d): %v", badLen, err)
			}
			sawErr := false
			for _, m := range msgs {
				if m.Type == 'E' {
					sawErr = true
				}
			}
			if !sawErr {
				t.Fatalf("H10 violation: Bind with plen=%d did not return protocol ErrorResponse", badLen)
			}
		}
	})

	t.Run("Execute_MaxRows_Zero_One_Three", func(t *testing.T) {
		cl := newE2ECluster(t, e2eClusterConfig{})
		cl.RegisterActiveTenant("t_maxrows", "secret")

		c, err := dialRawPG(cl.gwAddr)
		if err != nil {
			t.Fatalf("dial: %v", err)
		}
		defer c.Close()
		if _, _, err := c.authStartup("t_maxrows", "t_maxrows", "secret"); err != nil {
			t.Fatalf("auth: %v", err)
		}

		// maxRows = 1 -> returns 1 DataRow + PortalSuspended ('s')
		_ = c.sendParse("s_mr", "SELECT val FROM t", nil)
		_ = c.sendBind("p_mr", "s_mr", nil)
		_ = c.sendExecute("p_mr", 1)
		_ = c.sendSync()
		msgs1, _, err := c.readUntilReady()
		if err != nil {
			t.Fatalf("maxRows=1 read: %v", err)
		}
		rows1 := 0
		suspended := false
		for _, m := range msgs1 {
			if m.Type == 'D' {
				rows1++
			}
			if m.Type == 's' {
				suspended = true
			}
		}
		if rows1 != 1 || !suspended {
			t.Fatalf("expected 1 DataRow and PortalSuspended for maxRows=1, got rows=%d suspended=%v", rows1, suspended)
		}

		// maxRows = 0 -> returns all 3 rows + CommandComplete ('C')
		_ = c.sendBind("p_mr0", "s_mr", nil)
		_ = c.sendExecute("p_mr0", 0)
		_ = c.sendSync()
		msgs0, _, err := c.readUntilReady()
		if err != nil {
			t.Fatalf("maxRows=0 read: %v", err)
		}
		rows0 := 0
		for _, m := range msgs0 {
			if m.Type == 'D' {
				rows0++
			}
		}
		if rows0 != 3 {
			t.Fatalf("expected 3 DataRows for maxRows=0, got %d", rows0)
		}

		// maxRows = 3 -> returns 3 rows + CommandComplete ('C')
		_ = c.sendBind("p_mr3", "s_mr", nil)
		_ = c.sendExecute("p_mr3", 3)
		_ = c.sendSync()
		msgs3, _, err := c.readUntilReady()
		if err != nil {
			t.Fatalf("maxRows=3 read: %v", err)
		}
		rows3 := 0
		for _, m := range msgs3 {
			if m.Type == 'D' {
				rows3++
			}
		}
		if rows3 != 3 {
			t.Fatalf("expected 3 DataRows for maxRows=3, got %d", rows3)
		}
	})

	t.Run("DeallocateAll_ThenRePrepareSameName", func(t *testing.T) {
		cl := newE2ECluster(t, e2eClusterConfig{})
		cl.RegisterActiveTenant("t_dealloc", "secret")

		c, err := dialRawPG(cl.gwAddr)
		if err != nil {
			t.Fatalf("dial: %v", err)
		}
		defer c.Close()
		if _, _, err := c.authStartup("t_dealloc", "t_dealloc", "secret"); err != nil {
			t.Fatalf("auth: %v", err)
		}

		_ = c.sendSimpleQuery("PREPARE my_stmt AS SELECT 1")
		if _, tx, err := c.readUntilReady(); err != nil || tx != 'I' {
			t.Fatalf("PREPARE failed: tx=%c err=%v", tx, err)
		}
		_ = c.sendSimpleQuery("DEALLOCATE ALL")
		if _, tx, err := c.readUntilReady(); err != nil || tx != 'I' {
			t.Fatalf("DEALLOCATE ALL failed: tx=%c err=%v", tx, err)
		}
		_ = c.sendSimpleQuery("PREPARE my_stmt AS SELECT 2")
		if _, tx, err := c.readUntilReady(); err != nil || tx != 'I' {
			t.Fatalf("re-PREPARE after DEALLOCATE ALL failed: tx=%c err=%v", tx, err)
		}
	})

	t.Run("Describe_NonExistentStatementAndPortal_SessionSurvives", func(t *testing.T) {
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
		if err := readSrv.EnsureTenantDB("t_desc"); err != nil {
			t.Fatalf("EnsureTenantDB: %v", err)
		}
		readSrv.SetGlobalLSN(0x01000000)

		c, err := dialRawPG(fmt.Sprintf("127.0.0.1:%d", readSrv.Port()))
		if err != nil {
			t.Fatalf("dial: %v", err)
		}
		defer c.Close()
		if _, _, err := c.authStartup("t_desc", "t_desc", ""); err != nil {
			t.Fatalf("authStartup: %v", err)
		}

		_ = c.sendDescribe('S', "no_such_stmt")
		_ = c.sendSync()
		msgsS, txS, err := c.readUntilReady()
		if err != nil || txS != 'I' || !hasPGErrorCode(msgsS, "26000") {
			t.Fatalf("expected 26000 for missing statement, got tx=%c err=%v msgs=%v", txS, err, msgsS)
		}

		_ = c.sendDescribe('P', "no_such_portal")
		_ = c.sendSync()
		msgsP, txP, err := c.readUntilReady()
		if err != nil || txP != 'I' || !hasPGErrorCode(msgsP, "34000") {
			t.Fatalf("expected 34000 for missing portal, got tx=%c err=%v msgs=%v", txP, err, msgsP)
		}

		// Session must still be usable.
		_ = c.sendSimpleQuery("SELECT 1")
		if _, tx, err := c.readUntilReady(); err != nil || tx != 'I' {
			t.Fatalf("session died after Describe error: tx=%c err=%v", tx, err)
		}
	})

	t.Run("EmptyParse_FlushFollowedBySync", func(t *testing.T) {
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
		if err := readSrv.EnsureTenantDB("t_empty_parse"); err != nil {
			t.Fatalf("EnsureTenantDB: %v", err)
		}
		readSrv.SetGlobalLSN(0x01000000)

		c, err := dialRawPG(fmt.Sprintf("127.0.0.1:%d", readSrv.Port()))
		if err != nil {
			t.Fatalf("dial: %v", err)
		}
		defer c.Close()
		if _, _, err := c.authStartup("t_empty_parse", "t_empty_parse", ""); err != nil {
			t.Fatalf("authStartup: %v", err)
		}

		_ = c.sendParse("empty_s", "", nil)
		_ = c.sendFlush()
		mtype, _, err := c.readMsg()
		if err != nil || mtype != '1' {
			t.Fatalf("expected ParseComplete ('1') after Flush, got %q err=%v", mtype, err)
		}
		_ = c.sendSync()
		if _, tx, err := c.readUntilReady(); err != nil || tx != 'I' {
			t.Fatalf("Sync after empty Parse+Flush failed: tx=%c err=%v", tx, err)
		}
	})
}

// 4. Watermark Boundaries (C7, C9, H8, H11)
func TestTier2_Watermark_Boundaries(t *testing.T) {
	t.Run("SyncedLSNZero_NonNative_DoesNotFallbackToGlobalLSN", func(t *testing.T) {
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
		if err := readSrv.EnsureTenantDB("t_zero_nonnative"); err != nil {
			t.Fatalf("EnsureTenantDB: %v", err)
		}
		// Set GlobalLSN high, while tenant SyncedLSN remains 0.
		readSrv.SetGlobalLSN(0x05000000)

		c, err := dialRawPG(fmt.Sprintf("127.0.0.1:%d", readSrv.Port()))
		if err != nil {
			t.Fatalf("dial: %v", err)
		}
		defer c.Close()
		if _, _, err := c.authStartup("t_zero_nonnative", "t_zero_nonnative", ""); err != nil {
			t.Fatalf("authStartup: %v", err)
		}

		_ = c.sendSimpleQuery("SET air.read_watermark = '0/00000001'")
		if _, _, err := c.readUntilReady(); err != nil {
			t.Fatalf("SET watermark: %v", err)
		}
		_ = c.sendSimpleQuery("SELECT 1")
		msgs, _, _ := c.readUntilReady()
		if !hasPGErrorCode(msgs, "40001") {
			t.Fatalf("C9 violation: SyncedLSN==0 fell back to GlobalLSN instead of returning 40001, msgs=%v", msgs)
		}
	})

	t.Run("EmptyActiveGen_WithRequestedGeneration_FailsClosed", func(t *testing.T) {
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
		if err := readSrv.EnsureTenantDB("t_empty_gen"); err != nil {
			t.Fatalf("EnsureTenantDB: %v", err)
		}
		if err := readSrv.ExecInternal("t_empty_gen", "CREATE TABLE t(id INT); INSERT INTO t VALUES (1);", 0x01000000); err != nil {
			t.Fatalf("ExecInternal: %v", err)
		}

		c, err := dialRawPG(fmt.Sprintf("127.0.0.1:%d", readSrv.Port()))
		if err != nil {
			t.Fatalf("dial: %v", err)
		}
		defer c.Close()
		if _, _, err := c.authStartup("t_empty_gen", "t_empty_gen", ""); err != nil {
			t.Fatalf("authStartup: %v", err)
		}

		_ = c.sendSimpleQuery("SET air.read_watermark = 'blue_gen:0/00000010'")
		if _, _, err := c.readUntilReady(); err != nil {
			t.Fatalf("SET watermark: %v", err)
		}
		_ = c.sendSimpleQuery("SELECT id FROM t")
		msgs, _, _ := c.readUntilReady()
		if !hasPGErrorCode(msgs, "40001") {
			t.Fatalf("C9 violation: empty activeGen with requested generation did not fail closed (40001), msgs=%v", msgs)
		}
	})

	t.Run("WatermarkZeroVsImpossibleFutureLSN", func(t *testing.T) {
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
		if err := readSrv.EnsureTenantDB("t_lsn_bounds"); err != nil {
			t.Fatalf("EnsureTenantDB: %v", err)
		}
		if err := readSrv.ExecInternal("t_lsn_bounds", "CREATE TABLE t(id INT); INSERT INTO t VALUES (42);", 0x01000000); err != nil {
			t.Fatalf("ExecInternal: %v", err)
		}

		c, err := dialRawPG(fmt.Sprintf("127.0.0.1:%d", readSrv.Port()))
		if err != nil {
			t.Fatalf("dial: %v", err)
		}
		defer c.Close()
		if _, _, err := c.authStartup("t_lsn_bounds", "t_lsn_bounds", ""); err != nil {
			t.Fatalf("authStartup: %v", err)
		}

		// 0/0 watermark should succeed.
		_ = c.sendSimpleQuery("SET air.read_watermark = '0/0'")
		if _, _, err := c.readUntilReady(); err != nil {
			t.Fatalf("SET 0/0: %v", err)
		}
		_ = c.sendSimpleQuery("SELECT id FROM t")
		msgs0, tx0, err := c.readUntilReady()
		if err != nil || tx0 != 'I' || hasPGErrorCode(msgs0, "40001") {
			t.Fatalf("expected 0/0 watermark to succeed, got tx=%c err=%v msgs=%v", tx0, err, msgs0)
		}

		// FFFFFFFF/FFFFFFFF impossible future LSN must return 40001.
		_ = c.sendSimpleQuery("SET air.read_watermark = 'FFFFFFFF/FFFFFFFF'")
		if _, _, err := c.readUntilReady(); err != nil {
			t.Fatalf("SET FFFFFFFF/FFFFFFFF: %v", err)
		}
		_ = c.sendSimpleQuery("SELECT id FROM t")
		msgsF, _, _ := c.readUntilReady()
		if !hasPGErrorCode(msgsF, "40001") {
			t.Fatalf("expected 40001 for FFFFFFFF/FFFFFFFF watermark, got msgs=%v", msgsF)
		}
	})

	t.Run("CaseInsensitive_SetSessionAndSetLocalWatermark", func(t *testing.T) {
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
		if err := readSrv.EnsureTenantDB("t_case_wm"); err != nil {
			t.Fatalf("EnsureTenantDB: %v", err)
		}
		if err := readSrv.ExecInternal("t_case_wm", "CREATE TABLE t(id INT);", 0x01000000); err != nil {
			t.Fatalf("ExecInternal: %v", err)
		}

		c, err := dialRawPG(fmt.Sprintf("127.0.0.1:%d", readSrv.Port()))
		if err != nil {
			t.Fatalf("dial: %v", err)
		}
		defer c.Close()
		if _, _, err := c.authStartup("t_case_wm", "t_case_wm", ""); err != nil {
			t.Fatalf("authStartup: %v", err)
		}

		_ = c.sendSimpleQuery("set SESSION air.read_watermark = '0/02000000'")
		if _, _, err := c.readUntilReady(); err != nil {
			t.Fatalf("set SESSION: %v", err)
		}
		_ = c.sendSimpleQuery("SELECT 1")
		msgs1, _, _ := c.readUntilReady()
		if !hasPGErrorCode(msgs1, "40001") {
			t.Fatalf("expected 40001 after case-insensitive SET SESSION watermark, got %v", msgs1)
		}

		// Use a fresh connection c2 for SET LOCAL inside BEGIN ... ROLLBACK (C7-ra forbids lowering watermark on same session)
		c2, err := dialRawPG(fmt.Sprintf("127.0.0.1:%d", readSrv.Port()))
		if err != nil {
			t.Fatalf("dial c2: %v", err)
		}
		defer c2.Close()
		if _, _, err := c2.authStartup("t_case_wm", "t_case_wm", ""); err != nil {
			t.Fatalf("authStartup c2: %v", err)
		}

		_ = c2.sendSimpleQuery("BEGIN")
		if msgs, _, err := c2.readUntilReady(); err != nil || hasPGError(msgs) {
			t.Fatalf("BEGIN failed: err=%v msgs=%v", err, msgs)
		}
		_ = c2.sendSimpleQuery("set LoCaL air.read_watermark = '0/02000000'")
		if msgs, _, err := c2.readUntilReady(); err != nil || hasPGError(msgs) {
			t.Fatalf("set LoCaL failed: err=%v msgs=%v", err, msgs)
		}
		_ = c2.sendSimpleQuery("SELECT 1")
		msgs2, _, _ := c2.readUntilReady()
		if !hasPGErrorCode(msgs2, "40001") {
			t.Fatalf("expected 40001 inside txn after SET LoCaL watermark, got %v", msgs2)
		}
		_ = c2.sendSimpleQuery("ROLLBACK")
		if msgs, _, err := c2.readUntilReady(); err != nil || hasPGError(msgs) {
			t.Fatalf("ROLLBACK failed: err=%v msgs=%v", err, msgs)
		}
		_ = c2.sendSimpleQuery("SELECT 1")
		msgs3, tx3, _ := c2.readUntilReady()
		if tx3 != 'I' || hasPGErrorCode(msgs3, "40001") {
			t.Fatalf("expected SET LOCAL watermark to revert on ROLLBACK, got tx=%c msgs=%v", tx3, msgs3)
		}
	})

	t.Run("DiscardAndResetAll_DoNotClearGatewayWatermark", func(t *testing.T) {
		cl := newE2ECluster(t, e2eClusterConfig{EnableReadEngine: true})
		cl.RegisterActiveTenant("t_gw_wm", "secret")
		if err := cl.readSrv.EnsureTenantDB("t_gw_wm"); err != nil {
			t.Fatalf("EnsureTenantDB: %v", err)
		}
		if err := cl.readSrv.ExecInternal("t_gw_wm", "CREATE TABLE items(id INT); INSERT INTO items VALUES (1);", 0x01000000); err != nil {
			t.Fatalf("ExecInternal: %v", err)
		}

		c, err := dialRawPG(cl.gwAddr)
		if err != nil {
			t.Fatalf("dial: %v", err)
		}
		defer c.Close()
		if _, _, err := c.authStartup("t_gw_wm", "t_gw_wm", "secret"); err != nil {
			t.Fatalf("authStartup: %v", err)
		}

		// Write advances gateway watermark beyond readSrv's 0x01000000 (mockPG17 starts at 0x01000000 and adds 0x100).
		_ = c.sendSimpleQuery("INSERT INTO items VALUES (2)")
		if _, tx, err := c.readUntilReady(); err != nil || tx != 'I' {
			t.Fatalf("INSERT failed: tx=%c err=%v", tx, err)
		}

		// Attempt to clear session state via DISCARD ALL and RESET ALL.
		_ = c.sendSimpleQuery("DISCARD ALL")
		_, _, _ = c.readUntilReady()
		_ = c.sendSimpleQuery("RESET ALL")
		_, _, _ = c.readUntilReady()

		// Subsequent read must still respect gateway watermark (fall back to primary, not read stale replica).
		beforePG := len(cl.pg.ExecutedSQL())
		_ = c.sendSimpleQuery("SELECT id FROM items")
		if _, tx, err := c.readUntilReady(); err != nil || tx != 'I' {
			t.Fatalf("SELECT after DISCARD/RESET failed: tx=%c err=%v", tx, err)
		}
		afterPG := len(cl.pg.ExecutedSQL())
		if afterPG <= beforePG {
			t.Fatalf("C7 violation: DISCARD ALL / RESET ALL bypassed gateway watermark and routed stale read to replica")
		}
	})
}

// 5. SQL Inspection & Transactional GUCs Boundaries (H3, M2-gw)
func TestTier2_SQLInspection_Boundaries(t *testing.T) {
	t.Run("BeginSetRollback_DiscardsUncommittedGUC", func(t *testing.T) {
		cl := newE2ECluster(t, e2eClusterConfig{PoolMaxBackends: 1})
		cl.RegisterActiveTenant("t_guc_rb", "secret")

		c, err := dialRawPG(cl.gwAddr)
		if err != nil {
			t.Fatalf("dial: %v", err)
		}
		defer c.Close()
		if _, _, err := c.authStartup("t_guc_rb", "t_guc_rb", "secret"); err != nil {
			t.Fatalf("auth: %v", err)
		}

		_ = c.sendSimpleQuery("BEGIN; SET statement_timeout = '1s'; ROLLBACK;")
		if _, tx, err := c.readUntilReady(); err != nil || tx != 'I' {
			t.Fatalf("BEGIN; SET; ROLLBACK; failed: tx=%c err=%v", tx, err)
		}

		_ = c.sendSimpleQuery("SHOW statement_timeout")
		msgs, tx, err := c.readUntilReady()
		if err != nil || tx != 'I' {
			t.Fatalf("SHOW statement_timeout failed: tx=%c err=%v", tx, err)
		}
		for _, m := range msgs {
			if m.Type == 'D' && strings.Contains(string(m.Body), "1s") {
				t.Fatalf("H3 violation: rolled-back GUC statement_timeout='1s' persisted: %q", m.Body)
			}
		}
	})

	t.Run("Set_QuotedSemicolonAllowed_UnquotedSmugglingRejected", func(t *testing.T) {
		cl := newE2ECluster(t, e2eClusterConfig{})
		cl.RegisterActiveTenant("t_set_smug", "secret")

		c, err := dialRawPG(cl.gwAddr)
		if err != nil {
			t.Fatalf("dial: %v", err)
		}
		defer c.Close()
		if _, _, err := c.authStartup("t_set_smug", "t_set_smug", "secret"); err != nil {
			t.Fatalf("auth: %v", err)
		}

		// Quoted semicolon inside SET value is valid.
		_ = c.sendSimpleQuery("SET application_name = 'a;b'")
		msgsOK, txOK, err := c.readUntilReady()
		if err != nil || txOK != 'I' || hasPGErrorCode(msgsOK, "42601") {
			t.Fatalf("valid quoted semicolon SET failed: tx=%c err=%v msgs=%v", txOK, err, msgsOK)
		}

		// Unquoted smuggling in SET must not silently pass as a harmless SET.
		_ = c.sendSimpleQuery("SET work_mem = '4MB'; DROP TABLE users;")
		msgsBad, _, err := c.readUntilReady()
		if err == nil && !hasPGErrorCode(msgsBad, "0A000") && !hasPGErrorCode(msgsBad, "42601") {
			// Verify whether DROP TABLE was blocked before reaching primary.
			for _, s := range cl.pg.ExecutedSQL() {
				if strings.Contains(strings.ToUpper(s), "DROP TABLE") {
					t.Fatalf("H3 violation: unquoted SET smuggling executed DROP TABLE on primary: %q", s)
				}
			}
		}
	})

	t.Run("EmptyAndCommentOnlySQL_HandledCleanly", func(t *testing.T) {
		cl := newE2ECluster(t, e2eClusterConfig{})
		cl.RegisterActiveTenant("t_empty_sql", "secret")

		c, err := dialRawPG(cl.gwAddr)
		if err != nil {
			t.Fatalf("dial: %v", err)
		}
		defer c.Close()
		if _, _, err := c.authStartup("t_empty_sql", "t_empty_sql", "secret"); err != nil {
			t.Fatalf("auth: %v", err)
		}

		for _, q := range []string{"", "   ", "-- just a comment\n"} {
			_ = c.sendSimpleQuery(q)
			_, tx, err := c.readUntilReady()
			if err != nil || tx != 'I' {
				t.Fatalf("empty/comment SQL %q failed: tx=%c err=%v", q, tx, err)
			}
		}
	})

	t.Run("NestedBlockComments_CreateTempTable_PinsSession", func(t *testing.T) {
		cl := newE2ECluster(t, e2eClusterConfig{PoolMaxBackends: 1})
		cl.RegisterActiveTenant("t_nested_cmt", "secret")

		c, err := dialRawPG(cl.gwAddr)
		if err != nil {
			t.Fatalf("dial: %v", err)
		}
		defer c.Close()
		if _, _, err := c.authStartup("t_nested_cmt", "t_nested_cmt", "secret"); err != nil {
			t.Fatalf("auth: %v", err)
		}

		_ = c.sendSimpleQuery("/* outer /* inner */ */ CREATE TEMP TABLE tmp_t(id int)")
		if _, tx, err := c.readUntilReady(); err != nil || tx != 'I' {
			t.Fatalf("nested comment CREATE TEMP TABLE failed: tx=%c err=%v", tx, err)
		}

		// With PoolMaxBackends=1, pinned c retains the sole backend across ReadyForQuery('I'),
		// so a second connection c2 cannot acquire a backend while c is open.
		c2, err := dialRawPG(cl.gwAddr)
		if err != nil {
			t.Fatalf("dial c2: %v", err)
		}
		defer c2.Close()
		if _, _, err := c2.authStartup("t_nested_cmt", "t_nested_cmt", "secret"); err != nil {
			t.Fatalf("auth c2: %v", err)
		}
		_ = c2.sendSimpleQuery("SELECT 1")
		_ = c2.conn.SetReadDeadline(time.Now().Add(120 * time.Millisecond))
		if _, _, err := c2.readUntilReady(); err == nil {
			t.Fatalf("expected c2 to block while pinned c holds the sole backend")
		}
		_ = c2.conn.SetReadDeadline(time.Time{})

		// RequestDrain evicts idle pinned sessions (P2-6) and returns nil.
		if err := cl.pools.RequestDrain("t_nested_cmt", 0); err != nil {
			t.Fatalf("RequestDrain failed: %v", err)
		}
		_ = c.sendSimpleQuery("SELECT 1")
		if _, _, err := c.readUntilReady(); err == nil {
			t.Fatalf("expected evicted pinned session c to be closed after RequestDrain")
		}
	})

	t.Run("DeclareCursorWithHold_And_SetConfig", func(t *testing.T) {
		cl := newE2ECluster(t, e2eClusterConfig{PoolMaxBackends: 2})
		cl.RegisterActiveTenant("t_cursor_guc", "secret")

		c, err := dialRawPG(cl.gwAddr)
		if err != nil {
			t.Fatalf("dial: %v", err)
		}
		defer c.Close()
		if _, _, err := c.authStartup("t_cursor_guc", "t_cursor_guc", "secret"); err != nil {
			t.Fatalf("auth: %v", err)
		}

		_ = c.sendSimpleQuery("DECLARE c CURSOR WITH HOLD FOR SELECT 1")
		if _, tx, err := c.readUntilReady(); err != nil || tx != 'I' {
			t.Fatalf("DECLARE CURSOR WITH HOLD failed: tx=%c err=%v", tx, err)
		}
		_ = c.sendSimpleQuery("SELECT set_config('work_mem', '4MB', false)")
		if _, tx, err := c.readUntilReady(); err != nil || tx != 'I' {
			t.Fatalf("set_config failed: tx=%c err=%v", tx, err)
		}
	})
}

// 6. Timeouts & CancelRequest Boundaries (H5-gw, H5-ra, H9, P2-4)
func TestTier2_TimeoutAndCancel_Boundaries(t *testing.T) {
	t.Run("CancelRequest_UnknownPIDSecret_NoCrashNoEffect", func(t *testing.T) {
		cl := newE2ECluster(t, e2eClusterConfig{})
		cl.RegisterActiveTenant("t_cancel_unk", "secret")

		c, err := dialRawPG(cl.gwAddr)
		if err != nil {
			t.Fatalf("dial: %v", err)
		}
		defer c.Close()
		if _, _, err := c.authStartup("t_cancel_unk", "t_cancel_unk", "secret"); err != nil {
			t.Fatalf("auth: %v", err)
		}

		if err := sendRawCancelRequest(cl.gwAddr, 999999, 123456, nil); err != nil {
			t.Fatalf("sendRawCancelRequest: %v", err)
		}

		_ = c.sendSimpleQuery("SELECT 1")
		if _, tx, err := c.readUntilReady(); err != nil || tx != 'I' {
			t.Fatalf("session affected by unknown CancelRequest: tx=%c err=%v", tx, err)
		}
	})

	t.Run("CancelRequest_OnIdleSession_SubsequentQuerySucceeds", func(t *testing.T) {
		cl := newE2ECluster(t, e2eClusterConfig{})
		cl.RegisterActiveTenant("t_cancel_idle", "secret")

		c, err := dialRawPG(cl.gwAddr)
		if err != nil {
			t.Fatalf("dial: %v", err)
		}
		defer c.Close()
		pid, secret, err := c.authStartup("t_cancel_idle", "t_cancel_idle", "secret")
		if err != nil {
			t.Fatalf("auth: %v", err)
		}

		if err := sendRawCancelRequest(cl.gwAddr, pid, secret, nil); err != nil {
			t.Fatalf("sendRawCancelRequest: %v", err)
		}
		time.Sleep(20 * time.Millisecond)

		_ = c.sendSimpleQuery("SELECT 1")
		if _, tx, err := c.readUntilReady(); err != nil || tx != 'I' {
			t.Fatalf("idle session killed by CancelRequest: tx=%c err=%v", tx, err)
		}
	})

	t.Run("CancelRequest_Truncated12BytePacket_NoCrash", func(t *testing.T) {
		cl := newE2ECluster(t, e2eClusterConfig{})
		cl.RegisterActiveTenant("t_cancel_trunc", "secret")

		conn, err := net.DialTimeout("tcp", cl.gwAddr, 2*time.Second)
		if err != nil {
			t.Fatalf("dial: %v", err)
		}
		var pkt [12]byte
		binary.BigEndian.PutUint32(pkt[0:4], 16)
		binary.BigEndian.PutUint32(pkt[4:8], pgCancelRequest)
		binary.BigEndian.PutUint32(pkt[8:12], 1234)
		_, _ = conn.Write(pkt[:])
		_ = conn.Close()

		// Gateway remains healthy.
		c, err := dialRawPG(cl.gwAddr)
		if err != nil {
			t.Fatalf("dial healthy: %v", err)
		}
		defer c.Close()
		if _, _, err := c.authStartup("t_cancel_trunc", "t_cancel_trunc", "secret"); err != nil {
			t.Fatalf("auth healthy: %v", err)
		}
	})

	t.Run("AuthTimeoutMS50_ClosesStalledPreAuthClient", func(t *testing.T) {
		cl := newE2ECluster(t, e2eClusterConfig{AuthTimeoutMS: 50})

		c, err := dialRawPG(cl.gwAddr)
		if err != nil {
			t.Fatalf("dial: %v", err)
		}
		defer c.Close()

		// Send nothing and wait past AuthTimeoutMS.
		_ = c.SetDeadline(time.Now().Add(1 * time.Second))
		_, _, rerr := c.readMsg()
		if rerr == nil {
			t.Fatalf("expected stalled pre-auth connection to be closed after AuthTimeoutMS=50")
		}
	})

	t.Run("QueryTimeout_SQLiteReadServer_Returns57014", func(t *testing.T) {
		readSrv, err := readadapter.NewSQLiteReadServer(readadapter.SQLiteServerConfig{
			ListenHost:   "127.0.0.1",
			PGPort:       0,
			DataDir:      t.TempDir(),
			QueryTimeout: 40 * time.Millisecond,
		})
		if err != nil {
			t.Fatalf("NewSQLiteReadServer: %v", err)
		}
		if err := readSrv.Start(); err != nil {
			t.Fatalf("Start: %v", err)
		}
		defer readSrv.Stop()
		if err := readSrv.EnsureTenantDB("t_qtimeout"); err != nil {
			t.Fatalf("EnsureTenantDB: %v", err)
		}
		readSrv.SetGlobalLSN(0x01000000)

		c, err := dialRawPG(fmt.Sprintf("127.0.0.1:%d", readSrv.Port()))
		if err != nil {
			t.Fatalf("dial: %v", err)
		}
		defer c.Close()
		if _, _, err := c.authStartup("t_qtimeout", "t_qtimeout", ""); err != nil {
			t.Fatalf("authStartup: %v", err)
		}

		// Recursive CTE that exceeds 40ms
		_ = c.sendSimpleQuery("WITH RECURSIVE r(x) AS (SELECT 1 UNION ALL SELECT x+1 FROM r WHERE x < 20000000) SELECT count(*) FROM r")
		msgs, _, err := c.readUntilReady()
		if err != nil {
			t.Fatalf("readUntilReady: %v", err)
		}
		if !hasPGErrorCode(msgs, "57014") {
			t.Fatalf("expected SQLSTATE 57014 on QueryTimeout, got msgs=%v", msgs)
		}
	})
}

// 7. Admin & Control Boundaries (C2, H4)
func TestTier2_AdminAndControl_Boundaries(t *testing.T) {
	t.Run("AdminHTTP_MissingAuthAndInvalidTenantFilter", func(t *testing.T) {
		cl := newE2ECluster(t, e2eClusterConfig{InternalToken: "tok-admin"})
		base := fmt.Sprintf("http://%s", cl.adminHTTP.Addr())

		// Missing auth header -> 401
		resp, err := http.Get(base + "/internal/v1/metrics?tenant=bad..id")
		if err != nil {
			t.Fatalf("http.Get: %v", err)
		}
		resp.Body.Close()
		if resp.StatusCode != http.StatusUnauthorized {
			t.Fatalf("expected 401 for missing auth, got %d", resp.StatusCode)
		}

		// Valid auth with bad..id filter -> 200 or 400 (must not 500 or panic)
		req, _ := http.NewRequest(http.MethodGet, base+"/internal/v1/metrics?tenant=bad..id", nil)
		req.Header.Set("Authorization", "Bearer tok-admin")
		resp2, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatalf("http.Do: %v", err)
		}
		resp2.Body.Close()
		if resp2.StatusCode >= 500 {
			t.Fatalf("unexpected 5xx for bad..id metrics filter: %d", resp2.StatusCode)
		}
	})

	t.Run("AdminGRPC_SetTenantLimits_InvalidTenantAndNegativeZero", func(t *testing.T) {
		cl := newE2ECluster(t, e2eClusterConfig{InternalToken: "tok-grpc"})
		conn, err := grpc.NewClient(fmt.Sprintf("127.0.0.1:%d", cl.adminGRPCPort), grpc.WithTransportCredentials(insecure.NewCredentials()))
		if err != nil {
			t.Fatalf("grpc.NewClient: %v", err)
		}
		defer conn.Close()

		ctx := metadata.AppendToOutgoingContext(context.Background(), "x-air-internal-token", "tok-grpc")
		client := pb.NewGatewayAdminClient(conn)

		// Invalid tenant ID -> InvalidArgument
		if _, err := client.SetTenantLimits(ctx, &pb.SetTenantLimitsRequest{
			TenantId:    "bad..id",
			MaxBackends: 4,
		}); status.Code(err) != codes.InvalidArgument {
			t.Fatalf("expected InvalidArgument for bad..id, got %v", err)
		}

		// Negative/zero limits on valid tenant ID -> must not panic
		cl.RegisterActiveTenant("t_limits", "secret")
		_, _ = client.SetTenantLimits(ctx, &pb.SetTenantLimitsRequest{
			TenantId:       "t_limits",
			MaxBackends:    -1,
			MaxClientConns: 0,
		})
	})

	t.Run("AdminGRPC_DrainTenant_NonExistentTenant", func(t *testing.T) {
		cl := newE2ECluster(t, e2eClusterConfig{InternalToken: "tok-drain"})
		conn, err := grpc.NewClient(fmt.Sprintf("127.0.0.1:%d", cl.adminGRPCPort), grpc.WithTransportCredentials(insecure.NewCredentials()))
		if err != nil {
			t.Fatalf("grpc.NewClient: %v", err)
		}
		defer conn.Close()

		ctx := metadata.AppendToOutgoingContext(context.Background(), "x-air-internal-token", "tok-drain")
		client := pb.NewGatewayAdminClient(conn)
		resp, err := client.DrainTenant(ctx, &pb.DrainTenantRequest{TenantId: "nonexistent_tenant_99"})
		if err != nil {
			if status.Code(err) == codes.Internal || status.Code(err) == codes.Unknown {
				t.Fatalf("unexpected internal error draining nonexistent tenant: %v", err)
			}
		} else if resp == nil {
			t.Fatalf("expected non-nil StatusResponse")
		}
	})

	t.Run("ReadEngine_EnsureTenantDB_InvalidTenantIDs", func(t *testing.T) {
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

		for _, bad := range []string{"", strings.Repeat("x", 64), "postgres", "POSTGRES", "../escape"} {
			if err := readSrv.EnsureTenantDB(bad); err == nil {
				t.Fatalf("expected EnsureTenantDB(%q) to fail validation", bad)
			}
		}
	})

	t.Run("ControlGRPCServer_WrongInternalToken_Rejected", func(t *testing.T) {
		t.Setenv("AIR_INTERNAL_TOKEN", "expected-ctrl-token")
		ln, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatalf("listen: %v", err)
		}
		defer ln.Close()

		srv := control.NewGRPCServer(&control.ControlPlane{})
		go func() {
			_ = srv.Serve(ln)
		}()
		defer srv.Stop()

		conn, err := grpc.NewClient(ln.Addr().String(), grpc.WithTransportCredentials(insecure.NewCredentials()))
		if err != nil {
			t.Fatalf("grpc.NewClient: %v", err)
		}
		defer conn.Close()

		ctx := metadata.AppendToOutgoingContext(context.Background(), "x-air-internal-token", "wrong-token")
		_, err = pb.NewAirDBControlClient(conn).GetTenantRoute(ctx, &pb.TenantRequest{TenantId: "t1"})
		if status.Code(err) != codes.Unauthenticated {
			t.Fatalf("expected Unauthenticated for wrong x-air-internal-token, got %v", err)
		}
	})
}

// 8. ReadAdapter Boundaries (C8, H10, H12, H14, M4)
func TestTier2_ReadAdapter_Boundaries(t *testing.T) {
	t.Run("CopyToStdout_EmptyTable", func(t *testing.T) {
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
		if err := readSrv.EnsureTenantDB("t_copy_empty"); err != nil {
			t.Fatalf("EnsureTenantDB: %v", err)
		}
		if err := readSrv.ExecInternal("t_copy_empty", "CREATE TABLE empty_tbl(id INT, name TEXT);", 0x01000000); err != nil {
			t.Fatalf("ExecInternal: %v", err)
		}

		c, err := dialRawPG(fmt.Sprintf("127.0.0.1:%d", readSrv.Port()))
		if err != nil {
			t.Fatalf("dial: %v", err)
		}
		defer c.Close()
		if _, _, err := c.authStartup("t_copy_empty", "t_copy_empty", ""); err != nil {
			t.Fatalf("authStartup: %v", err)
		}

		_ = c.sendSimpleQuery("COPY empty_tbl TO STDOUT")
		msgs, tx, err := c.readUntilReady()
		if err != nil || tx != 'I' {
			t.Fatalf("COPY empty table failed: tx=%c err=%v", tx, err)
		}
		sawH, sawDone, sawCmd := false, false, false
		for _, m := range msgs {
			switch m.Type {
			case 'H':
				sawH = true
			case 'c':
				sawDone = true
			case 'C':
				if strings.Contains(string(m.Body), "COPY 0") {
					sawCmd = true
				}
			}
		}
		if !sawH || !sawDone || !sawCmd {
			t.Fatalf("expected CopyOutResponse('H')+CopyDone('c')+CommandComplete('COPY 0'), got H=%v c=%v C0=%v", sawH, sawDone, sawCmd)
		}
	})

	t.Run("CopyToStdout_SpecialCharsAndNull", func(t *testing.T) {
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
		if err := readSrv.EnsureTenantDB("t_copy_spec"); err != nil {
			t.Fatalf("EnsureTenantDB: %v", err)
		}
		if err := readSrv.ExecInternal("t_copy_spec", "CREATE TABLE sp(a TEXT, b TEXT); INSERT INTO sp VALUES ('t\tn\n\r\\x', NULL);", 0x01000000); err != nil {
			t.Fatalf("ExecInternal: %v", err)
		}

		c, err := dialRawPG(fmt.Sprintf("127.0.0.1:%d", readSrv.Port()))
		if err != nil {
			t.Fatalf("dial: %v", err)
		}
		defer c.Close()
		if _, _, err := c.authStartup("t_copy_spec", "t_copy_spec", ""); err != nil {
			t.Fatalf("authStartup: %v", err)
		}

		_ = c.sendSimpleQuery("COPY sp TO STDOUT")
		msgs, tx, err := c.readUntilReady()
		if err != nil || tx != 'I' {
			t.Fatalf("COPY special chars failed: tx=%c err=%v", tx, err)
		}
		var out strings.Builder
		for _, m := range msgs {
			if m.Type == 'd' {
				out.Write(m.Body)
			}
		}
		s := out.String()
		if !strings.Contains(s, `\t`) || !strings.Contains(s, `\n`) || !strings.Contains(s, `\r`) || !strings.Contains(s, `\\`) || !strings.Contains(s, `\N`) {
			t.Fatalf("H10 violation: expected \\t, \\n, \\r, \\\\, and \\N in COPY output, got %q", s)
		}
	})

	t.Run("SplitSQLStatements_DollarQuotingAndEscapedQuotes", func(t *testing.T) {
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
		if err := readSrv.EnsureTenantDB("t_split_dq"); err != nil {
			t.Fatalf("EnsureTenantDB: %v", err)
		}
		readSrv.SetGlobalLSN(0x01000000)

		c, err := dialRawPG(fmt.Sprintf("127.0.0.1:%d", readSrv.Port()))
		if err != nil {
			t.Fatalf("dial: %v", err)
		}
		defer c.Close()
		if _, _, err := c.authStartup("t_split_dq", "t_split_dq", ""); err != nil {
			t.Fatalf("authStartup: %v", err)
		}

		_ = c.sendSimpleQuery(`SELECT $$a;b;c$$ AS dq; SELECT E'it\'s;ok' AS eq;`)
		msgs, tx, err := c.readUntilReady()
		if err != nil || tx != 'I' {
			t.Fatalf("splitSQLStatements failed: tx=%c err=%v", tx, err)
		}
		rows := 0
		for _, m := range msgs {
			if m.Type == 'D' {
				rows++
			}
		}
		if rows != 2 {
			t.Fatalf("expected 2 DataRows from dollar-quoted & escaped-quote statements, got %d", rows)
		}
	})

	t.Run("QueryMemoryLimitBytes_ExhaustedReturns53200", func(t *testing.T) {
		readSrv, err := readadapter.NewSQLiteReadServer(readadapter.SQLiteServerConfig{
			ListenHost:            "127.0.0.1",
			PGPort:                0,
			DataDir:               t.TempDir(),
			QueryMemoryLimitBytes: 1024, // 1KB tiny budget
		})
		if err != nil {
			t.Fatalf("NewSQLiteReadServer: %v", err)
		}
		if err := readSrv.Start(); err != nil {
			t.Fatalf("Start: %v", err)
		}
		defer readSrv.Stop()
		if err := readSrv.EnsureTenantDB("t_memlim"); err != nil {
			t.Fatalf("EnsureTenantDB: %v", err)
		}
		var sb strings.Builder
		sb.WriteString("CREATE TABLE big(v TEXT);")
		payload := strings.Repeat("x", 200)
		for i := 0; i < 50; i++ {
			sb.WriteString(fmt.Sprintf("INSERT INTO big VALUES ('%s');", payload))
		}
		if err := readSrv.ExecInternal("t_memlim", sb.String(), 0x01000000); err != nil {
			t.Fatalf("ExecInternal: %v", err)
		}

		c, err := dialRawPG(fmt.Sprintf("127.0.0.1:%d", readSrv.Port()))
		if err != nil {
			t.Fatalf("dial: %v", err)
		}
		defer c.Close()
		if _, _, err := c.authStartup("t_memlim", "t_memlim", ""); err != nil {
			t.Fatalf("authStartup: %v", err)
		}

		_ = c.sendSimpleQuery("SELECT v FROM big")
		msgs, _, err := c.readUntilReady()
		if err != nil {
			t.Fatalf("readUntilReady: %v", err)
		}
		if !hasPGErrorCode(msgs, "53200") {
			t.Fatalf("expected SQLSTATE 53200 when QueryMemoryLimitBytes=1024 exhausted, got msgs=%v", msgs)
		}
	})

	t.Run("DeleteTenantDB_NonExistentTenant_GracefulNoPanic", func(t *testing.T) {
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

		// Must not panic when deleting a non-existent tenant.
		_ = readSrv.DeleteTenantDB("nonexistent_tenant_db_1")
		// Also test concurrent DeleteTenantDB calls on non-existent tenant.
		var wg sync.WaitGroup
		for i := 0; i < 4; i++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				_ = readSrv.DeleteTenantDB("nonexistent_tenant_db_2")
			}()
		}
		wg.Wait()
	})
}
