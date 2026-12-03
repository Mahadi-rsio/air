package production_e2e_test

import (
	"context"
	"crypto/tls"
	"fmt"
	"net/http"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/Mahadi-rsio/air/internal/pb"
	"github.com/jackc/pgx/v5"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
)

// 1. TLS + SNI + SCRAM + Read-After-Write Watermark
func TestTier3_TLSSNI_SCRAM_Watermark(t *testing.T) {
	const pass = "scram-sni-secret"
	cl := newE2ECluster(t, e2eClusterConfig{
		UseTLS:           true,
		RequireTLS:       true,
		EnableReadEngine: true,
		PGAuthMode:       "scram-sha-256",
		PGPassword:       pass,
	})
	cl.RegisterActiveTenant("tenant_a", pass)

	if err := cl.readSrv.EnsureTenantDB("tenant_a"); err != nil {
		t.Fatalf("EnsureTenantDB: %v", err)
	}
	if err := cl.readSrv.ExecInternal("tenant_a", "CREATE TABLE orders(id INT, status TEXT); INSERT INTO orders VALUES (1, 'old');", 0x01000000); err != nil {
		t.Fatalf("ExecInternal seed: %v", err)
	}

	c, err := dialRawPG(cl.gwAddr)
	if err != nil {
		t.Fatalf("dialRawPG: %v", err)
	}
	defer c.Close()

	b, err := c.sendSSLRequest()
	if err != nil || b != 'S' {
		t.Fatalf("SSLRequest: b=%q err=%v", b, err)
	}
	if err := c.upgradeTLS(&tls.Config{
		ServerName: "tenant_a.air.local",
		RootCAs:    cl.caPool,
	}); err != nil {
		t.Fatalf("upgradeTLS: %v", err)
	}

	// Authenticate with database=postgres so SNI tenant_a.air.local is used + SCRAM-SHA-256
	if _, _, err := c.authStartup("app_user", "postgres", pass); err != nil {
		t.Fatalf("authStartup (TLS+SNI+SCRAM): %v", err)
	}

	// Write on primary advances LSN and gateway watermark
	if err := c.sendSimpleQuery("INSERT INTO orders VALUES (2, 'new')"); err != nil {
		t.Fatalf("send INSERT: %v", err)
	}
	msgs, tx, err := c.readUntilReady()
	if err != nil || tx != 'I' || hasPGErrorCode(msgs, "42000") {
		t.Fatalf("INSERT failed: tx=%c err=%v msgs=%v", tx, err, msgs)
	}

	// Immediate read must be protected by air.read_watermark and fall back to PG17 primary
	// because ReadEngine SyncedLSN (0x01000000) < primary LSN.
	const readQuery = "SELECT status FROM orders WHERE id = 2"
	if err := c.sendSimpleQuery(readQuery); err != nil {
		t.Fatalf("send post-write SELECT: %v", err)
	}
	msgs, tx, err = c.readUntilReady()
	if err != nil || tx != 'I' {
		t.Fatalf("post-write SELECT failed: tx=%c err=%v msgs=%v", tx, err, msgs)
	}
	for _, m := range msgs {
		if m.Type == 'E' {
			t.Fatalf("unexpected error on watermark-protected SELECT: %v", parsePGError(m.Body))
		}
	}

	foundOnPrimary := false
	for _, q := range cl.pg.ExecutedSQL() {
		if strings.Contains(q, "orders WHERE id = 2") {
			foundOnPrimary = true
			break
		}
	}
	if !foundOnPrimary {
		t.Fatalf("expected lagging ReadEngine read to fall back to PG17 primary; executedSQL=%v", cl.pg.ExecutedSQL())
	}

	// Once ReadEngine catches up to primary LSN, subsequent read can hit ReadEngine cleanly
	if err := cl.readSrv.ExecInternal("tenant_a", "INSERT INTO orders VALUES (2, 'new');", cl.pg.LSN()); err != nil {
		t.Fatalf("ExecInternal catchup: %v", err)
	}
	before, _ := cl.readSrv.Stats()
	if err := c.sendSimpleQuery("SELECT status FROM orders WHERE id = 1"); err != nil {
		t.Fatalf("send caught-up SELECT: %v", err)
	}
	msgs, tx, err = c.readUntilReady()
	if err != nil || tx != 'I' {
		t.Fatalf("caught-up SELECT failed: tx=%c err=%v msgs=%v", tx, err, msgs)
	}
	after, _ := cl.readSrv.Stats()
	if after <= before {
		t.Fatalf("expected caught-up SELECT over TLS+SNI+SCRAM to hit ReadEngine (before=%d after=%d)", before, after)
	}
}

// 2. Extended Query + Flush('H') + Abrupt Disconnect + Pooler Slot Recovery
func TestTier3_ExtendedQuery_Flush_Disconnect_PoolerSlot(t *testing.T) {
	cl := newE2ECluster(t, e2eClusterConfig{PoolMaxBackends: 1})
	cl.RegisterActiveTenant("tenant_ext_flush", "secret")

	// Client 1 starts a transaction and sends Parse/Bind/Execute/Flush('H') without Sync('S'),
	// then abruptly closes the TCP connection.
	c1, err := dialRawPG(cl.gwAddr)
	if err != nil {
		t.Fatalf("dial c1: %v", err)
	}
	if _, _, err := c1.authStartup("tenant_ext_flush", "tenant_ext_flush", "secret"); err != nil {
		c1.Close()
		t.Fatalf("c1 authStartup: %v", err)
	}

	if err := c1.sendSimpleQuery("BEGIN"); err != nil {
		c1.Close()
		t.Fatalf("c1 BEGIN: %v", err)
	}
	if _, tx, err := c1.readUntilReady(); err != nil || tx != 'T' {
		c1.Close()
		t.Fatalf("c1 BEGIN ReadyForQuery: tx=%c err=%v", tx, err)
	}

	if err := c1.sendParse("stmt_leak", "SELECT $1", []uint32{23}); err != nil {
		c1.Close()
		t.Fatalf("c1 Parse: %v", err)
	}
	if err := c1.sendBind("portal_leak", "stmt_leak", [][]byte{[]byte("42")}); err != nil {
		c1.Close()
		t.Fatalf("c1 Bind: %v", err)
	}
	if err := c1.sendExecute("portal_leak", 0); err != nil {
		c1.Close()
		t.Fatalf("c1 Execute: %v", err)
	}
	if err := c1.sendFlush(); err != nil {
		c1.Close()
		t.Fatalf("c1 Flush: %v", err)
	}

	// Read at least one flushed response byte/message so the backend has processed the pipeline,
	// then abruptly drop the client TCP socket without Sync or Terminate.
	_ = c1.SetDeadline(time.Now().Add(2 * time.Second))
	if _, _, err := c1.readMsg(); err != nil {
		c1.Close()
		t.Fatalf("c1 read flushed msg: %v", err)
	}
	_ = c1.Close()

	// Give gateway session teardown a brief moment to mark the backend dirty/discarded and release the slot.
	time.Sleep(50 * time.Millisecond)

	// Client 2 on the same tenant (PoolMaxBackends=1) must acquire a clean backend slot
	// without inheriting the aborted/open transaction or leftover portal/statement state.
	c2, err := dialRawPG(cl.gwAddr)
	if err != nil {
		t.Fatalf("dial c2: %v", err)
	}
	defer c2.Close()
	if _, _, err := c2.authStartup("tenant_ext_flush", "tenant_ext_flush", "secret"); err != nil {
		t.Fatalf("c2 authStartup: %v", err)
	}

	if err := c2.sendSimpleQuery("SELECT 1"); err != nil {
		t.Fatalf("c2 SELECT 1: %v", err)
	}
	msgs, tx, err := c2.readUntilReady()
	if err != nil || tx != 'I' {
		t.Fatalf("expected clean idle slot (tx='I') for c2, got tx=%c err=%v msgs=%v", tx, err, msgs)
	}

	// Also verify extended query using the same statement/portal names works cleanly on c2.
	if err := c2.sendParse("stmt_leak", "SELECT $1", []uint32{23}); err != nil {
		t.Fatalf("c2 Parse: %v", err)
	}
	if err := c2.sendBind("portal_leak", "stmt_leak", [][]byte{[]byte("99")}); err != nil {
		t.Fatalf("c2 Bind: %v", err)
	}
	if err := c2.sendExecute("portal_leak", 0); err != nil {
		t.Fatalf("c2 Execute: %v", err)
	}
	if err := c2.sendSync(); err != nil {
		t.Fatalf("c2 Sync: %v", err)
	}
	msgs, tx, err = c2.readUntilReady()
	if err != nil || tx != 'I' {
		t.Fatalf("c2 extended query failed: tx=%c err=%v msgs=%v", tx, err, msgs)
	}
	for _, m := range msgs {
		if m.Type == 'E' {
			t.Fatalf("unexpected error on c2 extended query: %v", parsePGError(m.Body))
		}
	}
}

// 3. Read-After-Write + Fallback + WriteGovernor
func TestTier3_ReadAfterWrite_Fallback_WriteGovernor(t *testing.T) {
	cl := newE2ECluster(t, e2eClusterConfig{
		EnableReadEngine:     true,
		WriteGovernorEnabled: true,
		WriteMaxGlobal:       2,
		WriteMaxPerTenant:    2,
		PoolMaxBackends:      4,
	})
	cl.RegisterActiveTenant("tenant_wg_raw", "secret")

	if err := cl.readSrv.EnsureTenantDB("tenant_wg_raw"); err != nil {
		t.Fatalf("EnsureTenantDB: %v", err)
	}
	if err := cl.readSrv.ExecInternal("tenant_wg_raw", "CREATE TABLE items(id INT, v TEXT); INSERT INTO items VALUES (1, 'v1');", 0x01000000); err != nil {
		t.Fatalf("ExecInternal seed: %v", err)
	}

	// Saturate WriteGovernor with concurrent writes while another client performs a write
	// followed immediately by a read that hits 40001 on lagging ReadEngine and falls back to PG17.
	const writers = 4
	var wg sync.WaitGroup
	writeErrs := make(chan error, writers*5)

	for w := 0; w < writers; w++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			dsn := fmt.Sprintf("postgres://tenant_wg_raw:secret@%s/tenant_wg_raw?sslmode=disable", cl.gwAddr)
			conn, err := pgx.Connect(context.Background(), dsn)
			if err != nil {
				writeErrs <- err
				return
			}
			defer conn.Close(context.Background())

			for i := 0; i < 3; i++ {
				ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
				_, err := conn.Exec(ctx, fmt.Sprintf("INSERT INTO items VALUES (%d, 'w')", id*10+i), pgx.QueryExecModeSimpleProtocol)
				cancel()
				if err != nil {
					writeErrs <- err
					return
				}
			}
		}(w)
	}

	// Concurrently perform write -> immediate read-after-write fallback
	dsn := fmt.Sprintf("postgres://tenant_wg_raw:secret@%s/tenant_wg_raw?sslmode=disable", cl.gwAddr)
	rc, err := pgx.Connect(context.Background(), dsn)
	if err != nil {
		t.Fatalf("pgx.Connect reader: %v", err)
	}
	defer rc.Close(context.Background())

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if _, err := rc.Exec(ctx, "INSERT INTO items VALUES (99, 'latest')", pgx.QueryExecModeSimpleProtocol); err != nil {
		t.Fatalf("reader INSERT: %v", err)
	}
	var val string
	if err := rc.QueryRow(ctx, "SELECT v FROM items WHERE id = 99", pgx.QueryExecModeExec).Scan(&val); err != nil {
		t.Fatalf("read-after-write fallback with WriteGovernor active failed: %v", err)
	}

	wg.Wait()
	close(writeErrs)
	for err := range writeErrs {
		t.Fatalf("concurrent writer error: %v", err)
	}
}

// 4. CancelRequest + Active Query + Session Survival (Local & Mesh)
func TestTier3_CancelRequest_ActiveQuery_SessionSurvival(t *testing.T) {
	t.Run("LocalCancel_SessionSurvives", func(t *testing.T) {
		cl := newE2ECluster(t, e2eClusterConfig{})
		cl.RegisterActiveTenant("tenant_cancel_local", "secret")

		c, err := dialRawPG(cl.gwAddr)
		if err != nil {
			t.Fatalf("dialRawPG: %v", err)
		}
		defer c.Close()

		pid, secret, err := c.authStartup("tenant_cancel_local", "tenant_cancel_local", "secret")
		if err != nil {
			t.Fatalf("authStartup: %v", err)
		}

		if err := c.sendSimpleQuery("SELECT pg_sleep(5)"); err != nil {
			t.Fatalf("sendSimpleQuery pg_sleep: %v", err)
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
			t.Fatalf("expected SQLSTATE 57014 and tx='I', got tx=%c msgs=%v", tx, msgs)
		}

		// Subsequent query on the same connection must succeed
		if err := c.sendSimpleQuery("SELECT 1"); err != nil {
			t.Fatalf("post-cancel SELECT 1: %v", err)
		}
		msgs2, tx2, err := c.readUntilReady()
		if err != nil || tx2 != 'I' {
			t.Fatalf("post-cancel session did not survive: tx=%c err=%v msgs=%v", tx2, err, msgs2)
		}
	})

	t.Run("CrossGatewayMeshCancel_SessionSurvives", func(t *testing.T) {
		cl1 := newE2ECluster(t, e2eClusterConfig{InternalToken: "mesh-secret"})
		cl2 := newE2ECluster(t, e2eClusterConfig{InternalToken: "mesh-secret"})
		cl1.RegisterActiveTenant("tenant_cancel_mesh", "secret")

		peer1 := fmt.Sprintf("127.0.0.1:%d", cl1.adminGRPCPort)
		cl2.cancelRtr.SetPeers([]string{peer1})

		c, err := dialRawPG(cl1.gwAddr)
		if err != nil {
			t.Fatalf("dial cl1: %v", err)
		}
		defer c.Close()

		pid, secret, err := c.authStartup("tenant_cancel_mesh", "tenant_cancel_mesh", "secret")
		if err != nil {
			t.Fatalf("authStartup: %v", err)
		}

		if err := c.sendSimpleQuery("SELECT pg_sleep(5)"); err != nil {
			t.Fatalf("sendSimpleQuery pg_sleep: %v", err)
		}
		time.Sleep(80 * time.Millisecond)

		// Send CancelRequest to cl2, which forwards via CancelRouter mesh to cl1
		if err := sendRawCancelRequest(cl2.gwAddr, pid, secret, nil); err != nil {
			t.Fatalf("sendRawCancelRequest to cl2: %v", err)
		}

		msgs, tx, err := c.readUntilReady()
		if err != nil {
			t.Fatalf("readUntilReady after mesh cancel: %v", err)
		}
		if !hasPGErrorCode(msgs, "57014") || tx != 'I' {
			t.Fatalf("expected SQLSTATE 57014 and tx='I', got tx=%c msgs=%v", tx, msgs)
		}

		// Subsequent query on the same connection must succeed
		if err := c.sendSimpleQuery("SELECT 1"); err != nil {
			t.Fatalf("post-mesh-cancel SELECT 1: %v", err)
		}
		msgs2, tx2, err := c.readUntilReady()
		if err != nil || tx2 != 'I' {
			t.Fatalf("post-mesh-cancel session did not survive: tx=%c err=%v msgs=%v", tx2, err, msgs2)
		}
	})
}

// 5. Transaction GUC + Rollback + Pooler Reuse
func TestTier3_TxGUC_Rollback_PoolerReuse(t *testing.T) {
	cl := newE2ECluster(t, e2eClusterConfig{PoolMaxBackends: 1})
	cl.RegisterActiveTenant("tenant_guc_rb", "secret")

	c1, err := dialRawPG(cl.gwAddr)
	if err != nil {
		t.Fatalf("dial c1: %v", err)
	}
	if _, _, err := c1.authStartup("tenant_guc_rb", "tenant_guc_rb", "secret"); err != nil {
		c1.Close()
		t.Fatalf("c1 authStartup: %v", err)
	}

	if err := c1.sendSimpleQuery("BEGIN; SET application_name = 'leaked'; ROLLBACK;"); err != nil {
		c1.Close()
		t.Fatalf("c1 tx GUC rollback: %v", err)
	}
	msgs, tx, err := c1.readUntilReady()
	if err != nil || tx != 'I' {
		c1.Close()
		t.Fatalf("c1 expected tx='I' after ROLLBACK, got tx=%c err=%v msgs=%v", tx, err, msgs)
	}
	_ = c1.sendTerminate()
	_ = c1.Close()

	// Client 2 checks out the pooled backend (PoolMaxBackends=1) and must not inherit 'leaked'
	c2, err := dialRawPG(cl.gwAddr)
	if err != nil {
		t.Fatalf("dial c2: %v", err)
	}
	defer c2.Close()
	if _, _, err := c2.authStartup("tenant_guc_rb", "tenant_guc_rb", "secret"); err != nil {
		t.Fatalf("c2 authStartup: %v", err)
	}
	if err := c2.sendSimpleQuery("SHOW application_name"); err != nil {
		t.Fatalf("c2 SHOW application_name: %v", err)
	}
	msgs2, tx2, err := c2.readUntilReady()
	if err != nil || tx2 != 'I' {
		t.Fatalf("c2 SHOW failed: tx=%c err=%v", tx2, err)
	}
	for _, m := range msgs2 {
		if m.Type == 'D' && strings.Contains(string(m.Body), "leaked") {
			t.Fatalf("rolled-back GUC leaked to next pooled client: %q", string(m.Body))
		}
	}
}

// 6. Admin Drain + Active & Idle Pinned Sessions
func TestTier3_AdminDrain_ActiveAndIdlePinnedSessions(t *testing.T) {
	const tok = "admin-drain-tok"
	cl := newE2ECluster(t, e2eClusterConfig{
		InternalToken:   tok,
		PoolMaxBackends: 4,
	})
	cl.RegisterActiveTenant("tenant_drain", "secret")

	// Idle pooled backend from c1
	c1, err := dialRawPG(cl.gwAddr)
	if err != nil {
		t.Fatalf("dial c1: %v", err)
	}
	if _, _, err := c1.authStartup("tenant_drain", "tenant_drain", "secret"); err != nil {
		c1.Close()
		t.Fatalf("c1 authStartup: %v", err)
	}
	if err := c1.sendSimpleQuery("SELECT 1"); err != nil {
		c1.Close()
		t.Fatalf("c1 SELECT 1: %v", err)
	}
	if _, _, err := c1.readUntilReady(); err != nil {
		c1.Close()
		t.Fatalf("c1 readUntilReady: %v", err)
	}
	_ = c1.sendTerminate()
	_ = c1.Close()

	// Active pinned session c2 (in transaction)
	c2, err := dialRawPG(cl.gwAddr)
	if err != nil {
		t.Fatalf("dial c2: %v", err)
	}
	if _, _, err := c2.authStartup("tenant_drain", "tenant_drain", "secret"); err != nil {
		c2.Close()
		t.Fatalf("c2 authStartup: %v", err)
	}
	if err := c2.sendSimpleQuery("BEGIN"); err != nil {
		c2.Close()
		t.Fatalf("c2 BEGIN: %v", err)
	}
	if _, tx, err := c2.readUntilReady(); err != nil || tx != 'T' {
		c2.Close()
		t.Fatalf("c2 BEGIN tx=%c err=%v", tx, err)
	}

	// AdminGRPCServer.DrainTenant drains the tenant's pool
	grpcConn, err := grpc.NewClient(fmt.Sprintf("127.0.0.1:%d", cl.adminGRPCPort), grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		c2.Close()
		t.Fatalf("grpc.NewClient: %v", err)
	}
	defer grpcConn.Close()
	adminClient := pb.NewGatewayAdminClient(grpcConn)
	authCtx := metadata.NewOutgoingContext(context.Background(), metadata.Pairs("x-internal-token", tok))

	// Close c2 concurrently after 100ms so DrainTenant completes cleanly
	go func() {
		time.Sleep(100 * time.Millisecond)
		_ = c2.sendSimpleQuery("COMMIT")
		_, _, _ = c2.readUntilReady()
		_ = c2.sendTerminate()
		_ = c2.Close()
	}()

	drainResp, err := adminClient.DrainTenant(authCtx, &pb.DrainTenantRequest{
		TenantId:  "tenant_drain",
		TimeoutMs: 1000,
	})
	if err != nil || drainResp.Status == "" {
		t.Fatalf("DrainTenant failed: resp=%+v err=%v", drainResp, err)
	}

	// Verify GatewayLifecycle.DrainInstance cordons and drains cleanly, rejecting new work via /healthz
	drainRes := cl.lifecycle.DrainInstance(context.Background(), "op-drain-1", 1*time.Second)
	if drainRes.Error != "" {
		t.Fatalf("DrainInstance failed: %+v", drainRes)
	}
	if !cl.lifecycle.IsCordoned() {
		t.Fatalf("expected GatewayLifecycle.IsCordoned() == true after DrainInstance")
	}

	// Readiness HTTP endpoint (/readyz) should report 503 Service Unavailable when cordoned/draining
	resp, err := http.Get("http://" + cl.adminHTTP.Addr() + "/readyz")
	if err != nil {
		t.Fatalf("GET /readyz: %v", err)
	}
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusServiceUnavailable {
		t.Fatalf("expected /readyz 503 when cordoned/draining, got %d", resp.StatusCode)
	}

	// New PG client connection must also be rejected when cordoned/draining
	cNew, err := dialRawPG(cl.gwAddr)
	if err == nil {
		defer cNew.Close()
		if _, _, authErr := cNew.authStartup("tenant_drain", "tenant_drain", "secret"); authErr == nil {
			t.Fatalf("expected new PG session to be rejected when cordoned/draining")
		}
	}
}
