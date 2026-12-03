package production_e2e_test

import (
	"context"
	"fmt"
	"os"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Mahadi-rsio/air/internal/gateway"
	"github.com/Mahadi-rsio/air/internal/pb"
	"github.com/jackc/pgx/v5"
)

// 1. Multi-Tenant SaaS Burst (8 tenants: 1 bursting, 7 healthy maintaining low p99 & zero errors)
func TestTier4_MultiTenantSaaSBurst(t *testing.T) {
	cl := newE2ECluster(t, e2eClusterConfig{
		PoolMaxBackends:      4,
		MaxAggregateBackends: 32,
	})

	const numTenants = 8
	tenants := make([]string, numTenants)
	for i := 0; i < numTenants; i++ {
		tid := fmt.Sprintf("tenant_saas_%d", i)
		tenants[i] = tid
		cl.RegisterActiveTenant(tid, "secret")
	}

	var wg sync.WaitGroup
	stopBurst := make(chan struct{})

	// Tenant 0 bursts concurrently, saturating its own per-tenant PoolMaxBackends=4
	const burstWorkers = 12
	for w := 0; w < burstWorkers; w++ {
		wg.Add(1)
		go func(worker int) {
			defer wg.Done()
			c, err := dialRawPG(cl.gwAddr)
			if err != nil {
				return
			}
			defer c.Close()
			if _, _, err := c.authStartup(tenants[0], tenants[0], "secret"); err != nil {
				return
			}
			for i := 0; i < 15; i++ {
				select {
				case <-stopBurst:
					return
				default:
				}
				if i%2 == 0 {
					_ = c.sendSimpleQuery("INSERT INTO events VALUES (1)")
				} else {
					_ = c.sendSimpleQuery("SELECT 1")
				}
				if _, _, err := c.readUntilReady(); err != nil {
					return
				}
			}
		}(w)
	}

	// 7 healthy tenants execute steady mixed read/write workloads and measure latency
	var (
		latMu     sync.Mutex
		latencies []time.Duration
		healthyWg sync.WaitGroup
	)
	errCh := make(chan error, 7*20)

	for i := 1; i < numTenants; i++ {
		healthyWg.Add(1)
		go func(tid string) {
			defer healthyWg.Done()
			c, err := dialRawPG(cl.gwAddr)
			if err != nil {
				errCh <- fmt.Errorf("%s dial: %w", tid, err)
				return
			}
			defer c.Close()
			if _, _, err := c.authStartup(tid, tid, "secret"); err != nil {
				errCh <- fmt.Errorf("%s auth: %w", tid, err)
				return
			}

			for q := 0; q < 12; q++ {
				start := time.Now()
				sql := "SELECT 1"
				if q%3 == 0 {
					sql = "INSERT INTO orders VALUES (1)"
				}
				if err := c.sendSimpleQuery(sql); err != nil {
					errCh <- fmt.Errorf("%s send: %w", tid, err)
					return
				}
				msgs, tx, err := c.readUntilReady()
				if err != nil || tx != 'I' {
					errCh <- fmt.Errorf("%s query err=%v tx=%c msgs=%v", tid, err, tx, msgs)
					return
				}
				d := time.Since(start)
				latMu.Lock()
				latencies = append(latencies, d)
				latMu.Unlock()
			}
		}(tenants[i])
	}

	healthyWg.Wait()
	close(stopBurst)
	wg.Wait()
	close(errCh)

	for err := range errCh {
		t.Fatalf("healthy tenant error during SaaS burst: %v", err)
	}

	if len(latencies) == 0 {
		t.Fatalf("no latencies recorded")
	}
	slices.Sort(latencies)
	p99Idx := (len(latencies) * 99) / 100
	if p99Idx >= len(latencies) {
		p99Idx = len(latencies) - 1
	}
	p99 := latencies[p99Idx]
	t.Logf("healthy tenants (%d ops) p99 latency = %v", len(latencies), p99)
	if p99 > 2*time.Second {
		t.Fatalf("healthy tenant p99 latency too high during burst: %v", p99)
	}
}

// 2. Read-After-Write Transactional App (INSERT -> immediate SELECT fallback -> replica hit after SyncedLSN catches up)
func TestTier4_ReadAfterWriteTransactionalApp(t *testing.T) {
	cl := newE2ECluster(t, e2eClusterConfig{EnableReadEngine: true})
	cl.RegisterActiveTenant("tenant_orders", "secret")

	if err := cl.readSrv.EnsureTenantDB("tenant_orders"); err != nil {
		t.Fatalf("EnsureTenantDB: %v", err)
	}
	if err := cl.readSrv.ExecInternal("tenant_orders", "CREATE TABLE orders(id INT, item TEXT, qty INT); INSERT INTO orders VALUES (1, 'widget', 1);", 0x01000000); err != nil {
		t.Fatalf("ExecInternal seed: %v", err)
	}

	dsn := fmt.Sprintf("postgres://tenant_orders:secret@%s/tenant_orders?sslmode=disable", cl.gwAddr)
	conn, err := pgx.Connect(context.Background(), dsn)
	if err != nil {
		t.Fatalf("pgx.Connect: %v", err)
	}
	defer conn.Close(context.Background())

	// Step 1: User places order (INSERT advances primary LSN & gateway watermark)
	if _, err := conn.Exec(context.Background(), "INSERT INTO orders VALUES (2, 'gadget', 3)", pgx.QueryExecModeSimpleProtocol); err != nil {
		t.Fatalf("INSERT order: %v", err)
	}

	// Step 2: Immediate read-after-write while ReadEngine SyncedLSN lags -> must fall back to PG17 primary
	var item string
	if err := conn.QueryRow(context.Background(), "SELECT item FROM orders WHERE id = 2", pgx.QueryExecModeExec).Scan(&item); err != nil {
		t.Fatalf("immediate SELECT fallback: %v", err)
	}

	sawFallbackOnPrimary := false
	for _, q := range cl.pg.ExecutedSQL() {
		if strings.Contains(q, "orders WHERE id = 2") {
			sawFallbackOnPrimary = true
			break
		}
	}
	if !sawFallbackOnPrimary {
		t.Fatalf("expected immediate SELECT to fall back to PG17 primary while ReadEngine lagged")
	}

	// Step 3: ReadEngine SyncedLSN catches up to primary LSN
	if err := cl.readSrv.ExecInternal("tenant_orders", "INSERT INTO orders VALUES (2, 'gadget', 3);", cl.pg.LSN()); err != nil {
		t.Fatalf("ExecInternal catchup: %v", err)
	}

	// Step 4: Subsequent read hits ReadEngine replica and returns 'gadget'
	before, _ := cl.readSrv.Stats()
	var item2 string
	if err := conn.QueryRow(context.Background(), "SELECT item FROM orders WHERE id = 2", pgx.QueryExecModeExec).Scan(&item2); err != nil {
		t.Fatalf("caught-up SELECT on replica: %v", err)
	}
	if item2 != "gadget" {
		t.Fatalf("expected item 'gadget' from caught-up ReadEngine, got %q", item2)
	}
	after, _ := cl.readSrv.Stats()
	if after <= before {
		t.Fatalf("expected ReadEngine to serve read once SyncedLSN caught up (before=%d after=%d)", before, after)
	}
}

// 3. Noisy-Neighbor Saturation & Fairness (Tenant A saturates PoolMaxBackends + WriteGovernor; Tenant B not starved)
func TestTier4_NoisyNeighborSaturation(t *testing.T) {
	cl := newE2ECluster(t, e2eClusterConfig{
		PoolMaxBackends:      2,
		MaxAggregateBackends: 8,
		WriteGovernorEnabled: true,
		WriteMaxGlobal:       6,
		WriteMaxPerTenant:    2,
	})
	cl.RegisterActiveTenant("tenant_noisy", "secret")
	cl.RegisterActiveTenant("tenant_good", "secret")

	var noisyWg sync.WaitGroup
	stopNoisy := make(chan struct{})

	// Tenant A floods PoolMaxBackends (2) and WriteMaxPerTenant (2)
	for i := 0; i < 6; i++ {
		noisyWg.Add(1)
		go func() {
			defer noisyWg.Done()
			c, err := dialRawPG(cl.gwAddr)
			if err != nil {
				return
			}
			defer c.Close()
			if _, _, err := c.authStartup("tenant_noisy", "tenant_noisy", "secret"); err != nil {
				return
			}
			for j := 0; j < 20; j++ {
				select {
				case <-stopNoisy:
					return
				default:
				}
				_ = c.sendSimpleQuery("INSERT INTO flood VALUES (1)")
				if _, _, err := c.readUntilReady(); err != nil {
					return
				}
			}
		}()
	}

	// Give noisy neighbor a head start to saturate its slots
	time.Sleep(30 * time.Millisecond)

	// Tenant B must still acquire global & tenant slots and complete writes+reads without starvation
	dsn := fmt.Sprintf("postgres://tenant_good:secret@%s/tenant_good?sslmode=disable", cl.gwAddr)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	conn, err := pgx.Connect(ctx, dsn)
	if err != nil {
		close(stopNoisy)
		noisyWg.Wait()
		t.Fatalf("tenant_good pgx.Connect starved: %v", err)
	}
	defer conn.Close(ctx)

	for i := 0; i < 10; i++ {
		if _, err := conn.Exec(ctx, fmt.Sprintf("INSERT INTO good VALUES (%d)", i), pgx.QueryExecModeSimpleProtocol); err != nil {
			close(stopNoisy)
			noisyWg.Wait()
			t.Fatalf("tenant_good INSERT %d starved: %v", i, err)
		}
		var v string
		if err := conn.QueryRow(ctx, "SELECT 1", pgx.QueryExecModeSimpleProtocol).Scan(&v); err != nil {
			close(stopNoisy)
			noisyWg.Wait()
			t.Fatalf("tenant_good SELECT %d starved: %v", i, err)
		}
	}

	close(stopNoisy)
	noisyWg.Wait()
}

// 4. Blue-Green Drain & Failover (Generation & FencingEpoch bump + RequestDrain -> new queries route to new epoch)
func TestTier4_BlueGreenDrainAndFailover(t *testing.T) {
	cl := newE2ECluster(t, e2eClusterConfig{PoolMaxBackends: 4})

	// Initial generation=gen_1, epoch=1 pointing to cl.pg (PG1)
	cl.ctrl.SetTenant(&pb.TenantRouteResponse{
		TenantId:    "tenant_bg",
		State:       "ACTIVE",
		Host:        "127.0.0.1",
		Port:        int32(cl.pg.Port()),
		AppPassword: "secret",
	})
	cl.discovery.UpsertRoute(gateway.TenantRoute{
		TenantID:     "tenant_bg",
		State:        "ACTIVE",
		Host:         "127.0.0.1",
		Port:         cl.pg.Port(),
		AppPassword:  "secret",
		Generation:   "gen_1",
		FencingEpoch: 1,
	})

	// Run query on gen_1 / epoch 1 -> hits PG1
	c1, err := dialRawPG(cl.gwAddr)
	if err != nil {
		t.Fatalf("dial c1: %v", err)
	}
	if _, _, err := c1.authStartup("tenant_bg", "tenant_bg", "secret"); err != nil {
		c1.Close()
		t.Fatalf("c1 authStartup: %v", err)
	}
	if err := c1.sendSimpleQuery("SELECT 101"); err != nil {
		c1.Close()
		t.Fatalf("c1 SELECT 101: %v", err)
	}
	if _, tx, err := c1.readUntilReady(); err != nil || tx != 'I' {
		c1.Close()
		t.Fatalf("c1 SELECT 101 failed: tx=%c err=%v", tx, err)
	}
	_ = c1.sendTerminate()
	_ = c1.Close()

	// Spin up PG2 for blue-green cutover (gen_2, epoch=2)
	pg2 := newMockPG17Server(t, "trust", "secret", nil)
	defer pg2.Close()

	cl.ctrl.SetTenant(&pb.TenantRouteResponse{
		TenantId:    "tenant_bg",
		State:       "ACTIVE",
		Host:        "127.0.0.1",
		Port:        int32(pg2.Port()),
		AppPassword: "secret",
	})
	cl.discovery.UpsertRoute(gateway.TenantRoute{
		TenantID:     "tenant_bg",
		State:        "ACTIVE",
		Host:         "127.0.0.1",
		Port:         pg2.Port(),
		AppPassword:  "secret",
		Generation:   "gen_2",
		FencingEpoch: 2,
	})
	if err := cl.pools.RequestDrain("tenant_bg", 500*time.Millisecond); err != nil {
		t.Fatalf("RequestDrain: %v", err)
	}

	// New queries must route to PG2 (new generation / epoch)
	c2, err := dialRawPG(cl.gwAddr)
	if err != nil {
		t.Fatalf("dial c2: %v", err)
	}
	defer c2.Close()
	if _, _, err := c2.authStartup("tenant_bg", "tenant_bg", "secret"); err != nil {
		t.Fatalf("c2 authStartup: %v", err)
	}
	if err := c2.sendSimpleQuery("SELECT 202"); err != nil {
		t.Fatalf("c2 SELECT 202: %v", err)
	}
	if _, tx, err := c2.readUntilReady(); err != nil || tx != 'I' {
		t.Fatalf("c2 SELECT 202 failed: tx=%c err=%v", tx, err)
	}

	routedToPG2 := false
	for _, q := range pg2.ExecutedSQL() {
		if strings.Contains(q, "SELECT 202") {
			routedToPG2 = true
			break
		}
	}
	if !routedToPG2 {
		t.Fatalf("expected post-failover query to route to PG2 (gen_2/epoch 2); pg2 SQL=%v", pg2.ExecutedSQL())
	}
}

func readProcVmRSSMiB() (float64, error) {
	data, err := os.ReadFile("/proc/self/status")
	if err != nil {
		return 0, err
	}
	for _, line := range strings.Split(string(data), "\n") {
		if strings.HasPrefix(line, "VmRSS:") {
			fields := strings.Fields(line)
			if len(fields) >= 2 {
				kb, err := strconv.ParseFloat(fields[1], 64)
				if err != nil {
					return 0, err
				}
				return kb / 1024.0, nil
			}
		}
	}
	return 0, fmt.Errorf("VmRSS not found in /proc/self/status")
}

// 5. High-Connection Stress Harness (AIR_STRESS_CONNS, default 400 under go test; AIR_STRESS_CONCURRENCY controls concurrent open clients)
func TestTier4_HighConnectionStress(t *testing.T) {
	conns := 400
	if raw := strings.TrimSpace(os.Getenv("AIR_STRESS_CONNS")); raw != "" {
		n, err := strconv.Atoi(raw)
		if err != nil || n <= 0 {
			t.Fatalf("invalid AIR_STRESS_CONNS=%q: %v", raw, err)
		}
		conns = n
	}

	concurrency := conns
	if concurrency > 100 {
		concurrency = 100
	}
	if raw := strings.TrimSpace(os.Getenv("AIR_STRESS_CONCURRENCY")); raw != "" {
		n, err := strconv.Atoi(raw)
		if err != nil || n <= 0 {
			t.Fatalf("invalid AIR_STRESS_CONCURRENCY=%q: %v", raw, err)
		}
		concurrency = n
	}
	if concurrency > conns {
		concurrency = conns
	}

	baseGoroutines := runtime.NumGoroutine()

	maxClientConns := 16384
	if conns+1024 > maxClientConns {
		maxClientConns = conns + 1024
	}
	maxTenantConns := 128
	if conns+256 > maxTenantConns {
		maxTenantConns = conns + 256
	}

	cl := newE2ECluster(t, e2eClusterConfig{
		PoolMaxBackends:      16,
		MaxAggregateBackends: 64,
		MaxClientConns:       maxClientConns,
		MaxTenantClientConns: maxTenantConns,
	})

	const numTenants = 4
	for i := 0; i < numTenants; i++ {
		cl.RegisterActiveTenant(fmt.Sprintf("tenant_stress_%d", i), "secret")
	}

	sem := make(chan struct{}, concurrency)

	var (
		wg     sync.WaitGroup
		errCnt atomic.Int64
		okCnt  atomic.Int64
	)

	for i := 0; i < conns; i++ {
		wg.Add(1)
		sem <- struct{}{}
		go func(idx int) {
			defer wg.Done()
			defer func() { <-sem }()

			tid := fmt.Sprintf("tenant_stress_%d", idx%numTenants)
			c, err := dialRawPG(cl.gwAddr)
			if err != nil {
				errCnt.Add(1)
				return
			}
			defer c.Close()

			if _, _, err := c.authStartup(tid, tid, "secret"); err != nil {
				errCnt.Add(1)
				return
			}

			sql := "SELECT 1"
			if idx%4 == 0 {
				sql = "INSERT INTO stress_tbl VALUES (1)"
			}
			if err := c.sendSimpleQuery(sql); err != nil {
				errCnt.Add(1)
				return
			}
			if _, tx, err := c.readUntilReady(); err != nil || tx != 'I' {
				errCnt.Add(1)
				return
			}
			_ = c.sendTerminate()
			okCnt.Add(1)
		}(i)
	}

	wg.Wait()

	if gotErr := errCnt.Load(); gotErr > 0 {
		t.Fatalf("stress harness encountered %d errors out of %d connections (ok=%d)", gotErr, conns, okCnt.Load())
	}
	if okCnt.Load() != int64(conns) {
		t.Fatalf("expected %d successful connections, got %d", conns, okCnt.Load())
	}

	// Saturation p99 latency phase: noisy tenant_stress_0 saturates PoolMaxBackends while
	// healthy tenants tenant_stress_1..3 measure query/checkout p99 latency.
	var satWG sync.WaitGroup
	stopSat := make(chan struct{})
	for i := 0; i < 16; i++ {
		satWG.Add(1)
		go func() {
			defer satWG.Done()
			c, err := dialRawPG(cl.gwAddr)
			if err != nil {
				return
			}
			defer c.Close()
			if _, _, err := c.authStartup("tenant_stress_0", "tenant_stress_0", "secret"); err != nil {
				return
			}
			for {
				select {
				case <-stopSat:
					_ = c.sendTerminate()
					return
				default:
				}
				if err := c.sendSimpleQuery("SELECT pg_sleep(0.02)"); err != nil {
					return
				}
				if _, _, err := c.readUntilReady(); err != nil {
					return
				}
			}
		}()
	}

	var latMu sync.Mutex
	latencies := make([]time.Duration, 0, 120)
	var healthyWG sync.WaitGroup
	var healthyErr atomic.Int64
	for i := 0; i < 12; i++ {
		healthyWG.Add(1)
		go func(w int) {
			defer healthyWG.Done()
			tid := fmt.Sprintf("tenant_stress_%d", 1+(w%3))
			c, err := dialRawPG(cl.gwAddr)
			if err != nil {
				healthyErr.Add(1)
				return
			}
			defer c.Close()
			if _, _, err := c.authStartup(tid, tid, "secret"); err != nil {
				healthyErr.Add(1)
				return
			}
			for q := 0; q < 10; q++ {
				qStart := time.Now()
				if err := c.sendSimpleQuery("SELECT 1"); err != nil {
					healthyErr.Add(1)
					return
				}
				if _, tx, err := c.readUntilReady(); err != nil || tx != 'I' {
					healthyErr.Add(1)
					return
				}
				d := time.Since(qStart)
				latMu.Lock()
				latencies = append(latencies, d)
				latMu.Unlock()
			}
			_ = c.sendTerminate()
		}(i)
	}
	healthyWG.Wait()
	close(stopSat)
	satWG.Wait()

	if healthyErr.Load() > 0 || len(latencies) == 0 {
		t.Fatalf("healthy saturation queries failed: err=%d samples=%d", healthyErr.Load(), len(latencies))
	}
	slices.Sort(latencies)
	p99Idx := int(float64(len(latencies)-1) * 0.99)
	p99 := latencies[p99Idx]
	if p99 > 2*time.Second {
		t.Fatalf("healthy tenant p99 latency under saturation too high: %v", p99)
	}

	rssMiB, rssErr := readProcVmRSSMiB()
	if rssErr == nil && !raceEnabled && conns >= 10000 && rssMiB >= 180.0 {
		t.Fatalf("VmRSS %.2f MiB exceeded 180 MiB limit at conns=%d", rssMiB, conns)
	}

	// Explicit Close triggers PoolManager.CloseAll() and full cluster teardown
	cl.Close()

	// Verify zero goroutine leaks (bounded delta after teardown)
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		runtime.GC()
		if runtime.NumGoroutine() <= baseGoroutines+20 {
			break
		}
		time.Sleep(50 * time.Millisecond)
	}
	afterGoroutines := runtime.NumGoroutine()
	t.Logf("stress conns=%d concurrency=%d ok=%d sat_p99=%v vm_rss_mib=%.2f (err=%v) goroutines before=%d after=%d",
		conns, concurrency, okCnt.Load(), p99, rssMiB, rssErr, baseGoroutines, afterGoroutines)
	if afterGoroutines > baseGoroutines+25 {
		t.Fatalf("goroutine leak detected after teardown: before=%d after=%d", baseGoroutines, afterGoroutines)
	}
}
