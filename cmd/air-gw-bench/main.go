package main

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"flag"
	"fmt"
	"log"
	"math"
	"math/rand"
	"net/http"
	"os"
	"os/exec"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/jackc/pgx/v5"
)

type BenchConfig struct {
	Mode          string
	Host          string
	Port          int
	ServerName    string
	CACertPath    string
	WrongCAPath   string
	ControlHTTP   string
	BackendHost   string
	BackendPort   int
	BackendPass   string
	ContainerName string
	NumTenants    int
	Clients       int
	Rate          float64
	LoginRate     int
	Duration      time.Duration
	Hold          time.Duration
	Plateaus      string
	ReadRatio     float64
	PreQuery      string
	RampDown      bool
	DhatDump      bool
	OutJSON       string
}

func makeTLSConfig(caPath, serverName string) (*tls.Config, error) {
	pem, err := os.ReadFile(caPath)
	if err != nil {
		return nil, err
	}
	pool := x509.NewCertPool()
	if !pool.AppendCertsFromPEM(pem) {
		return nil, fmt.Errorf("no certs in %s", caPath)
	}
	return &tls.Config{
		RootCAs:    pool,
		ServerName: serverName,
		MinVersion: tls.VersionTLS12,
	}, nil
}

func dialPG(ctx context.Context, host string, port int, user, db, password string, tlsCfg *tls.Config, sslDisable bool) (*pgx.Conn, error) {
	connStr := fmt.Sprintf("host=%s port=%d user=%s dbname=%s password=%s connect_timeout=10",
		host, port, user, db, password)
	if sslDisable {
		connStr += " sslmode=disable"
	} else {
		connStr += " sslmode=require"
	}
	cfg, err := pgx.ParseConfig(connStr)
	if err != nil {
		return nil, err
	}
	if !sslDisable && tlsCfg != nil {
		cfg.TLSConfig = tlsCfg.Clone()
	}
	return pgx.ConnectConfig(ctx, cfg)
}

func main() {
	var cfg BenchConfig
	flag.StringVar(&cfg.Mode, "mode", "correctness", "Mode: correctness | idle | writes | burst | churn | fairness")
	flag.StringVar(&cfg.Host, "host", "127.0.0.1", "Gateway host")
	flag.IntVar(&cfg.Port, "port", 5432, "Gateway port")
	flag.StringVar(&cfg.ServerName, "sni", "gateway.air.local", "TLS ServerName for verify-full")
	flag.StringVar(&cfg.CACertPath, "ca", "benchmarks/gateway_bench/certs/ca.crt", "CA cert path")
	flag.StringVar(&cfg.WrongCAPath, "wrong-ca", "benchmarks/gateway_bench/certs/wrong-ca.crt", "Wrong CA cert path")
	flag.StringVar(&cfg.ControlHTTP, "control-http", "http://127.0.0.1:18080", "Control plane HTTP admin URL")
	flag.StringVar(&cfg.BackendHost, "backend-host", "air-pg-backend", "Direct PG backend host for reconciliation")
	flag.IntVar(&cfg.BackendPort, "backend-port", 5432, "Direct PG backend port")
	flag.StringVar(&cfg.BackendPass, "backend-pass", "air_bench_admin", "Direct PG backend postgres password")
	flag.StringVar(&cfg.ContainerName, "container", "", "Gateway Docker container name for cgroup/proc sampling")
	flag.IntVar(&cfg.NumTenants, "tenants", 1000, "Number of tenant databases")
	flag.IntVar(&cfg.Clients, "clients", 10000, "Target simultaneous clients")
	flag.Float64Var(&cfg.Rate, "rate", 100, "Offered write tx/sec (total)")
	flag.IntVar(&cfg.LoginRate, "login-rate", 150, "Max new TLS logins per second during ramp")
	flag.DurationVar(&cfg.Duration, "duration", 60*time.Second, "Workload duration")
	flag.DurationVar(&cfg.Hold, "hold", 30*time.Second, "Hold duration per plateau")
	flag.StringVar(&cfg.Plateaus, "plateaus", "1000,4000,8000,10000", "Comma-separated idle plateaus")
	flag.Float64Var(&cfg.ReadRatio, "read-ratio", 0.5, "Fraction of read queries in mixed workload")
	flag.StringVar(&cfg.PreQuery, "pre-query", "none", "Pre-idle query per conn: none | small_large")
	flag.BoolVar(&cfg.RampDown, "ramp-down", false, "Ramp down 10k->4k->0 and wait 30s to measure hysteresis")
	flag.BoolVar(&cfg.DhatDump, "dhat-dump", false, "POST /internal/dhat-dump at top plateau before disconnect")
	flag.StringVar(&cfg.OutJSON, "out", "", "Optional JSON output path")
	flag.Parse()

	switch cfg.Mode {
	case "correctness":
		runCorrectness(cfg)
	case "idle":
		runIdleCapacity(cfg)
	case "writes":
		runWrites(cfg)
	case "burst":
		runBurst(cfg)
	case "churn":
		runChurn(cfg)
	case "fairness":
		runFairness(cfg)
	default:
		log.Fatalf("unknown mode: %s", cfg.Mode)
	}
}

type CgroupSample struct {
	Timestamp     string  `json:"timestamp"`
	Clients       int     `json:"clients"`
	MemCurrentMiB float64 `json:"mem_current_mib"`
	MemPeakMiB    float64 `json:"mem_peak_mib"`
	AnonMiB       float64 `json:"anon_mib"`
	SockMiB       float64 `json:"sock_mib"`
	SlabMiB       float64 `json:"slab_mib"`
	FileMiB       float64 `json:"file_mib"`
	OpenFDs       int     `json:"open_fds"`
	RSSMiB        float64 `json:"rss_mib"`
	CPUPercent    float64 `json:"cpu_percent"`
}

func sampleContainer(container string, clients int) CgroupSample {
	s := CgroupSample{
		Timestamp: time.Now().UTC().Format(time.RFC3339),
		Clients:   clients,
	}
	if container == "" {
		return s
	}
	cmd := exec.Command("docker", "exec", container, "sh", "-c",
		`cat /sys/fs/cgroup/memory.current; echo "---"; cat /sys/fs/cgroup/memory.peak; echo "---"; grep -E '^(anon|sock|slab|file) ' /sys/fs/cgroup/memory.stat; echo "---"; ls /proc/[0-9]*/fd 2>/dev/null | wc -l; echo "---"; awk '/VmRSS/{sum+=$2} END{print sum+0}' /proc/[0-9]*/status 2>/dev/null`)
	out, err := cmd.Output()
	if err != nil {
		return s
	}
	parts := strings.Split(string(out), "---\n")
	if len(parts) >= 5 {
		if v, err := strconv.ParseFloat(strings.TrimSpace(parts[0]), 64); err == nil {
			s.MemCurrentMiB = v / (1024 * 1024)
		}
		if v, err := strconv.ParseFloat(strings.TrimSpace(parts[1]), 64); err == nil {
			s.MemPeakMiB = v / (1024 * 1024)
		}
		for _, line := range strings.Split(parts[2], "\n") {
			fields := strings.Fields(line)
			if len(fields) == 2 {
				v, _ := strconv.ParseFloat(fields[1], 64)
				mib := v / (1024 * 1024)
				switch fields[0] {
				case "anon":
					s.AnonMiB = mib
				case "sock":
					s.SockMiB = mib
				case "slab":
					s.SlabMiB = mib
				case "file":
					s.FileMiB = mib
				}
			}
		}
		if v, err := strconv.Atoi(strings.TrimSpace(parts[3])); err == nil {
			s.OpenFDs = v
		}
		if v, err := strconv.ParseFloat(strings.TrimSpace(parts[4]), 64); err == nil {
			s.RSSMiB = v / 1024.0
		}
	}
	// Docker stats CPU%
	cpuOut, err := exec.Command("docker", "stats", "--no-stream", "--format", "{{.CPUPerc}}", container).Output()
	if err == nil {
		cpuStr := strings.TrimSuffix(strings.TrimSpace(string(cpuOut)), "%")
		if v, err := strconv.ParseFloat(cpuStr, 64); err == nil {
			s.CPUPercent = v
		}
	}
	return s
}

func runCorrectness(cfg BenchConfig) {
	ctx := context.Background()
	goodTLS, err := makeTLSConfig(cfg.CACertPath, cfg.ServerName)
	if err != nil {
		log.Fatalf("load CA: %v", err)
	}
	wrongTLS, err := makeTLSConfig(cfg.WrongCAPath, cfg.ServerName)
	if err != nil {
		log.Fatalf("load wrong CA: %v", err)
	}
	mismatchTLS, _ := makeTLSConfig(cfg.CACertPath, "wrong-host.example.com")

	passCount := 0
	failCount := 0
	check := func(name string, ok bool, detail string) {
		if ok {
			passCount++
			fmt.Printf("[PASS] %s (%s)\n", name, detail)
		} else {
			failCount++
			fmt.Printf("[FAIL] %s (%s)\n", name, detail)
		}
	}

	tid := "tenant_0000"
	pw := "air_pw_0000_secret"

	// 1. Valid TLS verify-full + SCRAM login
	c, err := dialPG(ctx, cfg.Host, cfg.Port, tid, tid, pw, goodTLS, false)
	if err == nil {
		var one int
		err = c.QueryRow(ctx, "SELECT 1").Scan(&one)
		_ = c.Close(ctx)
		check("TLS verify-full + SCRAM login", err == nil && one == 1, fmt.Sprintf("err=%v", err))
	} else {
		check("TLS verify-full + SCRAM login", false, err.Error())
	}

	// 2. Plaintext rejected
	cPlain, err := dialPG(ctx, cfg.Host, cfg.Port, tid, tid, pw, nil, true)
	if cPlain != nil {
		_ = cPlain.Close(ctx)
	}
	check("Plaintext rejected", err != nil, fmt.Sprintf("err=%v", err))

	// 3. Wrong CA rejected
	cWrongCA, err := dialPG(ctx, cfg.Host, cfg.Port, tid, tid, pw, wrongTLS, false)
	if cWrongCA != nil {
		_ = cWrongCA.Close(ctx)
	}
	check("Wrong CA rejected", err != nil, fmt.Sprintf("err=%v", err))

	// 4. Hostname mismatch rejected
	cMismatch, err := dialPG(ctx, cfg.Host, cfg.Port, tid, tid, pw, mismatchTLS, false)
	if cMismatch != nil {
		_ = cMismatch.Close(ctx)
	}
	check("Hostname mismatch rejected", err != nil, fmt.Sprintf("err=%v", err))

	// 5. Invalid credentials rejected
	cBadPW, err := dialPG(ctx, cfg.Host, cfg.Port, tid, tid, "wrong_password_123", goodTLS, false)
	if cBadPW != nil {
		_ = cBadPW.Close(ctx)
	}
	check("Invalid credentials rejected", err != nil, fmt.Sprintf("err=%v", err))

	// 6. Cross-tenant access rejected
	cCross, err := dialPG(ctx, cfg.Host, cfg.Port, tid, "tenant_0001", pw, goodTLS, false)
	if cCross != nil {
		_ = cCross.Close(ctx)
	}
	check("Cross-tenant access rejected", err != nil, fmt.Sprintf("err=%v", err))

	// 7. Real writes: Commit, Rollback, Error, Cancel, Disconnect, Reuse, Reconciliation
	c, err = dialPG(ctx, cfg.Host, cfg.Port, tid, tid, pw, goodTLS, false)
	if err != nil {
		log.Fatalf("reconnect failed: %v", err)
	}
	runID := fmt.Sprintf("corr_%d", time.Now().UnixNano())
	committedOp := runID + "_commit"
	rolledBackOp := runID + "_rollback"
	errOp := runID + "_txerr"
	discOp := runID + "_disc"

	// Commit
	tx, err := c.Begin(ctx)
	if err == nil {
		_, err = tx.Exec(ctx, "INSERT INTO bench_writes (op_id, tenant_id, payload) VALUES ($1, $2, 'ok')", committedOp, tid)
		if err == nil {
			err = tx.Commit(ctx)
		}
	}
	check("Transaction COMMIT", err == nil, fmt.Sprintf("err=%v", err))

	// Rollback
	tx, err = c.Begin(ctx)
	if err == nil {
		_, err = tx.Exec(ctx, "INSERT INTO bench_writes (op_id, tenant_id, payload) VALUES ($1, $2, 'rb')", rolledBackOp, tid)
		if err == nil {
			err = tx.Rollback(ctx)
		}
	}
	check("Transaction ROLLBACK", err == nil, fmt.Sprintf("err=%v", err))

	// Transaction error + recovery
	tx, err = c.Begin(ctx)
	if err == nil {
		_, _ = tx.Exec(ctx, "INSERT INTO bench_writes (op_id, tenant_id, payload) VALUES ($1, $2, 'err')", errOp, tid)
		_, divErr := tx.Exec(ctx, "SELECT 1/0")
		_ = tx.Rollback(ctx)
		var one int
		reuseErr := c.QueryRow(ctx, "SELECT 1").Scan(&one)
		check("Transaction error + connection reuse", divErr != nil && reuseErr == nil && one == 1, fmt.Sprintf("divErr=%v reuseErr=%v", divErr, reuseErr))
	}

	// Query cancellation
	cCancel, err := dialPG(ctx, cfg.Host, cfg.Port, tid, tid, pw, goodTLS, false)
	if err == nil {
		go func() {
			time.Sleep(250 * time.Millisecond)
			_ = cCancel.PgConn().CancelRequest(ctx)
		}()
		_, sleepErr := cCancel.Exec(ctx, "SELECT pg_sleep(5)")
		var one int
		postCancelErr := cCancel.QueryRow(ctx, "SELECT 1").Scan(&one)
		_ = cCancel.Close(ctx)
		check("Query cancellation + reuse", sleepErr != nil && postCancelErr == nil && one == 1, fmt.Sprintf("sleepErr=%v postCancelErr=%v", sleepErr, postCancelErr))
	}

	// Client disconnect mid-transaction
	cDisc, err := dialPG(ctx, cfg.Host, cfg.Port, tid, tid, pw, goodTLS, false)
	if err == nil {
		_, err = cDisc.Exec(ctx, "BEGIN")
		if err == nil {
			_, err = cDisc.Exec(ctx, "INSERT INTO bench_writes (op_id, tenant_id, payload) VALUES ($1, $2, 'disc')", discOp, tid)
		}
		// Force close underlying TCP connection without ROLLBACK or Terminate
		_ = cDisc.PgConn().Conn().Close()
		time.Sleep(300 * time.Millisecond)
		check("Client abrupt disconnect mid-tx", err == nil, "closed socket mid-tx")
	}

	// Session features verification: Prepared statements, SET, Temp table, LISTEN
	var prepVal int
	_, prepErr := c.Prepare(ctx, "prep_test", "SELECT $1::int + 1")
	if prepErr == nil {
		prepErr = c.QueryRow(ctx, "prep_test", 41).Scan(&prepVal)
	}
	check("Prepared statement (Extended Query)", prepErr == nil && prepVal == 42, fmt.Sprintf("val=%d err=%v", prepVal, prepErr))

	_, setLocalErr := c.Exec(ctx, "BEGIN; SET LOCAL statement_timeout = '5s'; COMMIT;")
	check("SET LOCAL inside transaction", setLocalErr == nil, fmt.Sprintf("err=%v", setLocalErr))

	_, tempErr := c.Exec(ctx, "CREATE TEMP TABLE _t (x int); DROP TABLE _t;")
	fmt.Printf("[INFO] Temp table in single-statement/session: err=%v\n", tempErr)

	_, listenErr := c.Exec(ctx, "LISTEN test_chan; UNLISTEN test_chan;")
	fmt.Printf("[INFO] LISTEN/NOTIFY behavior: err=%v\n", listenErr)

	_ = c.Close(ctx)

	// Reconcile against backend PG directly
	backendTLS, _ := makeTLSConfig(cfg.CACertPath, cfg.BackendHost)
	bConn, err := dialPG(ctx, cfg.BackendHost, cfg.BackendPort, tid, tid, pw, backendTLS, false)
	if err == nil {
		var cntCommit, cntRB, cntErr, cntDisc int
		_ = bConn.QueryRow(ctx, "SELECT count(*) FROM bench_writes WHERE op_id = $1", committedOp).Scan(&cntCommit)
		_ = bConn.QueryRow(ctx, "SELECT count(*) FROM bench_writes WHERE op_id = $1", rolledBackOp).Scan(&cntRB)
		_ = bConn.QueryRow(ctx, "SELECT count(*) FROM bench_writes WHERE op_id = $1", errOp).Scan(&cntErr)
		_ = bConn.QueryRow(ctx, "SELECT count(*) FROM bench_writes WHERE op_id = $1", discOp).Scan(&cntDisc)
		_ = bConn.Close(ctx)
		check("Backend row reconciliation", cntCommit == 1 && cntRB == 0 && cntErr == 0 && cntDisc == 0,
			fmt.Sprintf("commit=%d rb=%d err=%d disc=%d", cntCommit, cntRB, cntErr, cntDisc))
	} else {
		check("Backend row reconciliation", false, err.Error())
	}

	// 8. Tenant lifecycle state & credential change tests (via control-http)
	if cfg.ControlHTTP != "" {
		// Lock tenant_0002
		resp, err := http.Post(fmt.Sprintf("%s/admin/tenant/state?tenant_id=tenant_0002&state=LOCKED", cfg.ControlHTTP), "", nil)
		if err == nil {
			resp.Body.Close()
		}
		time.Sleep(500 * time.Millisecond)
		cLocked, lErr := dialPG(ctx, cfg.Host, cfg.Port, "tenant_0002", "tenant_0002", "air_pw_0002_secret", goodTLS, false)
		if cLocked != nil {
			_ = cLocked.Close(ctx)
		}
		check("LOCKED tenant rejected", lErr != nil, fmt.Sprintf("err=%v", lErr))

		// Unlock back to ACTIVE
		resp, err = http.Post(fmt.Sprintf("%s/admin/tenant/state?tenant_id=tenant_0002&state=ACTIVE", cfg.ControlHTTP), "", nil)
		if err == nil {
			resp.Body.Close()
		}
		time.Sleep(500 * time.Millisecond)
		cUnlocked, uErr := dialPG(ctx, cfg.Host, cfg.Port, "tenant_0002", "tenant_0002", "air_pw_0002_secret", goodTLS, false)
		if cUnlocked != nil {
			_ = cUnlocked.Close(ctx)
		}
		check("Re-activated tenant accepted", uErr == nil, fmt.Sprintf("err=%v", uErr))

		// Suspended tenant wakes on connect
		resp, err = http.Post(fmt.Sprintf("%s/admin/tenant/state?tenant_id=tenant_0003&state=SUSPENDED", cfg.ControlHTTP), "", nil)
		if err == nil {
			resp.Body.Close()
		}
		time.Sleep(500 * time.Millisecond)
		cWoken, wErr := dialPG(ctx, cfg.Host, cfg.Port, "tenant_0003", "tenant_0003", "air_pw_0003_secret", goodTLS, false)
		if cWoken != nil {
			_ = cWoken.Close(ctx)
		}
		check("SUSPENDED tenant wakes and accepts", wErr == nil, fmt.Sprintf("err=%v", wErr))
	}

	fmt.Printf("\nCorrectness Summary: %d passed, %d failed\n", passCount, failCount)
	if failCount > 0 {
		os.Exit(1)
	}
}

func runIdleCapacity(cfg BenchConfig) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	tlsCfg, err := makeTLSConfig(cfg.CACertPath, cfg.ServerName)
	if err != nil {
		log.Fatalf("load CA: %v", err)
	}

	var plateauTargets []int
	for _, p := range strings.Split(cfg.Plateaus, ",") {
		if v, err := strconv.Atoi(strings.TrimSpace(p)); err == nil && v > 0 {
			plateauTargets = append(plateauTargets, v)
		}
	}

	var mu sync.Mutex
	var conns []*pgx.Conn
	var disconnects atomic.Int64
	var authFailures atomic.Int64
	var probeSuccess atomic.Int64
	var probeFail atomic.Int64
	var samples []CgroupSample

	baseline := sampleContainer(cfg.ContainerName, 0)
	samples = append(samples, baseline)
	fmt.Printf("[IDLE] Baseline: mem=%.2f MiB peak=%.2f MiB anon=%.2f sock=%.2f fds=%d\n",
		baseline.MemCurrentMiB, baseline.MemPeakMiB, baseline.AnonMiB, baseline.SockMiB, baseline.OpenFDs)

	interval := time.Second / time.Duration(max(cfg.LoginRate, 1))
	for _, target := range plateauTargets {
		current := len(conns)
		needed := target - current
		if needed > 0 {
			fmt.Printf("[IDLE] Ramping from %d to %d clients at %d logins/s...\n", current, target, cfg.LoginRate)
			var wg sync.WaitGroup
			sem := make(chan struct{}, 64)
			for i := 0; i < needed; i++ {
				idx := (current + i) % cfg.NumTenants
				tid := fmt.Sprintf("tenant_%04d", idx)
				pw := fmt.Sprintf("air_pw_%04d_secret", idx)
				time.Sleep(interval)
				sem <- struct{}{}
				wg.Add(1)
				go func(t, p string) {
					defer wg.Done()
					defer func() { <-sem }()
					cctx, ccancel := context.WithTimeout(ctx, 10*time.Second)
					c, err := dialPG(cctx, cfg.Host, cfg.Port, t, t, p, tlsCfg, false)
					ccancel()
					if err != nil {
						authFailures.Add(1)
						return
					}
					if cfg.PreQuery == "small_large" {
						var one int
						var big string
						qctx, qcancel := context.WithTimeout(ctx, 5*time.Second)
						_ = c.QueryRow(qctx, "SELECT 1").Scan(&one)
						_ = c.QueryRow(qctx, "SELECT repeat('x', 32768)").Scan(&big)
						qcancel()
					}
					mu.Lock()
					conns = append(conns, c)
					mu.Unlock()
				}(tid, pw)
			}
			wg.Wait()
		}

		// Hold plateau and run periodic query probes
		holdEnd := time.Now().Add(cfg.Hold)
		probeTick := time.NewTicker(5 * time.Second)
		for time.Now().Before(holdEnd) {
			<-probeTick.C
			mu.Lock()
			n := len(conns)
			sampleIdx := make([]int, 0, min(50, n))
			for j := 0; j < min(50, n); j++ {
				sampleIdx = append(sampleIdx, rand.Intn(n))
			}
			var sampleConns []*pgx.Conn
			for _, si := range sampleIdx {
				sampleConns = append(sampleConns, conns[si])
			}
			mu.Unlock()

			for _, sc := range sampleConns {
				var one int
				qctx, qcancel := context.WithTimeout(ctx, 3*time.Second)
				err := sc.QueryRow(qctx, "SELECT 1").Scan(&one)
				qcancel()
				if err != nil {
					probeFail.Add(1)
					disconnects.Add(1)
				} else {
					probeSuccess.Add(1)
				}
			}
		}
		probeTick.Stop()

		mu.Lock()
		established := len(conns)
		mu.Unlock()
		s := sampleContainer(cfg.ContainerName, established)
		samples = append(samples, s)
		incKB := 0.0
		if established > 0 {
			incKB = ((s.MemCurrentMiB - baseline.MemCurrentMiB) * 1024.0) / float64(established)
		}
		fmt.Printf("[IDLE] Plateau target=%d established=%d auth_fail=%d probe_ok=%d probe_fail=%d | mem=%.2f MiB peak=%.2f MiB (%.2f KiB/client) anon=%.2f sock=%.2f slab=%.2f fds=%d rss=%.2f cpu=%.1f%%\n",
			target, established, authFailures.Load(), probeSuccess.Load(), probeFail.Load(),
			s.MemCurrentMiB, s.MemPeakMiB, incKB, s.AnonMiB, s.SockMiB, s.SlabMiB, s.OpenFDs, s.RSSMiB, s.CPUPercent)

		if established < int(float64(target)*0.95) {
			fmt.Printf("[IDLE] Stopping ramp: established %d < 95%% of target %d\n", established, target)
			break
		}
	}

	if cfg.DhatDump && cfg.ContainerName != "" {
		fmt.Printf("[DHAT] Triggering /internal/dhat-dump while %d clients are connected...\n", len(conns))
		out, err := exec.Command("docker", "exec", cfg.ContainerName, "wget", "-qO-", "--post-data=", "http://127.0.0.1:8081/internal/dhat-dump").CombinedOutput()
		fmt.Printf("[DHAT] response: %s (err=%v)\n", strings.TrimSpace(string(out)), err)
	}

	if cfg.RampDown && len(conns) > 4000 {
		fmt.Printf("[IDLE] Ramping down from %d to 4000...\n", len(conns))
		mu.Lock()
		toClose := conns[4000:]
		conns = conns[:4000]
		mu.Unlock()
		for _, c := range toClose {
			_ = c.Close(ctx)
		}
		time.Sleep(15 * time.Second)
		s := sampleContainer(cfg.ContainerName, len(conns))
		samples = append(samples, s)
		fmt.Printf("[IDLE] RampDown=4000 | mem=%.2f MiB peak=%.2f MiB anon=%.2f sock=%.2f slab=%.2f fds=%d rss=%.2f\n",
			s.MemCurrentMiB, s.MemPeakMiB, s.AnonMiB, s.SockMiB, s.SlabMiB, s.OpenFDs, s.RSSMiB)
	}

	mu.Lock()
	for _, c := range conns {
		_ = c.Close(ctx)
	}
	conns = nil
	mu.Unlock()

	if cfg.RampDown {
		fmt.Printf("[IDLE] Ramped down to 0; waiting 30s to measure allocator hysteresis...\n")
		time.Sleep(30 * time.Second)
		s := sampleContainer(cfg.ContainerName, 0)
		samples = append(samples, s)
		fmt.Printf("[IDLE] RampDown=0 (+30s) | mem=%.2f MiB peak=%.2f MiB anon=%.2f sock=%.2f slab=%.2f fds=%d rss=%.2f\n",
			s.MemCurrentMiB, s.MemPeakMiB, s.AnonMiB, s.SockMiB, s.SlabMiB, s.OpenFDs, s.RSSMiB)
	}

	if cfg.OutJSON != "" {
		b, _ := json.MarshalIndent(samples, "", "  ")
		_ = os.WriteFile(cfg.OutJSON, b, 0644)
	}
}

type WriteResult struct {
	Mode              string  `json:"mode"`
	Clients           int     `json:"clients"`
	OfferedRate       float64 `json:"offered_rate"`
	DurationSec       float64 `json:"duration_sec"`
	Submitted         int64   `json:"submitted"`
	Committed         int64   `json:"committed"`
	ReadOK            int64   `json:"read_ok"`
	Failed            int64   `json:"failed"`
	DistinctTenants   int     `json:"distinct_tenants"`
	AchievedWriteTPS  float64 `json:"achieved_write_tps"`
	WriteP50MS        float64 `json:"write_p50_ms"`
	WriteP95MS        float64 `json:"write_p95_ms"`
	WriteP99MS        float64 `json:"write_p99_ms"`
	PeakMemMiB        float64 `json:"peak_mem_mib"`
	AvgCPUPercent     float64 `json:"avg_cpu_percent"`
}

func connectPool(ctx context.Context, cfg BenchConfig, tlsCfg *tls.Config) []*pgx.Conn {
	conns := make([]*pgx.Conn, cfg.Clients)
	var mu sync.Mutex
	var wg sync.WaitGroup
	sem := make(chan struct{}, 64)
	interval := time.Second / time.Duration(max(cfg.LoginRate, 1))
	var okCnt atomic.Int64

	for i := 0; i < cfg.Clients; i++ {
		time.Sleep(interval)
		sem <- struct{}{}
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			defer func() { <-sem }()
			tid := fmt.Sprintf("tenant_%04d", idx%cfg.NumTenants)
			pw := fmt.Sprintf("air_pw_%04d_secret", idx%cfg.NumTenants)
			cctx, ccancel := context.WithTimeout(ctx, 10*time.Second)
			c, err := dialPG(cctx, cfg.Host, cfg.Port, tid, tid, pw, tlsCfg, false)
			ccancel()
			if err != nil {
				return
			}
			mu.Lock()
			conns[idx] = c
			mu.Unlock()
			okCnt.Add(1)
		}(i)
	}
	wg.Wait()
	var active []*pgx.Conn
	for _, c := range conns {
		if c != nil {
			active = append(active, c)
		}
	}
	fmt.Printf("[POOL] Connected %d/%d TLS clients across %d tenants\n", len(active), cfg.Clients, min(cfg.Clients, cfg.NumTenants))
	return active
}

func runWrites(cfg BenchConfig) {
	ctx := context.Background()
	tlsCfg, err := makeTLSConfig(cfg.CACertPath, cfg.ServerName)
	if err != nil {
		log.Fatalf("load CA: %v", err)
	}
	conns := connectPool(ctx, cfg, tlsCfg)
	if len(conns) == 0 {
		log.Fatal("no clients connected")
	}
	defer func() {
		for _, c := range conns {
			_ = c.Close(ctx)
		}
	}()

	// Group connections by tenant so each connection has its own mutex (pgx.Conn is not concurrency-safe)
	type clientSlot struct {
		mu       sync.Mutex
		conn     *pgx.Conn
		tenantID string
	}
	slots := make([]*clientSlot, len(conns))
	for i, c := range conns {
		slots[i] = &clientSlot{
			conn:     c,
			tenantID: c.Config().Database,
		}
	}

	var submitted, committed, readOK, failed atomic.Int64
	var latMu sync.Mutex
	writeLats := make([]float64, 0, int(cfg.Rate*cfg.Duration.Seconds())+100)
	tenantWrites := make([]atomic.Int64, cfg.NumTenants)

	runTag := fmt.Sprintf("w_%d", time.Now().UnixNano())
	start := time.Now()
	end := start.Add(cfg.Duration)
	totalOpsRate := cfg.Rate / (1.0 - cfg.ReadRatio)
	if cfg.ReadRatio >= 1.0 {
		totalOpsRate = cfg.Rate
	}
	tickInterval := time.Duration(float64(time.Second) / totalOpsRate)
	if tickInterval < 50*time.Microsecond {
		tickInterval = 50 * time.Microsecond
	}

	var wg sync.WaitGroup
	var opSeq atomic.Int64
	var peakMem atomic.Int64
	var cpuSum float64
	var cpuSamples int

	// Background container sampler
	stopSamp := make(chan struct{})
	go func() {
		t := time.NewTicker(2 * time.Second)
		defer t.Stop()
		for {
			select {
			case <-stopSamp:
				return
			case <-t.C:
				s := sampleContainer(cfg.ContainerName, len(slots))
				pm := int64(s.MemPeakMiB * 1024 * 1024)
				for {
					cur := peakMem.Load()
					if pm <= cur || peakMem.CompareAndSwap(cur, pm) {
						break
					}
				}
				cpuSum += s.CPUPercent
				cpuSamples++
			}
		}
	}()

	// Open-loop ticker
	nextAt := start
	for now := time.Now(); now.Before(end); now = time.Now() {
		if now.Before(nextAt) {
			time.Sleep(nextAt.Sub(now))
		}
		intended := nextAt
		nextAt = nextAt.Add(tickInterval)

		seq := opSeq.Add(1)
		isRead := rand.Float64() < cfg.ReadRatio
		slot := slots[int(seq)%len(slots)]

		wg.Add(1)
		go func(sl *clientSlot, intendedAt time.Time, id int64, rd bool) {
			defer wg.Done()
			sl.mu.Lock()
			defer sl.mu.Unlock()

			qctx, qcancel := context.WithTimeout(ctx, 5*time.Second)
			defer qcancel()
			if rd {
				var x int
				if err := sl.conn.QueryRow(qctx, "SELECT 1").Scan(&x); err != nil {
					failed.Add(1)
				} else {
					readOK.Add(1)
				}
				return
			}
			submitted.Add(1)
			opID := fmt.Sprintf("%s_%d", runTag, id)
			_, err := sl.conn.Exec(qctx, "INSERT INTO bench_writes (op_id, tenant_id, payload) VALUES ($1, $2, 'bench')", opID, sl.tenantID)
			if err != nil {
				failed.Add(1)
				return
			}
			committed.Add(1)
			var tidx int
			_, _ = fmt.Sscanf(sl.tenantID, "tenant_%04d", &tidx)
			if tidx >= 0 && tidx < len(tenantWrites) {
				tenantWrites[tidx].Add(1)
			}
			latMS := float64(time.Since(intendedAt).Microseconds()) / 1000.0
			latMu.Lock()
			writeLats = append(writeLats, latMS)
			latMu.Unlock()
		}(slot, intended, seq, isRead)
	}
	wg.Wait()
	close(stopSamp)

	distinct := 0
	for i := range tenantWrites {
		if tenantWrites[i].Load() > 0 {
			distinct++
		}
	}
	sort.Float64s(writeLats)
	res := WriteResult{
		Mode:             "writes",
		Clients:          len(slots),
		OfferedRate:      cfg.Rate,
		DurationSec:      cfg.Duration.Seconds(),
		Submitted:        submitted.Load(),
		Committed:        committed.Load(),
		ReadOK:           readOK.Load(),
		Failed:           failed.Load(),
		DistinctTenants:  distinct,
		AchievedWriteTPS: float64(committed.Load()) / cfg.Duration.Seconds(),
		WriteP50MS:       percentile(writeLats, 0.50),
		WriteP95MS:       percentile(writeLats, 0.95),
		WriteP99MS:       percentile(writeLats, 0.99),
		PeakMemMiB:       float64(peakMem.Load()) / (1024 * 1024),
	}
	if cpuSamples > 0 {
		res.AvgCPUPercent = cpuSum / float64(cpuSamples)
	}
	b, _ := json.MarshalIndent(res, "", "  ")
	fmt.Println(string(b))
	if cfg.OutJSON != "" {
		_ = os.WriteFile(cfg.OutJSON, b, 0644)
	}
}

func runBurst(cfg BenchConfig) {
	ctx := context.Background()
	tlsCfg, err := makeTLSConfig(cfg.CACertPath, cfg.ServerName)
	if err != nil {
		log.Fatalf("load CA: %v", err)
	}
	cfg.Clients = cfg.NumTenants
	conns := connectPool(ctx, cfg, tlsCfg)
	defer func() {
		for _, c := range conns {
			_ = c.Close(ctx)
		}
	}()

	var wg sync.WaitGroup
	var committed, failed, inFlight, peakInFlight atomic.Int64
	runTag := fmt.Sprintf("burst_%d", time.Now().UnixNano())
	startGate := make(chan struct{})
	var lats []float64
	var latMu sync.Mutex

	for i, c := range conns {
		if c == nil {
			continue
		}
		wg.Add(1)
		go func(idx int, conn *pgx.Conn) {
			defer wg.Done()
			<-startGate
			cur := inFlight.Add(1)
			for {
				p := peakInFlight.Load()
				if cur <= p || peakInFlight.CompareAndSwap(p, cur) {
					break
				}
			}
			t0 := time.Now()
			qctx, qcancel := context.WithTimeout(ctx, 15*time.Second)
			_, err := conn.Exec(qctx, "INSERT INTO bench_writes (op_id, tenant_id, payload) VALUES ($1, $2, 'burst')",
				fmt.Sprintf("%s_%d", runTag, idx), conn.Config().Database)
			qcancel()
			inFlight.Add(-1)
			if err != nil {
				failed.Add(1)
				return
			}
			committed.Add(1)
			latMu.Lock()
			lats = append(lats, float64(time.Since(t0).Microseconds())/1000.0)
			latMu.Unlock()
		}(i, c)
	}

	burstStart := time.Now()
	close(startGate)
	wg.Wait()
	drainMS := float64(time.Since(burstStart).Microseconds()) / 1000.0
	sort.Float64s(lats)
	s := sampleContainer(cfg.ContainerName, len(conns))

	out := map[string]any{
		"mode":            "burst",
		"submitted":       len(conns),
		"committed":       committed.Load(),
		"failed":          failed.Load(),
		"peak_concurrent": peakInFlight.Load(),
		"drain_ms":        drainMS,
		"p50_ms":          percentile(lats, 0.50),
		"p99_ms":          percentile(lats, 0.99),
		"peak_mem_mib":    s.MemPeakMiB,
	}
	b, _ := json.MarshalIndent(out, "", "  ")
	fmt.Println(string(b))
	if cfg.OutJSON != "" {
		_ = os.WriteFile(cfg.OutJSON, b, 0644)
	}
}

func runChurn(cfg BenchConfig) {
	ctx := context.Background()
	tlsCfg, err := makeTLSConfig(cfg.CACertPath, cfg.ServerName)
	if err != nil {
		log.Fatalf("load CA: %v", err)
	}
	var okCnt, failCnt atomic.Int64
	var lats []float64
	var mu sync.Mutex

	start := time.Now()
	end := start.Add(cfg.Duration)
	interval := time.Second / time.Duration(max(int(cfg.Rate), 1))
	var wg sync.WaitGroup
	var seq atomic.Int64

	for time.Now().Before(end) {
		time.Sleep(interval)
		id := int(seq.Add(1)) % cfg.NumTenants
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			t0 := time.Now()
			tid := fmt.Sprintf("tenant_%04d", idx)
			pw := fmt.Sprintf("air_pw_%04d_secret", idx)
			cctx, ccancel := context.WithTimeout(ctx, 5*time.Second)
			c, err := dialPG(cctx, cfg.Host, cfg.Port, tid, tid, pw, tlsCfg, false)
			ccancel()
			if err != nil {
				failCnt.Add(1)
				return
			}
			var one int
			err = c.QueryRow(ctx, "SELECT 1").Scan(&one)
			_ = c.Close(ctx)
			if err != nil {
				failCnt.Add(1)
				return
			}
			okCnt.Add(1)
			mu.Lock()
			lats = append(lats, float64(time.Since(t0).Microseconds())/1000.0)
			mu.Unlock()
		}(id)
	}
	wg.Wait()
	sort.Float64s(lats)
	s := sampleContainer(cfg.ContainerName, 0)
	out := map[string]any{
		"mode":         "churn",
		"duration_sec": cfg.Duration.Seconds(),
		"offered_rate": cfg.Rate,
		"logins_ok":    okCnt.Load(),
		"logins_fail":  failCnt.Load(),
		"achieved_rps": float64(okCnt.Load()) / cfg.Duration.Seconds(),
		"p50_ms":       percentile(lats, 0.50),
		"p99_ms":       percentile(lats, 0.99),
		"peak_mem_mib": s.MemPeakMiB,
		"cpu_percent":  s.CPUPercent,
	}
	b, _ := json.MarshalIndent(out, "", "  ")
	fmt.Println(string(b))
	if cfg.OutJSON != "" {
		_ = os.WriteFile(cfg.OutJSON, b, 0644)
	}
}

func runFairness(cfg BenchConfig) {
	ctx := context.Background()
	tlsCfg, err := makeTLSConfig(cfg.CACertPath, cfg.ServerName)
	if err != nil {
		log.Fatalf("load CA: %v", err)
	}
	// Connect 100 normal tenants + 1 noisy neighbor (tenant_0000) with 20 connections
	normalConns := make([]*pgx.Conn, 100)
	for i := 1; i <= 100; i++ {
		tid := fmt.Sprintf("tenant_%04d", i)
		pw := fmt.Sprintf("air_pw_%04d_secret", i)
		c, err := dialPG(ctx, cfg.Host, cfg.Port, tid, tid, pw, tlsCfg, false)
		if err != nil {
			log.Fatalf("connect %s: %v", tid, err)
		}
		normalConns[i-1] = c
	}
	defer func() {
		for _, c := range normalConns {
			_ = c.Close(ctx)
		}
	}()

	noisyConns := make([]*pgx.Conn, 20)
	for i := 0; i < 20; i++ {
		c, err := dialPG(ctx, cfg.Host, cfg.Port, "tenant_0000", "tenant_0000", "air_pw_0000_secret", tlsCfg, false)
		if err != nil {
			log.Fatalf("connect noisy: %v", err)
		}
		noisyConns[i] = c
	}
	defer func() {
		for _, c := range noisyConns {
			_ = c.Close(ctx)
		}
	}()

	measurePhase := func(withNoisy bool, d time.Duration) (int64, int64, float64) {
		var okCnt, failCnt atomic.Int64
		var lats []float64
		var mu sync.Mutex
		var wg sync.WaitGroup
		stop := make(chan struct{})

		if withNoisy {
			for i, nc := range noisyConns {
				wg.Add(1)
				go func(idx int, conn *pgx.Conn) {
					defer wg.Done()
					seq := 0
					for {
						select {
						case <-stop:
							return
						default:
							seq++
							qctx, qc := context.WithTimeout(ctx, 2*time.Second)
							_, _ = conn.Exec(qctx, "INSERT INTO bench_writes (op_id, tenant_id, payload) VALUES ($1, 'tenant_0000', 'noisy')",
								fmt.Sprintf("noisy_%d_%d_%d", time.Now().UnixNano(), idx, seq))
							qc()
						}
					}
				}(i, nc)
			}
		}

		for i, c := range normalConns {
			wg.Add(1)
			go func(idx int, conn *pgx.Conn) {
				defer wg.Done()
				t := time.NewTicker(100 * time.Millisecond) // 10 qps/tenant = 1000 qps total
				defer t.Stop()
				seq := 0
				for {
					select {
					case <-stop:
						return
					case <-t.C:
						seq++
						t0 := time.Now()
						qctx, qc := context.WithTimeout(ctx, 2*time.Second)
						_, err := conn.Exec(qctx, "INSERT INTO bench_writes (op_id, tenant_id, payload) VALUES ($1, $2, 'fair')",
							fmt.Sprintf("fair_%d_%d_%d", time.Now().UnixNano(), idx, seq), conn.Config().Database)
						qc()
						if err != nil {
							failCnt.Add(1)
						} else {
							okCnt.Add(1)
							mu.Lock()
							lats = append(lats, float64(time.Since(t0).Microseconds())/1000.0)
							mu.Unlock()
						}
					}
				}
			}(i, c)
		}

		time.Sleep(d)
		close(stop)
		wg.Wait()
		sort.Float64s(lats)
		return okCnt.Load(), failCnt.Load(), percentile(lats, 0.99)
	}

	okBefore, failBefore, p99Before := measurePhase(false, 10*time.Second)
	okDuring, failDuring, p99During := measurePhase(true, 10*time.Second)

	out := map[string]any{
		"mode":        "fairness",
		"before_ok":   okBefore,
		"before_fail": failBefore,
		"before_p99":  p99Before,
		"during_ok":   okDuring,
		"during_fail": failDuring,
		"during_p99":  p99During,
	}
	b, _ := json.MarshalIndent(out, "", "  ")
	fmt.Println(string(b))
	if cfg.OutJSON != "" {
		_ = os.WriteFile(cfg.OutJSON, b, 0644)
	}
}

func percentile(sorted []float64, p float64) float64 {
	if len(sorted) == 0 {
		return 0
	}
	idx := int(math.Ceil(p*float64(len(sorted)))) - 1
	if idx < 0 {
		idx = 0
	}
	if idx >= len(sorted) {
		idx = len(sorted) - 1
	}
	return sorted[idx]
}
