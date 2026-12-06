package main

import (
	"bytes"
	"context"
	"crypto/tls"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"net/http"
	"os"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/jackc/pgx/v5"
)

type createDBResp struct {
	TenantID   string `json:"tenant_id"`
	State      string `json:"state"`
	DirectPort int    `json:"direct_port"`
	Host       string `json:"host"`
	Database   string `json:"database"`
	User       string `json:"user"`
	Password   string `json:"password"`
}

type dbStats struct {
	tenantID    string
	wave        int
	activeConns atomic.Int64
	peakConns   atomic.Int64
	connectOK   atomic.Int64
	connectErr  atomic.Int64
	queryOK     atomic.Int64
	queryErr    atomic.Int64
}

func doHTTP(client *http.Client, method, url, token string, body any) (int, []byte, error) {
	var r io.Reader
	if body != nil {
		b, _ := json.Marshal(body)
		r = bytes.NewReader(b)
	}
	req, err := http.NewRequest(method, url, r)
	if err != nil {
		return 0, nil, err
	}
	req.Header.Set("X-Air-Internal-Token", token)
	req.Header.Set("Authorization", "Bearer "+token)
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	resp, err := client.Do(req)
	if err != nil {
		return 0, nil, err
	}
	defer resp.Body.Close()
	data, _ := io.ReadAll(resp.Body)
	return resp.StatusCode, data, nil
}

func classifyErr(msg string) string {
	switch {
	case strings.Contains(msg, "timeout") || strings.Contains(msg, "deadline exceeded"):
		return "timeout"
	case strings.Contains(msg, "connection refused"):
		return "conn_refused"
	case strings.Contains(msg, "connection reset") || strings.Contains(msg, "EOF"):
		return "conn_reset_eof"
	case strings.Contains(msg, "too many"):
		return "too_many_conns"
	default:
		if len(msg) > 240 {
			return msg[:240]
		}
		return msg
	}
}

func main() {
	baseURL := flag.String("url", "https://air-pg-gateway.fly.dev", "gateway admin URL")
	pgHost := flag.String("host", "air-pg-gateway.internal", "gateway PG host")
	pgPort := flag.Int("port", 5432, "gateway PG port")
	prefix := flag.String("prefix", "lt_", "tenant_id prefix")
	waveSize := flag.Int("wave-size", 10, "DBs to add per wave")
	waveInterval := flag.Duration("wave-interval", 1*time.Minute, "time between waves")
	maxWaves := flag.Int("max-waves", 10, "max waves to run")
	connsPerDB := flag.Int("conns", 100, "concurrent connections per DB")
	think := flag.Duration("think", 1*time.Second, "sleep between queries per connection")
	dialConc := flag.Int("dial-conc", 200, "max concurrent dials")
	createConc := flag.Int("create-conc", 2, "concurrent DB creations per wave")
	flag.Parse()

	token := os.Getenv("AIR_INTERNAL_TOKEN")
	if token == "" {
		fmt.Fprintln(os.Stderr, "AIR_INTERNAL_TOKEN env var is required")
		os.Exit(2)
	}

	var rLim syscall.Rlimit
	if err := syscall.Getrlimit(syscall.RLIMIT_NOFILE, &rLim); err == nil {
		rLim.Cur = rLim.Max
		if rLim.Cur > 131072 {
			rLim.Cur = 131072
		}
		if err := syscall.Setrlimit(syscall.RLIMIT_NOFILE, &rLim); err != nil {
			fmt.Fprintf(os.Stderr, "warn: setrlimit failed: %v\n", err)
		} else {
			fmt.Printf("RLIMIT_NOFILE set to %d (max %d)\n", rLim.Cur, rLim.Max)
		}
	}

	totalDur := time.Duration(*maxWaves)*(*waveInterval) + 30*time.Second
	ctx, cancel := context.WithTimeout(context.Background(), totalDur)
	defer cancel()

	var statsMu sync.Mutex
	var stats []*dbStats
	var peakConcurrentActiveDBs atomic.Int64
	var peakConcurrentActiveConns atomic.Int64

	var errMu sync.Mutex
	errCounts := make(map[string]int64)
	recordErr := func(err error) {
		if err == nil || ctx.Err() != nil {
			return
		}
		key := classifyErr(err.Error())
		errMu.Lock()
		errCounts[key]++
		errMu.Unlock()
	}

	var latMu sync.Mutex
	latencies := make([]int64, 0, 200000)
	recordLat := func(d time.Duration) {
		latMu.Lock()
		if len(latencies) < 500000 {
			latencies = append(latencies, d.Microseconds())
		}
		latMu.Unlock()
	}

	dialSem := make(chan struct{}, *dialConc)
	var workersWG sync.WaitGroup

	spawnDBWorkers := func(db createDBResp, wave int) {
		st := &dbStats{tenantID: db.TenantID, wave: wave}
		statsMu.Lock()
		stats = append(stats, st)
		statsMu.Unlock()

		dbName := db.Database
		if dbName == "" {
			dbName = db.TenantID
		}
		user := db.User
		if user == "" {
			user = db.TenantID
		}
		dsn := fmt.Sprintf("postgres://%s:%s@%s:%d/%s?sslmode=require",
			user, db.Password, *pgHost, *pgPort, dbName)
		cfg, err := pgx.ParseConfig(dsn)
		if err != nil {
			fmt.Fprintf(os.Stderr, "parse dsn for %s: %v\n", db.TenantID, err)
			return
		}
		cfg.DefaultQueryExecMode = pgx.QueryExecModeSimpleProtocol
		cfg.TLSConfig = &tls.Config{InsecureSkipVerify: true}

		for c := 0; c < *connsPerDB; c++ {
			workersWG.Add(1)
			go func(idx int) {
				defer workersWG.Done()
				select {
				case <-ctx.Done():
					return
				case <-time.After(time.Duration(idx%1000) * time.Millisecond):
				}
				for ctx.Err() == nil {
					select {
					case dialSem <- struct{}{}:
					case <-ctx.Done():
						return
					}
					dCtx, dCancel := context.WithTimeout(ctx, 15*time.Second)
					conn, err := pgx.ConnectConfig(dCtx, cfg)
					dCancel()
					<-dialSem
					if err != nil {
						if ctx.Err() == nil {
							st.connectErr.Add(1)
							recordErr(err)
						}
						select {
						case <-ctx.Done():
							return
						case <-time.After(2 * time.Second):
						}
						continue
					}

					st.connectOK.Add(1)
					cur := st.activeConns.Add(1)
					for {
						pk := st.peakConns.Load()
						if cur <= pk || st.peakConns.CompareAndSwap(pk, cur) {
							break
						}
					}

					for ctx.Err() == nil {
						qCtx, qCancel := context.WithTimeout(ctx, 10*time.Second)
						t0 := time.Now()
						var one int
						err := conn.QueryRow(qCtx, "SELECT 1").Scan(&one)
						qCancel()
						if err != nil {
							if ctx.Err() == nil {
								st.queryErr.Add(1)
								recordErr(err)
							}
							break
						}
						st.queryOK.Add(1)
						recordLat(time.Since(t0))

						select {
						case <-ctx.Done():
						case <-time.After(*think):
						}
					}

					st.activeConns.Add(-1)
					cCtx, cCancel := context.WithTimeout(context.Background(), 2*time.Second)
					_ = conn.Close(cCtx)
					cCancel()
				}
			}(c)
		}
	}

	doneReport := make(chan struct{})
	startTime := time.Now()
	go func() {
		defer close(doneReport)
		ticker := time.NewTicker(10 * time.Second)
		defer ticker.Stop()
		var prevQOK, prevQErr, prevCErr int64
		highErrStreak := 0
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				statsMu.Lock()
				curStats := append([]*dbStats(nil), stats...)
				statsMu.Unlock()

				var activeDBs, totActive, totCOK, totCErr, totQOK, totQErr int64
				for _, s := range curStats {
					ac := s.activeConns.Load()
					if ac > 0 {
						activeDBs++
					}
					totActive += ac
					totCOK += s.connectOK.Load()
					totCErr += s.connectErr.Load()
					totQOK += s.queryOK.Load()
					totQErr += s.queryErr.Load()
				}
				for {
					pk := peakConcurrentActiveDBs.Load()
					if activeDBs <= pk || peakConcurrentActiveDBs.CompareAndSwap(pk, activeDBs) {
						break
					}
				}
				for {
					pk := peakConcurrentActiveConns.Load()
					if totActive <= pk || peakConcurrentActiveConns.CompareAndSwap(pk, totActive) {
						break
					}
				}

				dQOK := totQOK - prevQOK
				dQErr := totQErr - prevQErr
				dCErr := totCErr - prevCErr
				prevQOK, prevQErr, prevCErr = totQOK, totQErr, totCErr

				fmt.Printf("[%3.0fs] dbs=%d/%d active_conns=%d conn_ok=%d conn_err=%d qps=%.1f q_ok=%d q_err=%d (+q_err=%d +c_err=%d)\n",
					time.Since(startTime).Seconds(), activeDBs, len(curStats), totActive, totCOK, totCErr,
					float64(dQOK)/10.0, totQOK, totQErr, dQErr, dCErr)

				if len(curStats) >= *waveSize && time.Since(startTime) > 40*time.Second {
					totEvents := dQOK + dQErr + dCErr
					if totEvents > 0 && float64(dQErr+dCErr)/float64(totEvents) > 0.50 {
						highErrStreak++
						if highErrStreak >= 3 {
							fmt.Printf("STOPPING: >50%% error rate for 30s at %d DBs (%d active conns)\n", len(curStats), totActive)
							cancel()
							return
						}
					} else {
						highErrStreak = 0
					}
				}
			}
		}
	}()

	httpClient := &http.Client{
		Timeout:   120 * time.Second,
		Transport: &http.Transport{DisableKeepAlives: true},
	}
	dbIndex := 0
	for wave := 1; wave <= *maxWaves && ctx.Err() == nil; wave++ {
		fmt.Printf("\n=== WAVE %d: creating %d DBs (%d conns/DB) ===\n", wave, *waveSize, *connsPerDB)
		sem := make(chan struct{}, *createConc)
		var cwg sync.WaitGroup
		var waveOK atomic.Int64
		var waveFail atomic.Int64
		for i := 0; i < *waveSize; i++ {
			dbIndex++
			tid := fmt.Sprintf("%s%03d", *prefix, dbIndex)
			cwg.Add(1)
			go func(tenantID string) {
				defer cwg.Done()
				sem <- struct{}{}
				defer func() { <-sem }()
				code, data, err := doHTTP(httpClient, "POST", *baseURL+"/v1/databases", token, map[string]string{"tenant_id": tenantID})
				if err != nil || code < 200 || code >= 300 {
					waveFail.Add(1)
					fmt.Fprintf(os.Stderr, "create %s failed code=%d err=%v body=%s\n", tenantID, code, err, string(data))
					return
				}
				var resp createDBResp
				if err := json.Unmarshal(data, &resp); err != nil {
					waveFail.Add(1)
					fmt.Fprintf(os.Stderr, "decode %s failed: %v\n", tenantID, err)
					return
				}
				waveOK.Add(1)
				spawnDBWorkers(resp, wave)
			}(tid)
		}
		cwg.Wait()
		fmt.Printf("=== WAVE %d created %d/%d DBs (fail=%d) ===\n", wave, waveOK.Load(), *waveSize, waveFail.Load())
		if waveOK.Load() == 0 {
			fmt.Printf("STOPPING: wave %d created 0 DBs\n", wave)
			cancel()
			break
		}
		if wave < *maxWaves {
			select {
			case <-ctx.Done():
			case <-time.After(*waveInterval):
			}
		}
	}

	if ctx.Err() == nil {
		select {
		case <-ctx.Done():
		case <-time.After(30 * time.Second):
			cancel()
		}
	}

	workersWG.Wait()
	<-doneReport

	statsMu.Lock()
	finalStats := append([]*dbStats(nil), stats...)
	statsMu.Unlock()

	var totCOK, totCErr, totQOK, totQErr int64
	for _, s := range finalStats {
		totCOK += s.connectOK.Load()
		totCErr += s.connectErr.Load()
		totQOK += s.queryOK.Load()
		totQErr += s.queryErr.Load()
	}

	fmt.Printf("\n=== FINAL SUMMARY ===\n")
	fmt.Printf("total_dbs_created=%d peak_concurrent_active_dbs=%d peak_concurrent_active_conns=%d\n",
		len(finalStats), peakConcurrentActiveDBs.Load(), peakConcurrentActiveConns.Load())
	fmt.Printf("conn_ok=%d conn_err=%d query_ok=%d query_err=%d elapsed=%.1fs avg_qps=%.1f\n",
		totCOK, totCErr, totQOK, totQErr, time.Since(startTime).Seconds(), float64(totQOK)/time.Since(startTime).Seconds())

	latMu.Lock()
	if len(latencies) > 0 {
		sort.Slice(latencies, func(i, j int) bool { return latencies[i] < latencies[j] })
		p50 := latencies[len(latencies)*50/100]
		p95 := latencies[len(latencies)*95/100]
		p99 := latencies[len(latencies)*99/100]
		pmax := latencies[len(latencies)-1]
		fmt.Printf("LATENCY samples=%d p50=%.2fms p95=%.2fms p99=%.2fms max=%.2fms\n",
			len(latencies), float64(p50)/1000, float64(p95)/1000, float64(p99)/1000, float64(pmax)/1000)
	}
	latMu.Unlock()

	errMu.Lock()
	if len(errCounts) > 0 {
		fmt.Println("\n=== ERROR BREAKDOWN ===")
		type kv struct {
			k string
			v int64
		}
		var list []kv
		for k, v := range errCounts {
			list = append(list, kv{k, v})
		}
		sort.Slice(list, func(i, j int) bool { return list[i].v > list[j].v })
		for _, item := range list {
			fmt.Printf("%8d  %s\n", item.v, item.k)
		}
	}
	errMu.Unlock()
}
