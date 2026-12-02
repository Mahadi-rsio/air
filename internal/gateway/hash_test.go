package gateway

import (
	"crypto/rand"
	"errors"
	"fmt"
	"math"
	"math/bits"
	"sort"
	"strings"
	"sync"
	"testing"
	"time"
)

type failingReader struct{}

func (failingReader) Read([]byte) (int, error) {
	return 0, errors.New("simulated CSPRNG failure")
}

func TestSipHash24OfficialVector(t *testing.T) {
	const (
		k0   = uint64(0x0706050403020100)
		k1   = uint64(0x0f0e0d0c0b0a0908)
		want = uint64(0xa129ca6149be45e5)
	)
	msg := string([]byte{0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14})
	got := sipHash24String(k0, k1, msg)
	if got != want {
		t.Fatalf("sipHash24String official vector mismatch: got=0x%016x want=0x%016x", got, want)
	}
}

func TestHashCRC32CDifferentialAllLengthsAndAlignments(t *testing.T) {
	const (
		s1 = uint32(0x7f4a7c15)
		s2 = uint32(0x1ce4e5b9)
	)

	// Empty string
	if hw, pg := hashStringCRC32CHW("", s1, s2), hashStringCRC32CPureGo("", s1, s2); hw != pg {
		t.Fatalf("empty string mismatch: hw=0x%016x pg=0x%016x", hw, pg)
	}

	// Every length 0..512 + large boundary lengths
	buf := make([]byte, 4128)
	for i := range buf {
		buf[i] = byte((i*131 + 17) & 0xFF)
	}
	lengths := make([]int, 0, 520)
	for n := 0; n <= 512; n++ {
		lengths = append(lengths, n)
	}
	lengths = append(lengths, 1024, 2048, 4095, 4096, 4097)

	for _, n := range lengths {
		s := string(buf[:n])
		hw := hashStringCRC32CHW(s, s1, s2)
		pg := hashStringCRC32CPureGo(s, s1, s2)
		if hw != pg {
			t.Fatalf("len=%d mismatch: hw=0x%016x pg=0x%016x", n, hw, pg)
		}
	}

	// Unaligned memory addresses (offsets 0..15)
	full := string(buf[:512])
	for off := 0; off < 16; off++ {
		for _, n := range []int{0, 1, 2, 3, 4, 5, 7, 8, 9, 15, 16, 17, 31, 32, 63, 64, 128} {
			sub := full[off : off+n]
			hw := hashStringCRC32CHW(sub, s1, s2)
			pg := hashStringCRC32CPureGo(sub, s1, s2)
			if hw != pg {
				t.Fatalf("unaligned off=%d len=%d mismatch: hw=0x%016x pg=0x%016x", off, n, hw, pg)
			}
		}
	}

	// Embedded NUL bytes, Unicode, arbitrary binary, repeated patterns
	specials := []string{
		"\x00",
		"\x00\x00\x00\x00\x00\x00\x00\x00",
		"SELECT '\x00\x01\xff' FROM \"tbl\x00name\"",
		"SELECT '日本語テスト🚀🔥' WHERE id = 1",
		strings.Repeat("A", 15),
		strings.Repeat("A", 16),
		strings.Repeat("A", 17),
		strings.Repeat("\x00", 64),
		strings.Repeat("\xff", 129),
	}
	for _, s := range specials {
		hw := hashStringCRC32CHW(s, s1, s2)
		pg := hashStringCRC32CPureGo(s, s1, s2)
		if hw != pg {
			t.Fatalf("special input %q mismatch: hw=0x%016x pg=0x%016x", s, hw, pg)
		}
	}

	// Randomized inputs
	rng := make([]byte, 256)
	for iter := 0; iter < 500; iter++ {
		_, _ = rand.Read(rng)
		n := iter % len(rng)
		s := string(rng[:n])
		if hw, pg := hashStringCRC32CHW(s, s1, s2), hashStringCRC32CPureGo(s, s1, s2); hw != pg {
			t.Fatalf("random iter=%d len=%d mismatch: hw=0x%016x pg=0x%016x", iter, n, hw, pg)
		}
	}
}

func TestHashEngineFailSafeAndFallbackModes(t *testing.T) {
	// 1. CSPRNG failure must NOT fall back to a predictable seed; it must disable keyed caching.
	engFail := newHashEngine(failingReader{}, false, true)
	stFail := engFail.Status()
	if stFail.KeyedReady {
		t.Fatal("expected KeyedReady=false when CSPRNG fails")
	}
	if stFail.UntrustedBackend != HashBackendDisabled {
		t.Fatalf("expected backend=%s on CSPRNG failure, got %s", HashBackendDisabled, stFail.UntrustedBackend)
	}
	if _, ok := engFail.HashUntrustedSQL("SELECT 1"); ok {
		t.Fatal("HashUntrustedSQL must return ok=false when CSPRNG failed")
	}
	// Cache backed by failed engine must bypass cleanly and never panic
	cFail := newShardedRouteCache(engFail)
	cFail.put("SELECT 1", RouteDecision{RouteTargetReadEngine, RouteReasonReadOnlySelect}, QueryPlanHint{})
	if _, _, ok := cFail.get("SELECT 1"); ok {
		t.Fatal("cache backed by failed CSPRNG engine must always miss/bypass")
	}
	if cFail.Stats().Bypasses == 0 {
		t.Fatal("expected bypass counter > 0 when CSPRNG failed")
	}

	// 2. Forced fallback mode (disableHW=true) uses SipHash-2-4 and pure-Go CRC32C
	engFB := newHashEngine(rand.Reader, true, true)
	stFB := engFB.Status()
	if !stFB.KeyedReady || stFB.HWAccelEnabled || !stFB.FallbackActive {
		t.Fatalf("unexpected forced-fallback status: %+v", stFB)
	}
	if stFB.UntrustedBackend != HashBackendSipHash24Keyed || stFB.InternalBackend != InternalHashBackendPureGo {
		t.Fatalf("expected SipHash-2-4 + pure-Go CRC32C in forced fallback, got %+v", stFB)
	}
	h1, ok := engFB.HashUntrustedSQL("SELECT 1")
	if !ok || h1 == 0 {
		t.Fatalf("expected valid keyed SipHash output, got h=%x ok=%v", h1, ok)
	}

	// 3. Unsupported CPU scenario (hwSSE42=false)
	engNoSSE := newHashEngine(rand.Reader, false, false)
	stNoSSE := engNoSSE.Status()
	if stNoSSE.HWAccelAvailable || stNoSSE.InternalBackend != InternalHashBackendPureGo {
		t.Fatalf("expected pure-Go internal backend when SSE4.2 unavailable, got %+v", stNoSSE)
	}

	// 4. Independent engines use independent secret seeds (resists predictable shard targeting)
	engA := newHashEngine(rand.Reader, true, false)
	engB := newHashEngine(rand.Reader, true, false)
	same := 0
	for i := 0; i < 64; i++ {
		q := fmt.Sprintf("SELECT * FROM t WHERE id = %d", i)
		ha, _ := engA.HashUntrustedSQL(q)
		hb, _ := engB.HashUntrustedSQL(q)
		if ha == hb {
			same++
		}
	}
	if same > 0 {
		t.Fatalf("independent CSPRNG engines produced %d identical hashes", same)
	}
}

func TestRouteCacheCollisionSafetyAndIsolation(t *testing.T) {
	eng := newHashEngine(rand.Reader, false, hwSSE42Detected)
	cache := newShardedRouteCache(eng)

	readSQL := "SELECT id FROM accounts WHERE id = 1"
	writeSQL := "UPDATE accounts SET balance = 0 WHERE id = 1"
	readDec := RouteDecision{RouteTargetReadEngine, RouteReasonReadOnlySelect}
	writeDec := RouteDecision{RouteTargetWriteEngine, RouteReasonWriteDML}

	cache.put(readSQL, readDec, QueryPlanHint{SimpleRead: true})
	cache.put(writeSQL, writeDec, QueryPlanHint{})

	// Simulate a corrupted/poisoned entry where map key != ent.sql (defensive collision check)
	hv, _ := eng.HashUntrustedSQL(readSQL)
	sh := &cache.shards[hv&(routeCacheShards-1)]
	sh.mu.Lock()
	ent := sh.entries[readSQL]
	ent.sql = writeSQL // corrupt stored SQL
	sh.entries[readSQL] = ent
	sh.mu.Unlock()

	if _, _, ok := cache.get(readSQL); ok {
		t.Fatal("expected cache miss when stored entry SQL mismatches lookup key")
	}
	if cache.Stats().Collisions == 0 {
		t.Fatal("expected collision counter increment on mismatched entry")
	}

	// Oversized SQL must bypass cache
	oversized := "SELECT '" + strings.Repeat("x", routeCacheMaxSQLLen+100) + "'"
	d, _ := ClassifySQLWithHint(oversized)
	if d.Target != RouteTargetReadEngine {
		t.Fatalf("oversized SELECT should still classify via authoritative AST, got %+v", d)
	}
	cache.put(oversized, d, QueryPlanHint{})
	if _, _, ok := cache.get(oversized); ok {
		t.Fatal("oversized SQL must never be served from cache")
	}

	// Cross-tenant / session state isolation: same SQL string under different session contexts
	// must obey each session's transaction/pinning/LSN state independently.
	sharedSQL := "SELECT balance FROM wallets WHERE id = 7"
	decHealthy := RouteQuery(sharedSQL, SessionRouteContext{ReadEngineHealthy: true}, nil)
	decTxWrite := RouteQuery(sharedSQL, SessionRouteContext{ReadEngineHealthy: true, InTransaction: true, TxHasWrites: true}, nil)
	decPinned := RouteQuery(sharedSQL, SessionRouteContext{ReadEngineHealthy: true, SessionPinned: true}, nil)
	decLag := RouteQuery(sharedSQL, SessionRouteContext{ReadEngineHealthy: true, SessionWriteLSN: 200, ReadEngineLSN: 100}, nil)

	if decHealthy.Target != RouteTargetReadEngine {
		t.Fatalf("healthy read routed to %v", decHealthy)
	}
	if decTxWrite.Target != RouteTargetWriteEngine || decPinned.Target != RouteTargetWriteEngine || decLag.Target != RouteTargetWriteEngine {
		t.Fatalf("session-isolated routing failed: tx=%v pin=%v lag=%v", decTxWrite, decPinned, decLag)
	}

	// Cache byte-budget & eviction bound under adversarial flooding (5,000 x 1KiB = 5MiB > 4MiB cap)
	for i := 0; i < 5000; i++ {
		floodSQL := fmt.Sprintf("SELECT '%s_%06d' FROM flood_tbl", strings.Repeat("z", 1024), i)
		cache.put(floodSQL, readDec, QueryPlanHint{})
	}
	st := cache.Stats()
	maxAllowed := int64(routeCacheShards * routeCacheShardMaxBytes)
	if st.Bytes > maxAllowed {
		t.Fatalf("cache bytes %d exceeded cap %d", st.Bytes, maxAllowed)
	}
	if st.Evictions == 0 {
		t.Fatal("expected bounded evictions under adversarial flood")
	}
}

func TestRouteCacheConcurrentWithRuntimeToggle(t *testing.T) {
	defer SetGatewayHWHashEnabled(true)
	queries := []string{
		"SELECT * FROM users WHERE id = 1",
		"INSERT INTO logs (msg) VALUES ('a')",
		"UPDATE users SET active = true WHERE id = 2",
		"SELECT count(*) FROM orders GROUP BY status",
		"DELETE FROM sessions WHERE id = 9",
	}
	freshReg := NewDefaultCapabilityRegistry()
	var wg sync.WaitGroup
	for g := 0; g < 8; g++ {
		wg.Add(1)
		go func(gid int) {
			defer wg.Done()
			for i := 0; i < 400; i++ {
				if gid == 0 && i%100 == 0 {
					SetGatewayHWHashEnabled((i/100)%2 == 0)
				}
				q := queries[(gid+i)%len(queries)]
				got, _ := ClassifySQLWithHint(q)
				want, _ := ClassifySQLWithRegistry(q, freshReg)
				if got != want {
					t.Errorf("concurrent classification mismatch for %q: got=%+v want=%+v", q, got, want)
					return
				}
			}
		}(g)
	}
	wg.Wait()
}

func TestHashStatisticalQualitySMHasherStyle(t *testing.T) {
	eng := newHashEngine(rand.Reader, false, hwSSE42Detected)
	const (
		s1 = uint32(0x7f4a7c15)
		s2 = uint32(0x1ce4e5b9)
	)

	hashers := []struct {
		name string
		fn   func(string) uint64
	}{
		{"CRC32C_Hardened", func(s string) uint64 { return hashStringCRC32CHW(s, s1, s2) }},
		{"MapHash_Keyed", func(s string) uint64 { h, _ := eng.HashUntrustedSQL(s); return h }},
		{"SipHash24_Keyed", func(s string) uint64 { return sipHash24String(eng.sipK0, eng.sipK1, s) }},
	}

	for _, h := range hashers {
		t.Run(h.name, func(t *testing.T) {
			// 1. Avalanche test: flipping 1 input bit should flip ~32 of 64 output bits
			var totalFlips int
			const trials = 500
			base := []byte("SELECT id, email FROM users WHERE tenant_id = 't_0001' AND active = true")
			for i := 0; i < trials; i++ {
				h0 := h.fn(string(base))
				pos := i % len(base)
				bit := byte(1 << uint((i/len(base))%8))
				base[pos] ^= bit
				h1 := h.fn(string(base))
				base[pos] ^= bit
				totalFlips += bits.OnesCount64(h0 ^ h1)
			}
			avgFlipRatio := float64(totalFlips) / float64(trials*64)
			if avgFlipRatio < 0.44 || avgFlipRatio > 0.56 {
				t.Errorf("%s avalanche ratio %.4f outside [0.44, 0.56]", h.name, avgFlipRatio)
			}

			// 2. Bit distribution & power-of-2 shard distribution across 4,096 realistic PG queries
			const N = 4096
			var bitCounts [64]int
			var shardCounts [routeCacheShards]int
			seen := make(map[uint64]struct{}, N)
			for i := 0; i < N; i++ {
				q := fmt.Sprintf("SELECT u.id, u.name FROM users u WHERE u.id = %d AND u.org_id = %d LIMIT 25", i, i%17)
				v := h.fn(q)
				seen[v] = struct{}{}
				shardCounts[v&(routeCacheShards-1)]++
				for b := 0; b < 64; b++ {
					if (v>>uint(b))&1 != 0 {
						bitCounts[b]++
					}
				}
			}
			if len(seen) != N {
				t.Errorf("%s had %d collisions in %d distinct queries", h.name, N-len(seen), N)
			}
			for b, cnt := range bitCounts {
				ratio := float64(cnt) / float64(N)
				if ratio < 0.45 || ratio > 0.55 {
					t.Errorf("%s bit %d bias %.4f outside [0.45, 0.55]", h.name, b, ratio)
				}
			}
			// Chi-squared check across 16 shards (df=15, p<0.001 threshold ~37.7)
			expected := float64(N) / float64(routeCacheShards)
			chi2 := 0.0
			for _, cnt := range shardCounts {
				diff := float64(cnt) - expected
				chi2 += (diff * diff) / expected
			}
			if chi2 > 45.0 {
				t.Errorf("%s poor shard uniformity: chi2=%.2f counts=%v", h.name, chi2, shardCounts)
			}

			// 3. Short-string (<16B) collision check (verifies <16B dual-stream fix)
			shortSeen := make(map[uint64]struct{}, 2000)
			for i := 0; i < 2000; i++ {
				s := fmt.Sprintf("SELECT %d", i)
				shortSeen[h.fn(s)] = struct{}{}
			}
			if len(shortSeen) != 2000 {
				t.Errorf("%s short-string collisions: got %d unique out of 2000", h.name, len(shortSeen))
			}
		})
	}
}

func TestPrometheusExportsRouteHashMetrics(t *testing.T) {
	_, _ = ClassifySQLWithHint("SELECT 1")
	m := NewMetricsRegistry(100, 100, 100)
	out := m.ToPrometheus(nil)
	for _, metric := range []string{
		"air_gateway_route_hash_backend_info",
		"air_gateway_route_hash_selftest_failures_total",
		"air_gateway_route_cache_hits_total",
		"air_gateway_route_cache_misses_total",
		"air_gateway_route_cache_bypasses_total",
		"air_gateway_route_cache_evictions_total",
		"air_gateway_route_cache_collisions_total",
		"air_gateway_route_cache_bytes",
	} {
		if !strings.Contains(out, metric) {
			t.Errorf("Prometheus output missing expected metric %q", metric)
		}
	}
}

func FuzzHashFunctions(f *testing.F) {
	f.Add("")
	f.Add("a")
	f.Add("SELECT 1")
	f.Add("SELECT * FROM users WHERE id = $1")
	f.Add(strings.Repeat("x", 64))
	f.Add("SELECT '\x00\xff'")

	const (
		s1 = uint32(0x7f4a7c15)
		s2 = uint32(0x1ce4e5b9)
	)
	f.Fuzz(func(t *testing.T, s string) {
		hw := hashStringCRC32CHW(s, s1, s2)
		pg := hashStringCRC32CPureGo(s, s1, s2)
		if hw != pg {
			t.Fatalf("differential mismatch for len=%d: hw=0x%016x pg=0x%016x", len(s), hw, pg)
		}
		h1, ok1 := HashRouteKey(s)
		h2, ok2 := HashRouteKey(s)
		if ok1 != ok2 || h1 != h2 {
			t.Fatalf("non-deterministic HashRouteKey: (%x,%v) vs (%x,%v)", h1, ok1, h2, ok2)
		}
	})
}

func FuzzRouteCacheAndClassify(f *testing.F) {
	f.Add("SELECT 1")
	f.Add("INSERT INTO t VALUES (1)")
	f.Add("UPDATE t SET a = 1")
	f.Add("DELETE FROM t")
	f.Add("WITH x AS (DELETE FROM t RETURNING *) SELECT * FROM x")
	f.Add("SELECT * FROM t FOR UPDATE")
	f.Add("/* comment */ SELECT pg_advisory_lock(1)")

	freshReg := NewDefaultCapabilityRegistry()
	f.Fuzz(func(t *testing.T, sql string) {
		gotD, gotH := ClassifySQLWithHint(sql)
		wantD, wantH := ClassifySQLWithRegistry(sql, freshReg)
		if gotD != wantD || gotH != wantH {
			t.Fatalf("cached vs authoritative mismatch for %q: got=(%+v,%+v) want=(%+v,%+v)", sql, gotD, gotH, wantD, wantH)
		}
	})
}

func BenchmarkHashComparison(b *testing.B) {
	q := "SELECT u.id, u.email, o.total FROM users u JOIN orders o ON o.user_id = u.id WHERE u.tenant_id = $1 ORDER BY o.created_at DESC LIMIT 50"
	eng := newHashEngine(rand.Reader, false, hwSSE42Detected)
	const (
		s1 = uint32(0x7f4a7c15)
		s2 = uint32(0x1ce4e5b9)
	)

	b.Run("FNV1a_Go_Baseline", func(b *testing.B) {
		b.SetBytes(int64(len(q)))
		var sink uint64
		for i := 0; i < b.N; i++ {
			sink ^= fnv1aString(q)
		}
		if sink == 0xdeadbeef {
			b.Fatal(sink)
		}
	})
	b.Run("CRC32C_SSE42_Hardened_ASM", func(b *testing.B) {
		b.SetBytes(int64(len(q)))
		var sink uint64
		for i := 0; i < b.N; i++ {
			sink ^= hashStringCRC32CHW(q, s1, s2)
		}
		if sink == 0xdeadbeef {
			b.Fatal(sink)
		}
	})
	b.Run("CRC32C_PureGo_Fallback", func(b *testing.B) {
		b.SetBytes(int64(len(q)))
		var sink uint64
		for i := 0; i < b.N; i++ {
			sink ^= hashStringCRC32CPureGo(q, s1, s2)
		}
		if sink == 0xdeadbeef {
			b.Fatal(sink)
		}
	})
	b.Run("MapHash_Keyed_Default", func(b *testing.B) {
		b.SetBytes(int64(len(q)))
		var sink uint64
		for i := 0; i < b.N; i++ {
			h, _ := eng.HashUntrustedSQL(q)
			sink ^= h
		}
		if sink == 0xdeadbeef {
			b.Fatal(sink)
		}
	})
	b.Run("SipHash24_Keyed_PureGo", func(b *testing.B) {
		b.SetBytes(int64(len(q)))
		var sink uint64
		for i := 0; i < b.N; i++ {
			sink ^= sipHash24String(eng.sipK0, eng.sipK1, q)
		}
		if sink == 0xdeadbeef {
			b.Fatal(sink)
		}
	})
}

func BenchmarkRouteCacheWorkloads(b *testing.B) {
	eng := newHashEngine(rand.Reader, false, hwSSE42Detected)
	cache := newShardedRouteCache(eng)
	q := "SELECT u.id, u.email FROM users u WHERE u.id = $1 LIMIT 10"
	dec := RouteDecision{RouteTargetReadEngine, RouteReasonReadOnlySelect}
	cache.put(q, dec, QueryPlanHint{SimpleRead: true})

	b.Run("Hit_KeyedMapHash", func(b *testing.B) {
		b.ReportAllocs()
		for i := 0; i < b.N; i++ {
			if _, _, ok := cache.get(q); !ok {
				b.Fatal("expected hit")
			}
		}
	})
	b.Run("Miss_KeyedMapHash", func(b *testing.B) {
		b.ReportAllocs()
		missQ := "SELECT id FROM nonexistent_table WHERE id = 999"
		for i := 0; i < b.N; i++ {
			_, _, _ = cache.get(missQ)
		}
	})
	b.Run("AdversarialFlood_UniqueQueries", func(b *testing.B) {
		flood := make([]string, 1024)
		for i := range flood {
			flood[i] = fmt.Sprintf("SELECT '%s_%04d' FROM flood_bench", strings.Repeat("q", 256), i)
		}
		b.ResetTimer()
		b.ReportAllocs()
		for i := 0; i < b.N; i++ {
			cache.put(flood[i&1023], dec, QueryPlanHint{})
		}
	})
}

func BenchmarkGatewayClassifySQL_LatencyQuantiles(b *testing.B) {
	q := "SELECT u.id, u.email, o.total FROM users u JOIN orders o ON o.user_id = u.id WHERE u.tenant_id = $1 ORDER BY o.created_at DESC LIMIT 50"
	_, _ = ClassifySQLWithHint(q) // warm cache

	const sampleCap = 4096
	samples := make([]int64, 0, sampleCap)
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if len(samples) < sampleCap && (i&63) == 0 {
			start := time.Now()
			_, _ = ClassifySQLWithHint(q)
			samples = append(samples, time.Since(start).Nanoseconds())
		} else {
			_, _ = ClassifySQLWithHint(q)
		}
	}
	b.StopTimer()
	if len(samples) > 0 {
		sort.Slice(samples, func(i, j int) bool { return samples[i] < samples[j] })
		pct := func(p float64) float64 {
			idx := int(math.Ceil(p*float64(len(samples)))) - 1
			if idx < 0 {
				idx = 0
			}
			if idx >= len(samples) {
				idx = len(samples) - 1
			}
			return float64(samples[idx])
		}
		b.ReportMetric(pct(0.50), "p50_ns")
		b.ReportMetric(pct(0.95), "p95_ns")
		b.ReportMetric(pct(0.99), "p99_ns")
	}
}
