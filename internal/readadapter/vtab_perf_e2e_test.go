package readadapter

import (
	"context"
	"encoding/binary"
	"fmt"
	"path/filepath"
	"sync"
	"testing"

	"github.com/Mahadi-rsio/air/internal/pageserver"
)

// buildPerfTestTable populates a multi-block PG17 heap relation in Pageserver
// with 4 columns: id (int4), score (int8), label (text), active (bool).
func buildPerfTestTable(tb testing.TB, ps *pageserver.Pageserver, tenantID, gen string, lsn uint64, relNum uint32, numBlocks, rowsPerBlock int) DiscoveredTable {
	tb.Helper()
	ps.EnsureTenant(tenantID, 1)
	ps.SetTenantGeneration(tenantID, gen)

	const (
		spcOID = PGDefaultTablespaceOID
		dbOID  = uint32(16384)
	)
	batch := make([]byte, numBlocks*PGPageSize)
	rowID := int32(1)
	for blk := 0; blk < numBlocks; blk++ {
		var tuples [][]byte
		for r := 0; r < rowsPerBlock; r++ {
			label := fmt.Sprintf("item-%05d-payload", rowID)
			var data []byte
			// col0: int4 (4B, align 4)
			var b4 [4]byte
			binary.LittleEndian.PutUint32(b4[:], uint32(rowID))
			data = append(data, b4[:]...)
			// pad to align 8
			data = append(data, 0, 0, 0, 0)
			// col1: int8 (8B, align 8)
			var b8 [8]byte
			binary.LittleEndian.PutUint64(b8[:], uint64(rowID)*10)
			data = append(data, b8[:]...)
			// col2: text (short varlena 1B header: (len+1)<<1 | 1)
			data = append(data, byte(((len(label)+1)<<1)|1))
			data = append(data, label...)
			// col3: bool (1B)
			if rowID%2 == 0 {
				data = append(data, 1)
			} else {
				data = append(data, 0)
			}

			tup := buildHeapTuple(FrozenTransactionID, 0, HeapXminFrozen|HeapXmaxInvalid, data)
			tuples = append(tuples, tup)
			rowID++
		}
		pg := buildPG17HeapPage(lsn, tuples)
		copy(batch[blk*PGPageSize:(blk+1)*PGPageSize], pg)
	}

	if err := ps.PutPageBatch(context.Background(), tenantID, spcOID, dbOID, relNum, 0, 0, uint32(numBlocks), lsn, batch); err != nil {
		tb.Fatalf("PutPageBatch: %v", err)
	}

	return DiscoveredTable{
		Name:      "perf_items",
		Schema:    "public",
		RelOID:    relNum,
		SpcOID:    spcOID,
		DbOID:     dbOID,
		RelNumber: relNum,
		Columns: []DiscoveredColumn{
			{Name: "id", AttNum: 1, ColType: ColInt4},
			{Name: "score", AttNum: 2, ColType: ColInt8},
			{Name: "label", AttNum: 3, ColType: ColText},
			{Name: "active", AttNum: 4, ColType: ColBool},
		},
	}
}

// TestAirPGVTab_CBatchAndPrefetch_E2E validates full end-to-end execution across
// Pageserver -> UnixServer -> PageserverSocketBackend -> TieredCacheBackend -> Adapter -> SQLite air_pg vtab
// with C-side flat batching, multi-block sequential prefetching, LIMIT, filtering, and concurrency.
func TestAirPGVTab_CBatchAndPrefetch_E2E(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	sockPath := filepath.Join(t.TempDir(), "ps.sock")
	ps, err := pageserver.New(pageserver.Config{
		SocketPath: sockPath,
		LayerDir:   filepath.Join(t.TempDir(), "layers"),
	})
	if err != nil {
		t.Fatalf("pageserver.New: %v", err)
	}
	defer ps.Close()
	if err := ps.Start(ctx); err != nil {
		t.Fatalf("ps.Start: %v", err)
	}

	const (
		tenantID     = "e2e-perf-tenant"
		gen          = "gen-1"
		lsn          = uint64(0x20000)
		numBlocks    = 40
		rowsPerBlock = 30
		totalRows    = numBlocks * rowsPerBlock
	)
	tbl := buildPerfTestTable(t, ps, tenantID, gen, lsn, 71001, numBlocks, rowsPerBlock)

	sockBackend := NewPageserverSocketBackend(sockPath)
	defer sockBackend.Close()

	cache, err := NewTieredCacheBackend(sockBackend, CacheConfig{
		L1MaxBytes: 64 * PGPageSize,
	})
	if err != nil {
		t.Fatalf("NewTieredCacheBackend: %v", err)
	}

	snaps := NewStaticSnapshotProvider()
	snaps.SetSnapshot(tenantID, gen, SnapshotInfo{LSN: lsn})
	adapter := NewAdapter(cache, snaps)
	clog := NewCLOGResolver(cache)

	conn, err := OpenSQLiteConn(":memory:", false, 4096)
	if err != nil {
		t.Fatalf("OpenSQLiteConn: %v", err)
	}
	defer conn.Close()
	if err := conn.RegisterAirPGModule(); err != nil {
		t.Fatalf("RegisterAirPGModule: %v", err)
	}
	vtabID, err := conn.RegisterNativeTable(tenantID, gen, tbl, adapter, clog)
	if err != nil {
		t.Fatalf("RegisterNativeTable: %v", err)
	}
	defer UnregisterNativeTable(vtabID)

	// 1. Full multi-column scan across 40 pages (1200 rows) exercises multiple C-batches & 16-block prefetch windows.
	res, err := conn.Query("SELECT id, score, label, active FROM perf_items ORDER BY id;", nil)
	if err != nil {
		t.Fatalf("full scan failed: %v", err)
	}
	if len(res.Rows) != totalRows {
		t.Fatalf("expected %d rows, got %d", totalRows, len(res.Rows))
	}
	if res.Rows[0][0].Text != "1" || res.Rows[0][1].Text != "10" || res.Rows[0][2].Text != "item-00001-payload" || res.Rows[0][3].Text != "0" {
		t.Fatalf("unexpected first row: %+v", res.Rows[0])
	}
	last := res.Rows[totalRows-1]
	wantLastLabel := fmt.Sprintf("item-%05d-payload", totalRows)
	if last[0].Text != fmt.Sprintf("%d", totalRows) || last[2].Text != wantLastLabel || last[3].Text != "1" {
		t.Fatalf("unexpected last row: %+v", last)
	}

	// 2. Aggregate + WHERE filter check.
	agg, err := conn.Query("SELECT COUNT(*), SUM(score) FROM perf_items WHERE active = 1;", nil)
	if err != nil {
		t.Fatalf("aggregate failed: %v", err)
	}
	if len(agg.Rows) != 1 || agg.Rows[0][0].Text != fmt.Sprintf("%d", totalRows/2) {
		t.Fatalf("unexpected aggregate result: %+v", agg.Rows)
	}

	// 3. LIMIT early-exit check.
	lim, err := conn.Query("SELECT id, label FROM perf_items LIMIT 7;", nil)
	if err != nil {
		t.Fatalf("LIMIT query failed: %v", err)
	}
	if len(lim.Rows) != 7 {
		t.Fatalf("expected 7 rows for LIMIT 7, got %d", len(lim.Rows))
	}

	// 4. Concurrent multi-connection reads exercising C-batch + pooled prefetch buffers under -race.
	var wg sync.WaitGroup
	for g := 0; g < 4; g++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			c2, err := OpenSQLiteConn(":memory:", false, 4096)
			if err != nil {
				t.Errorf("worker %d OpenSQLiteConn: %v", id, err)
				return
			}
			defer c2.Close()
			if err := c2.RegisterAirPGModule(); err != nil {
				t.Errorf("worker %d RegisterAirPGModule: %v", id, err)
				return
			}
			vid, err := c2.RegisterNativeTable(tenantID, gen, tbl, adapter, clog)
			if err != nil {
				t.Errorf("worker %d RegisterNativeTable: %v", id, err)
				return
			}
			defer UnregisterNativeTable(vid)

			for iter := 0; iter < 5; iter++ {
				r, err := c2.Query("SELECT COUNT(*), MIN(id), MAX(id) FROM perf_items;", nil)
				if err != nil {
					t.Errorf("worker %d query failed: %v", id, err)
					return
				}
				if len(r.Rows) != 1 || r.Rows[0][0].Text != fmt.Sprintf("%d", totalRows) {
					t.Errorf("worker %d bad count: %+v", id, r.Rows)
					return
				}
			}
		}(g)
	}
	wg.Wait()
}

func BenchmarkAirPGVTab_MultiColFullScan_L1Hot(b *testing.B) {
	ps, err := pageserver.New(pageserver.Config{
		SocketPath: filepath.Join(b.TempDir(), "ps.sock"),
		LayerDir:   filepath.Join(b.TempDir(), "layers"),
	})
	if err != nil {
		b.Fatalf("pageserver.New: %v", err)
	}
	defer ps.Close()

	const (
		tenantID     = "bench-vtab-l1"
		gen          = "gen-1"
		lsn          = uint64(0x30000)
		numBlocks    = 64
		rowsPerBlock = 50
	)
	tbl := buildPerfTestTable(b, ps, tenantID, gen, lsn, 72001, numBlocks, rowsPerBlock)

	cache, err := NewTieredCacheBackend(ps, CacheConfig{
		L1MaxBytes: 128 * PGPageSize,
	})
	if err != nil {
		b.Fatalf("NewTieredCacheBackend: %v", err)
	}
	snaps := NewStaticSnapshotProvider()
	snaps.SetSnapshot(tenantID, gen, SnapshotInfo{LSN: lsn})
	adapter := NewAdapter(cache, snaps)
	clog := NewCLOGResolver(cache)

	conn, err := OpenSQLiteConn(":memory:", false, 4096)
	if err != nil {
		b.Fatalf("OpenSQLiteConn: %v", err)
	}
	defer conn.Close()
	if err := conn.RegisterAirPGModule(); err != nil {
		b.Fatalf("RegisterAirPGModule: %v", err)
	}
	vid, err := conn.RegisterNativeTable(tenantID, gen, tbl, adapter, clog)
	if err != nil {
		b.Fatalf("RegisterNativeTable: %v", err)
	}
	defer UnregisterNativeTable(vid)

	// Warm L1 cache.
	res, err := conn.Query("SELECT id, score, label, active FROM perf_items;", nil)
	if err != nil || len(res.Rows) != numBlocks*rowsPerBlock {
		b.Fatalf("warm query failed: err=%v rows=%d", err, len(res.Rows))
	}

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		r, err := conn.Query("SELECT id, score, label, active FROM perf_items;", nil)
		if err != nil || len(r.Rows) != numBlocks*rowsPerBlock {
			b.Fatalf("query failed: err=%v rows=%d", err, len(r.Rows))
		}
	}
}

func BenchmarkAirPGVTab_MultiColFullScan_OverSocket(b *testing.B) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	sockPath := filepath.Join(b.TempDir(), "ps.sock")
	ps, err := pageserver.New(pageserver.Config{
		SocketPath: sockPath,
		LayerDir:   filepath.Join(b.TempDir(), "layers"),
	})
	if err != nil {
		b.Fatalf("pageserver.New: %v", err)
	}
	defer ps.Close()
	if err := ps.Start(ctx); err != nil {
		b.Fatalf("ps.Start: %v", err)
	}

	const (
		tenantID     = "bench-vtab-sock"
		gen          = "gen-1"
		lsn          = uint64(0x31000)
		numBlocks    = 64
		rowsPerBlock = 50
	)
	tbl := buildPerfTestTable(b, ps, tenantID, gen, lsn, 72002, numBlocks, rowsPerBlock)

	sockBackend := NewPageserverSocketBackend(sockPath)
	defer sockBackend.Close()

	// No L1 cache: every scan hits Pageserver over Unix socket using 16-block OpGetPageBatch prefetching.
	snaps := NewStaticSnapshotProvider()
	snaps.SetSnapshot(tenantID, gen, SnapshotInfo{LSN: lsn})
	adapter := NewAdapter(sockBackend, snaps)
	clog := NewCLOGResolver(sockBackend)

	conn, err := OpenSQLiteConn(":memory:", false, 4096)
	if err != nil {
		b.Fatalf("OpenSQLiteConn: %v", err)
	}
	defer conn.Close()
	if err := conn.RegisterAirPGModule(); err != nil {
		b.Fatalf("RegisterAirPGModule: %v", err)
	}
	vid, err := conn.RegisterNativeTable(tenantID, gen, tbl, adapter, clog)
	if err != nil {
		b.Fatalf("RegisterNativeTable: %v", err)
	}
	defer UnregisterNativeTable(vid)

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		r, err := conn.Query("SELECT COUNT(*), SUM(score) FROM perf_items;", nil)
		if err != nil || len(r.Rows) != 1 {
			b.Fatalf("query failed: err=%v rows=%d", err, len(r.Rows))
		}
	}
}

func BenchmarkSQLRewrite_Tokenizer(b *testing.B) {
	sql := "SELECT u.id, u.name::text, COALESCE(o.total, 0)::numeric FROM users u LEFT JOIN orders o ON u.id = o.user_id WHERE u.email ILIKE $1 AND u.created_at >= $2 ORDER BY u.id LIMIT $3"
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		out, n := replaceDollarParamsTokenAware(sql)
		if n != 3 || len(out) == 0 {
			b.Fatalf("unexpected rewrite result: n=%d len=%d", n, len(out))
		}
	}
}
