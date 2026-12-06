package readadapter

import (
	"context"
	"encoding/binary"
	"sync/atomic"
	"testing"

	"github.com/Mahadi-rsio/air/internal/pageserver"
)

type benchMemStorageBackend struct {
	pages      map[uint32][]byte
	clogPage   []byte
	getCalls   atomic.Int64
	batchCalls atomic.Int64
}

func newBenchMemStorageBackend(numPages int) *benchMemStorageBackend {
	b := &benchMemStorageBackend{
		pages:    make(map[uint32][]byte, numPages),
		clogPage: make([]byte, PGPageSize),
	}
	for i := 0; i < numPages; i++ {
		pg := make([]byte, PGPageSize)
		binary.LittleEndian.PutUint32(pg[0:4], uint32(i+1))
		b.pages[uint32(i)] = pg
	}
	// Mark all XIDs in page 0 as committed (0x55 = 01_01_01_01)
	for i := range b.clogPage {
		b.clogPage[i] = 0x55
	}
	return b
}

func (b *benchMemStorageBackend) GetTenantGeneration(tenantID string) string {
	return "1"
}

func (b *benchMemStorageBackend) GetPageAtLSN(ctx context.Context, tenantID string, key pageserver.Key, lsn uint64) ([]byte, error) {
	b.getCalls.Add(1)
	if key.SpcOID == 0 && key.DbOID == 0 && key.RelNumber == 0 {
		out := make([]byte, PGPageSize)
		copy(out, b.clogPage)
		return out, nil
	}
	if pg, ok := b.pages[key.BlockNum]; ok {
		out := make([]byte, PGPageSize)
		copy(out, pg)
		return out, nil
	}
	return make([]byte, PGPageSize), nil
}

func (b *benchMemStorageBackend) GetPageBatch(ctx context.Context, tenantID string, spcOID, dbOID, relNumber uint32, forkNum uint8, startBlock, nblocks uint32, lsn uint64) ([]byte, uint32, error) {
	b.batchCalls.Add(1)
	out := make([]byte, int(nblocks)*PGPageSize)
	for i := uint32(0); i < nblocks; i++ {
		if pg, ok := b.pages[startBlock+i]; ok {
			copy(out[int(i)*PGPageSize:(int(i)+1)*PGPageSize], pg)
		}
	}
	return out, nblocks, nil
}

func (b *benchMemStorageBackend) GetRelSize(ctx context.Context, tenantID string, spcOID, dbOID, relNumber uint32, forkNum uint8, lsn uint64) (uint32, error) {
	return uint32(len(b.pages)), nil
}

func (b *benchMemStorageBackend) GetRelExists(ctx context.Context, tenantID string, spcOID, dbOID, relNumber uint32, forkNum uint8, lsn uint64) (bool, error) {
	return true, nil
}

func BenchmarkP1_TieredCacheL1ParallelHit(b *testing.B) {
	const numPages = 512
	l3 := newBenchMemStorageBackend(numPages)
	cache, err := NewTieredCacheBackend(l3, CacheConfig{
		L1MaxBytes: 32 << 20,
	})
	if err != nil {
		b.Fatalf("NewTieredCacheBackend: %v", err)
	}

	ctx := context.Background()
	for i := uint32(0); i < numPages; i++ {
		k := pageserver.Key{Kind: pageserver.KeyKindRelBlock, SpcOID: 1663, DbOID: 16384, RelNumber: 20000, ForkNum: 0, BlockNum: i}
		if _, err := cache.GetPageAtLSN(ctx, "t1", k, 1000); err != nil {
			b.Fatalf("seed page %d: %v", i, err)
		}
	}

	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		var dst [PGPageSize]byte
		idx := uint32(0)
		for pb.Next() {
			blk := idx % numPages
			idx++
			k := pageserver.Key{Kind: pageserver.KeyKindRelBlock, SpcOID: 1663, DbOID: 16384, RelNumber: 20000, ForkNum: 0, BlockNum: blk}
			if err := cache.GetPageAtLSNInto(ctx, "t1", k, 1000, dst[:]); err != nil {
				b.Fatalf("GetPageAtLSNInto: %v", err)
			}
		}
	})
}

func BenchmarkP1_TieredCacheInvalidateBlock(b *testing.B) {
	const numPages = 2000
	l3 := newBenchMemStorageBackend(numPages)
	cache, err := NewTieredCacheBackend(l3, CacheConfig{
		L1MaxBytes: 64 << 20,
	})
	if err != nil {
		b.Fatalf("NewTieredCacheBackend: %v", err)
	}

	ctx := context.Background()
	for i := uint32(0); i < numPages; i++ {
		k := pageserver.Key{Kind: pageserver.KeyKindRelBlock, SpcOID: 1663, DbOID: 16384, RelNumber: 20000, ForkNum: 0, BlockNum: i}
		if _, err := cache.GetPageAtLSN(ctx, "t1", k, 1000); err != nil {
			b.Fatalf("seed page %d: %v", i, err)
		}
	}

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		blk := uint32(i % numPages)
		cache.InvalidateBlock("t1", "1", 1663, 16384, 20000, 0, blk, uint64(1001+i))
	}
}

func BenchmarkP1_CLOGCacheAcrossLSNAdvance(b *testing.B) {
	l3 := newBenchMemStorageBackend(4)
	resolver := NewCLOGResolver(l3)
	ctx := context.Background()

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		lsn := uint64(1000 + i)
		st, err := resolver.XidStatus(ctx, "t1", lsn, 42)
		if err != nil || st != XactStatusCommitted {
			b.Fatalf("XidStatus: st=%v err=%v", st, err)
		}
	}
	b.ReportMetric(float64(l3.getCalls.Load())/float64(b.N), "rpcs/op")
}
