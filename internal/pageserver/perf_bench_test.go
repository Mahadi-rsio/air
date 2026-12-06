package pageserver

import (
	"context"
	"fmt"
	"path/filepath"
	"testing"
)

func BenchmarkP0_MemoryBudgetMaintenanceStep(b *testing.B) {
	dir := b.TempDir()
	ps, err := New(Config{
		DisableUnixSocket: true,
		LayerDir:          filepath.Join(dir, "layers"),
		CacheDir:          filepath.Join(dir, "cache"),
		CacheMaxBytes:     64 << 20,
	})
	if err != nil {
		b.Fatalf("New pageserver: %v", err)
	}
	defer ps.Close()
	for i := 0; i < 8; i++ {
		_ = ps.EnsureTenant(fmt.Sprintf("tenant_%d", i), 1)
	}
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		ps.budget.runMaintenanceStep()
	}
}

func BenchmarkP1_DecodedChunkCacheParallelHit(b *testing.B) {
	cache := NewDecodedChunkCache(DecodedChunkCacheConfig{
		MaxBytes: 64 << 20,
	})
	ctx := context.Background()
	const numKeys = 256
	keys := make([]DecodedChunkKey, numKeys)
	payload := make([]byte, 64*1024)
	for i := 0; i < numKeys; i++ {
		keys[i] = DecodedChunkKey{
			TenantID:   fmt.Sprintf("t%d", i%16),
			Generation: "1",
			LayerID:    fmt.Sprintf("layer_%d", i/16),
			ChunkIdx:   uint32(i),
			KeyEpoch:   1,
		}
		_, err := cache.GetOrDecode(ctx, keys[i], func() ([]byte, error) {
			cp := make([]byte, len(payload))
			copy(cp, payload)
			return cp, nil
		})
		if err != nil {
			b.Fatalf("seed chunk: %v", err)
		}
	}

	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		idx := 0
		for pb.Next() {
			k := keys[idx%numKeys]
			idx++
			buf, err := cache.GetOrDecode(ctx, k, func() ([]byte, error) {
				b.Fatalf("unexpected cache miss for %v", k)
				return nil, nil
			})
			if err != nil || len(buf) != len(payload) {
				b.Fatalf("GetOrDecode: err=%v len=%d", err, len(buf))
			}
		}
	})
}
