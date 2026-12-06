package pageserver

import (
	"container/list"
	"context"
	"sync"
	"sync/atomic"
	"time"
)

const decodedChunkCacheShards = 16

// DecodedChunkKey uniquely identifies a decoded V2 chunk scoped to tenant, generation, layer, chunk index, and DEK epoch.
type DecodedChunkKey struct {
	TenantID   string
	Generation string
	LayerID    string
	ChunkIdx   uint32
	KeyEpoch   uint64
}

// DecodedChunkCacheConfig configures the bounded LRU decoded V2 chunk cache.
type DecodedChunkCacheConfig struct {
	// MaxBytes is the strict memory budget for cached decoded chunks. Defaults to 64 MiB.
	MaxBytes int64
	// MaxEntryBytes caps the maximum size of a single cached chunk. Defaults to MaxBytes/2.
	MaxEntryBytes int64
}

// DecodedChunkCacheStats captures decoded chunk cache performance and memory metrics.
type DecodedChunkCacheStats struct {
	Hits              int64
	Misses            int64
	Evictions         int64
	Bytes             int64
	Entries           int
	DecodeTimeNs      int64
	SingleflightWaits int64
}

type decodedChunkEntry struct {
	key  DecodedChunkKey
	data []byte
	size int64
}

type inflightChunkDecode struct {
	done chan struct{}
	data []byte
	err  error
}

type decodedChunkShard struct {
	mu       sync.Mutex
	maxBytes int64
	curBytes int64
	lru      *list.List
	entries  map[DecodedChunkKey]*list.Element
	inflight map[DecodedChunkKey]*inflightChunkDecode
}

// DecodedChunkCache is a sharded bounded LRU cache of decompressed, decrypted V2 chunks
// with per-key single-flight decoding and tenant+epoch isolation.
type DecodedChunkCache struct {
	shards        [decodedChunkCacheShards]decodedChunkShard
	maxBytes      int64
	maxEntryBytes int64

	hits              atomic.Int64
	misses            atomic.Int64
	evictions         atomic.Int64
	decodeTimeNs      atomic.Int64
	singleflightWaits atomic.Int64
	curBytes          atomic.Int64
	curEntries        atomic.Int64
}

// NewDecodedChunkCache creates a sharded DecodedChunkCache with the given byte budget.
func NewDecodedChunkCache(cfg DecodedChunkCacheConfig) *DecodedChunkCache {
	if cfg.MaxBytes <= 0 {
		cfg.MaxBytes = 64 * 1024 * 1024
	}
	if cfg.MaxEntryBytes <= 0 || cfg.MaxEntryBytes > cfg.MaxBytes {
		cfg.MaxEntryBytes = cfg.MaxBytes / 2
		if cfg.MaxEntryBytes < 1 {
			cfg.MaxEntryBytes = cfg.MaxBytes
		}
	}
	c := &DecodedChunkCache{
		maxBytes:      cfg.MaxBytes,
		maxEntryBytes: cfg.MaxEntryBytes,
	}
	perShardMax := cfg.MaxBytes / decodedChunkCacheShards
	if perShardMax < cfg.MaxEntryBytes {
		perShardMax = cfg.MaxEntryBytes
	}
	if perShardMax < 1 {
		perShardMax = 1
	}
	for i := range c.shards {
		c.shards[i] = decodedChunkShard{
			maxBytes: perShardMax,
			lru:      list.New(),
			entries:  make(map[DecodedChunkKey]*list.Element),
			inflight: make(map[DecodedChunkKey]*inflightChunkDecode),
		}
	}
	return c
}

func hashDecodedChunkKey(k DecodedChunkKey) uint32 {
	var h uint32 = 2166136261
	for i := 0; i < len(k.TenantID); i++ {
		h ^= uint32(k.TenantID[i])
		h *= 16777619
	}
	for i := 0; i < len(k.LayerID); i++ {
		h ^= uint32(k.LayerID[i])
		h *= 16777619
	}
	h ^= k.ChunkIdx
	h *= 16777619
	return h
}

func (c *DecodedChunkCache) shardFor(key DecodedChunkKey) *decodedChunkShard {
	return &c.shards[hashDecodedChunkKey(key)&(decodedChunkCacheShards-1)]
}

// Get returns a cached decoded chunk without invoking a decode function on miss.
func (c *DecodedChunkCache) Get(key DecodedChunkKey) ([]byte, bool) {
	sh := c.shardFor(key)
	sh.mu.Lock()
	if elem, ok := sh.entries[key]; ok {
		sh.lru.MoveToFront(elem)
		data := elem.Value.(*decodedChunkEntry).data
		sh.mu.Unlock()
		c.hits.Add(1)
		return data, true
	}
	sh.mu.Unlock()
	return nil, false
}

// Put inserts a decoded chunk into the cache if it fits within MaxEntryBytes.
func (c *DecodedChunkCache) Put(key DecodedChunkKey, data []byte) {
	if len(data) == 0 || int64(len(data)) > c.maxEntryBytes {
		return
	}
	sh := c.shardFor(key)
	sh.mu.Lock()
	c.insertShardLocked(sh, key, data)
	sh.mu.Unlock()
}

// GetOrDecode returns a cached decoded chunk or coalesces concurrent misses via single-flight.
// Returned slices must be treated as immutable by callers.
func (c *DecodedChunkCache) GetOrDecode(ctx context.Context, key DecodedChunkKey, decodeFn func() ([]byte, error)) ([]byte, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}

	sh := c.shardFor(key)
	sh.mu.Lock()
	if elem, ok := sh.entries[key]; ok {
		sh.lru.MoveToFront(elem)
		data := elem.Value.(*decodedChunkEntry).data
		sh.mu.Unlock()
		c.hits.Add(1)
		return data, nil
	}

	if inf, ok := sh.inflight[key]; ok {
		sh.mu.Unlock()
		c.singleflightWaits.Add(1)
		select {
		case <-inf.done:
			if inf.err != nil {
				return nil, inf.err
			}
			return inf.data, nil
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}

	inf := &inflightChunkDecode{done: make(chan struct{})}
	sh.inflight[key] = inf
	sh.mu.Unlock()

	c.misses.Add(1)
	t0 := time.Now()
	data, err := decodeFn()
	c.decodeTimeNs.Add(time.Since(t0).Nanoseconds())

	sh.mu.Lock()
	delete(sh.inflight, key)
	inf.data = data
	inf.err = err
	close(inf.done)

	if err == nil && len(data) > 0 && int64(len(data)) <= c.maxEntryBytes {
		c.insertShardLocked(sh, key, data)
	}
	sh.mu.Unlock()

	if err != nil {
		return nil, err
	}
	return data, nil
}

func (c *DecodedChunkCache) insertShardLocked(sh *decodedChunkShard, key DecodedChunkKey, data []byte) {
	sz := int64(len(data))
	if elem, ok := sh.entries[key]; ok {
		old := elem.Value.(*decodedChunkEntry)
		sh.curBytes -= old.size
		c.curBytes.Add(-old.size)
		c.curEntries.Add(-1)
		sh.lru.Remove(elem)
		delete(sh.entries, key)
	}
	entry := &decodedChunkEntry{key: key, data: data, size: sz}
	elem := sh.lru.PushFront(entry)
	sh.entries[key] = elem
	sh.curBytes += sz
	c.curBytes.Add(sz)
	c.curEntries.Add(1)

	for (sh.curBytes > sh.maxBytes || c.curBytes.Load() > c.maxBytes) && sh.lru.Len() > 0 {
		oldest := sh.lru.Back()
		if oldest == nil {
			break
		}
		sh.lru.Remove(oldest)
		oldEntry := oldest.Value.(*decodedChunkEntry)
		delete(sh.entries, oldEntry.key)
		sh.curBytes -= oldEntry.size
		c.curBytes.Add(-oldEntry.size)
		c.curEntries.Add(-1)
		c.evictions.Add(1)
	}
}

// Evict removes a specific decoded chunk (e.g. if structural corruption is detected).
func (c *DecodedChunkCache) Evict(key DecodedChunkKey) {
	sh := c.shardFor(key)
	sh.mu.Lock()
	defer sh.mu.Unlock()
	if elem, ok := sh.entries[key]; ok {
		old := elem.Value.(*decodedChunkEntry)
		sh.curBytes -= old.size
		c.curBytes.Add(-old.size)
		c.curEntries.Add(-1)
		sh.lru.Remove(elem)
		delete(sh.entries, key)
		c.evictions.Add(1)
	}
}

// InvalidateTenant removes all cached decoded chunks belonging to tenantID.
// Existing references held by in-flight readers remain immutable until GC without racing.
func (c *DecodedChunkCache) InvalidateTenant(tenantID string) {
	for i := range c.shards {
		sh := &c.shards[i]
		sh.mu.Lock()
		for k, elem := range sh.entries {
			if k.TenantID == tenantID {
				entry := elem.Value.(*decodedChunkEntry)
				sh.curBytes -= entry.size
				c.curBytes.Add(-entry.size)
				c.curEntries.Add(-1)
				sh.lru.Remove(elem)
				delete(sh.entries, k)
				c.evictions.Add(1)
			}
		}
		sh.mu.Unlock()
	}
}

// InvalidateTenantGeneration removes cached decoded chunks belonging to (tenantID, generation).
// If generation is empty, it behaves like InvalidateTenant(tenantID).
func (c *DecodedChunkCache) InvalidateTenantGeneration(tenantID, generation string) {
	if generation == "" {
		c.InvalidateTenant(tenantID)
		return
	}
	for i := range c.shards {
		sh := &c.shards[i]
		sh.mu.Lock()
		for k, elem := range sh.entries {
			if k.TenantID == tenantID && k.Generation == generation {
				entry := elem.Value.(*decodedChunkEntry)
				sh.curBytes -= entry.size
				c.curBytes.Add(-entry.size)
				c.curEntries.Add(-1)
				sh.lru.Remove(elem)
				delete(sh.entries, k)
				c.evictions.Add(1)
			}
		}
		sh.mu.Unlock()
	}
}

// TrimToBytes evicts oldest LRU decoded chunks until total cached bytes <= targetBytes.
func (c *DecodedChunkCache) TrimToBytes(targetBytes int64) {
	if targetBytes < 0 {
		targetBytes = 0
	}
	perShardTarget := targetBytes / decodedChunkCacheShards
	for i := range c.shards {
		sh := &c.shards[i]
		sh.mu.Lock()
		for sh.curBytes > perShardTarget && sh.lru.Len() > 0 {
			oldest := sh.lru.Back()
			if oldest == nil {
				break
			}
			sh.lru.Remove(oldest)
			oldEntry := oldest.Value.(*decodedChunkEntry)
			delete(sh.entries, oldEntry.key)
			sh.curBytes -= oldEntry.size
			c.curBytes.Add(-oldEntry.size)
			c.curEntries.Add(-1)
			c.evictions.Add(1)
		}
		sh.mu.Unlock()
	}
}

// Stats returns a snapshot of cache usage and hit/miss metrics.
func (c *DecodedChunkCache) Stats() DecodedChunkCacheStats {
	return DecodedChunkCacheStats{
		Hits:              c.hits.Load(),
		Misses:            c.misses.Load(),
		Evictions:         c.evictions.Load(),
		Bytes:             c.curBytes.Load(),
		Entries:           int(c.curEntries.Load()),
		DecodeTimeNs:      c.decodeTimeNs.Load(),
		SingleflightWaits: c.singleflightWaits.Load(),
	}
}
