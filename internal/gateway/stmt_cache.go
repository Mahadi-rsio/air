package gateway

import (
	"container/list"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"strings"
)

const DefaultBackendPreparedStmtCap = 256

// virtualPreparedStmtName computes a deterministic global prepared statement name
// keyed by sha256(normalizedSQL + paramOIDs [+ typeList for SQL PREPARE]).
func virtualPreparedStmtName(query string, paramOIDs []uint32, typeList string, isSQLPrep bool) string {
	normalized := strings.TrimSpace(query)
	h := sha256.New()
	if isSQLPrep {
		h.Write([]byte{1})
		h.Write([]byte(typeList))
	} else {
		h.Write([]byte{0})
	}
	h.Write([]byte{0})
	h.Write([]byte(normalized))
	h.Write([]byte{0})
	var buf [4]byte
	binary.BigEndian.PutUint32(buf[:], uint32(len(paramOIDs)))
	h.Write(buf[:])
	for _, oid := range paramOIDs {
		binary.BigEndian.PutUint32(buf[:], oid)
		h.Write(buf[:])
	}
	sum := h.Sum(nil)
	return "_air_v_" + hex.EncodeToString(sum[:8])
}

// PreparedStmtLRU is a bounded LRU cache of prepared statement global names on a single BackendConn.
type PreparedStmtLRU struct {
	cap   int
	items map[string]*list.Element
	order *list.List // front = most recently used
}

// NewPreparedStmtLRU constructs a PreparedStmtLRU with the given capacity (defaults to 256 if <= 0).
func NewPreparedStmtLRU(capacity int) *PreparedStmtLRU {
	if capacity <= 0 {
		capacity = DefaultBackendPreparedStmtCap
	}
	return &PreparedStmtLRU{
		cap:   capacity,
		items: make(map[string]*list.Element, capacity),
		order: list.New(),
	}
}

func (c *PreparedStmtLRU) ensureInit() {
	if c.cap <= 0 {
		c.cap = DefaultBackendPreparedStmtCap
	}
	if c.items == nil {
		c.items = make(map[string]*list.Element, c.cap)
	}
	if c.order == nil {
		c.order = list.New()
	}
}

// Contains reports whether name is in the cache and marks it as most recently used.
func (c *PreparedStmtLRU) Contains(name string) bool {
	if c == nil || c.items == nil {
		return false
	}
	if el, ok := c.items[name]; ok {
		c.order.MoveToFront(el)
		return true
	}
	return false
}

// Peek reports whether name is in the cache without updating LRU order.
func (c *PreparedStmtLRU) Peek(name string) bool {
	if c == nil || c.items == nil {
		return false
	}
	_, ok := c.items[name]
	return ok
}

// Add inserts or refreshes name in the LRU cache. If inserting a new entry exceeds capacity,
// it evicts the least recently used name and returns (evictedName, true).
func (c *PreparedStmtLRU) Add(name string) (evicted string, didEvict bool) {
	c.ensureInit()
	if el, ok := c.items[name]; ok {
		c.order.MoveToFront(el)
		return "", false
	}
	if c.order.Len() >= c.cap {
		if back := c.order.Back(); back != nil {
			evicted = back.Value.(string)
			c.order.Remove(back)
			delete(c.items, evicted)
			didEvict = true
		}
	}
	el := c.order.PushFront(name)
	c.items[name] = el
	return evicted, didEvict
}

// EvictOneIfFull evicts the least recently used entry if the cache is at capacity.
func (c *PreparedStmtLRU) EvictOneIfFull() (evicted string, didEvict bool) {
	if c == nil || c.order == nil || c.cap <= 0 {
		return "", false
	}
	if c.order.Len() < c.cap {
		return "", false
	}
	if back := c.order.Back(); back != nil {
		evicted = back.Value.(string)
		c.order.Remove(back)
		delete(c.items, evicted)
		return evicted, true
	}
	return "", false
}

// Delete removes name from the cache if present.
func (c *PreparedStmtLRU) Delete(name string) {
	if c == nil || c.items == nil {
		return
	}
	if el, ok := c.items[name]; ok {
		c.order.Remove(el)
		delete(c.items, name)
	}
}

// Clear removes all entries from the cache.
func (c *PreparedStmtLRU) Clear() {
	if c == nil {
		return
	}
	clear(c.items)
	if c.order != nil {
		c.order.Init()
	}
}

// Len returns the number of cached prepared statements.
func (c *PreparedStmtLRU) Len() int {
	if c == nil || c.items == nil {
		return 0
	}
	return len(c.items)
}
