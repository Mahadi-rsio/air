package gateway

import (
	"container/list"
	"net"
	"strings"
	"sync"
	"time"
)

type ipBucketEntry struct {
	ip       string
	tokens   float64
	lastSeen time.Time
	elem     *list.Element
}

// IPTokenBucketLimiter enforces a bounded per-IP token bucket rate limit with
// LRU + TTL eviction so arbitrary source IPs cannot exhaust gateway memory.
type IPTokenBucketLimiter struct {
	ratePerSec float64
	burst      float64
	maxEntries int
	ttl        time.Duration

	mu      sync.Mutex
	entries map[string]*ipBucketEntry
	lru     *list.List // front = most recently used
}

// NewIPTokenBucketLimiter constructs a bounded per-IP token bucket limiter.
// If ratePerSec <= 0 or burst <= 0, Allow always returns true.
func NewIPTokenBucketLimiter(ratePerSec float64, burst int, maxEntries int) *IPTokenBucketLimiter {
	if maxEntries <= 0 {
		maxEntries = 16384
	}
	return &IPTokenBucketLimiter{
		ratePerSec: ratePerSec,
		burst:      float64(burst),
		maxEntries: maxEntries,
		ttl:        5 * time.Minute,
		entries:    make(map[string]*ipBucketEntry),
		lru:        list.New(),
	}
}

func extractRemoteIP(remoteAddr string) string {
	s := strings.TrimSpace(remoteAddr)
	if s == "" {
		return "unknown"
	}
	if host, _, err := net.SplitHostPort(s); err == nil && host != "" {
		return host
	}
	return s
}

// Allow checks and consumes 1 token for remoteAddr.
func (l *IPTokenBucketLimiter) Allow(remoteAddr string) bool {
	return l.AllowAt(remoteAddr, time.Now())
}

// AllowAt checks and consumes 1 token for remoteAddr at the given timestamp (useful for deterministic tests).
func (l *IPTokenBucketLimiter) AllowAt(remoteAddr string, now time.Time) bool {
	if l == nil || l.ratePerSec <= 0 || l.burst <= 0 {
		return true
	}
	ip := extractRemoteIP(remoteAddr)

	l.mu.Lock()
	defer l.mu.Unlock()

	if l.ttl > 0 {
		for l.lru.Len() > 0 {
			back := l.lru.Back()
			if back == nil {
				break
			}
			ent := back.Value.(*ipBucketEntry)
			if now.Sub(ent.lastSeen) < l.ttl {
				break
			}
			l.lru.Remove(back)
			delete(l.entries, ent.ip)
		}
	}

	ent, ok := l.entries[ip]
	if !ok {
		for len(l.entries) >= l.maxEntries && l.lru.Len() > 0 {
			back := l.lru.Back()
			if back == nil {
				break
			}
			evicted := back.Value.(*ipBucketEntry)
			l.lru.Remove(back)
			delete(l.entries, evicted.ip)
		}
		ent = &ipBucketEntry{
			ip:       ip,
			tokens:   l.burst,
			lastSeen: now,
		}
		ent.elem = l.lru.PushFront(ent)
		l.entries[ip] = ent
	} else {
		elapsed := now.Sub(ent.lastSeen).Seconds()
		if elapsed > 0 {
			ent.tokens += elapsed * l.ratePerSec
			if ent.tokens > l.burst {
				ent.tokens = l.burst
			}
		}
		ent.lastSeen = now
		l.lru.MoveToFront(ent.elem)
	}

	if ent.tokens < 1.0 {
		return false
	}
	ent.tokens -= 1.0
	return true
}

// TrackedIPs returns the number of currently tracked IPs (for testing/observability).
func (l *IPTokenBucketLimiter) TrackedIPs() int {
	if l == nil {
		return 0
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	return len(l.entries)
}
