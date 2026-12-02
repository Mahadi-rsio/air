package gateway

import "testing"

func TestHashRouteKeyUniformityAndDeterminism(t *testing.T) {
	// Determinism across lengths 0..64
	buf := make([]byte, 64)
	for i := range buf {
		buf[i] = byte('a' + (i % 26))
	}
	for n := 0; n <= 64; n++ {
		s := string(buf[:n])
		h1 := hashRouteKey(s)
		h2 := hashRouteKey(s)
		if h1 != h2 {
			t.Fatalf("non-deterministic hash for len=%d: %x != %x", n, h1, h2)
		}
	}
	// Distinct queries should spread across shards
	shards := make(map[uint64]int)
	queries := []string{
		"SELECT * FROM users WHERE id = 1",
		"SELECT * FROM users WHERE id = 2",
		"SELECT count(*) FROM orders",
		"SELECT a, b FROM items ORDER BY created_at DESC LIMIT 10",
		"INSERT INTO logs (msg) VALUES ('hello')",
		"UPDATE accounts SET balance = balance - 10 WHERE id = 42",
		"DELETE FROM sessions WHERE expired = true",
		"SELECT 1",
	}
	for _, q := range queries {
		shards[hashRouteKey(q)&(routeCacheShards-1)]++
	}
	if len(shards) < 4 {
		t.Fatalf("poor shard spread: only %d distinct shards for %d queries", len(shards), len(queries))
	}
}

func BenchmarkHashSQLString(b *testing.B) {
	q := "SELECT u.id, u.email, o.total FROM users u JOIN orders o ON o.user_id = u.id WHERE u.tenant_id = $1 ORDER BY o.created_at DESC LIMIT 50"
	b.Run("FNV1a_Go", func(b *testing.B) {
		b.SetBytes(int64(len(q)))
		var sink uint64
		for i := 0; i < b.N; i++ {
			sink ^= fnv1aString(q)
		}
		if sink == 0xdeadbeef {
			b.Fatal(sink)
		}
	})
	b.Run("CRC32Q_SSE42_ASM", func(b *testing.B) {
		b.SetBytes(int64(len(q)))
		var sink uint64
		for i := 0; i < b.N; i++ {
			sink ^= hashRouteKey(q)
		}
		if sink == 0xdeadbeef {
			b.Fatal(sink)
		}
	})
}
