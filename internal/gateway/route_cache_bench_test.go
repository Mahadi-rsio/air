package gateway

import (
	"fmt"
	"sync"
	"testing"
)

func TestRouteCache_ConsistencyAndConcurrency(t *testing.T) {
	queries := []string{
		"SELECT id, name, email FROM users WHERE id = $1",
		"SELECT u.id, COUNT(o.id) FROM users u JOIN orders o ON u.id = o.user_id GROUP BY u.id ORDER BY 2 DESC LIMIT 10",
		"WITH recent AS (SELECT * FROM events WHERE created_at > $1) SELECT * FROM recent LIMIT 50",
		"INSERT INTO users(name) VALUES($1) RETURNING id",
		"UPDATE users SET active = false WHERE id = $1",
		"DELETE FROM sessions WHERE expires_at < $1",
		"CREATE TABLE t_new (id INT PRIMARY KEY)",
		"SELECT * FROM pg_catalog.pg_class",
		"SELECT id FROM accounts WHERE id = $1 FOR UPDATE",
		"BEGIN",
		"SET search_path TO public",
		"EXPLAIN SELECT id FROM users WHERE id = $1",
	}

	freshReg := NewDefaultCapabilityRegistry()

	// Verify exact match between cached default registry and fresh uncached registry.
	for _, q := range queries {
		dCached1, hCached1 := ClassifySQLWithHint(q)
		dCached2, hCached2 := ClassifySQLWithHint(q)
		dUncached, hUncached := ClassifySQLWithRegistry(q, freshReg)

		if dCached1 != dUncached || hCached1 != hUncached {
			t.Fatalf("mismatch on first call for %q: cached=(%+v,%+v) uncached=(%+v,%+v)", q, dCached1, hCached1, dUncached, hUncached)
		}
		if dCached2 != dUncached || hCached2 != hUncached {
			t.Fatalf("mismatch on second (cached) call for %q: cached=(%+v,%+v) uncached=(%+v,%+v)", q, dCached2, hCached2, dUncached, hUncached)
		}
	}

	// Verify concurrent safety under high goroutine contention and shard eviction.
	var wg sync.WaitGroup
	for g := 0; g < 8; g++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			for i := 0; i < 400; i++ {
				q := queries[(id+i)%len(queries)]
				d, _ := ClassifySQLWithHint(q)
				expected, _ := ClassifySQLWithRegistry(q, freshReg)
				if d != expected {
					t.Errorf("concurrent mismatch for %q: got %+v want %+v", q, d, expected)
					return
				}
				// Also exercise unique queries to trigger shard eviction paths safely.
				uniqueQ := fmt.Sprintf("SELECT id, name FROM users WHERE id = %d", id*1000+i)
				du, _ := ClassifySQLWithHint(uniqueQ)
				if du.Target != RouteTargetReadEngine {
					t.Errorf("expected ReadEngine for %q, got %+v", uniqueQ, du)
					return
				}
			}
		}(g)
	}
	wg.Wait()
}

func BenchmarkGatewayClassifySQL_Uncached(b *testing.B) {
	freshReg := NewDefaultCapabilityRegistry()
	sql := "SELECT u.id, u.name, COUNT(o.id) FROM users u LEFT JOIN orders o ON u.id = o.user_id WHERE u.tenant_id = $1 GROUP BY u.id, u.name ORDER BY u.id LIMIT 25"
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		d, _ := ClassifySQLWithRegistry(sql, freshReg)
		if d.Target != RouteTargetReadEngine {
			b.Fatalf("unexpected target: %+v", d)
		}
	}
}

func BenchmarkGatewayClassifySQL_Cached(b *testing.B) {
	sql := "SELECT u.id, u.name, COUNT(o.id) FROM users u LEFT JOIN orders o ON u.id = o.user_id WHERE u.tenant_id = $1 GROUP BY u.id, u.name ORDER BY u.id LIMIT 25"
	_, _ = ClassifySQLWithHint(sql)
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		d, _ := ClassifySQLWithHint(sql)
		if d.Target != RouteTargetReadEngine {
			b.Fatalf("unexpected target: %+v", d)
		}
	}
}

func BenchmarkGatewayRouteQuery_Parallel(b *testing.B) {
	queries := []string{
		"SELECT id, name FROM users WHERE id = $1",
		"SELECT u.id, COUNT(o.id) FROM users u JOIN orders o ON u.id = o.user_id GROUP BY u.id LIMIT 20",
		"INSERT INTO events(kind, payload) VALUES($1, $2)",
		"SELECT id, val FROM metrics WHERE ts >= $1 ORDER BY ts DESC LIMIT 100",
	}
	ctx := SessionRouteContext{ReadEngineHealthy: true}
	var metrics RoutingMetrics
	b.ReportAllocs()
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		i := 0
		for pb.Next() {
			_ = RouteQuery(queries[i&3], ctx, &metrics)
			i++
		}
	})
}
