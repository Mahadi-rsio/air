package gateway

import (
	"strings"
	"sync"
	"sync/atomic"
	"unicode"
)

type RouteTarget int

const (
	RouteTargetReadEngine RouteTarget = iota
	RouteTargetWriteEngine
)

type RouteReason int

const (
	RouteReasonReadOnlySelect RouteReason = iota
	RouteReasonReadOnlyUtility
	RouteReasonWriteDML
	RouteReasonWriteDDL
	RouteReasonModifyingCTE
	RouteReasonRowLocking
	RouteReasonSelectInto
	RouteReasonMutatingFunction
	RouteReasonTransactionWriteState
	RouteReasonSessionPinned
	RouteReasonReadEngineUnavailableFallback
	RouteReasonCausalLagFallback
	RouteReasonReadErrorFallback
	RouteReasonSystemCatalog
	RouteReasonCapabilityFallback
)

// QueryPlanHint carries lightweight, zero-RPC query-shape hints extracted
// during SQL classification for read-engine routing and observability.
type QueryPlanHint struct {
	ExplainQuery     bool
	ComplexJoinOrAgg bool
	HasOrderLimit    bool
	SimpleRead       bool
}

type RouteDecision struct {
	Target RouteTarget
	Reason RouteReason
}

type SessionRouteContext struct {
	InTransaction     bool
	TxHasWrites       bool
	SessionPinned     bool
	ReadEngineHealthy bool
	SessionWriteLSN   uint64
	ReadEngineLSN     uint64
}

type RoutingMetrics struct {
	ReadRouted          atomic.Uint64
	WriteRouted         atomic.Uint64
	ExplainRouted       atomic.Uint64
	FallbacksToWrite    atomic.Uint64
	CapabilityFallbacks atomic.Uint64
	ReadErrorsRetried   atomic.Uint64
}

// ReadFallbackRate returns the fraction of read-eligible queries that fell back to WriteEngine.
func (m *RoutingMetrics) ReadFallbackRate() float64 {
	if m == nil {
		return 0
	}
	read := m.ReadRouted.Load()
	fb := m.FallbacksToWrite.Load()
	total := read + fb
	if total == 0 {
		return 0
	}
	return float64(fb) / float64(total)
}

type tokKind int

const (
	tokWord tokKind = iota
	tokSymbol
)

type sqlToken struct {
	kind  tokKind
	upper string
}

func isIdentStart(c byte) bool {
	return (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || c == '_' || c == '$'
}

func isIdentChar(c byte) bool {
	return isIdentStart(c) || (c >= '0' && c <= '9')
}

func tokenizeStatements(sql string) [][]sqlToken {
	stmts := [][]sqlToken{{}}
	n := len(sql)
	i := 0

	for i < n {
		c := sql[i]

		if unicode.IsSpace(rune(c)) {
			i++
			continue
		}

		// Line comment -- ...
		if c == '-' && i+1 < n && sql[i+1] == '-' {
			i += 2
			for i < n && sql[i] != '\n' {
				i++
			}
			continue
		}

		// Block comment /* ... */ (supports nesting)
		if c == '/' && i+1 < n && sql[i+1] == '*' {
			i += 2
			depth := 1
			for i < n && depth > 0 {
				if sql[i] == '/' && i+1 < n && sql[i+1] == '*' {
					depth++
					i += 2
				} else if sql[i] == '*' && i+1 < n && sql[i+1] == '/' {
					depth--
					i += 2
				} else {
					i++
				}
			}
			continue
		}

		// PostgreSQL escape-string literal E'...' / e'...'
		if (c == 'E' || c == 'e') && i+1 < n && sql[i+1] == '\'' {
			i += 2
			for i < n {
				if sql[i] == '\\' && i+1 < n {
					i += 2
					continue
				}
				if sql[i] == '\'' {
					if i+1 < n && sql[i+1] == '\'' {
						i += 2
						continue
					}
					i++
					break
				}
				i++
			}
			stmts[len(stmts)-1] = append(stmts[len(stmts)-1], sqlToken{kind: tokSymbol, upper: "'"})
			continue
		}

		// Single-quoted string literal
		if c == '\'' {
			i++
			for i < n {
				if sql[i] == '\'' {
					if i+1 < n && sql[i+1] == '\'' {
						i += 2
						continue
					}
					i++
					break
				}
				i++
			}
			stmts[len(stmts)-1] = append(stmts[len(stmts)-1], sqlToken{kind: tokSymbol, upper: "'"})
			continue
		}

		// Double-quoted identifier
		if c == '"' {
			i++
			var ident strings.Builder
			for i < n {
				if sql[i] == '"' {
					if i+1 < n && sql[i+1] == '"' {
						ident.WriteByte('"')
						i += 2
						continue
					}
					i++
					break
				}
				ident.WriteByte(sql[i])
				i++
			}
			stmts[len(stmts)-1] = append(stmts[len(stmts)-1], sqlToken{kind: tokWord, upper: strings.ToUpper(ident.String())})
			continue
		}

		// Dollar-quoted string literal $tag$...$tag$
		if c == '$' {
			tagEnd := i + 1
			for tagEnd < n && ((sql[tagEnd] >= 'a' && sql[tagEnd] <= 'z') ||
				(sql[tagEnd] >= 'A' && sql[tagEnd] <= 'Z') ||
				(sql[tagEnd] >= '0' && sql[tagEnd] <= '9') ||
				sql[tagEnd] == '_') {
				tagEnd++
			}
			if tagEnd < n && sql[tagEnd] == '$' {
				tag := sql[i : tagEnd+1]
				if closeIdx := strings.Index(sql[tagEnd+1:], tag); closeIdx >= 0 {
					i = tagEnd + 1 + closeIdx + len(tag)
				} else {
					i = n
				}
				stmts[len(stmts)-1] = append(stmts[len(stmts)-1], sqlToken{kind: tokSymbol, upper: "$$"})
				continue
			}
		}

		if c == ';' {
			if len(stmts[len(stmts)-1]) > 0 {
				stmts = append(stmts, nil)
			}
			i++
			continue
		}

		if isIdentStart(c) {
			start := i
			i++
			for i < n && isIdentChar(sql[i]) {
				i++
			}
			stmts[len(stmts)-1] = append(stmts[len(stmts)-1], sqlToken{
				kind:  tokWord,
				upper: strings.ToUpper(sql[start:i]),
			})
			continue
		}

		stmts[len(stmts)-1] = append(stmts[len(stmts)-1], sqlToken{kind: tokSymbol, upper: string(c)})
		i++
	}

	if len(stmts) > 1 && len(stmts[len(stmts)-1]) == 0 {
		stmts = stmts[:len(stmts)-1]
	}
	return stmts
}

func isWriteKeyword(w string) bool {
	switch w {
	case "INSERT", "UPDATE", "DELETE", "MERGE":
		return true
	}
	return false
}

func isDDLOrWriteHead(w string) bool {
	if isWriteKeyword(w) {
		return true
	}
	switch w {
	case "CREATE", "ALTER", "DROP", "TRUNCATE", "GRANT", "REVOKE", "VACUUM",
		"ANALYZE", "CLUSTER", "REINDEX", "COMMENT", "REFRESH", "DO", "CALL",
		"LOCK", "CHECKPOINT", "IMPORT", "REASSIGN", "SECURITY", "NOTIFY",
		"LISTEN", "UNLISTEN":
		return true
	}
	return false
}

func isMutatingFunction(w string) bool {
	switch w {
	case "NEXTVAL", "SETVAL",
		"PG_ADVISORY_LOCK", "PG_ADVISORY_LOCK_SHARED",
		"PG_TRY_ADVISORY_LOCK", "PG_TRY_ADVISORY_LOCK_SHARED",
		"PG_ADVISORY_XACT_LOCK", "PG_ADVISORY_XACT_LOCK_SHARED",
		"PG_ADVISORY_UNLOCK", "PG_ADVISORY_UNLOCK_ALL",
		"LO_CREATE", "LO_IMPORT", "LO_UNLINK",
		"PG_RELOAD_CONF", "PG_ROTATE_LOGFILE",
		"PG_TERMINATE_BACKEND", "PG_CANCEL_BACKEND":
		return true
	}
	return false
}

func classifySingleStatement(toks []sqlToken) (RouteDecision, QueryPlanHint) {
	if len(toks) == 0 {
		return RouteDecision{RouteTargetReadEngine, RouteReasonReadOnlyUtility}, QueryPlanHint{}
	}

	head := toks[0].upper

	if isWriteKeyword(head) {
		return RouteDecision{RouteTargetWriteEngine, RouteReasonWriteDML}, QueryPlanHint{}
	}
	if isDDLOrWriteHead(head) {
		return RouteDecision{RouteTargetWriteEngine, RouteReasonWriteDDL}, QueryPlanHint{}
	}

	// COPY ... FROM -> WriteEngine; COPY (...) TO -> ReadEngine
	if head == "COPY" {
		parenDepth := 0
		for i := 1; i < len(toks); i++ {
			w := toks[i].upper
			switch w {
			case "(":
				parenDepth++
				continue
			case ")":
				if parenDepth > 0 {
					parenDepth--
				}
				continue
			}
			if parenDepth == 0 {
				if w == "FROM" {
					return RouteDecision{RouteTargetWriteEngine, RouteReasonWriteDML}, QueryPlanHint{}
				}
				if w == "TO" {
					return RouteDecision{RouteTargetReadEngine, RouteReasonReadOnlyUtility}, QueryPlanHint{}
				}
			} else {
				if isWriteKeyword(w) {
					return RouteDecision{RouteTargetWriteEngine, RouteReasonModifyingCTE}, QueryPlanHint{}
				}
				if isMutatingFunction(w) && i+1 < len(toks) && toks[i+1].upper == "(" {
					return RouteDecision{RouteTargetWriteEngine, RouteReasonMutatingFunction}, QueryPlanHint{}
				}
			}
		}
		return RouteDecision{RouteTargetWriteEngine, RouteReasonWriteDML}, QueryPlanHint{}
	}

	// Transaction boundaries must execute on WriteEngine so multi-statement
	// transactions remain atomic and post-commit LSNs are captured accurately.
	if head == "BEGIN" || head == "START" || head == "COMMIT" || head == "END" || head == "ROLLBACK" {
		return RouteDecision{RouteTargetWriteEngine, RouteReasonTransactionWriteState}, QueryPlanHint{}
	}

	// Session-mutating and session-utility statements must execute on WriteEngine
	// unless exact session semantics are implemented in ReadEngine.
	switch head {
	case "SHOW", "DISCARD", "DEALLOCATE", "SET", "RESET":
		return RouteDecision{RouteTargetWriteEngine, RouteReasonSessionPinned}, QueryPlanHint{}
	}

	var hint QueryPlanHint
	hint.ExplainQuery = head == "EXPLAIN"

	for i := 0; i < len(toks); i++ {
		w := toks[i].upper
		if i > 0 && isWriteKeyword(w) {
			return RouteDecision{RouteTargetWriteEngine, RouteReasonModifyingCTE}, QueryPlanHint{}
		}
		if w == "INTO" && head == "SELECT" {
			return RouteDecision{RouteTargetWriteEngine, RouteReasonSelectInto}, QueryPlanHint{}
		}
		if w == "FOR" && i+1 < len(toks) {
			next := toks[i+1].upper
			if next == "UPDATE" || next == "SHARE" || next == "NO" || next == "KEY" {
				return RouteDecision{RouteTargetWriteEngine, RouteReasonRowLocking}, QueryPlanHint{}
			}
		}
		if isMutatingFunction(w) && i+1 < len(toks) && toks[i+1].upper == "(" {
			return RouteDecision{RouteTargetWriteEngine, RouteReasonMutatingFunction}, QueryPlanHint{}
		}
		if isSystemCatalogToken(w) {
			return RouteDecision{RouteTargetWriteEngine, RouteReasonSystemCatalog}, QueryPlanHint{}
		}
		switch w {
		case "JOIN", "GROUP", "HAVING", "UNION", "INTERSECT", "EXCEPT":
			hint.ComplexJoinOrAgg = true
		case "ORDER", "LIMIT":
			hint.HasOrderLimit = true
		}
	}

	switch head {
	case "SELECT", "WITH", "VALUES", "TABLE", "EXPLAIN":
		hint.SimpleRead = !hint.ComplexJoinOrAgg && !hint.ExplainQuery
		return RouteDecision{RouteTargetReadEngine, RouteReasonReadOnlySelect}, hint
	}

	return RouteDecision{RouteTargetWriteEngine, RouteReasonWriteDDL}, QueryPlanHint{}
}

func isSystemCatalogToken(w string) bool {
	switch w {
	case "PG_CATALOG", "PG_CLASS", "PG_NAMESPACE", "PG_TABLES",
		"PG_ATTRIBUTE", "PG_TYPE", "PG_PROC", "PG_INDEX",
		"PG_STAT_ACTIVITY", "PG_GET_USERBYID", "PG_TABLE_IS_VISIBLE",
		"PG_DATABASE", "PG_ROLES", "PG_AUTHID", "PG_SETTINGS":
		return true
	}
	return false
}

const (
	routeCacheShards        = 16
	routeCacheShardMax      = 256
	routeCacheShardMaxBytes = 256 * 1024 // 256 KiB per shard = 4 MiB total cap
	routeCacheMaxSQLLen     = 4096
)

type cachedRouteResult struct {
	sql      string
	hash     uint64
	version  uint32
	decision RouteDecision
	hint     QueryPlanHint
}

type routeCacheShard struct {
	mu      sync.RWMutex
	entries map[string]cachedRouteResult
	ring    []string
	head    int
	bytes   int64
}

// RouteCacheStats captures lightweight, secret-free observability counters for
// the gateway SQL route classification cache.
type RouteCacheStats struct {
	Version    uint32
	Hits       uint64
	Misses     uint64
	Bypasses   uint64
	Evictions  uint64
	Collisions uint64
	Bytes      int64
}

type shardedRouteCache struct {
	engine     *hashEngine
	version    atomic.Uint32
	shards     [routeCacheShards]routeCacheShard
	hits       atomic.Uint64
	misses     atomic.Uint64
	bypasses   atomic.Uint64
	evictions  atomic.Uint64
	collisions atomic.Uint64
	totalBytes atomic.Int64
}

var defaultRouteCache = newShardedRouteCache(defaultHashEngine)

func newShardedRouteCache(eng *hashEngine) *shardedRouteCache {
	c := &shardedRouteCache{engine: eng}
	c.version.Store(RouteHashVersion)
	for i := range c.shards {
		c.shards[i].entries = make(map[string]cachedRouteResult, 64)
		c.shards[i].ring = make([]string, 0, 64)
	}
	return c
}

func fnv1aString(s string) uint64 {
	const (
		offset64 = 14695981039346656037
		prime64  = 1099511628211
	)
	var h uint64 = offset64
	for i := 0; i < len(s); i++ {
		h ^= uint64(s[i])
		h *= prime64
	}
	return h
}

func (c *shardedRouteCache) get(sql string) (RouteDecision, QueryPlanHint, bool) {
	if c == nil || c.engine == nil || len(sql) == 0 || len(sql) > routeCacheMaxSQLLen {
		if c != nil {
			c.bypasses.Add(1)
		}
		return RouteDecision{}, QueryPlanHint{}, false
	}
	hv, ok := c.engine.HashUntrustedSQL(sql)
	if !ok {
		c.bypasses.Add(1)
		return RouteDecision{}, QueryPlanHint{}, false
	}
	sh := &c.shards[hv&(routeCacheShards-1)]
	sh.mu.RLock()
	ent, exists := sh.entries[sql]
	sh.mu.RUnlock()
	if !exists {
		c.misses.Add(1)
		return RouteDecision{}, QueryPlanHint{}, false
	}
	// Defensive verification: exact original SQL match + active cache version.
	if ent.sql != sql || ent.version != c.version.Load() {
		c.collisions.Add(1)
		c.misses.Add(1)
		return RouteDecision{}, QueryPlanHint{}, false
	}
	c.hits.Add(1)
	return ent.decision, ent.hint, true
}

func (c *shardedRouteCache) put(sql string, d RouteDecision, h QueryPlanHint) {
	if c == nil || c.engine == nil || len(sql) == 0 || len(sql) > routeCacheMaxSQLLen {
		return
	}
	hv, ok := c.engine.HashUntrustedSQL(sql)
	if !ok {
		return
	}
	// Clone the SQL string so cached entries never pin an oversized caller buffer.
	cloned := strings.Clone(sql)
	ver := c.version.Load()
	entryBytes := int64(len(cloned))

	sh := &c.shards[hv&(routeCacheShards-1)]
	sh.mu.Lock()
	if existing, exists := sh.entries[cloned]; exists {
		if existing.version == ver && existing.hash != hv {
			c.collisions.Add(1)
		}
		sh.entries[cloned] = cachedRouteResult{
			sql:      existing.sql,
			hash:     hv,
			version:  ver,
			decision: d,
			hint:     h,
		}
		sh.mu.Unlock()
		return
	}
	// Bounded FIFO eviction by both entry count and shard byte budget.
	for (len(sh.entries) >= routeCacheShardMax || sh.bytes+entryBytes > routeCacheShardMaxBytes) && len(sh.entries) > 0 {
		if sh.head >= len(sh.ring) {
			// Compact ring if somehow exhausted
			clear(sh.entries)
			c.totalBytes.Add(-sh.bytes)
			sh.bytes = 0
			sh.ring = sh.ring[:0]
			sh.head = 0
			c.evictions.Add(1)
			break
		}
		oldKey := sh.ring[sh.head]
		sh.ring[sh.head] = ""
		sh.head++
		if _, present := sh.entries[oldKey]; present {
			delete(sh.entries, oldKey)
			oldLen := int64(len(oldKey))
			sh.bytes -= oldLen
			c.totalBytes.Add(-oldLen)
			c.evictions.Add(1)
		}
	}
	if sh.head > 0 && sh.head*2 >= len(sh.ring) {
		n := copy(sh.ring, sh.ring[sh.head:])
		for i := n; i < len(sh.ring); i++ {
			sh.ring[i] = ""
		}
		sh.ring = sh.ring[:n]
		sh.head = 0
	}
	sh.entries[cloned] = cachedRouteResult{
		sql:      cloned,
		hash:     hv,
		version:  ver,
		decision: d,
		hint:     h,
	}
	sh.ring = append(sh.ring, cloned)
	sh.bytes += entryBytes
	c.totalBytes.Add(entryBytes)
	sh.mu.Unlock()
}

// Invalidate bumps the route cache version and clears all cached entries safely.
func (c *shardedRouteCache) Invalidate() {
	if c == nil {
		return
	}
	c.version.Add(1)
	for i := range c.shards {
		sh := &c.shards[i]
		sh.mu.Lock()
		clear(sh.entries)
		c.totalBytes.Add(-sh.bytes)
		sh.bytes = 0
		sh.ring = sh.ring[:0]
		sh.head = 0
		sh.mu.Unlock()
	}
}

// Stats returns a point-in-time snapshot of route cache observability counters.
func (c *shardedRouteCache) Stats() RouteCacheStats {
	if c == nil {
		return RouteCacheStats{}
	}
	return RouteCacheStats{
		Version:    c.version.Load(),
		Hits:       c.hits.Load(),
		Misses:     c.misses.Load(),
		Bypasses:   c.bypasses.Load(),
		Evictions:  c.evictions.Load(),
		Collisions: c.collisions.Load(),
		Bytes:      c.totalBytes.Load(),
	}
}

// RouteCacheMetrics returns observability statistics for the default gateway route cache.
func RouteCacheMetrics() RouteCacheStats {
	return defaultRouteCache.Stats()
}

// InvalidateRouteCache clears the default gateway SQL route cache (e.g. after
// capability registry updates or hash backend rollback).
func InvalidateRouteCache() {
	defaultRouteCache.Invalidate()
}

// ClassifySQLWithHint classifies a SQL string using the AST parser and CapabilityRegistry
// and returns lightweight query-shape hints.
func ClassifySQLWithHint(sql string) (RouteDecision, QueryPlanHint) {
	return ClassifySQLWithRegistry(sql, DefaultCapabilityRegistry())
}

// ClassifySQLWithRegistry classifies a SQL string against the provided CapabilityRegistry.
func ClassifySQLWithRegistry(sql string, reg *CapabilityRegistry) (RouteDecision, QueryPlanHint) {
	if reg == nil {
		reg = DefaultCapabilityRegistry()
	}
	useCache := reg == defaultCapabilityRegistry && len(sql) > 0 && len(sql) <= routeCacheMaxSQLLen
	if useCache {
		if d, h, ok := defaultRouteCache.get(sql); ok {
			return d, h
		}
	} else {
		defaultRouteCache.bypasses.Add(1)
	}
	script := ParseSQLAST(sql)
	overall := RouteDecision{RouteTargetReadEngine, RouteReasonReadOnlySelect}
	var overallHint QueryPlanHint
	for _, stmt := range script.Statements {
		if stmt == nil || stmt.Kind == StmtEmpty {
			continue
		}
		d, h := classifySingleAST(stmt, reg)
		if d.Target == RouteTargetWriteEngine {
			if useCache {
				defaultRouteCache.put(sql, d, h)
			}
			return d, h
		}
		overall = d
		overallHint = h
	}
	if useCache {
		defaultRouteCache.put(sql, overall, overallHint)
	}
	return overall, overallHint
}

func classifySingleAST(ast *SQLStmtAST, reg *CapabilityRegistry) (RouteDecision, QueryPlanHint) {
	switch ast.Kind {
	case StmtEmpty:
		return RouteDecision{RouteTargetReadEngine, RouteReasonReadOnlyUtility}, QueryPlanHint{}
	case StmtInsert, StmtUpdate, StmtDelete, StmtMerge:
		return RouteDecision{RouteTargetWriteEngine, RouteReasonWriteDML}, QueryPlanHint{}
	case StmtDDL, StmtPrepare, StmtExecute, StmtOther:
		return RouteDecision{RouteTargetWriteEngine, RouteReasonWriteDDL}, QueryPlanHint{}
	case StmtTx:
		return RouteDecision{RouteTargetWriteEngine, RouteReasonTransactionWriteState}, QueryPlanHint{}
	case StmtShow, StmtDiscard, StmtDeallocate, StmtSet, StmtReset:
		return RouteDecision{RouteTargetWriteEngine, RouteReasonSessionPinned}, QueryPlanHint{}
	case StmtCopy:
		if ast.HasModCTE {
			return RouteDecision{RouteTargetWriteEngine, RouteReasonModifyingCTE}, QueryPlanHint{}
		}
		if ast.MutatingFunc != "" {
			return RouteDecision{RouteTargetWriteEngine, RouteReasonMutatingFunction}, QueryPlanHint{}
		}
		if ast.CopyToStdout {
			return RouteDecision{RouteTargetReadEngine, RouteReasonReadOnlyUtility}, QueryPlanHint{}
		}
		return RouteDecision{RouteTargetWriteEngine, RouteReasonWriteDML}, QueryPlanHint{}
	}

	if ast.HasModCTE {
		return RouteDecision{RouteTargetWriteEngine, RouteReasonModifyingCTE}, QueryPlanHint{}
	}
	if ast.HasSelectInto {
		return RouteDecision{RouteTargetWriteEngine, RouteReasonSelectInto}, QueryPlanHint{}
	}
	if ast.HasForLocking {
		return RouteDecision{RouteTargetWriteEngine, RouteReasonRowLocking}, QueryPlanHint{}
	}
	if ast.MutatingFunc != "" {
		return RouteDecision{RouteTargetWriteEngine, RouteReasonMutatingFunction}, QueryPlanHint{}
	}
	if ast.HasSysCatalog {
		return RouteDecision{RouteTargetWriteEngine, RouteReasonSystemCatalog}, QueryPlanHint{}
	}

	// Evaluate all AST features against CapabilityRegistry.
	// PARTIAL_SUPPORT, UNSUPPORTED, and UNKNOWN safely fall back to WriteEngine.
	if eval := reg.Evaluate(ast.Features); !eval.Support.IsReadEngineEligible() {
		return RouteDecision{RouteTargetWriteEngine, RouteReasonCapabilityFallback}, QueryPlanHint{}
	}

	var hint QueryPlanHint
	hint.ExplainQuery = ast.Kind == StmtExplain
	hint.ComplexJoinOrAgg = len(ast.Joins) > 0 || ast.HasGroupBy || ast.HasHaving ||
		len(ast.SetOps) > 0 || ast.HasWindowFunc || len(ast.CTEs) > 0
	hint.HasOrderLimit = ast.HasOrderBy || ast.HasLimit
	hint.SimpleRead = !hint.ComplexJoinOrAgg && !hint.ExplainQuery

	return RouteDecision{RouteTargetReadEngine, RouteReasonReadOnlySelect}, hint
}

// ClassifySQLForRouting classifies a SQL string (single or multi-statement) for ReadEngine vs WriteEngine routing.
func ClassifySQLForRouting(sql string) RouteDecision {
	d, _ := ClassifySQLWithHint(sql)
	return d
}

// RouteQuery decides the final route for a query given session transaction/pinning/LSN state.
func RouteQuery(sql string, ctx SessionRouteContext, metrics *RoutingMetrics) RouteDecision {
	d, hint := ClassifySQLWithHint(sql)
	if d.Target == RouteTargetReadEngine {
		if ctx.SessionPinned {
			d = RouteDecision{RouteTargetWriteEngine, RouteReasonSessionPinned}
		} else if ctx.InTransaction && ctx.TxHasWrites {
			d = RouteDecision{RouteTargetWriteEngine, RouteReasonTransactionWriteState}
		} else if !ctx.ReadEngineHealthy {
			d = RouteDecision{RouteTargetWriteEngine, RouteReasonReadEngineUnavailableFallback}
			if metrics != nil {
				metrics.FallbacksToWrite.Add(1)
			}
		} else if ctx.SessionWriteLSN > 0 && ctx.ReadEngineLSN < ctx.SessionWriteLSN {
			d = RouteDecision{RouteTargetWriteEngine, RouteReasonCausalLagFallback}
			if metrics != nil {
				metrics.FallbacksToWrite.Add(1)
			}
		}
	}

	if metrics != nil {
		if d.Target == RouteTargetReadEngine {
			metrics.ReadRouted.Add(1)
			if hint.ExplainQuery {
				metrics.ExplainRouted.Add(1)
			}
		} else {
			metrics.WriteRouted.Add(1)
			if d.Reason == RouteReasonCapabilityFallback {
				metrics.CapabilityFallbacks.Add(1)
			}
		}
	}
	return d
}

// RecordReadFallback records a fallback from ReadEngine to WriteEngine after a transient/read-only error.
func RecordReadFallback(metrics *RoutingMetrics) {
	if metrics != nil {
		metrics.FallbacksToWrite.Add(1)
		metrics.ReadErrorsRetried.Add(1)
	}
}

// WriteRequestClass categorizes incoming PostgreSQL requests for the Write Governor.
type WriteRequestClass uint8

const (
	WriteClassReadOnly WriteRequestClass = iota
	WriteClassSimpleAutocommit
	WriteClassExplicitTx
	WriteClassBulkCopy
	WriteClassDDLAdmin
	WriteClassExtended
	WriteClassUnknown
)

func (c WriteRequestClass) String() string {
	switch c {
	case WriteClassReadOnly:
		return "read_only"
	case WriteClassSimpleAutocommit:
		return "simple_autocommit"
	case WriteClassExplicitTx:
		return "explicit_tx"
	case WriteClassBulkCopy:
		return "bulk_copy"
	case WriteClassDDLAdmin:
		return "ddl_admin"
	case WriteClassExtended:
		return "extended"
	default:
		return "unknown"
	}
}

// NeedsWriteAdmission reports whether a request class must be admitted by the Write Governor.
// Unknown statements always require write admission (conservative fallback).
func (c WriteRequestClass) NeedsWriteAdmission() bool {
	return c != WriteClassReadOnly
}

func classifySingleWriteClass(toks []sqlToken) WriteRequestClass {
	if len(toks) == 0 {
		return WriteClassReadOnly
	}
	head := toks[0].upper
	switch head {
	case "SHOW":
		return WriteClassReadOnly
	case "BEGIN", "START", "COMMIT", "END", "ROLLBACK", "SAVEPOINT", "RELEASE", "ABORT":
		return WriteClassExplicitTx
	case "PREPARE":
		if len(toks) > 1 && toks[1].upper == "TRANSACTION" {
			return WriteClassExplicitTx
		}
		return WriteClassDDLAdmin
	}
	if head == "COPY" {
		d, _ := classifySingleStatement(toks)
		if d.Target == RouteTargetReadEngine {
			return WriteClassReadOnly
		}
		return WriteClassBulkCopy
	}
	if isWriteKeyword(head) {
		return WriteClassSimpleAutocommit
	}
	if isDDLOrWriteHead(head) {
		return WriteClassDDLAdmin
	}

	d, _ := classifySingleStatement(toks)
	if d.Target == RouteTargetReadEngine {
		return WriteClassReadOnly
	}
	switch d.Reason {
	case RouteReasonCapabilityFallback:
		return WriteClassReadOnly
	case RouteReasonModifyingCTE, RouteReasonRowLocking, RouteReasonSelectInto, RouteReasonMutatingFunction:
		return WriteClassSimpleAutocommit
	case RouteReasonTransactionWriteState:
		return WriteClassExplicitTx
	default:
		return WriteClassUnknown
	}
}

func mergeWriteClass(a, b WriteRequestClass) WriteRequestClass {
	rank := func(c WriteRequestClass) int {
		switch c {
		case WriteClassReadOnly:
			return 0
		case WriteClassSimpleAutocommit:
			return 1
		case WriteClassExtended:
			return 2
		case WriteClassDDLAdmin:
			return 3
		case WriteClassBulkCopy:
			return 4
		case WriteClassExplicitTx:
			return 5
		default: // WriteClassUnknown
			return 6
		}
	}
	if rank(b) > rank(a) {
		return b
	}
	return a
}

// ClassifyWriteRequest classifies a SQL string using the gateway's lexical tokenizer.
func ClassifyWriteRequest(sql string, inTx bool) WriteRequestClass {
	stmts := tokenizeStatements(sql)
	overall := WriteClassReadOnly
	hasNonEmpty := false
	for _, toks := range stmts {
		if len(toks) == 0 {
			continue
		}
		hasNonEmpty = true
		overall = mergeWriteClass(overall, classifySingleWriteClass(toks))
	}
	if !hasNonEmpty {
		return WriteClassReadOnly
	}
	if inTx && overall == WriteClassSimpleAutocommit {
		return WriteClassExplicitTx
	}
	return overall
}

// ClassifyExtendedWrite classifies an extended-query batch of SQL strings.
func ClassifyExtendedWrite(sqls []string, inTx bool) WriteRequestClass {
	if len(sqls) == 0 {
		return WriteClassUnknown
	}
	overall := WriteClassReadOnly
	for _, s := range sqls {
		overall = mergeWriteClass(overall, ClassifyWriteRequest(s, inTx))
	}
	if overall == WriteClassSimpleAutocommit {
		return WriteClassExtended
	}
	return overall
}
