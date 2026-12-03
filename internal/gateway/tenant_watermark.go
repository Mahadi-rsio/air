package gateway

import (
	"fmt"
	"strings"
	"sync"
)

const snapshotBehindErrorPrefix = "AIR_SNAPSHOT_BEHIND:"

// TenantWatermarkSnapshot is a point-in-time view of a tenant's read-after-write watermark state.
type TenantWatermarkSnapshot struct {
	Generation    string
	GenSeq        uint64
	Known         bool
	WatermarkLSN  uint64
	PendingWrites int64
	Uncertain     bool
}

type writeToken struct {
	genSeq uint64
	active bool
}

// tenantWatermarkTracker maintains the per-tenant committed WAL watermark scoped
// to the tenant's database generation. An empty/unknown watermark is never treated
// as caught up, concurrent writers cannot clear each other's pending state, and
// uncertain commit outcomes conservatively keep reads on the primary.
type tenantWatermarkTracker struct {
	mu            sync.Mutex
	generation    string
	genSeq        uint64
	known         bool
	watermarkLSN  uint64
	pendingWrites int64
	uncertain     bool
}

func newTenantWatermarkTracker(generation string) *tenantWatermarkTracker {
	return &tenantWatermarkTracker{
		generation: generation,
		genSeq:     1,
	}
}

func (t *tenantWatermarkTracker) Generation() string {
	t.mu.Lock()
	defer t.mu.Unlock()
	return t.generation
}

func (t *tenantWatermarkTracker) GenSeq() uint64 {
	t.mu.Lock()
	defer t.mu.Unlock()
	return t.genSeq
}

// SetGeneration updates the tenant's active database generation. If the generation
// changed, all prior watermark state is invalidated and marked unknown.
func (t *tenantWatermarkTracker) SetGeneration(gen string) {
	t.mu.Lock()
	defer t.mu.Unlock()
	if gen == t.generation {
		return
	}
	t.generation = gen
	t.genSeq++
	t.known = false
	t.watermarkLSN = 0
	t.pendingWrites = 0
	t.uncertain = false
}

// ResetUnknown invalidates the current watermark (e.g. on tenant wake, primary
// endpoint change, or fencing epoch bump) while preserving the generation string.
func (t *tenantWatermarkTracker) ResetUnknown() {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.genSeq++
	t.known = false
	t.watermarkLSN = 0
	t.pendingWrites = 0
	t.uncertain = false
}

// BeginWrite marks a write/commit as pending BEFORE it is forwarded to the primary.
func (t *tenantWatermarkTracker) BeginWrite() writeToken {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.pendingWrites++
	return writeToken{
		genSeq: t.genSeq,
		active: true,
	}
}

// CompleteCommit publishes an authoritative WAL position for a committed write
// and releases only this writer's pending token. It never clears another writer's
// pending state or an existing uncertain flag.
func (t *tenantWatermarkTracker) CompleteCommit(tok *writeToken, commitLSN uint64) {
	if tok == nil || !tok.active {
		return
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	tok.active = false
	if tok.genSeq != t.genSeq {
		return
	}
	if t.pendingWrites > 0 {
		t.pendingWrites--
	}
	if commitLSN == 0 {
		t.uncertain = true
		return
	}
	if commitLSN > t.watermarkLSN {
		t.watermarkLSN = commitLSN
	}
	t.known = true
}

// AbortWrite releases a writer's pending token when the write cleanly failed or
// rolled back without committing.
func (t *tenantWatermarkTracker) AbortWrite(tok *writeToken) {
	if tok == nil || !tok.active {
		return
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	tok.active = false
	if tok.genSeq != t.genSeq {
		return
	}
	if t.pendingWrites > 0 {
		t.pendingWrites--
	}
}

// MarkUncertain records an uncertain commit outcome (e.g. client disconnect or
// backend I/O failure while a write/commit was in flight). Reads stay on primary
// until the generation resets.
func (t *tenantWatermarkTracker) MarkUncertain(tok *writeToken) {
	t.mu.Lock()
	defer t.mu.Unlock()
	if tok != nil && tok.active {
		tok.active = false
		if tok.genSeq != t.genSeq {
			return
		}
		if t.pendingWrites > 0 {
			t.pendingWrites--
		}
		t.uncertain = true
		return
	}
	if tok == nil {
		t.uncertain = true
	}
}

// ObservePrimaryBaseline seeds an initial known watermark from the primary's
// pg_current_wal_lsn() after a Gateway restart, tenant wake, or generation change.
func (t *tenantWatermarkTracker) ObservePrimaryBaseline(genSeq uint64, primaryLSN uint64) {
	if primaryLSN == 0 {
		return
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	if genSeq != t.genSeq || t.uncertain {
		return
	}
	if primaryLSN > t.watermarkLSN {
		t.watermarkLSN = primaryLSN
	}
	t.known = true
}

func (t *tenantWatermarkTracker) IsKnown() bool {
	t.mu.Lock()
	defer t.mu.Unlock()
	return t.known
}

func (t *tenantWatermarkTracker) IsUncertain() bool {
	t.mu.Lock()
	defer t.mu.Unlock()
	return t.uncertain
}

// ReadRequirement returns the required (generation, minLSN) if and only if the
// Read Engine may be attempted. When ok is false, the read must route to primary.
func (t *tenantWatermarkTracker) ReadRequirement() (generation string, minLSN uint64, ok bool) {
	t.mu.Lock()
	defer t.mu.Unlock()
	if !t.known || t.uncertain || t.pendingWrites > 0 || t.watermarkLSN == 0 {
		return t.generation, 0, false
	}
	return t.generation, t.watermarkLSN, true
}

func (t *tenantWatermarkTracker) Snapshot() TenantWatermarkSnapshot {
	t.mu.Lock()
	defer t.mu.Unlock()
	return TenantWatermarkSnapshot{
		Generation:    t.generation,
		GenSeq:        t.genSeq,
		Known:         t.known,
		WatermarkLSN:  t.watermarkLSN,
		PendingWrites: t.pendingWrites,
		Uncertain:     t.uncertain,
	}
}

func isBeginStatement(toks []sqlToken) bool {
	if len(toks) == 0 {
		return false
	}
	return toks[0].upper == "BEGIN" || toks[0].upper == "START"
}

func isCommitStatement(toks []sqlToken) bool {
	if len(toks) == 0 {
		return false
	}
	switch toks[0].upper {
	case "COMMIT", "END":
		return true
	case "PREPARE":
		return len(toks) > 1 && toks[1].upper == "TRANSACTION"
	}
	return false
}

func isRollbackStatement(toks []sqlToken) bool {
	if len(toks) == 0 {
		return false
	}
	if toks[0].upper == "ABORT" {
		return true
	}
	if toks[0].upper == "ROLLBACK" {
		// ROLLBACK TO [SAVEPOINT] sp does not terminate the enclosing transaction.
		for i := 1; i < len(toks); i++ {
			if toks[i].upper == "TO" {
				return false
			}
			if toks[i].upper == "TRANSACTION" || toks[i].upper == "WORK" || toks[i].upper == "AND" {
				continue
			}
		}
		return true
	}
	return false
}

func statementMutatesState(toks []sqlToken, clientStmts map[string]PreparedDef) bool {
	if len(toks) == 0 {
		return false
	}
	head := toks[0].upper
	if isBeginStatement(toks) || isCommitStatement(toks) || isRollbackStatement(toks) {
		return false
	}
	switch head {
	case "SHOW", "SET", "RESET", "DISCARD", "DEALLOCATE", "SAVEPOINT", "RELEASE":
		return false
	case "PREPARE":
		return false
	case "EXECUTE":
		if len(toks) > 1 && clientStmts != nil {
			// Match client prepared statement case-insensitively if needed.
			cname := toks[1].upper
			for k, def := range clientStmts {
				if strings.EqualFold(k, cname) {
					d := ClassifySQLForRouting(def.Query)
					return d.Target == RouteTargetWriteEngine &&
						d.Reason != RouteReasonSystemCatalog
				}
			}
		}
		return true
	}
	var sb strings.Builder
	for i, tk := range toks {
		if i > 0 {
			sb.WriteByte(' ')
		}
		sb.WriteString(tk.upper)
	}
	d := ClassifySQLForRouting(sb.String())
	if d.Target == RouteTargetReadEngine {
		return false
	}
	if d.Reason == RouteReasonSystemCatalog {
		return false
	}
	return true
}

// analyzeSimpleSQLForRAW analyzes a Simple Query SQL string to determine whether
// forwarding it may commit a write (requiring BeginWrite before forwarding) and
// whether the session's open transaction will have uncommitted writes afterward.
func analyzeSimpleSQLForRAW(sql string, inTx bool, txHasWrites bool, clientStmts map[string]PreparedDef) (mayCommitWrite bool, nextTxHasWrites bool) {
	stmts := tokenizeStatements(sql)
	curInTx := inTx
	curTxWrites := txHasWrites
	for _, toks := range stmts {
		if len(toks) == 0 {
			continue
		}
		if isBeginStatement(toks) {
			curInTx = true
			continue
		}
		if isRollbackStatement(toks) {
			curInTx = false
			curTxWrites = false
			continue
		}
		if isCommitStatement(toks) {
			if curTxWrites {
				mayCommitWrite = true
			}
			curInTx = false
			curTxWrites = false
			continue
		}
		if statementMutatesState(toks, clientStmts) {
			if curInTx {
				curTxWrites = true
			} else {
				mayCommitWrite = true
			}
		}
	}
	return mayCommitWrite, curTxWrites
}

// analyzeExtendedSQLsForRAW analyzes the executed SQL statements in an extended
// query batch terminated by Sync ('S') or Flush ('H').
func analyzeExtendedSQLsForRAW(sqls []string, terminatorType byte, inTx bool, txHasWrites bool, implicitTxHasWrites bool) (mayCommitWrite bool, nextTxHasWrites bool, nextImplicitTxHasWrites bool) {
	curInTx := inTx
	curTxWrites := txHasWrites
	curImplicitWrites := implicitTxHasWrites

	for _, sql := range sqls {
		stmts := tokenizeStatements(sql)
		for _, toks := range stmts {
			if len(toks) == 0 {
				continue
			}
			if isBeginStatement(toks) {
				curInTx = true
				continue
			}
			if isRollbackStatement(toks) {
				curInTx = false
				curTxWrites = false
				curImplicitWrites = false
				continue
			}
			if isCommitStatement(toks) {
				if curTxWrites || curImplicitWrites {
					mayCommitWrite = true
				}
				curInTx = false
				curTxWrites = false
				curImplicitWrites = false
				continue
			}
			if statementMutatesState(toks, nil) {
				if curInTx {
					curTxWrites = true
				} else if terminatorType == 'S' {
					mayCommitWrite = true
				} else {
					// Flush ('H') without Sync runs in an implicit PG transaction
					// that commits when the subsequent Sync ('S') arrives.
					curImplicitWrites = true
				}
			}
		}
	}

	if terminatorType == 'S' && curImplicitWrites {
		mayCommitWrite = true
		curImplicitWrites = false
	}

	return mayCommitWrite, curTxWrites, curImplicitWrites
}

func formatPGLSN(lsn uint64) string {
	return fmt.Sprintf("%X/%08X", lsn>>32, lsn&0xffffffff)
}

func formatReadWatermark(gen string, minLSN uint64) string {
	if minLSN == 0 && gen == "" {
		return ""
	}
	if minLSN == 0 {
		return gen + "@0"
	}
	return gen + "@" + formatPGLSN(minLSN)
}

func escapeSQLSingleQuote(s string) string {
	return strings.ReplaceAll(s, "'", "''")
}

// isSnapshotBehindError checks whether a PostgreSQL ErrorResponse body carries
// the Read Engine's AIR_SNAPSHOT_BEHIND rejection prefix.
func isSnapshotBehindError(errBody []byte) bool {
	i := 0
	for i < len(errBody) {
		fieldType := errBody[i]
		i++
		if fieldType == 0 {
			break
		}
		start := i
		for i < len(errBody) && errBody[i] != 0 {
			i++
		}
		if fieldType == 'M' {
			msg := string(errBody[start:i])
			if strings.HasPrefix(msg, snapshotBehindErrorPrefix) {
				return true
			}
		}
		if i < len(errBody) {
			i++ // skip NUL terminator
		}
	}
	return false
}

// isQueryCanceledError checks whether a PostgreSQL ErrorResponse body carries
// SQLSTATE 57014 (query_canceled).
func isQueryCanceledError(errBody []byte) bool {
	i := 0
	for i < len(errBody) {
		fieldType := errBody[i]
		i++
		if fieldType == 0 {
			break
		}
		start := i
		for i < len(errBody) && errBody[i] != 0 {
			i++
		}
		if fieldType == 'C' && string(errBody[start:i]) == "57014" {
			return true
		}
		if i < len(errBody) {
			i++ // skip NUL terminator
		}
	}
	return false
}

func parseCommandCompleteTag(body []byte) string {
	off := 0
	return strings.TrimSpace(ReadCStr(body, &off))
}

func isCommitCommandTag(tag string) bool {
	upper := strings.ToUpper(tag)
	return upper == "COMMIT" || upper == "PREPARE TRANSACTION"
}

func isRollbackCommandTag(tag string) bool {
	upper := strings.ToUpper(tag)
	return upper == "ROLLBACK" || upper == "ABORT"
}
