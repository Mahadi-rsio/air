package gateway

import (
	"regexp"
	"strings"
)

var (
	rePrepareStmt = regexp.MustCompile(`(?is)^\s*PREPARE\s+([A-Za-z_][A-Za-z0-9_]*)\s*(\([^)]*\))?\s+AS\s+([\s\S]+?)\s*;?\s*$`)
	reDeallocStmt = regexp.MustCompile(`(?i)^\s*DEALLOCATE\s+(?:PREPARE\s+)?(ALL|[A-Za-z_][A-Za-z0-9_]*)\s*;?\s*$`)
	reExecuteStmt = regexp.MustCompile(`(?is)^(\s*EXECUTE\s+)([A-Za-z_][A-Za-z0-9_]*)(\s*(?:\([\s\S]*\))?\s*;?\s*)$`)
)

// IsSessionPinningSQL returns true if sql creates session-scoped state (LISTEN/UNLISTEN,
// TEMP TABLE, advisory locks, role/authorization changes, WITH HOLD cursors, or
// session-scoped set_config(..., false)) across any statement in the script.
func IsSessionPinningSQL(sql string) bool {
	if strings.TrimSpace(sql) == "" {
		return false
	}
	if !mayContainSessionPinningKeyword(sql) {
		return false
	}
	script := ParseSQLAST(sql)
	for _, st := range script.Statements {
		if st.SessionPinning {
			return true
		}
	}
	return false
}

// mayContainSessionPinningKeyword performs a zero-allocation case-insensitive substring
// scan for any token prefix that can trigger SessionPinning in ParseSQLAST.
func mayContainSessionPinningKeyword(sql string) bool {
	return containsFoldASCII(sql, "listen") ||
		containsFoldASCII(sql, "temp") ||
		containsFoldASCII(sql, "advisory") ||
		containsFoldASCII(sql, "role") ||
		containsFoldASCII(sql, "authorization") ||
		containsFoldASCII(sql, "hold") ||
		containsFoldASCII(sql, "set_config") ||
		containsFoldASCII(sql, "declare") ||
		containsFoldASCII(sql, "prepare") ||
		containsFoldASCII(sql, "discard") ||
		containsFoldASCII(sql, "reset") ||
		containsFoldASCII(sql, "load")
}

func containsFoldASCII(s, needleLower string) bool {
	n := len(needleLower)
	if n == 0 || len(s) < n {
		return false
	}
	first := needleLower[0]
	firstUpper := first - 32
	if first < 'a' || first > 'z' {
		firstUpper = first
	}
	limit := len(s) - n
	for i := 0; i <= limit; i++ {
		c := s[i]
		if c != first && c != firstUpper {
			continue
		}
		match := true
		for j := 1; j < n; j++ {
			sc := s[i+j]
			if sc >= 'A' && sc <= 'Z' {
				sc += 32
			}
			if sc != needleLower[j] {
				match = false
				break
			}
		}
		if match {
			return true
		}
	}
	return false
}

// isSetSmugglingSQL returns true if a multi-statement SQL string mixes SET/RESET with
// non-SET/non-transaction statements outside an explicit BEGIN/START block.
func isSetSmugglingSQL(sql string) bool {
	stmts := LexPostgreSQL(sql)
	if len(stmts) <= 1 {
		return false
	}
	firstNonEmpty := -1
	hasSetOrReset := false
	hasNonSetNonTx := false
	for idx, toks := range stmts {
		if len(toks) == 0 {
			continue
		}
		if firstNonEmpty == -1 {
			firstNonEmpty = idx
			if toks[0].Upper == "BEGIN" || toks[0].Upper == "START" {
				return false
			}
		}
		head := toks[0].Upper
		switch head {
		case "SET", "RESET":
			hasSetOrReset = true
		case "BEGIN", "START", "COMMIT", "END", "ROLLBACK", "ABORT":
		default:
			hasNonSetNonTx = true
		}
	}
	return hasSetOrReset && hasNonSetNonTx
}

// parseSetScopedAST parses a single-statement `SET [SESSION|LOCAL] <guc> (=|TO) <val>` using LexPostgreSQL.
func parseSetScopedAST(sql string) (key, val string, isLocal, ok bool) {
	stmts := LexPostgreSQL(sql)
	if len(stmts) != 1 || len(stmts[0]) < 4 {
		return "", "", false, false
	}
	toks := stmts[0]
	if toks[0].Kind != TokWord || toks[0].Upper != "SET" {
		return "", "", false, false
	}
	i := 1
	if i < len(toks) && toks[i].Kind == TokWord {
		if toks[i].Upper == "LOCAL" {
			isLocal = true
			i++
		} else if toks[i].Upper == "SESSION" {
			i++
		}
	}
	if i >= len(toks) || toks[i].Kind != TokWord {
		return "", "", false, false
	}
	// Reject SET ROLE / SET SESSION AUTHORIZATION / SET TRANSACTION / SET CONSTRAINTS / SET XML
	switch toks[i].Upper {
	case "ROLE", "TRANSACTION", "CONSTRAINTS", "XML":
		return "", "", false, false
	case "SESSION":
		if i+1 < len(toks) && toks[i+1].Upper == "AUTHORIZATION" {
			return "", "", false, false
		}
	}
	var keyB strings.Builder
	keyB.WriteString(toks[i].Raw)
	i++
	for i+1 < len(toks) && toks[i].Kind == TokPunct && toks[i].Raw == "." && toks[i+1].Kind == TokWord {
		keyB.WriteByte('.')
		keyB.WriteString(toks[i+1].Raw)
		i += 2
	}
	if i >= len(toks) || (toks[i].Raw != "=" && toks[i].Upper != "TO") {
		return "", "", false, false
	}
	i++
	if i >= len(toks) {
		return "", "", false, false
	}
	startPos := toks[i].Pos
	lastTok := toks[len(toks)-1]
	endPos := lastTok.Pos + len(lastTok.Raw)
	if startPos < 0 || endPos > len(sql) || startPos >= endPos {
		return "", "", false, false
	}
	val = strings.TrimSpace(sql[startPos:endPos])
	return keyB.String(), val, isLocal, true
}

// parseResetScopedAST parses a single-statement `RESET [SESSION|LOCAL] (<guc>|ALL)` using LexPostgreSQL.
func parseResetScopedAST(sql string) (key string, ok bool) {
	stmts := LexPostgreSQL(sql)
	if len(stmts) != 1 || len(stmts[0]) < 2 {
		return "", false
	}
	toks := stmts[0]
	if toks[0].Kind != TokWord || toks[0].Upper != "RESET" {
		return "", false
	}
	i := 1
	if i < len(toks) && toks[i].Kind == TokWord && (toks[i].Upper == "SESSION" || toks[i].Upper == "LOCAL") {
		i++
	}
	if i >= len(toks) || toks[i].Kind != TokWord {
		return "", false
	}
	var keyB strings.Builder
	keyB.WriteString(toks[i].Raw)
	i++
	for i+1 < len(toks) && toks[i].Kind == TokPunct && toks[i].Raw == "." && toks[i+1].Kind == TokWord {
		keyB.WriteByte('.')
		keyB.WriteString(toks[i+1].Raw)
		i += 2
	}
	if i != len(toks) {
		return "", false
	}
	return keyB.String(), true
}

// parseDiscardAST parses a single-statement `DISCARD (ALL|PLANS|SEQUENCES|TEMP|TEMPORARY)` using LexPostgreSQL.
func parseDiscardAST(sql string) (kind string, ok bool) {
	stmts := LexPostgreSQL(sql)
	if len(stmts) != 1 || len(stmts[0]) != 2 {
		return "", false
	}
	toks := stmts[0]
	if toks[0].Kind != TokWord || toks[0].Upper != "DISCARD" || toks[1].Kind != TokWord {
		return "", false
	}
	switch toks[1].Upper {
	case "ALL", "PLANS", "SEQUENCES", "TEMP", "TEMPORARY":
		return toks[1].Upper, true
	default:
		return "", false
	}
}
