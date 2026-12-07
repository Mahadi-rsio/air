use std::sync::atomic::{AtomicU64, Ordering};

#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub enum RouteTarget {
    ReadEngine,
    WriteEngine,
}

#[derive(Default)]
pub struct RoutingMetrics {
    pub read_routed: AtomicU64,
    pub write_routed: AtomicU64,
    pub fallbacks_to_write: AtomicU64,
    pub read_errors_retried: AtomicU64,
}

#[derive(Copy, Clone, Debug, Default)]
pub struct SessionRouteContext {
    pub in_transaction: bool,
    pub tx_has_writes: bool,
    pub session_pinned: bool,
    pub read_engine_healthy: bool,
    pub session_write_lsn: u64,
    pub read_engine_lsn: u64,
}

/// Classifies a SQL statement for read-engine vs primary write-engine routing.
/// Returns true when the SQL is strictly read-only and safe for the Read Engine.
pub fn is_read_only_sql(sql: &str) -> bool {
    let trimmed = sql.trim();
    if trimmed.is_empty() {
        return false;
    }
    let upper = trimmed.to_ascii_uppercase();

    // Reject multi-statement batches or modifying CTEs / row-locking / SELECT INTO
    if upper.contains(';') {
        let non_empty: Vec<&str> = upper
            .split(';')
            .map(|s| s.trim())
            .filter(|s| !s.is_empty())
            .collect();
        if non_empty.len() > 1 {
            return false;
        }
    }

    let first_word = upper.split_whitespace().next().unwrap_or("");
    let is_read_verb = matches!(first_word, "SELECT" | "SHOW" | "EXPLAIN" | "VALUES" | "WITH");
    if !is_read_verb {
        return false;
    }

    // Disallow system catalog / pg_temp / locking / mutating patterns on read engine
    const WRITE_OR_UNSAFE_KEYWORDS: &[&str] = &[
        "INSERT",
        "UPDATE",
        "DELETE",
        "MERGE",
        "CREATE",
        "ALTER",
        "DROP",
        "TRUNCATE",
        "GRANT",
        "REVOKE",
        "COPY",
        "VACUUM",
        "ANALYZE",
        "LOCK",
        "FOR UPDATE",
        "FOR SHARE",
        "FOR NO KEY UPDATE",
        "FOR KEY SHARE",
        "INTO ",
        "NEXTVAL(",
        "SETVAL(",
        "PG_ADVISORY",
        "PG_CATALOG",
        "INFORMATION_SCHEMA",
    ];
    for kw in WRITE_OR_UNSAFE_KEYWORDS {
        if upper.contains(kw) {
            return false;
        }
    }
    true
}

pub fn decide_route(sql: &str, ctx: &SessionRouteContext, metrics: &RoutingMetrics) -> RouteTarget {
    if ctx.session_pinned || ctx.tx_has_writes || !ctx.read_engine_healthy {
        metrics.write_routed.fetch_add(1, Ordering::Relaxed);
        return RouteTarget::WriteEngine;
    }
    if !is_read_only_sql(sql) {
        metrics.write_routed.fetch_add(1, Ordering::Relaxed);
        return RouteTarget::WriteEngine;
    }
    if ctx.session_write_lsn > 0 && ctx.read_engine_lsn < ctx.session_write_lsn {
        metrics.fallbacks_to_write.fetch_add(1, Ordering::Relaxed);
        metrics.write_routed.fetch_add(1, Ordering::Relaxed);
        return RouteTarget::WriteEngine;
    }
    metrics.read_routed.fetch_add(1, Ordering::Relaxed);
    RouteTarget::ReadEngine
}
