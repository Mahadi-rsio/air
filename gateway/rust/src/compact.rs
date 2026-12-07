#![allow(dead_code)]

use parking_lot::RwLock;
use std::collections::HashMap;
use std::sync::Arc;

/// Interns tenant_id strings to compact 4-byte `u32` IDs so idle client sessions
/// never hold per-connection heap-allocated `String` clones.
pub struct TenantInterner {
    inner: RwLock<(HashMap<String, u32>, Vec<Arc<str>>)>,
}

impl TenantInterner {
    pub fn new() -> Self {
        Self {
            inner: RwLock::new((HashMap::with_capacity(1024), Vec::with_capacity(1024))),
        }
    }

    pub fn intern(&self, tid: &str) -> u32 {
        {
            let r = self.inner.read();
            if let Some(&id) = r.0.get(tid) {
                return id;
            }
        }
        let mut w = self.inner.write();
        if let Some(&id) = w.0.get(tid) {
            return id;
        }
        let id = w.1.len() as u32;
        let arc_s: Arc<str> = Arc::from(tid);
        w.0.insert(tid.to_string(), id);
        w.1.push(arc_s);
        id
    }

    pub fn resolve(&self, id: u32) -> Arc<str> {
        let r = self.inner.read();
        r.1[id as usize].clone()
    }
}
