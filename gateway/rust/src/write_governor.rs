use parking_lot::Mutex;
use std::collections::{HashMap, VecDeque};
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::oneshot;

pub struct BufferBudget {
    max_global: usize,
    used_global: AtomicUsize,
}

impl BufferBudget {
    pub fn new(max_global: usize) -> Self {
        Self {
            max_global: max_global.max(64 * 1024),
            used_global: AtomicUsize::new(0),
        }
    }

    pub fn try_reserve(&self, bytes: usize) -> bool {
        loop {
            let cur = self.used_global.load(Ordering::Relaxed);
            if cur.saturating_add(bytes) > self.max_global {
                return false;
            }
            if self
                .used_global
                .compare_exchange(cur, cur + bytes, Ordering::AcqRel, Ordering::Relaxed)
                .is_ok()
            {
                return true;
            }
        }
    }

    pub fn release(&self, bytes: usize) {
        self.used_global.fetch_sub(bytes, Ordering::AcqRel);
    }

    pub fn used(&self) -> usize {
        self.used_global.load(Ordering::Relaxed)
    }
}

struct Waiter {
    tx: oneshot::Sender<Result<(), String>>,
}

struct TenantQueue {
    in_flight: usize,
    max_writes: usize,
    queue: VecDeque<Waiter>,
}

struct GovernorInner {
    active_global: usize,
    max_global: usize,
    default_per_tenant: usize,
    max_queue_total: usize,
    queued_total: usize,
    tenants: HashMap<String, TenantQueue>,
    rr_ring: VecDeque<String>,
}

pub struct WriteGovernor {
    enabled: AtomicBool,
    queue_timeout: Duration,
    inner: Mutex<GovernorInner>,
    pub total_enqueued: AtomicU64,
    pub total_rejected: AtomicU64,
    pub total_timeouts: AtomicU64,
    pub total_wait_us: AtomicU64,
}

pub struct WritePermit {
    gov: Arc<WriteGovernor>,
    tenant_id: String,
    released: bool,
}

impl Drop for WritePermit {
    fn drop(&mut self) {
        if !self.released {
            self.gov.release_slot(&self.tenant_id);
        }
    }
}

impl WriteGovernor {
    pub fn new(
        enabled: bool,
        max_global: usize,
        max_per_tenant: usize,
        max_queue: usize,
        queue_timeout_ms: u64,
    ) -> Arc<Self> {
        Arc::new(Self {
            enabled: AtomicBool::new(enabled),
            queue_timeout: Duration::from_millis(queue_timeout_ms.max(100)),
            inner: Mutex::new(GovernorInner {
                active_global: 0,
                max_global: max_global.max(1),
                default_per_tenant: max_per_tenant.max(1),
                max_queue_total: max_queue.max(1),
                queued_total: 0,
                tenants: HashMap::with_capacity(1024),
                rr_ring: VecDeque::with_capacity(256),
            }),
            total_enqueued: AtomicU64::new(0),
            total_rejected: AtomicU64::new(0),
            total_timeouts: AtomicU64::new(0),
            total_wait_us: AtomicU64::new(0),
        })
    }

    pub fn set_tenant_limit(&self, tid: &str, max_writes: usize) {
        let mut g = self.inner.lock();
        let default_pt = g.default_per_tenant;
        let t = g.tenants.entry(tid.to_string()).or_insert_with(|| TenantQueue {
            in_flight: 0,
            max_writes: default_pt,
            queue: VecDeque::new(),
        });
        t.max_writes = max_writes.max(1);
    }

    pub async fn acquire(self: &Arc<Self>, tid: &str) -> Result<Option<WritePermit>, String> {
        if !self.enabled.load(Ordering::Relaxed) {
            return Ok(None);
        }

        let rx = {
            let mut g = self.inner.lock();
            let default_pt = g.default_per_tenant;
            let can_run_now = {
                let t = g.tenants.get(tid);
                let t_inflight = t.map(|x| x.in_flight).unwrap_or(0);
                let t_limit = t.map(|x| x.max_writes).unwrap_or(default_pt);
                let t_queued = t.map(|x| !x.queue.is_empty()).unwrap_or(false);
                g.active_global < g.max_global && t_inflight < t_limit && !t_queued
            };

            if can_run_now {
                g.active_global += 1;
                let t = g.tenants.entry(tid.to_string()).or_insert_with(|| TenantQueue {
                    in_flight: 0,
                    max_writes: default_pt,
                    queue: VecDeque::new(),
                });
                t.in_flight += 1;
                return Ok(Some(WritePermit {
                    gov: self.clone(),
                    tenant_id: tid.to_string(),
                    released: false,
                }));
            }

            if g.queued_total >= g.max_queue_total {
                self.total_rejected.fetch_add(1, Ordering::Relaxed);
                return Err("write queue saturated".into());
            }

            let (tx, rx) = oneshot::channel();
            let t = g.tenants.entry(tid.to_string()).or_insert_with(|| TenantQueue {
                in_flight: 0,
                max_writes: default_pt,
                queue: VecDeque::new(),
            });
            let was_empty = t.queue.is_empty();
            t.queue.push_back(Waiter { tx });
            if was_empty {
                g.rr_ring.push_back(tid.to_string());
            }
            g.queued_total += 1;
            self.total_enqueued.fetch_add(1, Ordering::Relaxed);
            rx
        };

        let wait_start = std::time::Instant::now();
        match tokio::time::timeout(self.queue_timeout, rx).await {
            Ok(Ok(Ok(()))) => {
                self.total_wait_us
                    .fetch_add(wait_start.elapsed().as_micros() as u64, Ordering::Relaxed);
                Ok(Some(WritePermit {
                    gov: self.clone(),
                    tenant_id: tid.to_string(),
                    released: false,
                }))
            }
            Ok(Ok(Err(e))) => Err(e),
            _ => {
                self.total_timeouts.fetch_add(1, Ordering::Relaxed);
                Err("write queue timeout".into())
            }
        }
    }

    fn release_slot(&self, tid: &str) {
        let mut g = self.inner.lock();
        if g.active_global > 0 {
            g.active_global -= 1;
        }
        if let Some(t) = g.tenants.get_mut(tid) {
            if t.in_flight > 0 {
                t.in_flight -= 1;
            }
        }
        // Round-robin dispatch across tenants with queued work
        let ring_len = g.rr_ring.len();
        for _ in 0..ring_len {
            if g.active_global >= g.max_global {
                break;
            }
            let Some(next_tid) = g.rr_ring.pop_front() else {
                break;
            };
            // Drop any canceled waiters from front
            let mut dispatched = false;
            let mut still_has_waiters = false;
            let mut queued_dec = 0usize;
            let mut active_inc = 0usize;
            let cur_active = g.active_global;
            let max_global = g.max_global;
            if let Some(t) = g.tenants.get_mut(&next_tid) {
                while !t.queue.is_empty() && t.in_flight < t.max_writes && (cur_active + active_inc) < max_global {
                    if let Some(w) = t.queue.pop_front() {
                        queued_dec += 1;
                        if w.tx.send(Ok(())).is_ok() {
                            t.in_flight += 1;
                            active_inc += 1;
                            dispatched = true;
                            break;
                        }
                    }
                }
                still_has_waiters = !t.queue.is_empty();
            }
            g.queued_total = g.queued_total.saturating_sub(queued_dec);
            g.active_global += active_inc;
            if still_has_waiters {
                g.rr_ring.push_back(next_tid);
            }
            if dispatched && g.active_global >= g.max_global {
                break;
            }
        }
    }

    pub fn snapshot(&self) -> (usize, usize, u64, u64, u64) {
        let g = self.inner.lock();
        (
            g.active_global,
            g.queued_total,
            self.total_enqueued.load(Ordering::Relaxed),
            self.total_rejected.load(Ordering::Relaxed),
            self.total_timeouts.load(Ordering::Relaxed),
        )
    }
}
