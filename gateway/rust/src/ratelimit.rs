use dashmap::DashMap;
use std::net::IpAddr;
use std::time::Instant;

struct Bucket {
    tokens: f64,
    last: Instant,
}

pub struct IpTokenBucketLimiter {
    rate_per_sec: f64,
    burst: f64,
    max_ips: usize,
    buckets: DashMap<IpAddr, Bucket>,
}

impl IpTokenBucketLimiter {
    pub fn new(rate_per_sec: f64, burst: usize, max_ips: usize) -> Self {
        Self {
            rate_per_sec,
            burst: burst.max(1) as f64,
            max_ips: max_ips.max(64),
            buckets: DashMap::with_capacity(256),
        }
    }

    pub fn allow(&self, ip: IpAddr) -> bool {
        if self.rate_per_sec <= 0.0 {
            return true;
        }
        let now = Instant::now();
        if let Some(mut b) = self.buckets.get_mut(&ip) {
            let elapsed = now.duration_since(b.last).as_secs_f64();
            b.tokens = (b.tokens + elapsed * self.rate_per_sec).min(self.burst);
            b.last = now;
            if b.tokens >= 1.0 {
                b.tokens -= 1.0;
                return true;
            }
            return false;
        }
        if self.buckets.len() >= self.max_ips {
            // Bounded map: evict a few stale entries
            let mut removed = 0;
            self.buckets.retain(|_, v| {
                if removed < 64 && now.duration_since(v.last).as_secs() > 60 {
                    removed += 1;
                    false
                } else {
                    true
                }
            });
            if self.buckets.len() >= self.max_ips {
                return true;
            }
        }
        self.buckets.insert(
            ip,
            Bucket {
                tokens: self.burst - 1.0,
                last: now,
            },
        );
        true
    }
}
