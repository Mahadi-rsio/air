use serde::Serialize;
use std::fs::{self, File, OpenOptions};
use std::io::{BufWriter, Write};
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::Arc;
use tokio::sync::mpsc;

#[derive(Serialize)]
pub struct MeteringEvent {
    pub ts_ms: u64,
    pub tenant_id: String,
    pub target: &'static str,
    pub duration_us: u64,
    pub ok: bool,
}

pub struct MeteringLogger {
    enabled: bool,
    writable: AtomicBool,
    tx: Option<mpsc::Sender<MeteringEvent>>,
    pub recorded: AtomicU64,
    pub dropped: AtomicU64,
}

impl MeteringLogger {
    pub fn start(enabled: bool, log_dir: &str, max_file_bytes: usize) -> Arc<Self> {
        if !enabled {
            return Arc::new(Self {
                enabled: false,
                writable: AtomicBool::new(true),
                tx: None,
                recorded: AtomicU64::new(0),
                dropped: AtomicU64::new(0),
            });
        }
        let dir = PathBuf::from(log_dir);
        let dir_ok = fs::create_dir_all(&dir).is_ok();
        let (tx, mut rx) = mpsc::channel::<MeteringEvent>(4096);
        let logger = Arc::new(Self {
            enabled: true,
            writable: AtomicBool::new(dir_ok),
            tx: Some(tx),
            recorded: AtomicU64::new(0),
            dropped: AtomicU64::new(0),
        });

        let logger_bg = logger.clone();
        tokio::spawn(async move {
            let mut seg = 0u64;
            let mut written = 0usize;
            let mut writer: Option<BufWriter<File>> = None;

            while let Some(ev) = rx.recv().await {
                if writer.is_none() || written >= max_file_bytes {
                    if let Some(mut w) = writer.take() {
                        let _ = w.flush();
                    }
                    seg += 1;
                    written = 0;
                    let path = dir.join(format!("metering_{:06}.jsonl", seg));
                    match OpenOptions::new().create(true).append(true).open(path) {
                        Ok(f) => writer = Some(BufWriter::new(f)),
                        Err(_) => {
                            logger_bg.writable.store(false, Ordering::Relaxed);
                            continue;
                        }
                    }
                }
                if let Some(w) = writer.as_mut() {
                    if let Ok(line) = serde_json::to_string(&ev) {
                        let _ = w.write_all(line.as_bytes());
                        let _ = w.write_all(b"\n");
                        written += line.len() + 1;
                    }
                }
            }
            if let Some(mut w) = writer {
                let _ = w.flush();
            }
        });

        logger
    }

    pub fn record(&self, tenant_id: &str, target: &'static str, duration_us: u64, ok: bool) {
        if !self.enabled {
            return;
        }
        let Some(tx) = &self.tx else {
            return;
        };
        let ts_ms = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|d| d.as_millis() as u64)
            .unwrap_or(0);
        if tx
            .try_send(MeteringEvent {
                ts_ms,
                tenant_id: tenant_id.to_string(),
                target,
                duration_us,
                ok,
            })
            .is_ok()
        {
            self.recorded.fetch_add(1, Ordering::Relaxed);
        } else {
            self.dropped.fetch_add(1, Ordering::Relaxed);
        }
    }

    pub fn is_healthy(&self) -> bool {
        !self.enabled || self.writable.load(Ordering::Relaxed)
    }
}
