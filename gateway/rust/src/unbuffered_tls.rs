#![allow(dead_code)]

use parking_lot::Mutex;
use rustls::server::UnbufferedServerConnection;
use rustls::unbuffered::{ConnectionState, EncodeError, EncryptError, UnbufferedStatus};
use rustls::ServerConfig;
use std::io;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::Instant;
use tokio::io::AsyncWriteExt;
use tokio::net::TcpStream;
use tokio::sync::{OwnedSemaphorePermit, Semaphore};

const BUF_CAP: usize = 20 * 1024; // Fits a full 16 KiB TLS record + header + AEAD tag

pub struct BufferPool {
    sem: Arc<Semaphore>,
    free: Mutex<Vec<Vec<u8>>>,
    max_bufs: usize,
    pub borrows: AtomicU64,
    pub waits: AtomicU64,
    pub wait_us: AtomicU64,
    pub in_use: AtomicUsize,
    pub peak_in_use: AtomicUsize,
}

pub struct PooledBuf {
    pool: Arc<BufferPool>,
    _permit: OwnedSemaphorePermit,
    pub buf: Vec<u8>,
}

impl Drop for PooledBuf {
    fn drop(&mut self) {
        let mut b = std::mem::take(&mut self.buf);
        b.clear();
        if b.capacity() > BUF_CAP * 2 {
            b = Vec::with_capacity(BUF_CAP);
        }
        self.pool.in_use.fetch_sub(1, Ordering::Relaxed);
        let mut g = self.pool.free.lock();
        if g.len() < self.pool.max_bufs {
            g.push(b);
        }
    }
}

impl BufferPool {
    pub fn new(max_bufs: usize) -> Arc<Self> {
        let cap = max_bufs.max(8);
        Arc::new(Self {
            sem: Arc::new(Semaphore::new(cap)),
            free: Mutex::new(Vec::with_capacity(cap)),
            max_bufs: cap,
            borrows: AtomicU64::new(0),
            waits: AtomicU64::new(0),
            wait_us: AtomicU64::new(0),
            in_use: AtomicUsize::new(0),
            peak_in_use: AtomicUsize::new(0),
        })
    }

    pub async fn acquire(self: &Arc<Self>) -> io::Result<PooledBuf> {
        self.borrows.fetch_add(1, Ordering::Relaxed);
        let permit = match self.sem.clone().try_acquire_owned() {
            Ok(p) => p,
            Err(_) => {
                self.waits.fetch_add(1, Ordering::Relaxed);
                let t0 = Instant::now();
                let p = self
                    .sem
                    .clone()
                    .acquire_owned()
                    .await
                    .map_err(|_| io::Error::new(io::ErrorKind::BrokenPipe, "buffer pool closed"))?;
                self.wait_us
                    .fetch_add(t0.elapsed().as_micros() as u64, Ordering::Relaxed);
                p
            }
        };
        let cur = self.in_use.fetch_add(1, Ordering::Relaxed) + 1;
        let mut pk = self.peak_in_use.load(Ordering::Relaxed);
        while cur > pk {
            match self.peak_in_use.compare_exchange_weak(
                pk,
                cur,
                Ordering::Relaxed,
                Ordering::Relaxed,
            ) {
                Ok(_) => break,
                Err(v) => pk = v,
            }
        }
        let buf = self
            .free
            .lock()
            .pop()
            .unwrap_or_else(|| Vec::with_capacity(BUF_CAP));
        Ok(PooledBuf {
            pool: self.clone(),
            _permit: permit,
            buf,
        })
    }
}

/// Zero-idle-buffer TLS connection using `rustls::server::UnbufferedServerConnection`.
/// Holds NO persistent read/write I/O buffers when idle; borrows from `BufferPool` only
/// after `tcp.readable().await` fires or when encrypting outgoing data.
pub struct UnbufferedTlsConn {
    tcp: TcpStream,
    conn: UnbufferedServerConnection,
    /// Stashed only if a partial TLS record arrived; None (0 bytes) whenever idle!
    partial_enc: Option<Vec<u8>>,
    /// Stashed only if a single TLS record contained multiple PG messages; None when idle!
    pending_plain: Option<Vec<u8>>,
    pending_plain_off: usize,
    closed: bool,
}

impl UnbufferedTlsConn {
    pub async fn accept(
        mut tcp: TcpStream,
        cfg: Arc<ServerConfig>,
        pool: &Arc<BufferPool>,
    ) -> io::Result<(Self, String)> {
        let mut conn = UnbufferedServerConnection::new(cfg)
            .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e.to_string()))?;

        let mut in_p = pool.acquire().await?;
        let mut out_p = pool.acquire().await?;
        in_p.buf.resize(BUF_CAP, 0);
        out_p.buf.resize(BUF_CAP, 0);

        let mut in_used = 0usize;
        let mut out_used = 0usize;
        let mut handshake_done = false;
        let mut pending_plain: Option<Vec<u8>> = None;

        while !handshake_done {
            let UnbufferedStatus { discard, state } =
                conn.process_tls_records(&mut in_p.buf[..in_used]);

            let state = state
                .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e.to_string()))?;

            match state {
                ConnectionState::ReadTraffic(mut rt) => {
                    while let Some(res) = rt.next_record() {
                        let rec = res.map_err(|e| {
                            io::Error::new(io::ErrorKind::InvalidData, e.to_string())
                        })?;
                        pending_plain
                            .get_or_insert_with(Vec::new)
                            .extend_from_slice(rec.payload);
                    }
                    handshake_done = true;
                }
                ConnectionState::EncodeTlsData(mut enc) => {
                    match enc.encode(&mut out_p.buf[out_used..]) {
                        Ok(n) => out_used += n,
                        Err(EncodeError::InsufficientSize(req)) => {
                            if out_used > 0 {
                                tcp.write_all(&out_p.buf[..out_used]).await?;
                                out_used = 0;
                            }
                            if out_p.buf.len() < req.required_size {
                                out_p.buf.resize(req.required_size, 0);
                            }
                            let n = enc
                                .encode(&mut out_p.buf[..])
                                .map_err(|e| io::Error::new(io::ErrorKind::Other, format!("{:?}", e)))?;
                            out_used = n;
                        }
                        Err(e) => {
                            return Err(io::Error::new(
                                io::ErrorKind::InvalidData,
                                format!("{:?}", e),
                            ));
                        }
                    }
                }
                ConnectionState::TransmitTlsData(tx) => {
                    if out_used > 0 {
                        tcp.write_all(&out_p.buf[..out_used]).await?;
                        out_used = 0;
                    }
                    tx.done();
                }
                ConnectionState::BlockedHandshake => {
                    if out_used > 0 {
                        tcp.write_all(&out_p.buf[..out_used]).await?;
                        out_used = 0;
                    }
                    if discard > 0 {
                        in_p.buf.copy_within(discard..in_used, 0);
                        in_used -= discard;
                    }
                    if in_used == in_p.buf.len() {
                        in_p.buf.resize(in_p.buf.len() + 8192, 0);
                    }
                    tcp.readable().await?;
                    loop {
                        match tcp.try_read(&mut in_p.buf[in_used..]) {
                            Ok(0) => {
                                return Err(io::Error::new(
                                    io::ErrorKind::UnexpectedEof,
                                    "eof during TLS handshake",
                                ));
                            }
                            Ok(n) => {
                                in_used += n;
                                break;
                            }
                            Err(ref e) if e.kind() == io::ErrorKind::WouldBlock => {
                                tcp.readable().await?;
                            }
                            Err(e) => return Err(e),
                        }
                    }
                    continue;
                }
                ConnectionState::WriteTraffic(_) => {
                    if out_used > 0 {
                        tcp.write_all(&out_p.buf[..out_used]).await?;
                        out_used = 0;
                    }
                    handshake_done = true;
                }
                ConnectionState::Closed | ConnectionState::PeerClosed => {
                    return Err(io::Error::new(
                        io::ErrorKind::UnexpectedEof,
                        "TLS closed during handshake",
                    ));
                }
                _ => {
                    handshake_done = true;
                }
            }

            if discard > 0 {
                in_p.buf.copy_within(discard..in_used, 0);
                in_used -= discard;
            }
        }

        if out_used > 0 {
            tcp.write_all(&out_p.buf[..out_used]).await?;
        }

        let sni = String::new();
        let partial_enc = if in_used > 0 {
            Some(in_p.buf[..in_used].to_vec())
        } else {
            None
        };

        // Explicitly drop pooled buffers before returning!
        drop(in_p);
        drop(out_p);

        Ok((
            Self {
                tcp,
                conn,
                partial_enc,
                pending_plain,
                pending_plain_off: 0,
                closed: false,
            },
            sni,
        ))
    }

    pub async fn read_exact(&mut self, dst: &mut [u8], pool: &Arc<BufferPool>) -> io::Result<()> {
        let mut filled = 0usize;
        while filled < dst.len() {
            // 1. Drain any already-decrypted plaintext first
            if let Some(plain) = self.pending_plain.as_mut() {
                let avail = plain.len() - self.pending_plain_off;
                if avail > 0 {
                    let take = avail.min(dst.len() - filled);
                    dst[filled..filled + take]
                        .copy_from_slice(&plain[self.pending_plain_off..self.pending_plain_off + take]);
                    self.pending_plain_off += take;
                    filled += take;
                    if self.pending_plain_off >= plain.len() {
                        self.pending_plain = None;
                        self.pending_plain_off = 0;
                    }
                    continue;
                }
            }

            if self.closed {
                return Err(io::Error::new(io::ErrorKind::UnexpectedEof, "TLS closed"));
            }

            // 2. If no partial encrypted record is stashed, park on tcp.readable() with ZERO buffers!
            if self.partial_enc.is_none() {
                self.tcp.readable().await?;
            }

            // 3. Borrow a buffer from the shared pool only while reading & decrypting
            let mut in_p = pool.acquire().await?;
            in_p.buf.resize(BUF_CAP, 0);
            let mut in_used = 0usize;
            if let Some(stash) = self.partial_enc.take() {
                if stash.len() > in_p.buf.len() {
                    in_p.buf.resize(stash.len() + 4096, 0);
                }
                in_p.buf[..stash.len()].copy_from_slice(&stash);
                in_used = stash.len();
            }

            // Read available encrypted bytes (non-blocking try_read)
            match self.tcp.try_read(&mut in_p.buf[in_used..]) {
                Ok(0) => {
                    if in_used == 0 {
                        return Err(io::Error::new(io::ErrorKind::UnexpectedEof, "peer closed"));
                    }
                }
                Ok(n) => in_used += n,
                Err(ref e) if e.kind() == io::ErrorKind::WouldBlock => {
                    if in_used == 0 {
                        drop(in_p);
                        self.tcp.readable().await?;
                        continue;
                    }
                }
                Err(e) => return Err(e),
            }

            // Process TLS records in the borrowed buffer
            let mut need_more = false;
            while in_used > 0 {
                let UnbufferedStatus { discard, state } =
                    self.conn.process_tls_records(&mut in_p.buf[..in_used]);
                let state = state
                    .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e.to_string()))?;

                match state {
                    ConnectionState::ReadTraffic(mut rt) => {
                        while let Some(res) = rt.next_record() {
                            let rec = res.map_err(|e| {
                                io::Error::new(io::ErrorKind::InvalidData, e.to_string())
                            })?;
                            let payload = rec.payload;
                            let mut off = 0;
                            if filled < dst.len() {
                                let take = payload.len().min(dst.len() - filled);
                                dst[filled..filled + take].copy_from_slice(&payload[..take]);
                                filled += take;
                                off = take;
                            }
                            if off < payload.len() {
                                self.pending_plain
                                    .get_or_insert_with(Vec::new)
                                    .extend_from_slice(&payload[off..]);
                            }
                        }
                    }
                    ConnectionState::EncodeTlsData(mut enc) => {
                        // Handles TLS 1.3 KeyUpdate, alerts, or post-handshake control records
                        let mut out_p = pool.acquire().await?;
                        out_p.buf.resize(BUF_CAP, 0);
                        match enc.encode(&mut out_p.buf[..]) {
                            Ok(n) if n > 0 => {
                                self.tcp.write_all(&out_p.buf[..n]).await?;
                            }
                            Ok(_) => {}
                            Err(EncodeError::InsufficientSize(req)) => {
                                out_p.buf.resize(req.required_size, 0);
                                let n = enc.encode(&mut out_p.buf[..]).map_err(|e| {
                                    io::Error::new(io::ErrorKind::Other, format!("{:?}", e))
                                })?;
                                if n > 0 {
                                    self.tcp.write_all(&out_p.buf[..n]).await?;
                                }
                            }
                            Err(e) => {
                                return Err(io::Error::new(
                                    io::ErrorKind::InvalidData,
                                    format!("{:?}", e),
                                ));
                            }
                        }
                    }
                    ConnectionState::TransmitTlsData(tx) => {
                        tx.done();
                    }
                    ConnectionState::Closed | ConnectionState::PeerClosed => {
                        self.closed = true;
                        break;
                    }
                    ConnectionState::WriteTraffic(_) => {
                        // Partial record remains in in_p.buf[discard..in_used]; need more bytes from socket
                        need_more = true;
                    }
                    _ => {
                        need_more = true;
                    }
                }

                if discard > 0 {
                    in_p.buf.copy_within(discard..in_used, 0);
                    in_used -= discard;
                } else if need_more {
                    break;
                } else {
                    break;
                }
            }

            if in_used > 0 {
                self.partial_enc = Some(in_p.buf[..in_used].to_vec());
            }
            // Buffer returned to pool automatically here!
            drop(in_p);

            if filled < dst.len() && self.pending_plain.is_none() && !self.closed && need_more {
                self.tcp.readable().await?;
            }
        }
        Ok(())
    }

    pub async fn write_all(&mut self, mut data: &[u8], pool: &Arc<BufferPool>) -> io::Result<()> {
        if data.is_empty() {
            return Ok(());
        }
        let mut out_p = pool.acquire().await?;
        out_p.buf.resize(BUF_CAP, 0);

        while !data.is_empty() {
            let chunk_len = data.len().min(4096);
            let chunk = &data[..chunk_len];

            let UnbufferedStatus { state, .. } = self.conn.process_tls_records(&mut []);
            let state = state
                .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e.to_string()))?;

            match state {
                ConnectionState::WriteTraffic(mut wt) => {
                    match wt.encrypt(chunk, &mut out_p.buf[..]) {
                        Ok(n) => {
                            self.tcp.write_all(&out_p.buf[..n]).await?;
                            data = &data[chunk_len..];
                        }
                        Err(EncryptError::InsufficientSize(req)) => {
                            out_p.buf.resize(req.required_size, 0);
                            let n = wt.encrypt(chunk, &mut out_p.buf[..]).map_err(|e| {
                                io::Error::new(io::ErrorKind::Other, format!("{:?}", e))
                            })?;
                            self.tcp.write_all(&out_p.buf[..n]).await?;
                            data = &data[chunk_len..];
                        }
                        Err(e) => {
                            return Err(io::Error::new(
                                io::ErrorKind::InvalidData,
                                format!("{:?}", e),
                            ));
                        }
                    }
                }
                ConnectionState::EncodeTlsData(mut enc) => {
                    let n = enc
                        .encode(&mut out_p.buf[..])
                        .map_err(|e| io::Error::new(io::ErrorKind::Other, format!("{:?}", e)))?;
                    if n > 0 {
                        self.tcp.write_all(&out_p.buf[..n]).await?;
                    }
                }
                ConnectionState::TransmitTlsData(tx) => {
                    tx.done();
                }
                ConnectionState::Closed | ConnectionState::PeerClosed => {
                    return Err(io::Error::new(io::ErrorKind::BrokenPipe, "TLS closed"));
                }
                _ => {
                    return Err(io::Error::new(
                        io::ErrorKind::Other,
                        "unexpected TLS state on write",
                    ));
                }
            }
        }
        Ok(())
    }

    pub async fn read_pg_packet(&mut self, pool: &Arc<BufferPool>) -> io::Result<(u8, Vec<u8>)> {
        let mut hdr = [0u8; 5];
        self.read_exact(&mut hdr, pool).await?;
        let mtype = hdr[0];
        let len = u32::from_be_bytes([hdr[1], hdr[2], hdr[3], hdr[4]]) as usize;
        if !(4..=16 * 1024 * 1024).contains(&len) {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "invalid PG packet length",
            ));
        }
        let body_len = len - 4;
        let mut body = vec![0u8; body_len];
        if body_len > 0 {
            self.read_exact(&mut body, pool).await?;
        }
        Ok((mtype, body))
    }

    pub async fn write_pg_packet(
        &mut self,
        mtype: u8,
        body: &[u8],
        pool: &Arc<BufferPool>,
    ) -> io::Result<()> {
        let mut pkt = Vec::with_capacity(5 + body.len());
        pkt.push(mtype);
        pkt.extend_from_slice(&((4 + body.len()) as u32).to_be_bytes());
        pkt.extend_from_slice(body);
        self.write_all(&pkt, pool).await
    }

    pub async fn flush(&mut self) -> io::Result<()> {
        self.tcp.flush().await
    }
}
