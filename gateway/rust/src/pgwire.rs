use std::collections::HashMap;
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};

pub const SSL_REQUEST_CODE: u32 = 80877103;
pub const GSSENC_REQUEST_CODE: u32 = 80877104;
pub const CANCEL_REQUEST_CODE: u32 = 80877102;
pub const PG_PROTOCOL_V3: u32 = 196608;
pub const MAX_STARTUP_BYTES: usize = 8192;
pub const MAX_PACKET_BYTES: usize = 16 * 1024 * 1024;

pub fn validate_tenant_id(id: &str) -> bool {
    if id.is_empty() || id.len() > 63 {
        return false;
    }
    if id.eq_ignore_ascii_case("postgres") || id.contains("..") {
        return false;
    }
    let bytes = id.as_bytes();
    if !bytes[0].is_ascii_alphanumeric() {
        return false;
    }
    bytes
        .iter()
        .all(|&b| b.is_ascii_alphanumeric() || b == b'_' || b == b'-')
}

pub fn parse_startup_params(body: &[u8]) -> HashMap<String, String> {
    let mut params = HashMap::new();
    let mut i = 0;
    while i < body.len() {
        let Some(k_end) = body[i..].iter().position(|&b| b == 0) else {
            break;
        };
        if k_end == 0 {
            break;
        }
        let key = String::from_utf8_lossy(&body[i..i + k_end]).into_owned();
        i += k_end + 1;
        if i >= body.len() {
            break;
        }
        let Some(v_end) = body[i..].iter().position(|&b| b == 0) else {
            break;
        };
        let val = String::from_utf8_lossy(&body[i..i + v_end]).into_owned();
        i += v_end + 1;
        params.insert(key, val);
    }
    params
}

pub fn build_pg_message(mtype: u8, body: &[u8]) -> Vec<u8> {
    let total = 5 + body.len();
    let mut out = Vec::with_capacity(total);
    out.push(mtype);
    out.extend_from_slice(&((4 + body.len()) as u32).to_be_bytes());
    out.extend_from_slice(body);
    out
}

pub fn build_error_response(severity: &str, code: &str, msg: &str) -> Vec<u8> {
    let mut body = Vec::with_capacity(32 + severity.len() + code.len() + msg.len());
    body.push(b'S');
    body.extend_from_slice(severity.as_bytes());
    body.push(0);
    body.push(b'V');
    body.extend_from_slice(severity.as_bytes());
    body.push(0);
    body.push(b'C');
    body.extend_from_slice(code.as_bytes());
    body.push(0);
    body.push(b'M');
    body.extend_from_slice(msg.as_bytes());
    body.push(0);
    body.push(0);
    build_pg_message(b'E', &body)
}

pub fn build_startup_message(user: &str, db: &str) -> Vec<u8> {
    let mut body = Vec::with_capacity(64);
    body.extend_from_slice(&PG_PROTOCOL_V3.to_be_bytes());
    body.extend_from_slice(b"user\0");
    body.extend_from_slice(user.as_bytes());
    body.push(0);
    body.extend_from_slice(b"database\0");
    body.extend_from_slice(db.as_bytes());
    body.push(0);
    body.push(0);
    let mut out = Vec::with_capacity(4 + body.len());
    out.extend_from_slice(&((4 + body.len()) as u32).to_be_bytes());
    out.extend_from_slice(&body);
    out
}

pub fn build_auth_sasl() -> Vec<u8> {
    let mut body = Vec::with_capacity(24);
    body.extend_from_slice(&10u32.to_be_bytes());
    body.extend_from_slice(b"SCRAM-SHA-256\0\0");
    build_pg_message(b'R', &body)
}

pub fn build_auth_sasl_continue(server_first: &str) -> Vec<u8> {
    let mut body = Vec::with_capacity(4 + server_first.len());
    body.extend_from_slice(&11u32.to_be_bytes());
    body.extend_from_slice(server_first.as_bytes());
    build_pg_message(b'R', &body)
}

pub fn build_auth_sasl_final(server_final: &str) -> Vec<u8> {
    let mut body = Vec::with_capacity(4 + server_final.len());
    body.extend_from_slice(&12u32.to_be_bytes());
    body.extend_from_slice(server_final.as_bytes());
    build_pg_message(b'R', &body)
}

pub fn build_auth_ok() -> Vec<u8> {
    build_pg_message(b'R', &0u32.to_be_bytes())
}

pub fn build_backend_key_data(pid: u32, secret: u32) -> Vec<u8> {
    let mut body = [0u8; 8];
    body[..4].copy_from_slice(&pid.to_be_bytes());
    body[4..].copy_from_slice(&secret.to_be_bytes());
    build_pg_message(b'K', &body)
}

pub fn build_param_status(k: &str, v: &str) -> Vec<u8> {
    let mut body = Vec::with_capacity(k.len() + v.len() + 2);
    body.extend_from_slice(k.as_bytes());
    body.push(0);
    body.extend_from_slice(v.as_bytes());
    body.push(0);
    build_pg_message(b'S', &body)
}

pub fn build_ready_for_query(status: u8) -> Vec<u8> {
    build_pg_message(b'Z', &[status])
}

/// Reads a single PostgreSQL message into a freshly allocated Vec only of the exact packet size
/// (no persistent per-connection buffer retained when idle).
pub async fn read_pg_packet<R: AsyncRead + Unpin>(r: &mut R) -> std::io::Result<(u8, Vec<u8>)> {
    let mut hdr = [0u8; 5];
    r.read_exact(&mut hdr).await?;
    let mtype = hdr[0];
    let len = u32::from_be_bytes([hdr[1], hdr[2], hdr[3], hdr[4]]) as usize;
    if len < 4 || len > MAX_PACKET_BYTES {
        return Err(std::io::Error::new(
            std::io::ErrorKind::InvalidData,
            "invalid PG packet length",
        ));
    }
    let body_len = len - 4;
    let mut body = vec![0u8; body_len];
    if body_len > 0 {
        r.read_exact(&mut body).await?;
    }
    Ok((mtype, body))
}

pub async fn write_pg_packet<W: AsyncWrite + Unpin>(
    w: &mut W,
    mtype: u8,
    body: &[u8],
) -> std::io::Result<()> {
    let mut hdr = [0u8; 5];
    hdr[0] = mtype;
    hdr[1..5].copy_from_slice(&((4 + body.len()) as u32).to_be_bytes());
    w.write_all(&hdr).await?;
    if !body.is_empty() {
        w.write_all(body).await?;
    }
    Ok(())
}
