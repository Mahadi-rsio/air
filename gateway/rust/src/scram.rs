use base64::{engine::general_purpose::STANDARD as B64, Engine};
use hmac::{Hmac, Mac};
use pbkdf2::pbkdf2_hmac;
use sha2::{Digest, Sha256};
use subtle::ConstantTimeEq;

type HmacSha256 = Hmac<Sha256>;

fn hmac_sha256(key: &[u8], data: &[u8]) -> [u8; 32] {
    let mut mac = HmacSha256::new_from_slice(key).expect("HMAC key");
    mac.update(data);
    mac.finalize().into_bytes().into()
}

fn sha256(data: &[u8]) -> [u8; 32] {
    let mut h = Sha256::new();
    h.update(data);
    h.finalize().into()
}

pub fn random_b64_nonce() -> String {
    let mut buf = [0u8; 18];
    getrandom::getrandom(&mut buf).expect("getrandom");
    B64.encode(buf)
}

pub fn random_salt() -> [u8; 16] {
    let mut buf = [0u8; 16];
    getrandom::getrandom(&mut buf).expect("getrandom");
    buf
}

/// Server-side SCRAM-SHA-256 state for authenticating a PostgreSQL client.
pub struct ScramServer {
    pub expected_password: String,
    pub client_first_bare: String,
    pub server_first: String,
    pub salted_pw: [u8; 32],
    pub server_nonce: String,
}

impl ScramServer {
    pub fn start(client_first: &str, expected_password: &str) -> Result<Self, String> {
        let client_first_bare = if let Some(rest) = client_first.strip_prefix("n,,") {
            rest
        } else if let Some(rest) = client_first.strip_prefix("y,,") {
            rest
        } else {
            return Err("unsupported GS2 header".into());
        };

        let mut client_nonce = "";
        for part in client_first_bare.split(',') {
            if let Some(r) = part.strip_prefix("r=") {
                client_nonce = r;
                break;
            }
        }
        if client_nonce.is_empty() {
            return Err("missing client nonce".into());
        }

        let server_nonce = format!("{}{}", client_nonce, random_b64_nonce());
        let salt = random_salt();
        let iterations: u32 = 4096;
        let server_first = format!("r={},s={},i={}", server_nonce, B64.encode(salt), iterations);

        let mut salted_pw = [0u8; 32];
        pbkdf2_hmac::<Sha256>(expected_password.as_bytes(), &salt, iterations, &mut salted_pw);

        Ok(Self {
            expected_password: expected_password.to_string(),
            client_first_bare: client_first_bare.to_string(),
            server_first,
            salted_pw,
            server_nonce,
        })
    }

    pub fn verify_final(&self, client_final: &str) -> Result<String, String> {
        let mut r_val = "";
        let mut p_val = "";
        for part in client_final.split(',') {
            if let Some(v) = part.strip_prefix("r=") {
                r_val = v;
            } else if let Some(v) = part.strip_prefix("p=") {
                p_val = v;
            }
        }
        if r_val != self.server_nonce || p_val.is_empty() {
            return Err("invalid nonce or missing proof".into());
        }
        let proof_idx = client_final.find(",p=").ok_or("missing ,p=")?;
        let client_final_without_proof = &client_final[..proof_idx];

        let client_key = hmac_sha256(&self.salted_pw, b"Client Key");
        let stored_key = sha256(&client_key);
        let auth_msg = format!(
            "{},{},{}",
            self.client_first_bare, self.server_first, client_final_without_proof
        );
        let client_sig = hmac_sha256(&stored_key, auth_msg.as_bytes());

        let mut recovered_client_key = [0u8; 32];
        let proof_bytes = B64.decode(p_val).map_err(|_| "invalid base64 proof")?;
        if proof_bytes.len() != 32 {
            return Err("invalid proof length".into());
        }
        for i in 0..32 {
            recovered_client_key[i] = proof_bytes[i] ^ client_sig[i];
        }
        let recovered_stored = sha256(&recovered_client_key);
        if recovered_stored.ct_eq(&stored_key).unwrap_u8() != 1 {
            return Err("SCRAM proof mismatch".into());
        }

        let server_key = hmac_sha256(&self.salted_pw, b"Server Key");
        let server_sig = hmac_sha256(&server_key, auth_msg.as_bytes());
        Ok(format!("v={}", B64.encode(server_sig)))
    }
}

/// Client-side SCRAM-SHA-256 helper for authenticating to PostgreSQL backends.
pub struct ScramClient {
    pub client_nonce: String,
    pub client_first_bare: String,
    pub password: String,
}

impl ScramClient {
    pub fn new(user: &str, password: &str) -> Self {
        let client_nonce = random_b64_nonce();
        let client_first_bare = format!("n={},r={}", user, client_nonce);
        Self {
            client_nonce,
            client_first_bare,
            password: password.to_string(),
        }
    }

    pub fn client_first(&self) -> String {
        format!("n,,{}", self.client_first_bare)
    }

    pub fn process_server_first(&self, server_first: &str) -> Result<String, String> {
        let mut server_nonce = "";
        let mut salt_b64 = "";
        let mut iterations: u32 = 0;
        for part in server_first.split(',') {
            if let Some(v) = part.strip_prefix("r=") {
                server_nonce = v;
            } else if let Some(v) = part.strip_prefix("s=") {
                salt_b64 = v;
            } else if let Some(v) = part.strip_prefix("i=") {
                iterations = v.parse().unwrap_or(0);
            }
        }
        if !server_nonce.starts_with(&self.client_nonce) || salt_b64.is_empty() || iterations == 0 {
            return Err("invalid SCRAM server-first".into());
        }
        let salt = B64.decode(salt_b64).map_err(|_| "invalid salt")?;
        let mut salted_pw = [0u8; 32];
        pbkdf2_hmac::<Sha256>(self.password.as_bytes(), &salt, iterations, &mut salted_pw);

        let client_key = hmac_sha256(&salted_pw, b"Client Key");
        let stored_key = sha256(&client_key);
        let client_final_without_proof = format!("c=biws,r={}", server_nonce);
        let auth_msg = format!(
            "{},{},{}",
            self.client_first_bare, server_first, client_final_without_proof
        );
        let client_sig = hmac_sha256(&stored_key, auth_msg.as_bytes());
        let mut proof = [0u8; 32];
        for i in 0..32 {
            proof[i] = client_key[i] ^ client_sig[i];
        }
        Ok(format!(
            "{},p={}",
            client_final_without_proof,
            B64.encode(proof)
        ))
    }
}
