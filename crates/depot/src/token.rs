//! Self-contained signed tokens, so no host needs somewhere to store or look them up.

use hmac::{Hmac, Mac};
use serde::{Deserialize, Serialize};
use sha2::Sha256;

const PREFIX: &str = "mxd1";
pub const MIN_SECRET_BYTES: usize = 32;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Scope {
    /// Publish the named machine's history. Cannot read any history back.
    Push,
    /// Search and read every machine's history.
    Read,
    /// Both, for a trusted machine.
    Full,
}

impl Scope {
    pub fn can_read(self) -> bool {
        matches!(self, Self::Read | Self::Full)
    }
    pub fn can_push(self) -> bool {
        matches!(self, Self::Push | Self::Full)
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Claims {
    pub scope: Scope,
    /// The machine that may be published: exact, or a prefix ending in `*`.
    pub machine: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub expires_at_ms: Option<u64>,
}

impl Claims {
    pub fn covers(&self, machine: &str) -> bool {
        match self.machine.strip_suffix('*') {
            Some(prefix) => machine.starts_with(prefix),
            None => self.machine == machine,
        }
    }
}

pub fn mint(secret: &[u8], claims: &Claims) -> Result<String, String> {
    let body = hex(&serde_json::to_vec(claims).map_err(|error| error.to_string())?);
    let tag = signature(secret, &body)?.finalize().into_bytes();
    Ok(format!("{PREFIX}.{body}.{}", hex(&tag)))
}

pub fn verify(secret: &[u8], token: &str, now_ms: u64) -> Result<Claims, String> {
    let invalid = || "invalid token".to_string();
    let mut fields = token.split('.');
    let (Some(PREFIX), Some(body), Some(tag), None) =
        (fields.next(), fields.next(), fields.next(), fields.next())
    else {
        return Err(invalid());
    };
    let tag = unhex(tag).ok_or_else(invalid)?;
    // Constant-time, and checked before the claims are parsed.
    signature(secret, body)?
        .verify_slice(&tag)
        .map_err(|_| invalid())?;
    let claims: Claims =
        serde_json::from_slice(&unhex(body).ok_or_else(invalid)?).map_err(|_| invalid())?;
    if claims.expires_at_ms.is_some_and(|expiry| expiry <= now_ms) {
        return Err("token expired".into());
    }
    Ok(claims)
}

/// What a token claims, for its holder. Only [`verify`] says whether a depot would accept it.
pub fn peek(token: &str) -> Option<Claims> {
    let body = token
        .strip_prefix(PREFIX)?
        .strip_prefix('.')?
        .split('.')
        .next()?;
    serde_json::from_slice(&unhex(body)?).ok()
}

fn signature(secret: &[u8], body: &str) -> Result<Hmac<Sha256>, String> {
    if secret.len() < MIN_SECRET_BYTES {
        return Err(format!(
            "depot secret must be at least {MIN_SECRET_BYTES} bytes"
        ));
    }
    let mut mac = Hmac::<Sha256>::new_from_slice(secret).map_err(|error| error.to_string())?;
    mac.update(PREFIX.as_bytes());
    mac.update(body.as_bytes());
    Ok(mac)
}

fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|byte| format!("{byte:02x}")).collect()
}

fn unhex(text: &str) -> Option<Vec<u8>> {
    if !text.len().is_multiple_of(2) || !text.is_ascii() {
        return None;
    }
    (0..text.len())
        .step_by(2)
        .map(|at| u8::from_str_radix(&text[at..at + 2], 16).ok())
        .collect()
}
