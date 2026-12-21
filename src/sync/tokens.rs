//! Per-sandbox and per-machine revocable bearer tokens for `memex sync serve`.
//!
//! Only the SHA-256 digest of each token is persisted in SQLite; raw secrets are printed once
//! at creation time and verified in constant time.

use anyhow::{Context, Result, anyhow, bail};
use base64::Engine as _;
use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use rusqlite::{Connection, OptionalExtension, params};
use serde::{Deserialize, Serialize};
use subtle::ConstantTimeEq;

const TOKEN_PREFIX: &str = "mmx_";

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum TokenRole {
    Admin,
    Sandbox,
    Read,
}

impl TokenRole {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Admin => "admin",
            Self::Sandbox => "sandbox",
            Self::Read => "read",
        }
    }

    pub fn parse(raw: &str) -> Result<Self> {
        match raw.trim().to_ascii_lowercase().as_str() {
            "admin" => Ok(Self::Admin),
            "sandbox" | "write" => Ok(Self::Sandbox),
            "read" | "readonly" => Ok(Self::Read),
            other => bail!("invalid token role {other:?}; expected admin, sandbox, or read"),
        }
    }

    pub fn can_push(self) -> bool {
        matches!(self, Self::Admin | Self::Sandbox)
    }

    pub fn can_admin(self) -> bool {
        matches!(self, Self::Admin)
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TokenRecord {
    pub id: String,
    pub name: String,
    pub role: TokenRole,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub group: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub machine_id: Option<String>,
    pub created_ms: i64,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub revoked_ms: Option<i64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub last_used_ms: Option<i64>,
}

impl TokenRecord {
    pub fn is_revoked(&self) -> bool {
        self.revoked_ms.is_some()
    }

    /// Check whether this token is permitted to push data for `(machine_id, group)`.
    pub fn allows_push(&self, machine_id: &str, group: Option<&str>) -> bool {
        if !self.role.can_push() || self.is_revoked() {
            return false;
        }
        if let Some(bound_machine) = &self.machine_id
            && bound_machine != machine_id
        {
            return false;
        }
        if let Some(bound_group) = &self.group
            && group != Some(bound_group.as_str())
        {
            return false;
        }
        true
    }
}

#[derive(Debug, Clone, Serialize)]
pub struct CreatedToken {
    pub record: TokenRecord,
    /// Raw bearer secret (`mmx_...`), returned only at creation time.
    pub secret: String,
}

pub fn init_tokens_table(conn: &Connection) -> Result<()> {
    conn.execute_batch(
        "CREATE TABLE IF NOT EXISTS tokens (
            id TEXT PRIMARY KEY,
            name TEXT NOT NULL,
            role TEXT NOT NULL,
            group_name TEXT,
            machine_id TEXT,
            token_hash TEXT NOT NULL UNIQUE,
            created_ms INTEGER NOT NULL,
            revoked_ms INTEGER,
            last_used_ms INTEGER
        );
        CREATE INDEX IF NOT EXISTS idx_tokens_hash ON tokens(token_hash);",
    )?;
    Ok(())
}

pub fn create_token(
    conn: &Connection,
    name: &str,
    role: TokenRole,
    group: Option<&str>,
    machine_id: Option<&str>,
) -> Result<CreatedToken> {
    let trimmed = name.trim();
    if trimmed.is_empty() {
        bail!("token name must not be empty");
    }
    if let Some(id) = machine_id {
        crate::machine_identity::validate_machine_id(id)?;
    }

    let mut random_bytes = [0u8; 32];
    getrandom::fill(&mut random_bytes)
        .map_err(|error| anyhow!("generate token entropy: {error}"))?;
    let secret = format!("{TOKEN_PREFIX}{}", URL_SAFE_NO_PAD.encode(random_bytes));
    let hash = super::sha256_hex(secret.as_bytes());
    let id = uuid::Uuid::now_v7().to_string();
    let created_ms = super::now_ms();

    conn.execute(
        "INSERT INTO tokens (id, name, role, group_name, machine_id, token_hash, created_ms)
         VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7)",
        params![
            id,
            trimmed,
            role.as_str(),
            group,
            machine_id,
            hash,
            created_ms
        ],
    )
    .context("insert sync token")?;

    Ok(CreatedToken {
        record: TokenRecord {
            id,
            name: trimmed.to_string(),
            role,
            group: group.map(ToString::to_string),
            machine_id: machine_id.map(ToString::to_string),
            created_ms,
            revoked_ms: None,
            last_used_ms: None,
        },
        secret,
    })
}

pub fn list_tokens(conn: &Connection) -> Result<Vec<TokenRecord>> {
    let mut stmt = conn.prepare(
        "SELECT id, name, role, group_name, machine_id, created_ms, revoked_ms, last_used_ms
         FROM tokens
         ORDER BY created_ms DESC",
    )?;
    let rows = stmt.query_map([], |row| {
        let role_raw: String = row.get(2)?;
        Ok(TokenRecord {
            id: row.get(0)?,
            name: row.get(1)?,
            role: TokenRole::parse(&role_raw).unwrap_or(TokenRole::Read),
            group: row.get(3)?,
            machine_id: row.get(4)?,
            created_ms: row.get(5)?,
            revoked_ms: row.get(6)?,
            last_used_ms: row.get(7)?,
        })
    })?;
    let mut out = Vec::new();
    for row in rows {
        out.push(row?);
    }
    Ok(out)
}

pub fn count_active_tokens(conn: &Connection) -> Result<usize> {
    let count: i64 = conn.query_row(
        "SELECT COUNT(*) FROM tokens WHERE revoked_ms IS NULL",
        [],
        |row| row.get(0),
    )?;
    Ok(count.max(0) as usize)
}

/// Revoke all active tokens matching `selector` (either exact token ID or exact token name).
pub fn revoke_token(conn: &Connection, selector: &str) -> Result<usize> {
    let trimmed = selector.trim();
    if trimmed.is_empty() {
        bail!("token selector must not be empty");
    }
    let now = super::now_ms();
    let updated = conn.execute(
        "UPDATE tokens SET revoked_ms = ?1
         WHERE revoked_ms IS NULL AND (id = ?2 OR name = ?2)",
        params![now, trimmed],
    )?;
    Ok(updated)
}

/// Verify a raw bearer token in constant time; updates `last_used_ms` on success.
pub fn authenticate_token(conn: &Connection, raw_token: &str) -> Result<Option<TokenRecord>> {
    Ok(authenticate_token_with_touch(conn, raw_token)?.map(|(rec, _)| rec))
}

/// Verify a raw bearer token in constant time; returns `(TokenRecord, last_used_updated)` so
/// callers know whether SQLite was actually mutated without relying on `conn.changes()`.
pub fn authenticate_token_with_touch(
    conn: &Connection,
    raw_token: &str,
) -> Result<Option<(TokenRecord, bool)>> {
    let trimmed = raw_token.trim();
    if !trimmed.starts_with(TOKEN_PREFIX) {
        return Ok(None);
    }
    let candidate_hash = super::sha256_hex(trimmed.as_bytes());
    struct TokenRow {
        id: String,
        name: String,
        role_raw: String,
        group: Option<String>,
        machine_id: Option<String>,
        stored_hash: String,
        created_ms: i64,
        revoked_ms: Option<i64>,
        last_used_ms: Option<i64>,
    }
    let row: Option<TokenRow> = conn
        .query_row(
            "SELECT id, name, role, group_name, machine_id, token_hash, created_ms, revoked_ms, last_used_ms
             FROM tokens
             WHERE token_hash = ?1",
            params![candidate_hash],
            |row| {
                Ok(TokenRow {
                    id: row.get(0)?,
                    name: row.get(1)?,
                    role_raw: row.get(2)?,
                    group: row.get(3)?,
                    machine_id: row.get(4)?,
                    stored_hash: row.get(5)?,
                    created_ms: row.get(6)?,
                    revoked_ms: row.get(7)?,
                    last_used_ms: row.get(8)?,
                })
            },
        )
        .optional()?;

    let Some(TokenRow {
        id,
        name,
        role_raw,
        group,
        machine_id,
        stored_hash,
        created_ms,
        revoked_ms,
        last_used_ms,
    }) = row
    else {
        return Ok(None);
    };

    if stored_hash
        .as_bytes()
        .ct_eq(candidate_hash.as_bytes())
        .unwrap_u8()
        != 1
    {
        return Ok(None);
    }
    if revoked_ms.is_some() {
        return Ok(None);
    }

    let now = super::now_ms();
    // Throttle `last_used_ms` persistence to once per minute so read-only polling (`GET /v1/push/state`,
    // `GET /v1/records`, `GET /v1/search`) performs zero SQLite WAL writes on idle hubs.
    let mut touched = false;
    if last_used_ms.is_none_or(|prev| now.saturating_sub(prev) >= 60_000)
        && conn
            .execute(
                "UPDATE tokens SET last_used_ms = ?1 WHERE id = ?2",
                params![now, id],
            )
            .is_ok_and(|n| n > 0)
    {
        touched = true;
    }

    Ok(Some((
        TokenRecord {
            id,
            name,
            role: TokenRole::parse(&role_raw)?,
            group,
            machine_id,
            created_ms,
            revoked_ms: None,
            last_used_ms: Some(if touched {
                now
            } else {
                last_used_ms.unwrap_or(now)
            }),
        },
        touched,
    )))
}
