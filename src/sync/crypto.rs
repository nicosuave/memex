//! Client-side Tier 2 encryption for depot heads and blobs.
//!
//! Each encrypted [`Head`] keeps only the minimal GC/routing envelope visible to the depot
//! (`machine`, `generation`, `blobs` with stored ciphertext lengths, `retired`, `trusted`,
//! `committed_at_ms`, and `folded_origins` on `FOLDS`). Everything else—Tantivy `meta.json`,
//! `files`, `data`, `folds`, hot ranges, digests, and per-blob data encryption keys—is
//! zstd-compressed and AEAD-encrypted inside `Head.manifest` (`mxm1.<base64>`).
//!
//! Blobs are encrypted in 4 KiB plaintext chunks (matching [`super::pages::PAGE_BYTES`]) with
//! per-blob random ChaCha20-Poly1305 DEKs, deterministic chunk nonces, and AAD binding
//! `(machine, blob_id, chunk_index, is_final)`. That preserves random-access HTTP range reads
//! with zero extra round-trips.
//!
//! `push`-only sandboxes hold only the vault public key (`mxp1...`) plus a local machine-only
//! `sync/self.key` (never sent to the depot) so they can decrypt their own previous head for
//! incremental pushes without being able to read any other machine's history.

use super::hex;
use crate::config::SyncConfig;
use anyhow::{Context, Result, anyhow, bail};
use base64::Engine as _;
use base64::engine::general_purpose::STANDARD_NO_PAD as B64;
use chacha20poly1305::aead::{Aead, Payload};
use chacha20poly1305::{ChaCha20Poly1305, KeyInit, Nonce};
use hkdf::Hkdf;
use memex_depot::{Blob, FileSpan, Fold, FoldedOrigin, Head};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::collections::{BTreeMap, HashMap};
use std::io::Write;
use std::ops::Range;
use std::path::Path;
use x25519_dalek::{PublicKey as X25519Public, StaticSecret};

pub const PRIVATE_KEY_PREFIX: &str = "mxk1";
pub const PUBLIC_KEY_PREFIX: &str = "mxp1";
pub const ENCRYPTION_KEY_ENV: &str = "MEMEX_SYNC_ENCRYPTION_KEY";
pub const DECRYPTION_KEYS_ENV: &str = "MEMEX_SYNC_DECRYPTION_KEYS";

const MANIFEST_PREFIX: &str = "mxm1";
const FORMAT_VERSION: u32 = 1;
const ALGORITHM: &str = "x25519-chacha20poly1305-zstd";
const WRAP_INFO: &[u8] = b"memex-sync-wrap-v1";
const KEY_ID_DOMAIN: &[u8] = b"memex-sync-key-id-v1\0";
const SELF_KEY_ID_DOMAIN: &[u8] = b"memex-sync-self-key-v1\0";
const CHUNK_AAD_DOMAIN: &[u8] = b"memex-sync-chunk-v1\0";
const MANIFEST_WRAP_AAD_DOMAIN: &[u8] = b"memex-sync-manifest-wrap-v1\0";
const MANIFEST_PAYLOAD_AAD_DOMAIN: &[u8] = b"memex-sync-manifest-v1\0";

/// Plaintext chunk size inside an encrypted blob. Matches `PAGE_BYTES` (4 KiB) 1:1 so paged
/// searches have zero read amplification.
pub(super) const CHUNK_PLAIN_BYTES: u64 = 4096;
pub(super) const TAG_BYTES: u64 = 16;

#[derive(Clone)]
pub struct VaultPublicKey {
    bytes: [u8; 32],
    key_id: String,
}

impl VaultPublicKey {
    pub fn from_bytes(bytes: [u8; 32]) -> Self {
        let key_id = compute_id(KEY_ID_DOMAIN, &bytes);
        Self { bytes, key_id }
    }

    pub fn parse(encoded: &str) -> Result<Self> {
        let bytes = decode_prefixed_key(encoded.trim(), PUBLIC_KEY_PREFIX)?;
        Ok(Self::from_bytes(bytes))
    }

    pub fn encode(&self) -> String {
        format!("{PUBLIC_KEY_PREFIX}.{}", hex(&self.bytes))
    }

    pub fn key_id(&self) -> &str {
        &self.key_id
    }

    fn x25519(&self) -> X25519Public {
        X25519Public::from(self.bytes)
    }
}

impl std::fmt::Debug for VaultPublicKey {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "VaultPublicKey({})", self.key_id)
    }
}

#[derive(Clone)]
pub struct VaultPrivateKey {
    secret: StaticSecret,
    public: VaultPublicKey,
}

impl VaultPrivateKey {
    pub fn generate() -> Result<Self> {
        let mut bytes = [0u8; 32];
        getrandom::fill(&mut bytes).map_err(|error| anyhow!("generate key bytes: {error}"))?;
        Ok(Self::from_bytes(bytes))
    }

    pub fn from_bytes(bytes: [u8; 32]) -> Self {
        let secret = StaticSecret::from(bytes);
        let public = VaultPublicKey::from_bytes(X25519Public::from(&secret).to_bytes());
        Self { secret, public }
    }

    pub fn parse(encoded: &str) -> Result<Self> {
        let bytes = decode_prefixed_key(encoded.trim(), PRIVATE_KEY_PREFIX)?;
        Ok(Self::from_bytes(bytes))
    }

    pub fn encode(&self) -> String {
        format!("{PRIVATE_KEY_PREFIX}.{}", hex(&self.secret.to_bytes()))
    }

    pub fn public_key(&self) -> &VaultPublicKey {
        &self.public
    }

    pub fn key_id(&self) -> &str {
        self.public.key_id()
    }
}

impl std::fmt::Debug for VaultPrivateKey {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "VaultPrivateKey({})", self.public.key_id)
    }
}

/// Local symmetric key held only on a `push`-only machine (`sync/self.key`, `0o600`), never sent
/// to the depot. Lets that machine decrypt its own previous manifest on subsequent pushes without
/// giving either the depot or other sandboxes access.
#[derive(Clone)]
pub(super) struct SelfKey {
    bytes: [u8; 32],
    key_id: String,
}

impl SelfKey {
    pub fn load_or_create(sync_dir: &Path) -> Result<Self> {
        let path = sync_dir.join("self.key");
        if let Ok(contents) = std::fs::read_to_string(&path)
            && let Ok(bytes) = decode_fixed_hex::<32>(contents.trim())
        {
            return Ok(Self::from_bytes(bytes));
        }
        let mut bytes = [0u8; 32];
        getrandom::fill(&mut bytes).map_err(|error| anyhow!("generate self key: {error}"))?;
        let mut file = tempfile::NamedTempFile::new_in(sync_dir)?;
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            file.as_file()
                .set_permissions(std::fs::Permissions::from_mode(0o600))?;
        }
        file.write_all(hex(&bytes).as_bytes())?;
        file.persist(&path)?;
        Ok(Self::from_bytes(bytes))
    }

    fn from_bytes(bytes: [u8; 32]) -> Self {
        let key_id = compute_id(SELF_KEY_ID_DOMAIN, &bytes);
        Self { bytes, key_id }
    }

    pub fn key_id(&self) -> &str {
        &self.key_id
    }
}

/// Configured encryption/decryption keys for this machine.
#[derive(Clone, Default, Debug)]
pub struct KeyRing {
    encrypt_to: Option<VaultPublicKey>,
    decrypt_with: HashMap<String, VaultPrivateKey>,
}

impl KeyRing {
    /// Load keys from `MEMEX_SYNC_ENCRYPTION_KEY` / `[sync] encryption_key` and optional
    /// rotation keys from `MEMEX_SYNC_DECRYPTION_KEYS` / `[sync] decryption_keys`.
    pub fn resolve(config: &SyncConfig) -> Result<Self> {
        let mut ring = Self::default();
        let primary = std::env::var(ENCRYPTION_KEY_ENV)
            .ok()
            .filter(|value| !value.trim().is_empty())
            .or_else(|| config.encryption_key.clone());
        if let Some(raw) = primary {
            let trimmed = raw.trim();
            if trimmed.starts_with(PRIVATE_KEY_PREFIX) {
                let private = VaultPrivateKey::parse(trimmed)?;
                ring.encrypt_to = Some(private.public_key().clone());
                ring.decrypt_with
                    .insert(private.key_id().to_string(), private);
            } else if trimmed.starts_with(PUBLIC_KEY_PREFIX) {
                let public = VaultPublicKey::parse(trimmed)?;
                ring.encrypt_to = Some(public);
            } else {
                bail!(
                    "invalid sync encryption key: expected '{PRIVATE_KEY_PREFIX}.<hex>' \
                     (private) or '{PUBLIC_KEY_PREFIX}.<hex>' (public)"
                );
            }
        }
        let extra_env = std::env::var(DECRYPTION_KEYS_ENV).ok().unwrap_or_default();
        let extra = extra_env
            .split(',')
            .map(str::trim)
            .filter(|value| !value.is_empty())
            .chain(config.decryption_keys.iter().map(String::as_str));
        for raw in extra {
            let private = VaultPrivateKey::parse(raw)
                .context("invalid key in sync decryption_keys (expected private mxk1 key)")?;
            ring.decrypt_with
                .insert(private.key_id().to_string(), private);
        }
        Ok(ring)
    }

    pub fn encrypt_key(&self) -> Option<&VaultPublicKey> {
        self.encrypt_to.as_ref()
    }

    pub fn can_decrypt(&self) -> bool {
        !self.decrypt_with.is_empty()
    }

    #[cfg(test)]
    pub fn with_public(public: VaultPublicKey) -> Self {
        Self {
            encrypt_to: Some(public),
            decrypt_with: HashMap::new(),
        }
    }

    #[cfg(test)]
    pub fn with_private(private: VaultPrivateKey) -> Self {
        let mut ring = Self {
            encrypt_to: Some(private.public_key().clone()),
            decrypt_with: HashMap::new(),
        };
        ring.decrypt_with
            .insert(private.key_id().to_string(), private);
        ring
    }

    #[cfg(test)]
    pub fn add_decryption_key(&mut self, private: VaultPrivateKey) {
        self.decrypt_with
            .insert(private.key_id().to_string(), private);
    }

    fn missing_key_error(&self, key_id: &str, context: &str) -> anyhow::Error {
        if self.encrypt_to.is_some() && self.decrypt_with.is_empty() {
            anyhow!(
                "cannot decrypt {context} (key {key_id}): only a public ({PUBLIC_KEY_PREFIX}) \
                 key is configured; configure the private ({PRIVATE_KEY_PREFIX}) key in \
                 `[sync] encryption_key` or {ENCRYPTION_KEY_ENV} to read encrypted history"
            )
        } else {
            anyhow!(
                "cannot decrypt {context} (key {key_id}): configure the matching private \
                 ({PRIVATE_KEY_PREFIX}) key in `[sync] encryption_key` / `decryption_keys` \
                 or {ENCRYPTION_KEY_ENV}"
            )
        }
    }

    /// Seal `plain_head`'s `meta`, `files`, `data`, `folds`, and `blob_keys` into an encrypted
    /// Tier 2 wire [`Head`].
    ///
    /// When `self_key` is provided (for a `push`-only sandbox without a private vault key), the
    /// manifest DEK is also wrapped to `self_key` so the sandbox can open its own previous head.
    pub(super) fn seal_head(
        &self,
        plain_head: &Head,
        stored_blobs: BTreeMap<String, Blob>,
        blob_keys: BTreeMap<String, BlobKey>,
        self_key: Option<&SelfKey>,
    ) -> Result<Head> {
        let recipient = self
            .encrypt_key()
            .ok_or_else(|| anyhow!("no sync encryption key configured"))?;
        let manifest = Manifest {
            v: FORMAT_VERSION,
            meta: plain_head.meta.clone(),
            files: plain_head.files.clone(),
            data: plain_head.data.clone(),
            folds: plain_head.folds.clone(),
            blobs: blob_keys,
        };
        let encoded = serde_json::to_vec(&manifest)?;
        let compressed = zstd::encode_all(&encoded[..], 3)?;

        let mut manifest_dek = [0u8; 32];
        getrandom::fill(&mut manifest_dek)
            .map_err(|error| anyhow!("generate manifest DEK: {error}"))?;

        let blobs_digest = blobs_commitment(&stored_blobs);
        let payload_aad =
            manifest_payload_aad(&plain_head.machine, plain_head.generation, &blobs_digest);
        let ciphertext = aead_encrypt(&manifest_dek, &[0u8; 12], &compressed, &payload_aad)?;

        let wrap_aad = manifest_wrap_aad(&plain_head.machine, plain_head.generation);
        let (eph_pk, kek) = generate_ephemeral_kek(recipient)?;
        let wrapped_dek = aead_encrypt(&kek, &[0u8; 12], &manifest_dek, &wrap_aad)?;

        let self_wrap = match self_key {
            Some(sk) => {
                let mut nonce = [0u8; 12];
                getrandom::fill(&mut nonce)
                    .map_err(|error| anyhow!("generate self-wrap nonce: {error}"))?;
                let wrapped = aead_encrypt(&sk.bytes, &nonce, &manifest_dek, &wrap_aad)?;
                Some(SelfWrap {
                    key_id: sk.key_id().to_string(),
                    nonce: B64.encode(nonce),
                    wrapped_dek: B64.encode(wrapped),
                })
            }
            None => None,
        };

        let envelope = ManifestEnvelope {
            v: FORMAT_VERSION,
            alg: ALGORITHM.to_string(),
            key_id: recipient.key_id().to_string(),
            ephemeral_pk: B64.encode(eph_pk.as_bytes()),
            wrapped_dek: B64.encode(wrapped_dek),
            self_wrap,
            ciphertext: B64.encode(ciphertext),
        };
        let manifest_token = format!(
            "{MANIFEST_PREFIX}.{}",
            B64.encode(serde_json::to_vec(&envelope)?)
        );

        let folded_origins: Vec<FoldedOrigin> = plain_head
            .folds
            .iter()
            .flat_map(|fold| &fold.origins)
            .map(|origin| FoldedOrigin {
                machine: origin.machine.clone(),
                generation: origin.generation,
                committed_at_ms: origin.committed_at_ms,
            })
            .collect();

        Ok(Head {
            machine: plain_head.machine.clone(),
            generation: plain_head.generation,
            meta: serde_json::Value::Null,
            files: BTreeMap::new(),
            blobs: stored_blobs,
            data: BTreeMap::new(),
            folds: Vec::new(),
            manifest: Some(manifest_token),
            folded_origins,
            trusted: plain_head.trusted,
            retired: plain_head.retired.clone(),
            committed_at_ms: plain_head.committed_at_ms,
        })
    }

    /// Open a wire [`Head`], decrypting its manifest if present or passing plaintext through.
    pub(super) fn open_head(&self, wire: &Head, self_key: Option<&SelfKey>) -> Result<OpenedHead> {
        let Some(token) = &wire.manifest else {
            return Ok(OpenedHead::plaintext(wire.clone()));
        };
        let context = format!("manifest of '{}'", wire.machine);
        let encoded = token
            .strip_prefix(MANIFEST_PREFIX)
            .and_then(|rest| rest.strip_prefix('.'))
            .ok_or_else(|| anyhow!("unreadable {context}: expected '{MANIFEST_PREFIX}.' prefix"))?;
        let envelope_bytes = B64
            .decode(encoded)
            .with_context(|| format!("invalid base64 in {context}"))?;
        let envelope: ManifestEnvelope = serde_json::from_slice(&envelope_bytes)
            .with_context(|| format!("unreadable {context}"))?;
        if envelope.v != FORMAT_VERSION || envelope.alg != ALGORITHM {
            bail!(
                "unsupported encryption format v{} ({}) in {context}",
                envelope.v,
                envelope.alg
            );
        }

        let wrap_aad = manifest_wrap_aad(&wire.machine, wire.generation);
        let manifest_dek: [u8; 32] = if let Some(private) = self.decrypt_with.get(&envelope.key_id)
        {
            let eph_pk = decode_b64_fixed::<32>(&envelope.ephemeral_pk)
                .with_context(|| format!("invalid ephemeral key in {context}"))?;
            let wrapped = B64
                .decode(&envelope.wrapped_dek)
                .with_context(|| format!("invalid wrapped key in {context}"))?;
            let kek = derive_wrap_kek(
                &private.secret,
                &X25519Public::from(eph_pk),
                private.public_key(),
            )?;
            let dek = aead_decrypt(&kek, &[0u8; 12], &wrapped, &wrap_aad)
                .with_context(|| format!("authenticate and unwrap {context}"))?;
            dek.try_into()
                .map_err(|_| anyhow!("unexpected manifest DEK length in {context}"))?
        } else if let (Some(sk), Some(sw)) = (self_key, &envelope.self_wrap)
            && sw.key_id == sk.key_id()
        {
            let nonce = decode_b64_fixed::<12>(&sw.nonce)
                .with_context(|| format!("invalid self-wrap nonce in {context}"))?;
            let wrapped = B64
                .decode(&sw.wrapped_dek)
                .with_context(|| format!("invalid self-wrap ciphertext in {context}"))?;
            let dek = aead_decrypt(&sk.bytes, &nonce, &wrapped, &wrap_aad)
                .with_context(|| format!("authenticate and unwrap self-wrapped {context}"))?;
            dek.try_into()
                .map_err(|_| anyhow!("unexpected manifest DEK length in {context}"))?
        } else {
            return Err(self.missing_key_error(&envelope.key_id, &context));
        };

        let ciphertext = B64
            .decode(&envelope.ciphertext)
            .with_context(|| format!("invalid ciphertext in {context}"))?;
        let blobs_digest = blobs_commitment(&wire.blobs);
        let payload_aad = manifest_payload_aad(&wire.machine, wire.generation, &blobs_digest);
        let compressed = aead_decrypt(&manifest_dek, &[0u8; 12], &ciphertext, &payload_aad)
            .with_context(|| format!("authenticate and decrypt {context}"))?;
        let json_bytes =
            zstd::decode_all(&compressed[..]).with_context(|| format!("decompress {context}"))?;
        let manifest: Manifest =
            serde_json::from_slice(&json_bytes).with_context(|| format!("parse {context}"))?;
        if manifest.v != FORMAT_VERSION {
            bail!("unsupported manifest schema v{} in {context}", manifest.v);
        }

        // Validate every blob key against the wire head's stored sizes and build ciphers.
        let mut ciphers = HashMap::with_capacity(manifest.blobs.len());
        let mut plain_blobs = BTreeMap::new();
        for (blob_id, key) in &manifest.blobs {
            let Some(stored) = wire.blobs.get(blob_id) else {
                bail!("blob '{blob_id}' in {context} is missing from head blobs");
            };
            if key.chunk_bytes == 0 {
                bail!("zero chunk size for blob '{blob_id}' in {context}");
            }
            let expected = ciphertext_len(key.plaintext_bytes, key.chunk_bytes);
            if expected != stored.bytes {
                bail!(
                    "blob '{blob_id}' length mismatch in {context}: stored {} bytes, expected \
                     {expected} for {} plaintext bytes",
                    stored.bytes,
                    key.plaintext_bytes
                );
            }
            let cipher = BlobCipher::from_key(&wire.machine, blob_id, key)?;
            ciphers.insert(blob_id.clone(), cipher);
            plain_blobs.insert(
                blob_id.clone(),
                Blob {
                    bytes: key.plaintext_bytes,
                },
            );
        }

        // Validate every file/data/fold span fits inside its authenticated plaintext blob.
        let all_spans = manifest
            .files
            .iter()
            .chain(&manifest.data)
            .map(|(name, span)| (name.as_str(), span))
            .chain(manifest.folds.iter().flat_map(|fold| {
                fold.files
                    .iter()
                    .map(|(name, span)| (name.as_str(), span))
                    .chain(fold.archive.iter().map(|span| ("archive", span)))
            }));
        for (name, span) in all_spans {
            let fits = plain_blobs.get(&span.blob).is_some_and(|blob| {
                span.offset
                    .checked_add(span.bytes)
                    .is_some_and(|end| end <= blob.bytes)
            });
            if !fits {
                bail!("span '{name}' is outside its plaintext blob in {context}");
            }
        }

        let head = Head {
            machine: wire.machine.clone(),
            generation: wire.generation,
            meta: manifest.meta,
            files: manifest.files,
            blobs: plain_blobs,
            data: manifest.data,
            folds: manifest.folds,
            manifest: None,
            folded_origins: Vec::new(),
            trusted: wire.trusted,
            retired: wire.retired.clone(),
            committed_at_ms: wire.committed_at_ms,
        };
        Ok(OpenedHead {
            head,
            ciphers,
            key_id: Some(envelope.key_id),
            blob_keys: manifest.blobs,
        })
    }
}

/// A wire [`Head`] after opening (or passing through if plaintext).
#[derive(Clone)]
pub(super) struct OpenedHead {
    /// Decrypted (or plaintext) head with populated `meta`, `files`, `data`, `folds`, and
    /// plaintext `blobs[*].bytes`.
    pub head: Head,
    /// Per-blob ciphers for encrypted blobs in this head (empty for plaintext heads).
    pub ciphers: HashMap<String, BlobCipher>,
    /// Vault key ID that encrypted this head (`None` for plaintext heads).
    pub key_id: Option<String>,
    /// Per-blob keys from the manifest (for carrying over unchanged blobs on push/fold).
    pub blob_keys: BTreeMap<String, BlobKey>,
}

impl OpenedHead {
    pub fn plaintext(head: Head) -> Self {
        Self {
            head,
            ciphers: HashMap::new(),
            key_id: None,
            blob_keys: BTreeMap::new(),
        }
    }
}

/// Per-blob key material stored inside the encrypted [`Manifest`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub(super) struct BlobKey {
    pub dek: String,
    pub chunk_bytes: u64,
    pub plaintext_bytes: u64,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
struct Manifest {
    v: u32,
    #[serde(default, skip_serializing_if = "serde_json::Value::is_null")]
    meta: serde_json::Value,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    files: BTreeMap<String, FileSpan>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    data: BTreeMap<String, FileSpan>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    folds: Vec<Fold>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    blobs: BTreeMap<String, BlobKey>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
struct ManifestEnvelope {
    v: u32,
    alg: String,
    key_id: String,
    ephemeral_pk: String,
    wrapped_dek: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    self_wrap: Option<SelfWrap>,
    ciphertext: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
struct SelfWrap {
    key_id: String,
    nonce: String,
    wrapped_dek: String,
}

/// Per-blob chunked AEAD cipher.
#[derive(Clone)]
pub(super) struct BlobCipher {
    machine: String,
    blob_id: String,
    dek: [u8; 32],
    chunk_plain: u64,
    plaintext_bytes: u64,
}

impl BlobCipher {
    /// Generate a fresh random DEK for a new blob.
    pub fn create(machine: &str, blob_id: &str, plaintext_bytes: u64) -> Result<(Self, BlobKey)> {
        let mut dek = [0u8; 32];
        getrandom::fill(&mut dek).map_err(|error| anyhow!("generate DEK: {error}"))?;
        let key = BlobKey {
            dek: B64.encode(dek),
            chunk_bytes: CHUNK_PLAIN_BYTES,
            plaintext_bytes,
        };
        let cipher = Self {
            machine: machine.to_string(),
            blob_id: blob_id.to_string(),
            dek,
            chunk_plain: CHUNK_PLAIN_BYTES,
            plaintext_bytes,
        };
        Ok((cipher, key))
    }

    /// Reconstruct a cipher from a [`BlobKey`].
    pub fn from_key(machine: &str, blob_id: &str, key: &BlobKey) -> Result<Self> {
        let dek = decode_b64_fixed::<32>(&key.dek)
            .with_context(|| format!("invalid DEK for blob '{blob_id}' of '{machine}'"))?;
        Ok(Self {
            machine: machine.to_string(),
            blob_id: blob_id.to_string(),
            dek,
            chunk_plain: key.chunk_bytes,
            plaintext_bytes: key.plaintext_bytes,
        })
    }

    pub fn ciphertext_bytes(&self) -> u64 {
        ciphertext_len(self.plaintext_bytes, self.chunk_plain)
    }

    pub fn chunk_cipher_bytes(&self) -> u64 {
        self.chunk_plain + TAG_BYTES
    }

    pub fn num_chunks(&self) -> u64 {
        if self.plaintext_bytes == 0 {
            0
        } else {
            self.plaintext_bytes.div_ceil(self.chunk_plain)
        }
    }

    /// Ciphertext byte offset where the chunk containing `plain_offset` starts.
    pub fn cipher_offset(&self, plain_offset: u64) -> u64 {
        (plain_offset / self.chunk_plain) * self.chunk_cipher_bytes()
    }

    /// Ciphertext byte range covering `plain_range`, plus the `(first_chunk, end_chunk)` indices.
    pub fn cipher_range_for(&self, plain_range: Range<u64>) -> Result<(Range<u64>, u64, u64)> {
        if plain_range.end > self.plaintext_bytes || plain_range.start > plain_range.end {
            bail!(
                "range {}..{} is outside plaintext blob {} ({} bytes)",
                plain_range.start,
                plain_range.end,
                self.blob_id,
                self.plaintext_bytes
            );
        }
        if plain_range.is_empty() {
            return Ok((0..0, 0, 0));
        }
        let first_chunk = plain_range.start / self.chunk_plain;
        let end_chunk = plain_range.end.div_ceil(self.chunk_plain);
        let c_start = first_chunk * self.chunk_cipher_bytes();
        let c_end = if end_chunk == self.num_chunks() {
            self.ciphertext_bytes()
        } else {
            end_chunk * self.chunk_cipher_bytes()
        };
        Ok((c_start..c_end, first_chunk, end_chunk))
    }

    /// Encrypt one plaintext chunk at `chunk_index`.
    pub fn encrypt_chunk(&self, chunk_index: u64, plaintext: &[u8]) -> Result<Vec<u8>> {
        let is_final = chunk_index + 1 == self.num_chunks();
        let nonce = chunk_nonce(chunk_index);
        let aad = chunk_aad(&self.machine, &self.blob_id, chunk_index, is_final);
        aead_encrypt(&self.dek, &nonce, plaintext, &aad)
    }

    /// Encrypt the slice of ciphertext covering `part_cipher_range` (for one depot upload part).
    pub fn encrypt_part(
        &self,
        part_cipher_range: Range<u64>,
        read_plain: impl Fn(Range<u64>) -> Result<Vec<u8>>,
    ) -> Result<Vec<u8>> {
        if part_cipher_range.is_empty() {
            return Ok(Vec::new());
        }
        let chunk_cipher = self.chunk_cipher_bytes();
        let first_chunk = part_cipher_range.start / chunk_cipher;
        let last_chunk = (part_cipher_range.end - 1) / chunk_cipher;
        let mut out =
            Vec::with_capacity((part_cipher_range.end - part_cipher_range.start) as usize);
        for chunk in first_chunk..=last_chunk {
            let p_start = chunk * self.chunk_plain;
            let p_end = ((chunk + 1) * self.chunk_plain).min(self.plaintext_bytes);
            let plain = read_plain(p_start..p_end)?;
            if plain.len() as u64 != p_end - p_start {
                bail!(
                    "expected {} plaintext bytes for chunk {chunk}, got {}",
                    p_end - p_start,
                    plain.len()
                );
            }
            let ct = self.encrypt_chunk(chunk, &plain)?;
            let c_start = chunk * chunk_cipher;
            let c_end = c_start + ct.len() as u64;
            let from = (part_cipher_range.start.max(c_start) - c_start) as usize;
            let to = (part_cipher_range.end.min(c_end) - c_start) as usize;
            out.extend_from_slice(&ct[from..to]);
        }
        Ok(out)
    }

    /// Decrypt chunks `first_chunk..end_chunk` from `ciphertext` and slice to `plain_range`.
    pub fn decrypt_range(
        &self,
        first_chunk: u64,
        end_chunk: u64,
        ciphertext: &[u8],
        plain_range: Range<u64>,
    ) -> Result<Vec<u8>> {
        if plain_range.is_empty() {
            return Ok(Vec::new());
        }
        let num_chunks = self.num_chunks();
        let chunk_cipher = self.chunk_cipher_bytes() as usize;
        let mut plain_all =
            Vec::with_capacity(((end_chunk - first_chunk) * self.chunk_plain) as usize);
        let mut cursor = 0usize;
        for chunk in first_chunk..end_chunk {
            let is_final = chunk + 1 == num_chunks;
            let expected_plain = if is_final {
                (self.plaintext_bytes - chunk * self.chunk_plain) as usize
            } else {
                self.chunk_plain as usize
            };
            let expected_cipher = expected_plain + TAG_BYTES as usize;
            debug_assert!(expected_cipher <= chunk_cipher);
            let end = cursor + expected_cipher;
            if end > ciphertext.len() {
                bail!(
                    "truncated ciphertext for blob {} chunk {chunk}: need {end}, got {}",
                    self.blob_id,
                    ciphertext.len()
                );
            }
            let nonce = chunk_nonce(chunk);
            let aad = chunk_aad(&self.machine, &self.blob_id, chunk, is_final);
            let plain = aead_decrypt(&self.dek, &nonce, &ciphertext[cursor..end], &aad)
                .with_context(|| {
                    format!(
                        "authenticate and decrypt blob '{}' of '{}' (chunk {chunk})",
                        self.blob_id, self.machine
                    )
                })?;
            plain_all.extend_from_slice(&plain);
            cursor = end;
        }
        if cursor != ciphertext.len() {
            bail!(
                "unexpected trailing ciphertext bytes in blob {} ({} vs {})",
                self.blob_id,
                ciphertext.len(),
                cursor
            );
        }
        let base = first_chunk * self.chunk_plain;
        let from = (plain_range.start - base) as usize;
        let to = (plain_range.end - base) as usize;
        Ok(plain_all[from..to].to_vec())
    }
}

pub(super) fn ciphertext_len(plaintext_bytes: u64, chunk_plain: u64) -> u64 {
    if plaintext_bytes == 0 {
        0
    } else {
        plaintext_bytes + plaintext_bytes.div_ceil(chunk_plain) * TAG_BYTES
    }
}

fn compute_id(domain: &[u8], bytes: &[u8; 32]) -> String {
    let mut hash = Sha256::new();
    hash.update(domain);
    hash.update(bytes);
    hex(&hash.finalize()[..8])
}

fn blobs_commitment(blobs: &BTreeMap<String, Blob>) -> [u8; 32] {
    let mut hash = Sha256::new();
    for (id, blob) in blobs {
        hash.update(id.as_bytes());
        hash.update([0]);
        hash.update(blob.bytes.to_le_bytes());
    }
    hash.finalize().into()
}

fn generate_ephemeral_kek(recipient: &VaultPublicKey) -> Result<(X25519Public, [u8; 32])> {
    let mut bytes = [0u8; 32];
    getrandom::fill(&mut bytes).map_err(|error| anyhow!("generate ephemeral key: {error}"))?;
    let eph_sk = StaticSecret::from(bytes);
    let eph_pk = X25519Public::from(&eph_sk);
    let kek = derive_wrap_kek(&eph_sk, &recipient.x25519(), recipient)?;
    Ok((eph_pk, kek))
}

fn derive_wrap_kek(
    secret: &StaticSecret,
    peer_pk: &X25519Public,
    recipient: &VaultPublicKey,
) -> Result<[u8; 32]> {
    let shared = secret.diffie_hellman(peer_pk);
    if !shared.was_contributory() {
        bail!("non-contributory X25519 shared secret");
    }
    let eph_pk = if peer_pk.as_bytes() == &recipient.bytes {
        X25519Public::from(secret)
    } else {
        *peer_pk
    };
    let mut salt = [0u8; 64];
    salt[..32].copy_from_slice(eph_pk.as_bytes());
    salt[32..].copy_from_slice(&recipient.bytes);
    let hkdf = Hkdf::<Sha256>::new(Some(&salt), shared.as_bytes());
    let mut kek = [0u8; 32];
    hkdf.expand(WRAP_INFO, &mut kek)
        .map_err(|error| anyhow!("HKDF expand failed: {error}"))?;
    Ok(kek)
}

fn chunk_nonce(chunk_index: u64) -> [u8; 12] {
    let mut nonce = [0u8; 12];
    nonce[4..].copy_from_slice(&chunk_index.to_le_bytes());
    nonce
}

fn chunk_aad(machine: &str, blob_id: &str, chunk_index: u64, is_final: bool) -> Vec<u8> {
    let mut aad =
        Vec::with_capacity(CHUNK_AAD_DOMAIN.len() + machine.len() + blob_id.len() + 2 + 8 + 1);
    aad.extend_from_slice(CHUNK_AAD_DOMAIN);
    aad.extend_from_slice(machine.as_bytes());
    aad.push(0);
    aad.extend_from_slice(blob_id.as_bytes());
    aad.push(0);
    aad.extend_from_slice(&chunk_index.to_le_bytes());
    aad.push(u8::from(is_final));
    aad
}

fn manifest_wrap_aad(machine: &str, generation: u64) -> Vec<u8> {
    let mut aad = Vec::with_capacity(MANIFEST_WRAP_AAD_DOMAIN.len() + machine.len() + 9);
    aad.extend_from_slice(MANIFEST_WRAP_AAD_DOMAIN);
    aad.extend_from_slice(machine.as_bytes());
    aad.push(0);
    aad.extend_from_slice(&generation.to_le_bytes());
    aad
}

fn manifest_payload_aad(machine: &str, generation: u64, blobs_digest: &[u8; 32]) -> Vec<u8> {
    let mut aad = Vec::with_capacity(MANIFEST_PAYLOAD_AAD_DOMAIN.len() + machine.len() + 41);
    aad.extend_from_slice(MANIFEST_PAYLOAD_AAD_DOMAIN);
    aad.extend_from_slice(machine.as_bytes());
    aad.push(0);
    aad.extend_from_slice(&generation.to_le_bytes());
    aad.extend_from_slice(blobs_digest);
    aad
}

fn aead_encrypt(key: &[u8; 32], nonce: &[u8; 12], plaintext: &[u8], aad: &[u8]) -> Result<Vec<u8>> {
    let cipher = ChaCha20Poly1305::new(key.into());
    cipher
        .encrypt(
            Nonce::from_slice(nonce),
            Payload {
                msg: plaintext,
                aad,
            },
        )
        .map_err(|_| anyhow!("AEAD encryption failed"))
}

fn aead_decrypt(
    key: &[u8; 32],
    nonce: &[u8; 12],
    ciphertext: &[u8],
    aad: &[u8],
) -> Result<Vec<u8>> {
    let cipher = ChaCha20Poly1305::new(key.into());
    cipher
        .decrypt(
            Nonce::from_slice(nonce),
            Payload {
                msg: ciphertext,
                aad,
            },
        )
        .map_err(|_| anyhow!("decryption failed: wrong key or tampered data"))
}

fn decode_prefixed_key(encoded: &str, prefix: &str) -> Result<[u8; 32]> {
    let hex_part = encoded
        .strip_prefix(prefix)
        .and_then(|rest| rest.strip_prefix('.'))
        .ok_or_else(|| anyhow!("expected key starting with '{prefix}.'"))?;
    decode_fixed_hex::<32>(hex_part).with_context(|| format!("invalid {prefix} key hex"))
}

fn decode_b64_fixed<const N: usize>(encoded: &str) -> Result<[u8; N]> {
    let bytes = B64
        .decode(encoded)
        .map_err(|error| anyhow!("invalid base64: {error}"))?;
    bytes
        .try_into()
        .map_err(|_| anyhow!("expected {N} decoded bytes"))
}

fn decode_fixed_hex<const N: usize>(text: &str) -> Result<[u8; N]> {
    let bytes = unhex(text).ok_or_else(|| anyhow!("invalid hex encoding"))?;
    bytes
        .try_into()
        .map_err(|_| anyhow!("expected {N} bytes ({} hex chars)", N * 2))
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

#[cfg(test)]
mod tests {
    use super::*;
    use memex_depot::PART_BYTES;

    #[test]
    fn sealed_head_hides_metadata_supports_self_wrap_and_authenticates_envelope() {
        let private = VaultPrivateKey::generate().unwrap();
        let encoded_sk = private.encode();
        let encoded_pk = private.public_key().encode();
        assert!(encoded_sk.starts_with("mxk1."));
        assert!(encoded_pk.starts_with("mxp1."));
        let parsed_sk = VaultPrivateKey::parse(&encoded_sk).unwrap();
        let parsed_pk = VaultPublicKey::parse(&encoded_pk).unwrap();
        assert_eq!(parsed_sk.key_id(), parsed_pk.key_id());

        let writer = KeyRing::with_public(parsed_pk);
        let reader = KeyRing::with_private(parsed_sk);
        let dir = tempfile::tempdir().unwrap();
        let self_key = SelfKey::load_or_create(dir.path()).unwrap();
        let other_dir = tempfile::tempdir().unwrap();
        let other_self_key = SelfKey::load_or_create(other_dir.path()).unwrap();

        let (cipher, blob_key) = BlobCipher::create("sandbox-1", "3-abc", 1024).unwrap();
        let stored_blobs = BTreeMap::from([(
            "3-abc".to_string(),
            Blob {
                bytes: cipher.ciphertext_bytes(),
            },
        )]);
        let plain_head = Head {
            machine: "sandbox-1".into(),
            generation: 3,
            meta: serde_json::json!({ "segments": [], "opstamp": 42 }),
            files: BTreeMap::from([(
                "seg.store".into(),
                FileSpan {
                    blob: "3-abc".into(),
                    offset: 0,
                    bytes: 1024,
                    hot: vec![(0, 64)],
                    digest: None,
                },
            )]),
            data: BTreeMap::from([(
                "sessions/2900".into(),
                FileSpan {
                    blob: "3-abc".into(),
                    offset: 0,
                    bytes: 128,
                    hot: Vec::new(),
                    digest: Some("deadbeef".into()),
                },
            )]),
            ..Head::default()
        };
        let wire = writer
            .seal_head(
                &plain_head,
                stored_blobs,
                BTreeMap::from([("3-abc".to_string(), blob_key)]),
                Some(&self_key),
            )
            .unwrap();

        // Plaintext metadata fields are completely absent on the wire head.
        assert!(wire.manifest.is_some());
        assert!(wire.meta.is_null());
        assert!(wire.files.is_empty());
        assert!(wire.data.is_empty());
        let wire_json = serde_json::to_string(&wire).unwrap();
        assert!(!wire_json.contains("seg.store"));
        assert!(!wire_json.contains("sessions/2900"));
        assert!(!wire_json.contains("deadbeef"));

        // Public-only writer without self_key (or with a different sandbox's self_key) cannot open it.
        assert!(writer.open_head(&wire, None).is_err());
        assert!(writer.open_head(&wire, Some(&other_self_key)).is_err());

        // Same sandbox opens its own previous head via self_key.
        let self_opened = writer.open_head(&wire, Some(&self_key)).unwrap();
        assert_eq!(self_opened.head.meta, plain_head.meta);
        assert_eq!(self_opened.head.files, plain_head.files);
        assert_eq!(self_opened.head.data, plain_head.data);
        assert_eq!(self_opened.head.blobs["3-abc"].bytes, 1024);

        // Private reader opens it without self_key.
        let opened = reader.open_head(&wire, None).unwrap();
        assert_eq!(opened.head.meta, plain_head.meta);
        assert_eq!(opened.head.files, plain_head.files);
        assert!(opened.ciphers.contains_key("3-abc"));

        // Generation, machine, and wire.blobs sizes are authenticated in AAD.
        let mut wrong_gen = wire.clone();
        wrong_gen.generation = 4;
        assert!(reader.open_head(&wrong_gen, None).is_err());
        let mut wrong_machine = wire.clone();
        wrong_machine.machine = "sandbox-2".into();
        assert!(reader.open_head(&wrong_machine, None).is_err());
        let mut wrong_blobs = wire.clone();
        wrong_blobs.blobs.get_mut("3-abc").unwrap().bytes += 1;
        assert!(reader.open_head(&wrong_blobs, None).is_err());
    }

    #[test]
    fn chunked_blob_encrypt_decrypt_handles_arbitrary_ranges_and_part_boundaries() {
        let plain_len = (PART_BYTES + 123_456) as usize;
        let mut plaintext = vec![0u8; plain_len];
        for (i, byte) in plaintext.iter_mut().enumerate() {
            *byte = ((i.wrapping_mul(31) ^ (i >> 8)) & 0xff) as u8;
        }
        let (enc_cipher, blob_key) =
            BlobCipher::create("laptop", "1-abc", plain_len as u64).unwrap();
        let total_cipher = enc_cipher.ciphertext_bytes();

        let mut stored = Vec::new();
        let mut part = 0u64;
        while part * PART_BYTES < total_cipher {
            let start = part * PART_BYTES;
            let end = (start + PART_BYTES).min(total_cipher);
            let bytes = enc_cipher
                .encrypt_part(start..end, |range| {
                    Ok(plaintext[range.start as usize..range.end as usize].to_vec())
                })
                .unwrap();
            assert_eq!(bytes.len() as u64, end - start);
            stored.extend_from_slice(&bytes);
            part += 1;
        }
        assert_eq!(stored.len() as u64, total_cipher);

        let dec_cipher = BlobCipher::from_key("laptop", "1-abc", &blob_key).unwrap();
        let boundary_chunk = (PART_BYTES / enc_cipher.chunk_cipher_bytes()) * CHUNK_PLAIN_BYTES;
        let ranges = [
            0..1,
            0..512,
            17..4096,
            4095..4097,
            boundary_chunk - 100..boundary_chunk + 5000,
            (plain_len - 17) as u64..plain_len as u64,
            0..plain_len as u64,
        ];
        for range in ranges {
            let (c_range, first, end) = dec_cipher.cipher_range_for(range.clone()).unwrap();
            let ct = &stored[c_range.start as usize..c_range.end as usize];
            let out = dec_cipher
                .decrypt_range(first, end, ct, range.clone())
                .unwrap();
            assert_eq!(out, &plaintext[range.start as usize..range.end as usize]);
        }

        // Single-byte tamper and chunk swap are caught.
        let (c_range, first, end) = dec_cipher.cipher_range_for(0..4096).unwrap();
        let mut tampered = stored[c_range.start as usize..c_range.end as usize].to_vec();
        tampered[42] ^= 0x01;
        assert!(
            dec_cipher
                .decrypt_range(first, end, &tampered, 0..4096)
                .is_err()
        );

        let (c0, _, _) = dec_cipher.cipher_range_for(0..4096).unwrap();
        let (c1, _, _) = dec_cipher.cipher_range_for(4096..8192).unwrap();
        let chunk1 = &stored[c1.start as usize..c1.end as usize];
        assert!(dec_cipher.decrypt_range(0, 1, chunk1, 0..4096).is_err());
        let chunk0 = &stored[c0.start as usize..c0.end as usize];
        assert!(dec_cipher.decrypt_range(1, 2, chunk0, 4096..8192).is_err());
    }

    #[test]
    fn key_rotation_reads_old_and_new_heads() {
        let old = VaultPrivateKey::generate().unwrap();
        let new = VaultPrivateKey::generate().unwrap();
        let mut reader = KeyRing::with_private(new.clone());
        reader.add_decryption_key(old.clone());

        let seal = |pk: &VaultPublicKey, generation: u64| {
            let writer = KeyRing::with_public(pk.clone());
            let plain = Head {
                machine: "m".into(),
                generation,
                meta: serde_json::json!({"gen": generation}),
                ..Head::default()
            };
            writer
                .seal_head(&plain, BTreeMap::new(), BTreeMap::new(), None)
                .unwrap()
        };
        let h_old = seal(old.public_key(), 1);
        let h_new = seal(new.public_key(), 2);
        assert_eq!(reader.open_head(&h_old, None).unwrap().head.meta["gen"], 1);
        assert_eq!(reader.open_head(&h_new, None).unwrap().head.meta["gen"], 2);

        let new_only = KeyRing::with_private(new);
        let err = new_only.open_head(&h_old, None).err().unwrap();
        assert!(err.to_string().contains(old.key_id()));
    }
}
