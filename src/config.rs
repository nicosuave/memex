use crate::embed::{
    EmbedRuntimeConfig, ExecutionProviderChoice, LocalModel, ModelChoice, RemoteEmbedConfig,
};
use crate::remote_embed::{MAX_BATCH_SIZE, MAX_DIMENSIONS, RemoteEndpoint};
use crate::types::SourceKind;
use anyhow::{Result, anyhow};
use directories::BaseDirs;
use serde::{Deserialize, Deserializer, Serialize, Serializer};
use std::collections::HashSet;
use std::fmt;
use std::fs;
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::time::Duration;

#[derive(Debug, Clone)]
pub struct Paths {
    pub root: PathBuf,
    pub index: PathBuf,
    pub vectors: PathBuf,
    pub state: PathBuf,
}

impl Paths {
    pub fn new(root_override: Option<PathBuf>) -> Result<Self> {
        let root = match root_override {
            Some(path) => path,
            None => {
                let base = BaseDirs::new().ok_or_else(|| anyhow!("missing home dir"))?;
                base.home_dir().join(".memex")
            }
        };

        Ok(Self {
            index: root.join("index"),
            vectors: root.join("vectors"),
            state: root.join("state"),
            root,
        })
    }

    pub fn ensure_dirs(&self) -> Result<()> {
        std::fs::create_dir_all(&self.index)?;
        std::fs::create_dir_all(&self.vectors)?;
        std::fs::create_dir_all(&self.state)?;
        Ok(())
    }
}

/// Claude Code `projects` directories named by the environment: the comma-separated
/// `CLAUDE_CONFIG_DIR`, else `~/.claude/projects` and `~/.config/claude/projects`.
/// `UserConfig::claude_sources` applies the configured `claude_paths` first.
pub fn default_claude_sources() -> Vec<PathBuf> {
    if let Some(value) = std::env::var_os("CLAUDE_CONFIG_DIR") {
        let roots = unique_roots(
            value
                .to_string_lossy()
                .split(',')
                .map(str::trim)
                .filter(|value| !value.is_empty())
                .map(|value| claude_projects_dir(PathBuf::from(value)))
                .collect(),
        );
        if !roots.is_empty() {
            return roots;
        }
    }

    let home = crate::sources::common::home();
    unique_roots(vec![
        home.join(".claude").join("projects"),
        home.join(".config").join("claude").join("projects"),
    ])
}

pub fn default_claude_source() -> PathBuf {
    default_claude_sources()
        .into_iter()
        .next()
        .expect("default Claude sources are never empty")
}

/// Expand `claude_paths` entries. `~` is the home directory, and an entry names a Claude
/// config directory or its `projects` directory. A glob entry yields the matching
/// directories that hold a `projects` directory now; a literal entry is kept even while it
/// is missing, like the defaults, so the watcher notices when it appears.
fn expand_claude_paths(patterns: &[String], home: &Path) -> Vec<PathBuf> {
    expand_paths(Vec::new(), patterns, home, claude_projects_dir)
}

fn expand_paths(
    mut roots: Vec<PathBuf>,
    patterns: &[String],
    home: &Path,
    normalize: fn(PathBuf) -> PathBuf,
) -> Vec<PathBuf> {
    for pattern in patterns
        .iter()
        .map(|pattern| pattern.trim())
        .filter(|pattern| !pattern.is_empty())
    {
        let path = expand_home(pattern, home);
        if path_has_glob(&path) {
            roots.extend(
                glob_directories(&path)
                    .into_iter()
                    .map(normalize)
                    .filter(|root| root.is_dir()),
            );
        } else {
            roots.push(normalize(path));
        }
    }
    unique_roots(roots)
}

fn claude_projects_dir(root: PathBuf) -> PathBuf {
    if root.file_name().and_then(|name| name.to_str()) == Some("projects") {
        root
    } else {
        root.join("projects")
    }
}

/// Drop roots that repeat an earlier one. Resolved paths are compared, so a symlinked config
/// directory is read once.
pub(crate) fn unique_roots(mut roots: Vec<PathBuf>) -> Vec<PathBuf> {
    let mut seen = HashSet::new();
    roots.retain(|root| seen.insert(fs::canonicalize(root).unwrap_or_else(|_| root.clone())));
    roots
}

fn component_has_glob(component: &str) -> bool {
    component.contains(['*', '?', '[', '{'])
}

fn expand_home(pattern: &str, home: &Path) -> PathBuf {
    match Path::new(pattern).strip_prefix("~") {
        Ok(rest) => home.join(rest),
        Err(_) => PathBuf::from(pattern),
    }
}

pub(crate) fn path_has_glob(path: &Path) -> bool {
    path.components()
        .any(|component| component_has_glob(&component.as_os_str().to_string_lossy()))
}

/// Directories matching `pattern`, resolving one glob component at a time. Components are
/// validated when the config loads.
pub(crate) fn glob_directories(pattern: &Path) -> Vec<PathBuf> {
    let mut matches = vec![PathBuf::new()];
    for component in pattern.components() {
        let text = component.as_os_str().to_string_lossy();
        if !component_has_glob(&text) {
            for path in &mut matches {
                path.push(component);
            }
            continue;
        }
        let Ok(glob) = globset::Glob::new(&text) else {
            return Vec::new();
        };
        let matcher = glob.compile_matcher();
        matches = matches
            .iter()
            .filter_map(|directory| fs::read_dir(directory).ok())
            .flat_map(|entries| entries.flatten())
            .filter(|entry| matcher.is_match(entry.file_name()) && entry.path().is_dir())
            .map(|entry| entry.path())
            .collect();
    }
    matches.sort();
    matches
}

const DEFAULT_EMBEDDING_TIMEOUT_SECS: u64 = 60;
const MAX_EMBEDDING_TIMEOUT_SECS: u64 = 600;
const DEFAULT_EMBEDDING_MAX_RETRIES: u32 = 3;
const MAX_EMBEDDING_MAX_RETRIES: u32 = 10;
/// Key variables consulted, in order, when neither `embedding_api_key` nor
/// `embedding_api_key_env` is set.
const DEFAULT_EMBEDDING_API_KEY_ENVS: [&str; 2] = ["MEMEX_EMBEDDING_API_KEY", "OPENAI_API_KEY"];

/// Value of the `embeddings` key: `true`/`"local"`, `"remote"`, or `false`.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum EmbeddingsMode {
    #[default]
    Off,
    Local,
    Remote,
}

impl EmbeddingsMode {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Off => "off",
            Self::Local => "local",
            Self::Remote => "remote",
        }
    }
}

impl<'de> Deserialize<'de> for EmbeddingsMode {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> std::result::Result<Self, D::Error> {
        struct ModeVisitor;

        impl serde::de::Visitor<'_> for ModeVisitor {
            type Value = EmbeddingsMode;

            fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                f.write_str("true, false, \"local\", or \"remote\"")
            }

            fn visit_bool<E: serde::de::Error>(
                self,
                value: bool,
            ) -> std::result::Result<Self::Value, E> {
                Ok(if value {
                    EmbeddingsMode::Local
                } else {
                    EmbeddingsMode::Off
                })
            }

            fn visit_str<E: serde::de::Error>(
                self,
                value: &str,
            ) -> std::result::Result<Self::Value, E> {
                match value {
                    "local" => Ok(EmbeddingsMode::Local),
                    "remote" => Ok(EmbeddingsMode::Remote),
                    other => Err(E::invalid_value(serde::de::Unexpected::Str(other), &self)),
                }
            }
        }

        deserializer.deserialize_any(ModeVisitor)
    }
}

impl Serialize for EmbeddingsMode {
    fn serialize<S: Serializer>(&self, serializer: S) -> std::result::Result<S::Ok, S::Error> {
        match self {
            Self::Off => serializer.serialize_bool(false),
            Self::Local => serializer.serialize_bool(true),
            Self::Remote => serializer.serialize_str("remote"),
        }
    }
}

/// A configured credential whose `Debug` output never contains the value.
#[derive(Clone, Default, PartialEq, Eq, Deserialize, Serialize)]
#[serde(transparent)]
pub struct SecretString(String);

impl SecretString {
    pub fn expose(&self) -> &str {
        &self.0
    }
}

impl fmt::Debug for SecretString {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("<redacted>")
    }
}

pub const DEFAULT_MAX_INDEXED_TOOL_INPUT_BYTES: usize = 64 * 1024;
pub const DEFAULT_MAX_INDEXED_TOOL_OUTPUT_BYTES: usize = 256 * 1024;
const MIN_INDEXED_TOOL_CONTENT_BYTES: usize = 1024;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct IndexedToolContentLimits {
    pub input_bytes: usize,
    pub output_bytes: usize,
}

impl Default for IndexedToolContentLimits {
    fn default() -> Self {
        Self {
            input_bytes: DEFAULT_MAX_INDEXED_TOOL_INPUT_BYTES,
            output_bytes: DEFAULT_MAX_INDEXED_TOOL_OUTPUT_BYTES,
        }
    }
}

// Declare each additive key once so deserialization, validation and discovery
// cannot disagree about the spellings. Claude and Antigravity have their own
// profile precedence and the two browser imports use Memex-managed snapshots.
macro_rules! session_paths {
    ($($kind:ident => $field:ident),+ $(,)?) => {
        /// Keep patterns until discovery so long-running services find new glob matches.
        #[derive(Debug, Clone, Default, Deserialize, Serialize)]
        pub struct ExtraSessionPaths {
            $(
                #[serde(default, skip_serializing_if = "Vec::is_empty")]
                pub $field: Vec<String>,
            )+
        }

        impl ExtraSessionPaths {
            pub(crate) fn patterns(&self, source: SourceKind) -> &[String] {
                match source {
                    $(SourceKind::$kind => &self.$field,)+
                    _ => &[],
                }
            }

            fn entries_mut(&mut self) -> impl Iterator<Item = (&'static str, &mut String)> {
                [$( (stringify!($field), &mut self.$field), )+]
                    .into_iter()
                    .flat_map(|(key, paths)| paths.iter_mut().map(move |p| (key, p)))
            }
        }
    };
}

session_paths! {
    Codex => codex_paths,
    Opencode => opencode_paths,
    Cursor => cursor_paths,
    Pi => pi_paths,
    OpenClaw => openclaw_paths,
    Copilot => copilot_paths,
    Omp => omp_paths,
    Grok => grok_paths,
    Hermes => hermes_paths,
    Jcode => jcode_paths,
    Muse => muse_paths,
    Bob => bob_paths,
    Zcode => zcode_paths,
    Kiro => kiro_paths,
    Kilocode => kilocode_paths,
    Kimi => kimi_paths,
    Goose => goose_paths,
}

impl ExtraSessionPaths {
    /// Pi and Oh My Pi share a transcript format and PI_CODING_AGENT_DIR.
    /// Resolve them together only for combined scans so one store never
    /// contributes two copies. A single-source scan honors its own roots.
    pub(crate) fn resolver(&self, combine_pi: bool) -> impl Fn(SourceKind) -> Vec<PathBuf> + '_ {
        let shared = std::cell::LazyCell::new(|| {
            let mut pi = self.roots(SourceKind::Pi);
            let key = |path: &Path| path.canonicalize().unwrap_or_else(|_| path.to_owned());
            let pi_keys = pi.iter().map(|p| key(p)).collect::<HashSet<_>>();
            let extra = expand_paths(
                Vec::new(),
                &self.omp_paths,
                &crate::sources::common::home(),
                std::convert::identity,
            );
            let explicit_omp = extra.iter().map(|p| key(p)).collect::<HashSet<_>>();
            let mut omp = crate::sources::omp::session_roots();
            omp.extend(extra);
            let mut omp = unique_roots(omp);
            let mut owned_by_omp = HashSet::new();
            omp.retain(|path| {
                let resolved = key(path);
                if !pi_keys.contains(&resolved) {
                    return true;
                }
                if crate::sources::omp::matches_path(&path.to_string_lossy())
                    || explicit_omp.contains(&resolved)
                {
                    owned_by_omp.insert(resolved);
                    return true;
                }
                false
            });
            if !owned_by_omp.is_empty() {
                pi.retain(|path| !owned_by_omp.contains(&key(path)));
            }
            (pi, omp)
        });
        move |source| match source {
            SourceKind::Pi if combine_pi => shared.0.clone(),
            SourceKind::Omp if combine_pi => shared.1.clone(),
            _ => self.roots(source),
        }
    }

    /// Prefer native spellings so adding an alias of a live store doesn't
    /// change the path used in the index and checkpoints.
    pub(crate) fn roots(&self, source: SourceKind) -> Vec<PathBuf> {
        use crate::sources::*;
        let mut roots = match source {
            SourceKind::Codex => codex::homes(),
            SourceKind::Opencode => opencode::data_roots(),
            SourceKind::Cursor => cursor::project_roots(),
            SourceKind::Pi => vec![pi::sessions_root()],
            SourceKind::OpenClaw => openclaw::state_dirs(),
            SourceKind::Copilot => vec![copilot::root()],
            SourceKind::Omp => omp::session_roots(),
            SourceKind::Grok => vec![grok::root()],
            SourceKind::Hermes => hermes::profile_roots(),
            SourceKind::Jcode => vec![jcode::sessions_root()],
            SourceKind::Muse => muse::session_roots(),
            SourceKind::Bob => bob::database_paths(),
            SourceKind::Zcode => zcode::roots(),
            SourceKind::Kiro => kiro::session_roots(),
            SourceKind::Kilocode => kilocode::roots(),
            SourceKind::Kimi => vec![kimi::sessions_root()],
            SourceKind::Goose => goose::roots(),
            SourceKind::Claude
            | SourceKind::Antigravity
            | SourceKind::Chatgpt
            | SourceKind::ClaudeAi => return Vec::new(),
        };
        let patterns = self.patterns(source);
        if patterns.is_empty() {
            return roots;
        }
        // MEMEX_BOB_DB names files (including custom basenames). bob_paths
        // follows the same directory convention as the other config keys.
        if source == SourceKind::Bob {
            let dirs = expand_paths(
                Vec::new(),
                patterns,
                &common::home(),
                std::convert::identity,
            );
            roots.extend(dirs.into_iter().map(|dir| dir.join("bob.db")));
            return unique_roots(roots);
        }
        let mut roots = expand_paths(roots, patterns, &common::home(), std::convert::identity);
        // Two different archive directories can link to the same database.
        // Keep the original directory spelling for checkpoints and watches.
        let database: fn(&Path) -> PathBuf = match source {
            SourceKind::Goose => goose::database_path,
            SourceKind::Kilocode => kilocode::database_path,
            SourceKind::Zcode => zcode::database_path,
            _ => return roots,
        };
        let mut seen = HashSet::new();
        roots.retain(|dir| fs::canonicalize(database(dir)).map_or(true, |path| seen.insert(path)));
        roots
    }
}

fn watch_prefix(pattern: &Path) -> PathBuf {
    pattern
        .components()
        .take_while(|part| !component_has_glob(&part.as_os_str().to_string_lossy()))
        .collect()
}

pub(crate) fn glob_watch_roots(patterns: &[String]) -> impl Iterator<Item = PathBuf> + '_ {
    let home = crate::sources::common::home();
    patterns.iter().filter_map(move |pattern| {
        let path = expand_home(pattern.trim(), &home);
        path_has_glob(&path).then(|| watch_prefix(&path))
    })
}

#[derive(Debug, Clone, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct AntigravityPath {
    pub path: String,
    #[serde(default = "resume_by_default")]
    pub resume: bool,
}

fn resume_by_default() -> bool {
    true
}

impl AntigravityPath {
    pub(crate) fn pattern(&self) -> PathBuf {
        expand_home(self.path.trim(), &crate::sources::common::home())
    }

    pub(crate) fn watch_root(&self) -> PathBuf {
        watch_prefix(&self.pattern())
    }

    /// Match the same single-directory globs as discovery without requiring
    /// the indexed profile to still exist on disk.
    fn matches(&self, profile: &Path) -> bool {
        let pattern = self.pattern();
        let mut parts = profile.iter();
        for component in pattern.iter() {
            let Some(part) = parts.next() else {
                return false;
            };
            let text = component.to_string_lossy();
            if component_has_glob(&text) {
                if !globset::Glob::new(&text).is_ok_and(|g| g.compile_matcher().is_match(part)) {
                    return false;
                }
            } else if component != part {
                return false;
            }
        }
        match parts.count() {
            0 => true,
            1 => crate::sources::antigravity::is_named_profile(profile),
            _ => false,
        }
    }
}

#[derive(Debug, Clone, Default, Deserialize, Serialize)]
pub struct UserConfig {
    /// Data root this config was loaded from, by [`UserConfig::load`]; never read from or
    /// written to config.toml.
    #[serde(skip)]
    pub(crate) data_root: Option<PathBuf>,
    /// Check automatically for Memex updates (default true).
    pub update_check: Option<bool>,
    /// Embedding mode: true or "local", "remote", or false (default).
    pub embeddings: Option<EmbeddingsMode>,
    pub auto_index_on_search: Option<bool>,
    /// Index plaintext model reasoning. Encrypted/redacted reasoning is always excluded.
    pub include_reasoning: Option<bool>,
    /// Reconstruct token usage from local agent logs (disabled by default).
    pub token_usage: Option<bool>,
    /// Show the activity chart on the TUI home screen (enabled by default).
    pub tui_show_chart: Option<bool>,
    /// Embedding model. Local: minilm, bge, nomic, gemma (default), potion, or a
    /// fastembed model name. Remote: the server's model name, passed verbatim.
    pub model: Option<String>,
    /// Inputs per embedding call and per vector flush, 1..=2048 (default 64).
    pub embedding_batch_size: Option<usize>,
    /// Remote output size, 1..=65536, sent as the API `dimensions` parameter.
    pub embedding_dimensions: Option<usize>,
    /// Base URL of the OpenAI-compatible API; required for remote embeddings.
    pub embedding_base_url: Option<String>,
    /// Environment variable holding the remote API key.
    pub embedding_api_key_env: Option<String>,
    /// Literal remote API key; takes precedence over `embedding_api_key_env`.
    pub embedding_api_key: Option<SecretString>,
    /// Per-attempt remote request timeout in seconds, 1..=600 (default 60).
    pub embedding_timeout_secs: Option<u64>,
    /// Retries for transient remote failures, 0..=10 (default 3).
    pub embedding_max_retries: Option<u32>,
    /// Execution provider: auto, cpu, coreml, cuda
    pub execution_provider: Option<String>,
    /// CUDA device index when execution_provider is "cuda"
    pub cuda_device_id: Option<i32>,
    /// Additional search paths for CUDA runtime libraries
    pub cuda_library_paths: Option<Vec<PathBuf>>,
    /// Additional search paths for cuDNN runtime libraries
    pub cudnn_library_paths: Option<Vec<PathBuf>>,
    /// Embedding runtime compute units on macOS: ane, gpu, cpu, all
    pub compute_units: Option<String>,
    /// Scan cache TTL in seconds. Under "bounded" freshness, a read whose journal replay
    /// cannot name the changes walks only once the last walk is older than this.
    /// Default: 3600 seconds (1 hour).
    pub scan_cache_ttl: Option<u64>,
    /// How far reads may trail the transcripts on disk: "strict", "bounded" or "none".
    /// Default: "bounded", or "none" when `auto_index_on_search` is false.
    pub index_freshness: Option<String>,
    /// Maximum indexed bytes for tool-call input.
    pub max_indexed_tool_input_bytes: Option<usize>,
    /// Maximum indexed bytes for tool-call output.
    pub max_indexed_tool_output_bytes: Option<usize>,
    /// Background index service mode: "interval" or "continuous".
    pub index_service_mode: Option<String>,
    /// Run background index service continuously (legacy).
    #[serde(alias = "index_service_watch")]
    pub index_service_continuous: Option<bool>,
    /// Background index service interval in seconds (ignored when continuous is true).
    pub index_service_interval: Option<u64>,
    /// Background index service poll interval in seconds.
    #[serde(alias = "index_service_watch_interval")]
    pub index_service_poll_interval: Option<u64>,
    /// Refresh strategy for the continuous background service: "events" or "poll".
    pub index_service_watch_mode: Option<String>,
    /// Full-resync interval in seconds for events mode (the missed-event backstop).
    /// Falls back to `index_service_poll_interval` when unset.
    pub index_service_resync_interval: Option<u64>,
    /// Serve the local Web UI from the continuous background index service.
    pub index_service_web_ui: Option<bool>,
    /// Serve MCP from the continuous background index service.
    pub index_service_mcp: Option<bool>,
    /// Address and port for the background Web UI.
    pub index_service_web_listen: Option<String>,
    /// Background index service launchd label.
    pub index_service_label: Option<String>,
    /// Background index service stdout log path.
    pub index_service_stdout: Option<PathBuf>,
    /// Background index service stderr log path (macOS).
    pub index_service_stderr: Option<PathBuf>,
    /// Background index service plist path (macOS).
    pub index_service_plist: Option<PathBuf>,
    /// Background index service systemd user directory (Linux).
    pub index_service_systemd_dir: Option<PathBuf>,
    /// Resume command template for Claude sessions.
    pub claude_resume_cmd: Option<String>,
    /// Resume command template for Codex sessions.
    pub codex_resume_cmd: Option<String>,
    /// Resume command template for Opencode sessions.
    pub opencode_resume_cmd: Option<String>,
    /// Resume command template for Cursor sessions.
    pub cursor_resume_cmd: Option<String>,
    /// Resume command template for Pi sessions.
    pub pi_resume_cmd: Option<String>,
    /// Resume command template for Oh My Pi sessions.
    pub omp_resume_cmd: Option<String>,
    /// Resume command template for GitHub Copilot CLI sessions.
    pub copilot_resume_cmd: Option<String>,
    /// Resume command template for Jcode sessions.
    pub jcode_resume_cmd: Option<String>,
    /// Resume command template for Muse sessions.
    pub muse_resume_cmd: Option<String>,
    /// Resume command template for Grok sessions.
    pub grok_resume_cmd: Option<String>,
    /// Resume command template for Antigravity sessions.
    pub antigravity_resume_cmd: Option<String>,
    /// Resume command template for IBM Bob tasks.
    pub bob_resume_cmd: Option<String>,
    /// Resume command template for KiloCode CLI sessions.
    pub kilocode_resume_cmd: Option<String>,
    /// Resume command template for Kimi Code CLI sessions.
    pub kimi_resume_cmd: Option<String>,
    /// Resume command template for goose sessions.
    pub goose_resume_cmd: Option<String>,
    /// How resume behaves inside a herdr pane: "tab" (default), "split", or "off".
    pub herdr_resume: Option<String>,
    /// How resume behaves inside a Rex terminal: "tab" (default), "split", or "off".
    pub rex_resume: Option<String>,
    /// Glob patterns matched against transcript source paths; matched files are
    /// never indexed. Applied during source discovery, not at query time.
    pub exclude_paths: Option<Vec<String>>,
    /// Claude Code config or `projects` directories to read, replacing `CLAUDE_CONFIG_DIR`
    /// and the defaults. Entries may start with `~/` and use one-level globs, such as
    /// `~/.claude-profiles/*`, which every full scan re-expands.
    pub claude_paths: Option<Vec<String>>,
    #[serde(flatten)]
    pub extra_paths: ExtraSessionPaths,
    /// Profile directories or parents of named profiles, in preference order.
    pub antigravity_paths: Option<Vec<AntigravityPath>>,
    /// Multi-machine search and control defaults.
    #[serde(default)]
    pub multi_machine: MultiMachineConfig,
    /// Other machines whose indexes can be queried through a backend.
    #[serde(default)]
    pub machines: Vec<MachineConfig>,
    /// Shared MCP HTTP configuration for standalone and background service modes.
    #[serde(default)]
    pub mcp: McpConfig,
    /// Secret redaction settings.
    #[serde(default)]
    pub redaction: RedactionConfig,
    /// Dream settings.
    #[serde(default)]
    pub dream: DreamConfig,
    /// Remote object-store sync settings (`[sync]`).
    #[serde(default)]
    pub sync: SyncConfig,
}

/// `[sync]`: remote sync via a running `memex sync serve` hub (`http://` / `https://`).
#[derive(Debug, Clone, Default, Deserialize, Serialize)]
pub struct SyncConfig {
    /// Remote hub URL (`http://...` or `https://...`). Overridden by `MEMEX_SYNC_URL`.
    #[serde(alias = "repo")]
    pub url: Option<String>,
    /// Bearer token for authenticating with a `memex sync serve` hub.
    /// Overridden by `MEMEX_SYNC_TOKEN`.
    pub token: Option<SecretString>,
    /// Optional human-readable machine label. Overridden by `MEMEX_SYNC_LABEL`.
    pub label: Option<String>,
    /// Optional fleet group name (e.g. `"sandboxes"`, `"workstations"`).
    /// Overridden by `MEMEX_SYNC_GROUP`.
    pub group: Option<String>,
    /// Mark this install as ephemeral (fresh UUID per push unless `MEMEX_SYNC_MACHINE_ID` is set).
    /// Overridden by `MEMEX_SYNC_EPHEMERAL`.
    pub ephemeral: Option<bool>,
    /// Automatically include an `http://`/`https://` sync hub as a federated remote machine
    /// (`"hub"`) in `memex search`, `memex sessions`, `memex session`, `memex show`, `memex context`,
    /// and `memex mcp` (default true, disabled automatically when `pull_replica = true`).
    pub auto_federate: Option<bool>,
    /// Pull incremental remote records from the hub into the local index so this persistent
    /// workstation can search the whole fleet offline with 0ms local latency (default false;
    /// keep false on ephemeral sandboxes). Overridden by `MEMEX_SYNC_PULL_REPLICA`.
    pub pull_replica: Option<bool>,
    /// Automatically push local changes from `memex daemon` on `push_interval_secs` (default true
    /// when `[sync] url` is configured).
    pub auto_push: Option<bool>,
    /// Interval in seconds between background daemon sync cycles (default 300).
    pub push_interval_secs: Option<u64>,
    /// Optional address (e.g. `"127.0.0.1:7742"`) to host `memex sync serve` directly inside
    /// `memex daemon`.
    pub serve_listen: Option<String>,
    /// Optional S3 or `file://` backup mirror URL when hosting the embedded hub via `serve_listen`.
    pub serve_mirror: Option<String>,
}

impl SyncConfig {
    pub fn resolved_url(&self) -> Option<String> {
        std::env::var("MEMEX_SYNC_URL")
            .ok()
            .or_else(|| std::env::var("MEMEX_SYNC_REPO").ok())
            .map(|value| value.trim().to_string())
            .filter(|value| !value.is_empty())
            .or_else(|| {
                self.url
                    .as_deref()
                    .map(str::trim)
                    .filter(|value| !value.is_empty())
                    .map(ToString::to_string)
            })
    }

    pub fn resolved_token(&self) -> Option<String> {
        std::env::var("MEMEX_SYNC_TOKEN")
            .ok()
            .map(|value| value.trim().to_string())
            .filter(|value| !value.is_empty())
            .or_else(|| {
                self.token
                    .as_ref()
                    .map(|secret| secret.expose().trim().to_string())
                    .filter(|value| !value.is_empty())
            })
    }

    pub fn resolved_label(&self) -> Option<String> {
        std::env::var("MEMEX_SYNC_LABEL")
            .ok()
            .map(|value| value.trim().to_string())
            .filter(|value| !value.is_empty())
            .or_else(|| {
                self.label
                    .as_deref()
                    .map(str::trim)
                    .filter(|value| !value.is_empty())
                    .map(ToString::to_string)
            })
    }

    pub fn resolved_group(&self) -> Option<String> {
        std::env::var("MEMEX_SYNC_GROUP")
            .ok()
            .map(|value| value.trim().to_string())
            .filter(|value| !value.is_empty())
            .or_else(|| {
                self.group
                    .as_deref()
                    .map(str::trim)
                    .filter(|value| !value.is_empty())
                    .map(ToString::to_string)
            })
    }

    pub fn is_ephemeral(&self) -> bool {
        if let Ok(value) = std::env::var("MEMEX_SYNC_EPHEMERAL") {
            let trimmed = value.trim().to_ascii_lowercase();
            if matches!(trimmed.as_str(), "1" | "true" | "yes" | "on") {
                return true;
            }
            if matches!(trimmed.as_str(), "0" | "false" | "no" | "off") {
                return false;
            }
        }
        self.ephemeral.unwrap_or(false)
    }

    pub fn pull_replica(&self) -> bool {
        if let Ok(value) = std::env::var("MEMEX_SYNC_PULL_REPLICA") {
            let trimmed = value.trim().to_ascii_lowercase();
            if matches!(trimmed.as_str(), "1" | "true" | "yes" | "on") {
                return true;
            }
            if matches!(trimmed.as_str(), "0" | "false" | "no" | "off") {
                return false;
            }
        }
        self.pull_replica.unwrap_or(false)
    }

    pub fn auto_federate(&self) -> bool {
        if let Ok(value) = std::env::var("MEMEX_SYNC_AUTO_FEDERATE") {
            let trimmed = value.trim().to_ascii_lowercase();
            if matches!(trimmed.as_str(), "0" | "false" | "no" | "off") {
                return false;
            }
            if matches!(trimmed.as_str(), "1" | "true" | "yes" | "on") {
                return true;
            }
        }
        if self.pull_replica() {
            return false;
        }
        self.auto_federate.unwrap_or(true)
    }

    pub fn auto_push(&self) -> bool {
        self.auto_push.unwrap_or(true)
    }

    pub fn push_interval(&self) -> Duration {
        Duration::from_secs(self.push_interval_secs.unwrap_or(300).max(5))
    }
}

/// `[redaction]`: secrets removed from indexed transcript content and from content that leaves
/// the machine. Source transcripts are never modified.
#[derive(Debug, Clone, Default, Deserialize, Serialize)]
pub struct RedactionConfig {
    /// Redact built-in credential formats and withhold credential tool output at index time
    /// (default false). While enabled, changing any setting here reparses indexed history.
    pub enabled: Option<bool>,
    /// Extra regexes. A `secret` capture group limits replacement to that span.
    #[serde(default)]
    pub patterns: Vec<String>,
    /// Extra globs for files whose reads and writes are withheld: no `/` matches a file name,
    /// otherwise a path (`~/` is the home directory).
    #[serde(default)]
    pub sensitive_files: Vec<String>,
    /// Redact MCP HTTP responses and remote embedding requests (default true), independent
    /// of `enabled`.
    pub egress: Option<bool>,
}

/// `[dream]`: the offline pass that consolidates agent history into cited dreams. Opt-in:
/// nothing here has any effect until `enabled = true`.
#[derive(Debug, Clone, Default, Deserialize, Serialize)]
pub struct DreamConfig {
    /// Master switch (default false). Off, no dream run starts, the daemon schedules none,
    /// and search returns no dreams, whatever the other keys say.
    pub enabled: Option<bool>,
    /// Let the daemon start dream runs when the gate below opens (default false). Needs
    /// `enabled`.
    pub auto: Option<bool>,
    /// Agent CLI that judges a dream run: "claude" or "codex". Unset picks whichever is on PATH.
    pub executor: Option<String>,
    /// Custom executor argv, replacing `executor`: prompt on stdin, answer on stdout.
    #[serde(default)]
    pub command: Vec<String>,
    /// Model name passed to the claude or codex CLI.
    pub model: Option<String>,
    /// Longest an executor run may take, in seconds (default 900).
    pub timeout_secs: Option<u64>,
    /// New sessions since the last dream run before the daemon starts one (default 5).
    pub min_new_sessions: Option<usize>,
    /// Shortest time between daemon-started runs, in hours (default 24).
    pub min_interval_hours: Option<u64>,
    /// Minutes without session activity before the daemon starts a run (default 30).
    pub idle_minutes: Option<u64>,
    /// How far back the first run reads, in days (default 7).
    pub lookback_days: Option<u64>,
    /// Most sessions one run reads, newest first (default 40).
    pub max_sessions: Option<usize>,
    /// Prompt size budget in characters (default 240000).
    pub max_prompt_chars: Option<usize>,
    /// Machines whose sessions a run reads (default: this machine only).
    #[serde(default)]
    pub machines: Vec<String>,
}

impl DreamConfig {
    pub fn enabled(&self) -> bool {
        self.enabled.unwrap_or(false)
    }

    pub fn auto(&self) -> bool {
        self.auto.unwrap_or(false)
    }

    pub fn timeout(&self) -> Duration {
        Duration::from_secs(self.timeout_secs.unwrap_or(900).max(10))
    }

    pub fn min_new_sessions(&self) -> usize {
        self.min_new_sessions.unwrap_or(5).max(1)
    }

    pub fn min_interval(&self) -> Duration {
        Duration::from_secs(self.min_interval_hours.unwrap_or(24) * 3600)
    }

    pub fn idle(&self) -> Duration {
        Duration::from_secs(self.idle_minutes.unwrap_or(30) * 60)
    }

    pub fn lookback(&self) -> Duration {
        Duration::from_secs(self.lookback_days.unwrap_or(7).max(1) * 86_400)
    }

    pub fn max_sessions(&self) -> usize {
        self.max_sessions.unwrap_or(40).clamp(1, 500)
    }

    pub fn max_prompt_chars(&self) -> usize {
        self.max_prompt_chars.unwrap_or(240_000).max(20_000)
    }
}

#[derive(Debug, Clone, Default, Deserialize, Serialize)]
pub struct McpConfig {
    pub listen: Option<SocketAddr>,
    #[serde(default)]
    pub allowed_hosts: Vec<String>,
    #[serde(default)]
    pub allowed_origins: Vec<String>,
    pub public_url: Option<String>,
}

#[derive(Debug, Clone, Default, Deserialize, Serialize)]
pub struct MultiMachineConfig {
    /// Machines searched when --machine is not supplied. "local" is the current machine.
    #[serde(default)]
    pub default: Vec<String>,
    /// Per-machine SSH request timeout.
    pub timeout_seconds: Option<u64>,
    /// Explicit attribution of imported transcripts, evaluated by the SQL coordinator.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub transcript_origins: Vec<TranscriptOrigin>,
}

#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct TranscriptOrigin {
    pub machine: String,
    pub path_prefix: String,
    pub origin: String,
}

impl MultiMachineConfig {
    pub fn timeout_seconds(&self) -> u64 {
        self.timeout_seconds.unwrap_or(10).max(1)
    }
}

#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct MachineConfig {
    pub id: String,
    pub label: Option<String>,
    /// Backwards-compatible shorthand for an SSH control transport.
    pub ssh: Option<String>,
    /// HTTP/HTTPS URL of a running `memex sync serve` hub.
    pub url: Option<String>,
    /// Optional Bearer token for an HTTP hub machine (falls back to `MEMEX_SYNC_TOKEN`).
    pub token: Option<SecretString>,
    /// Executable used by the SSH RPC command. Defaults to "memex".
    pub command: Option<String>,
    pub enabled: Option<bool>,
    pub control: Option<ControlConfig>,
    pub index: Option<IndexBackendConfig>,
}

impl MachineConfig {
    pub fn enabled(&self) -> bool {
        self.enabled.unwrap_or(true)
    }

    pub fn ssh_target(&self) -> Option<&str> {
        self.control
            .as_ref()
            .filter(|control| control.kind == "ssh")
            .map(|control| control.host.as_str())
            .or(self.ssh.as_deref())
    }

    pub fn hub_url(&self) -> Option<&str> {
        self.url
            .as_deref()
            .map(str::trim)
            .filter(|value| !value.is_empty())
    }

    pub fn hub_token(&self) -> Option<String> {
        self.token
            .as_ref()
            .map(|secret| secret.expose().trim().to_string())
            .filter(|value| !value.is_empty())
            .or_else(|| {
                // Only fall back to `MEMEX_SYNC_TOKEN` when this machine's URL matches the
                // configured `MEMEX_SYNC_URL` origin (preventing leaking the user's hub bearer
                // token to arbitrary third-party `[[machines]]` URLs!).
                let my_url = self.hub_url()?;
                let env_url = std::env::var("MEMEX_SYNC_URL").ok()?;
                let a = url::Url::parse(my_url).ok()?;
                let b = url::Url::parse(env_url.trim()).ok()?;
                if a.scheme() != b.scheme()
                    || a.host_str() != b.host_str()
                    || a.port_or_known_default() != b.port_or_known_default()
                {
                    return None;
                }
                std::env::var("MEMEX_SYNC_TOKEN")
                    .ok()
                    .map(|value| value.trim().to_string())
                    .filter(|value| !value.is_empty())
            })
    }

    pub fn command(&self) -> &str {
        self.command.as_deref().unwrap_or("memex")
    }

    pub fn uses_remote_index(&self) -> bool {
        self.index
            .as_ref()
            .map(|index| index.kind == "remote")
            .unwrap_or(true)
    }
}

#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct ControlConfig {
    #[serde(rename = "type")]
    pub kind: String,
    pub host: String,
}

#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct IndexBackendConfig {
    #[serde(rename = "type")]
    pub kind: String,
    pub bucket: Option<String>,
    pub prefix: Option<String>,
    pub cache: Option<PathBuf>,
}

impl UserConfig {
    pub fn load(paths: &Paths) -> Result<Self> {
        let path = paths.root.join("config.toml");
        let data_root = Some(paths.root.clone());
        if !path.exists() {
            let mut config = Self {
                data_root,
                ..Self::default()
            };
            config.attach_auto_hub();
            return Ok(config);
        }
        let contents = std::fs::read_to_string(path)?;
        let mut config = UserConfig {
            data_root,
            ..toml::from_str::<UserConfig>(&contents)?
        };
        let claude = config
            .claude_paths
            .iter_mut()
            .flatten()
            .map(|p| ("claude_paths", p));
        let antigravity = config
            .antigravity_paths
            .iter_mut()
            .flatten()
            .map(|p| ("antigravity_paths", &mut p.path));
        for (key, pattern) in claude
            .chain(antigravity)
            .chain(config.extra_paths.entries_mut())
        {
            if key != "claude_paths"
                && watch_prefix(Path::new(pattern.trim()))
                    .as_os_str()
                    .is_empty()
            {
                return Err(anyhow!(
                    "{key} entry {pattern:?} needs a directory before any glob"
                ));
            }
            for component in Path::new(pattern.trim()).components() {
                let text = component.as_os_str().to_string_lossy();
                if text.contains("**") {
                    return Err(anyhow!(
                        "{key} entry {pattern:?}: `**` is not supported; each glob component matches one directory"
                    ));
                }
                if component_has_glob(&text) {
                    globset::Glob::new(&text)
                        .map_err(|error| anyhow!("{key} entry {pattern:?}: {error}"))?;
                }
            }
            // A relative archive must refer to the same files in the daemon,
            // the interactive CLI and a rebuild launched from another directory.
            // Preserve the existing Claude and Antigravity profile semantics.
            let path = Path::new(pattern.trim());
            if !matches!(key, "claude_paths" | "antigravity_paths")
                && path.is_relative()
                && !path.starts_with("~")
            {
                *pattern = std::path::absolute(paths.root.join(path))?
                    .into_os_string()
                    .into_string()
                    .map_err(|_| anyhow!("{key} needs a UTF-8 config directory"))?;
            }
        }
        config.attach_auto_hub();
        Ok(config)
    }

    /// When `[sync] url` (or `MEMEX_SYNC_URL`) points to a running `memex sync serve` hub
    /// (`http://`/`https://`) and `auto_federate` is enabled, automatically register a
    /// federated `"hub"` machine so `memex search`, `memex sessions`, `memex session`,
    /// `memex show`, `memex context`, `memex mcp`, `memex web`, and `memex tui` query it
    /// natively with zero extra configuration.
    fn attach_auto_hub(&mut self) {
        if !self.sync.auto_federate() {
            return;
        }
        let Some(url) = self.sync.resolved_url() else {
            return;
        };
        if !crate::sync::client::is_hub_url(&url) {
            return;
        }
        if self.machines.iter().any(|m| m.id == "hub") {
            return;
        }
        let token = self.sync.resolved_token().map(SecretString);
        self.machines.push(MachineConfig {
            id: "hub".to_string(),
            label: Some("Sync Hub".to_string()),
            ssh: None,
            url: Some(url),
            token,
            command: None,
            enabled: Some(true),
            control: None,
            index: None,
        });
    }

    /// Claude Code `projects` directories to read: `claude_paths`, else
    /// `default_claude_sources`. Globs expand on every call, so the next full scan finds a
    /// profile directory created after startup.
    pub fn claude_sources(&self) -> Vec<PathBuf> {
        match &self.claude_paths {
            Some(patterns) => expand_claude_paths(patterns, &crate::sources::common::home()),
            None => default_claude_sources(),
        }
    }

    pub(crate) fn antigravity_resume_enabled(&self, source_path: &Path) -> bool {
        let Some(profile) = crate::sources::antigravity::source_profile(source_path) else {
            return true;
        };
        self.antigravity_paths
            .iter()
            .flatten()
            .find(|entry| entry.matches(profile))
            .is_none_or(|entry| entry.resume)
    }

    pub(crate) fn antigravity_state_roots(&self) -> Vec<PathBuf> {
        let Some(entries) = &self.antigravity_paths else {
            return Vec::new();
        };
        let mut roots = Vec::new();
        for profile in crate::sources::antigravity::profile_roots_for(Some(entries)) {
            // Named profiles are internal throughout. A configured parent may
            // also contain unrelated workspaces alongside its stores.
            if crate::sources::antigravity::is_named_profile(&profile) {
                roots.push(profile);
            } else {
                roots.extend([profile.join("brain"), profile.join("conversations")]);
            }
        }
        roots
    }

    pub fn embeddings_mode(&self) -> EmbeddingsMode {
        self.embeddings.unwrap_or_default()
    }

    pub fn embeddings_default(&self) -> bool {
        self.embeddings_mode() != EmbeddingsMode::Off
    }

    pub fn auto_index_on_search_default(&self) -> bool {
        self.auto_index_on_search.unwrap_or(true)
    }

    pub fn include_reasoning_default(&self) -> bool {
        self.include_reasoning.unwrap_or(false)
    }

    pub fn token_usage_enabled(&self) -> bool {
        self.token_usage.unwrap_or(false)
    }

    pub fn tui_show_chart(&self) -> bool {
        self.tui_show_chart.unwrap_or(true)
    }

    /// Exclusion patterns from config, with a leading `~/` expanded to the
    /// user's home directory so patterns match absolute transcript paths.
    pub fn exclude_path_patterns(&self) -> Vec<String> {
        expand_exclude_patterns(self.exclude_paths.clone().unwrap_or_default())
    }

    /// Resolve the model from the CLI flag, then config, then `MEMEX_MODEL`.
    ///
    /// In remote mode every source names a remote model (an optional `remote:` prefix is
    /// accepted) and there is no default. With embeddings off, a name that is not a local
    /// model resolves to a remote model when it is a valid remote name.
    pub fn resolve_model(&self, cli_model: Option<String>) -> Result<ModelChoice> {
        if self.embeddings_mode() == EmbeddingsMode::Remote {
            let model = cli_model
                .or_else(|| self.model.clone())
                .or_else(|| std::env::var("MEMEX_MODEL").ok())
                .ok_or_else(|| {
                    anyhow!(
                        "embeddings = \"remote\" requires `model` to name the remote embedding model"
                    )
                })?;
            return ModelChoice::remote(model.strip_prefix("remote:").unwrap_or(&model));
        }
        let Some(model) = cli_model
            .or_else(|| self.model.clone())
            .or_else(|| std::env::var("MEMEX_MODEL").ok())
        else {
            return Ok(ModelChoice::default());
        };
        match ModelChoice::parse(&model) {
            // With embeddings off nothing is loaded, so a remote model name left in the
            // config only identifies existing remote vectors.
            Err(error) if self.embeddings_mode() == EmbeddingsMode::Off => {
                ModelChoice::remote(&model).map_err(|_| error)
            }
            result => result,
        }
    }

    pub fn resolve_execution_provider(&self) -> Result<ExecutionProviderChoice> {
        if let Some(provider) = self.execution_provider.as_deref() {
            return ExecutionProviderChoice::parse(provider);
        }
        match std::env::var("MEMEX_EXECUTION_PROVIDER") {
            Ok(provider) => ExecutionProviderChoice::parse(&provider),
            Err(std::env::VarError::NotPresent) => Ok(ExecutionProviderChoice::Auto),
            Err(std::env::VarError::NotUnicode(_)) => {
                Err(anyhow!("MEMEX_EXECUTION_PROVIDER is not valid unicode"))
            }
        }
    }

    pub fn resolve_cuda_device_id(&self) -> Result<Option<i32>> {
        if let Some(device_id) = self.cuda_device_id {
            return Ok(Some(device_id));
        }
        match std::env::var("MEMEX_CUDA_DEVICE_ID") {
            Ok(device_id) => {
                let parsed = device_id
                    .parse::<i32>()
                    .map_err(|err| anyhow!("MEMEX_CUDA_DEVICE_ID must be an integer: {err}"))?;
                Ok(Some(parsed))
            }
            Err(std::env::VarError::NotPresent) => Ok(None),
            Err(std::env::VarError::NotUnicode(_)) => {
                Err(anyhow!("MEMEX_CUDA_DEVICE_ID is not valid unicode"))
            }
        }
    }

    pub fn resolve_cuda_library_paths(&self) -> Result<Vec<PathBuf>> {
        if let Some(paths) = &self.cuda_library_paths {
            return Ok(paths.clone());
        }
        match std::env::var_os("MEMEX_CUDA_LIBRARY_PATHS") {
            Some(paths) => Ok(std::env::split_paths(&paths).collect()),
            None => Ok(Vec::new()),
        }
    }

    pub fn resolve_cudnn_library_paths(&self) -> Result<Vec<PathBuf>> {
        if let Some(paths) = &self.cudnn_library_paths {
            return Ok(paths.clone());
        }
        match std::env::var_os("MEMEX_CUDNN_LIBRARY_PATHS") {
            Some(paths) => Ok(std::env::split_paths(&paths).collect()),
            None => Ok(Vec::new()),
        }
    }

    pub fn resolve_compute_units(&self) -> Option<String> {
        if let Some(units) = self.compute_units.as_deref() {
            return Some(units.to_string());
        }
        std::env::var("MEMEX_COMPUTE_UNITS").ok()
    }

    /// Validate the embedding settings and resolve the runtime for the configured mode.
    ///
    /// Remote mode ignores the ONNX Runtime keys; local mode ignores the remote keys
    /// except `embedding_dimensions`, which is rejected because local models have a
    /// fixed output size.
    pub fn resolve_embed_runtime(&self) -> Result<EmbedRuntimeConfig> {
        let batch_size = self.resolve_embedding_batch_size()?;
        let model_cache_dir = self
            .data_root
            .as_deref()
            .map(crate::embed::default_model_cache_dir);
        if let Some(dimensions) = self.embedding_dimensions
            && !(1..=MAX_DIMENSIONS).contains(&dimensions)
        {
            return Err(anyhow!(
                "embedding_dimensions must be between 1 and {MAX_DIMENSIONS}, got {dimensions}"
            ));
        }
        if self.embeddings_mode() == EmbeddingsMode::Remote {
            return Ok(EmbedRuntimeConfig {
                batch_size,
                remote: Some(self.resolve_remote_embed()?),
                model_cache_dir,
                ..EmbedRuntimeConfig::default()
            });
        }
        if self.embeddings_mode() == EmbeddingsMode::Local
            && let Some(dimensions) = self.embedding_dimensions
        {
            return Err(local_dimensions_error(
                &self.resolve_model(None)?,
                dimensions,
            ));
        }
        Ok(EmbedRuntimeConfig {
            execution_provider: self.resolve_execution_provider()?,
            compute_units: self.resolve_compute_units(),
            cuda_device_id: self.resolve_cuda_device_id()?,
            cuda_library_paths: self.resolve_cuda_library_paths()?,
            cudnn_library_paths: self.resolve_cudnn_library_paths()?,
            batch_size,
            remote: None,
            model_cache_dir,
        })
    }

    fn resolve_embedding_batch_size(&self) -> Result<Option<usize>> {
        match self.embedding_batch_size {
            Some(size) if !(1..=MAX_BATCH_SIZE).contains(&size) => Err(anyhow!(
                "embedding_batch_size must be between 1 and {MAX_BATCH_SIZE}, got {size}"
            )),
            size => Ok(size),
        }
    }

    fn resolve_remote_embed(&self) -> Result<RemoteEmbedConfig> {
        let base_url = self
            .embedding_base_url
            .as_deref()
            .map(str::trim)
            .filter(|url| !url.is_empty())
            .ok_or_else(|| {
                anyhow!(
                    "embeddings = \"remote\" requires embedding_base_url, for example \
                     \"https://api.openai.com/v1\""
                )
            })?;
        let scheme = base_url.split_once("://").map(|(scheme, _)| scheme);
        if !scheme.is_some_and(|scheme| {
            scheme.eq_ignore_ascii_case("http") || scheme.eq_ignore_ascii_case("https")
        }) {
            return Err(anyhow!(
                "embedding_base_url must start with http:// or https://"
            ));
        }
        let timeout_secs = self
            .embedding_timeout_secs
            .unwrap_or(DEFAULT_EMBEDDING_TIMEOUT_SECS);
        if !(1..=MAX_EMBEDDING_TIMEOUT_SECS).contains(&timeout_secs) {
            return Err(anyhow!(
                "embedding_timeout_secs must be between 1 and {MAX_EMBEDDING_TIMEOUT_SECS}, got \
                 {timeout_secs}"
            ));
        }
        let max_retries = self
            .embedding_max_retries
            .unwrap_or(DEFAULT_EMBEDDING_MAX_RETRIES);
        if max_retries > MAX_EMBEDDING_MAX_RETRIES {
            return Err(anyhow!(
                "embedding_max_retries must be between 0 and {MAX_EMBEDDING_MAX_RETRIES}, got \
                 {max_retries}"
            ));
        }
        let endpoint = RemoteEndpoint {
            base_url: base_url.to_string(),
            api_key: self.resolve_embedding_api_key()?,
            timeout: Duration::from_secs(timeout_secs),
            max_retries,
        };
        endpoint.validate()?;
        Ok(RemoteEmbedConfig {
            endpoint,
            dimensions: self.embedding_dimensions,
            redaction: crate::redact::EgressRedaction::new(self.egress_redactor()?),
        })
    }

    /// Resolve the remote API key: the literal `embedding_api_key`, else the variable
    /// named by `embedding_api_key_env` (and only that one), else
    /// `MEMEX_EMBEDDING_API_KEY`, then `OPENAI_API_KEY`, for every base URL. Empty values
    /// count as unset.
    pub fn resolve_embedding_api_key(&self) -> Result<Option<String>> {
        if let Some(key) = &self.embedding_api_key
            && !key.expose().is_empty()
        {
            return Ok(Some(key.expose().to_string()));
        }
        if let Some(var) = self.embedding_api_key_env.as_deref() {
            return api_key_from_env(var);
        }
        for var in DEFAULT_EMBEDDING_API_KEY_ENVS {
            if let Some(key) = api_key_from_env(var)? {
                return Ok(Some(key));
            }
        }
        Ok(None)
    }

    pub fn apply_embed_runtime_env(&self) -> Result<()> {
        self.resolve_embed_runtime()?.apply_env()?;
        Ok(())
    }

    pub fn scan_cache_ttl(&self) -> u64 {
        self.scan_cache_ttl.unwrap_or(3600)
    }

    pub fn index_freshness(&self) -> Result<crate::ingest::Freshness> {
        use crate::ingest::Freshness;
        let bounded = Freshness::Bounded {
            ttl_seconds: self.scan_cache_ttl(),
        };
        let Some(value) = self.index_freshness.as_deref() else {
            return Ok(if self.auto_index_on_search_default() {
                bounded
            } else {
                Freshness::None
            });
        };
        match value.trim().to_ascii_lowercase().as_str() {
            "strict" => Ok(Freshness::Strict),
            "bounded" => Ok(bounded),
            "none" => Ok(Freshness::None),
            other => Err(anyhow!(
                "invalid index_freshness: {other} (expected \"strict\", \"bounded\" or \"none\")"
            )),
        }
    }

    /// Index-time redaction under `[redaction]`, or a disabled one unless `enabled = true`.
    pub fn redactor(&self) -> Result<std::sync::Arc<crate::redact::Redactor>> {
        let redaction = &self.redaction;
        let redactor = if redaction.enabled.unwrap_or(false) {
            crate::redact::Redactor::new(&redaction.patterns, &redaction.sensitive_files)?
        } else {
            crate::redact::Redactor::disabled()
        };
        Ok(std::sync::Arc::new(redactor))
    }

    /// Redaction for content leaving the machine (MCP over HTTP, remote embeddings), or
    /// `None` when `[redaction] egress = false`.
    pub fn egress_redactor(&self) -> Result<Option<std::sync::Arc<crate::redact::Redactor>>> {
        let redaction = &self.redaction;
        if !redaction.egress.unwrap_or(true) {
            return Ok(None);
        }
        Ok(Some(std::sync::Arc::new(crate::redact::Redactor::new(
            &redaction.patterns,
            &redaction.sensitive_files,
        )?)))
    }

    pub fn indexed_tool_content_limits(&self) -> Result<IndexedToolContentLimits> {
        Ok(IndexedToolContentLimits {
            input_bytes: indexed_tool_content_limit(
                self.max_indexed_tool_input_bytes,
                DEFAULT_MAX_INDEXED_TOOL_INPUT_BYTES,
                "max_indexed_tool_input_bytes",
            )?,
            output_bytes: indexed_tool_content_limit(
                self.max_indexed_tool_output_bytes,
                DEFAULT_MAX_INDEXED_TOOL_OUTPUT_BYTES,
                "max_indexed_tool_output_bytes",
            )?,
        })
    }

    pub fn index_service_mode(&self) -> Option<&str> {
        self.index_service_mode.as_deref()
    }

    pub fn index_service_continuous_default(&self) -> bool {
        self.index_service_continuous.unwrap_or(false)
    }

    pub fn index_service_interval(&self) -> u64 {
        self.index_service_interval.unwrap_or(3600)
    }

    pub fn index_service_poll_interval(&self) -> u64 {
        self.index_service_poll_interval.unwrap_or(30)
    }

    pub(crate) fn index_service_watch_mode(&self) -> Result<crate::watch::WatchMode> {
        match self.index_service_watch_mode.as_deref() {
            None => Ok(crate::watch::WatchMode::Events),
            Some(mode) => mode.parse(),
        }
    }

    pub fn index_service_resync_interval(&self) -> u64 {
        self.index_service_resync_interval
            .or(self.index_service_poll_interval)
            .unwrap_or(600)
    }

    pub fn index_service_web_ui_default(&self) -> bool {
        self.index_service_web_ui.unwrap_or(false)
    }
}

/// Expand a leading `~/` (or bare `~`) in exclusion patterns to the current
/// home directory. Other patterns are returned unchanged.
pub fn expand_exclude_patterns(patterns: Vec<String>) -> Vec<String> {
    let home = directories::BaseDirs::new().map(|b| b.home_dir().to_path_buf());
    patterns
        .into_iter()
        .map(|pattern| {
            if pattern == "~" {
                home.as_ref()
                    .map(|h| h.to_string_lossy().to_string())
                    .unwrap_or(pattern)
            } else if let Some(rest) = pattern.strip_prefix("~/") {
                match &home {
                    Some(h) => format!("{}/{rest}", h.to_string_lossy()),
                    None => pattern,
                }
            } else {
                pattern
            }
        })
        .collect()
}

fn api_key_from_env(var: &str) -> Result<Option<String>> {
    match std::env::var(var) {
        Ok(key) if key.is_empty() => Ok(None),
        Ok(key) => Ok(Some(key)),
        Err(std::env::VarError::NotPresent) => Ok(None),
        Err(std::env::VarError::NotUnicode(_)) => Err(anyhow!("{var} is not valid unicode")),
    }
}

fn local_dimensions_error(model: &ModelChoice, dimensions: usize) -> anyhow::Error {
    let size = match model {
        ModelChoice::Local(LocalModel::Fastembed(_)) => model
            .known_dimensions(&EmbedRuntimeConfig::default())
            .map(|native| format!("always produces {native} dimensions")),
        _ => None,
    }
    .unwrap_or_else(|| "has a fixed output size".to_string());
    anyhow!(
        "embedding_dimensions = {dimensions} applies only to remote embeddings; local model {} {size}",
        model.identity()
    )
}

fn indexed_tool_content_limit(value: Option<usize>, default: usize, key: &str) -> Result<usize> {
    let value = value.unwrap_or(default);
    if value < MIN_INDEXED_TOOL_CONTENT_BYTES {
        return Err(anyhow!(
            "{key} must be at least {MIN_INDEXED_TOOL_CONTENT_BYTES} bytes"
        ));
    }
    Ok(value)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::test_support::{EnvVarGuard, env_lock};

    #[test]
    fn claude_sources_honor_config_dir_and_multiple_roots() {
        let _guard = env_lock();
        let _env = EnvVarGuard::set(&[(
            "CLAUDE_CONFIG_DIR",
            Some(" /tmp/claude-one, /tmp/claude-two/projects, /tmp/claude-one/projects ,, "),
        )]);

        assert_eq!(
            default_claude_sources(),
            vec![
                PathBuf::from("/tmp/claude-one/projects"),
                PathBuf::from("/tmp/claude-two/projects"),
            ]
        );
        assert_eq!(
            default_claude_source(),
            PathBuf::from("/tmp/claude-one/projects")
        );
    }

    #[test]
    fn claude_paths_expand_home_globs_and_config_directories() {
        let temp = tempfile::tempdir().unwrap();
        let home = temp.path();
        for directory in [
            ".claude/projects",
            ".claude-profiles/work/projects",
            ".claude-profiles/personal/projects",
            // Shared configuration, not a profile: it has no transcripts directory.
            ".claude-profiles/shared/agents",
        ] {
            fs::create_dir_all(home.join(directory)).unwrap();
        }
        let patterns = [
            "~/.claude",
            "~/.claude-profiles/*",
            "~/.claude-profiles/*/projects",
            "/missing/claude/projects",
            " ",
        ]
        .map(String::from);

        assert_eq!(
            expand_claude_paths(&patterns, home),
            vec![
                home.join(".claude/projects"),
                home.join(".claude-profiles/personal/projects"),
                home.join(".claude-profiles/work/projects"),
                PathBuf::from("/missing/claude/projects"),
            ]
        );

        fs::create_dir_all(home.join(".claude-profiles/new/projects")).unwrap();
        assert!(
            expand_claude_paths(&patterns, home)
                .contains(&home.join(".claude-profiles/new/projects"))
        );
    }

    #[cfg(unix)]
    #[test]
    fn claude_paths_read_a_symlinked_config_directory_once() {
        let temp = tempfile::tempdir().unwrap();
        let home = temp.path();
        for directory in [
            ".claude-profiles/personal/projects",
            ".claude-profiles/work/projects",
        ] {
            fs::create_dir_all(home.join(directory)).unwrap();
        }
        std::os::unix::fs::symlink(home.join(".claude-profiles/personal"), home.join(".claude"))
            .unwrap();

        assert_eq!(
            expand_claude_paths(
                &["~/.claude", "~/.claude-profiles/*"].map(String::from),
                home
            ),
            vec![
                home.join(".claude/projects"),
                home.join(".claude-profiles/work/projects"),
            ]
        );
    }

    #[test]
    fn extra_session_paths_round_trip_and_supplement_environment_roots() {
        let _guard = env_lock();
        let temp = tempfile::tempdir().unwrap();
        let _env = crate::test_support::pin_source_roots(temp.path());
        let paths = Paths::new(Some(temp.path().to_path_buf())).unwrap();
        let config_file = paths.root.join("config.toml");
        let home = temp.path().join("HOME");
        fs::create_dir_all(home.join("archives/work/codex")).unwrap();
        fs::create_dir_all(home.join("archives/work/pi")).unwrap();
        fs::write(
            &config_file,
            r#"
            codex_paths = ["~/archives/*/codex", "~/archives/work/codex"]
            pi_paths = ["~/archives/*/pi", "~/archives/work/pi"]
            claude_paths = ["~/claude"]
        "#,
        )
        .unwrap();
        let serialized = toml::to_string(&UserConfig::load(&paths).unwrap()).unwrap();
        let config: UserConfig = toml::from_str(&serialized).unwrap();
        assert_eq!(
            config.extra_paths.roots(SourceKind::Codex),
            [
                temp.path().join("CODEX_HOME"),
                home.join("archives/work/codex")
            ]
        );
        assert_eq!(
            config.extra_paths.roots(SourceKind::Pi),
            [
                temp.path().join("PI_CODING_AGENT_SESSION_DIR"),
                home.join("archives/work/pi")
            ]
        );
        assert_eq!(config.claude_sources(), [home.join("claude/projects")]);
        fs::create_dir_all(paths.root.join("relative/work/pi")).unwrap();
        fs::write(&config_file, "pi_paths = ['relative/*/pi']").unwrap();
        let config = UserConfig::load(&paths).unwrap();
        assert_eq!(
            config.extra_paths.roots(SourceKind::Pi).last(),
            Some(&paths.root.join("relative/work/pi"))
        );
        assert_eq!(
            glob_watch_roots(&config.extra_paths.pi_paths).next(),
            Some(paths.root.join("relative"))
        );
        for key in ["codex_paths", "pi_paths"] {
            for pattern in ["", "~/profiles/[", "~/profiles/**/store", "*/store"] {
                fs::write(&config_file, format!("{key} = [{pattern:?}]")).unwrap();
                assert!(
                    UserConfig::load(&paths)
                        .unwrap_err()
                        .to_string()
                        .contains(key)
                );
            }
        }
    }

    #[test]
    fn native_profile_directories_supplement_existing_stores() {
        let _guard = env_lock();
        let temp = tempfile::tempdir().unwrap();
        let _pinned = crate::test_support::pin_source_roots(temp.path());
        let _env = EnvVarGuard::set(&[
            ("KIRO_SESSIONS_DIR", None),
            ("KIRO_HOME", temp.path().join("KIRO_HOME").to_str()),
            ("MUSE_SESSIONS_DIR", None),
            ("MUSE_DATA_DIR", None),
            ("MUSE_HOME", None),
            ("OPENCODE_DATA_DIR", None),
            ("PI_CONFIG_DIR", None),
        ]);
        let paths = ExtraSessionPaths::default();
        let xdg = temp.path().join("XDG_DATA_HOME");
        let profile = xdg.join("omp/profiles/team/sessions");
        fs::create_dir_all(&profile).unwrap();
        assert!(paths.roots(SourceKind::Omp).contains(&profile));
        assert!(
            paths
                .roots(SourceKind::Omp)
                .contains(&temp.path().join("PI_CODING_AGENT_DIR/sessions"))
        );
        for (source, suffix, custom) in [
            (
                SourceKind::Kiro,
                ".kiro/sessions",
                temp.path().join("KIRO_HOME/sessions"),
            ),
            (
                SourceKind::Cursor,
                ".cursor/projects",
                temp.path().join("CURSOR_DATA_DIR/projects"),
            ),
            (
                SourceKind::Muse,
                ".local/share/muse/sessions",
                xdg.join("muse/sessions"),
            ),
            (
                SourceKind::Opencode,
                ".local/share/opencode",
                xdg.join("opencode"),
            ),
        ] {
            assert_eq!(
                paths.roots(source),
                [crate::sources::common::home().join(suffix), custom]
            );
        }
        let _home = EnvVarGuard::set_os(&[(
            "KIRO_HOME",
            Some(crate::sources::common::home().as_os_str()),
        )]);
        assert_eq!(paths.roots(SourceKind::Kiro).len(), 1);
    }

    #[cfg(unix)]
    #[test]
    fn database_aliases_in_different_directories_keep_the_first_spelling() {
        let _guard = env_lock();
        let temp = tempfile::tempdir().unwrap();
        let _pinned = crate::test_support::pin_source_roots(temp.path());
        let paths: ExtraSessionPaths = toml::from_str(
            r#"
            goose_paths = ["~/original", "~/alias"]
            kilocode_paths = ["~/original", "~/alias"]
            zcode_paths = ["~/original", "~/alias"]
        "#,
        )
        .unwrap();
        let home = temp.path().join("HOME");
        for (source, file) in [
            (SourceKind::Goose, "sessions.db"),
            (SourceKind::Kilocode, "kilo.db"),
            (SourceKind::Zcode, "cli/db/db.sqlite"),
        ] {
            let original = home.join("original").join(file);
            let alias = home.join("alias").join(file);
            fs::create_dir_all(original.parent().unwrap()).unwrap();
            fs::create_dir_all(alias.parent().unwrap()).unwrap();
            fs::write(&original, []).unwrap();
            std::os::unix::fs::symlink(original, alias).unwrap();
            let roots = paths.roots(source);
            assert!(roots.contains(&home.join("original")));
            assert!(!roots.contains(&home.join("alias")));
        }
    }

    #[test]
    fn antigravity_paths_match_direct_and_named_profiles_in_config_order() {
        let _guard = env_lock();
        let temp = tempfile::tempdir().unwrap();
        let paths = Paths::new(Some(temp.path().to_path_buf())).unwrap();
        fs::write(
            paths.root.join("config.toml"),
            r#"
            [[antigravity_paths]]
            path = "~/profiles/personal"
            [[antigravity_paths]]
            path = "~/profiles/*"
            resume = false
        "#,
        )
        .unwrap();
        let config = UserConfig::load(&paths).unwrap();
        let root = crate::sources::common::home().join("profiles");
        let enabled = |name: &str| {
            config.antigravity_resume_enabled(
                &root
                    .join(name)
                    .join("brain/session/.system_generated/logs/transcript.jsonl"),
            )
        };
        assert!(enabled("personal"));
        assert!(enabled("personal/antigravity-acp"));
        assert!(!enabled("work"));
        assert!(!enabled("work/antigravity-ide"));
        assert!(enabled("work/other"));
        assert!(enabled("work/nested/antigravity-acp"));
        assert!(!config.antigravity_resume_enabled(&root.join("work/conversations/session.db")));
    }

    #[test]
    fn antigravity_paths_reject_invalid_patterns() {
        let temp = tempfile::tempdir().unwrap();
        let paths = Paths::new(Some(temp.path().to_path_buf())).unwrap();
        for pattern in ["", "~/profiles/[", "~/profiles/**/store"] {
            fs::write(
                paths.root.join("config.toml"),
                format!("[[antigravity_paths]]\npath = {pattern:?}"),
            )
            .unwrap();
            let error = UserConfig::load(&paths).unwrap_err().to_string();
            assert!(error.contains("antigravity_paths entry"), "{error}");
        }
    }

    #[test]
    fn claude_paths_reject_invalid_globs_when_loading() {
        let temp = tempfile::tempdir().unwrap();
        fs::write(
            temp.path().join("config.toml"),
            "claude_paths = [\"~/.claude-profiles/[/projects\"]\n",
        )
        .unwrap();
        let error = UserConfig::load(&Paths::new(Some(temp.path().to_path_buf())).unwrap())
            .unwrap_err()
            .to_string();
        assert!(error.contains("claude_paths entry"), "{error}");
        fs::write(
            temp.path().join("config.toml"),
            "claude_paths = [\"~/accounts/**/projects\"]\n",
        )
        .unwrap();
        let error = UserConfig::load(&Paths::new(Some(temp.path().to_path_buf())).unwrap())
            .unwrap_err()
            .to_string();
        assert!(error.contains("one directory"), "{error}");
    }

    #[test]
    fn exclude_paths_parse_and_expand_tilde() {
        let config: UserConfig = toml::from_str(
            r#"
                exclude_paths = ["~/.claude/projects/*-client-*", "/opt/work/**"]
            "#,
        )
        .expect("parse config");
        let patterns = config.exclude_path_patterns();
        assert_eq!(patterns.len(), 2);
        let home = directories::BaseDirs::new()
            .expect("home dir")
            .home_dir()
            .to_string_lossy()
            .to_string();
        assert_eq!(patterns[0], format!("{home}/.claude/projects/*-client-*"));
        assert_eq!(patterns[1], "/opt/work/**");
    }

    #[test]
    fn exclude_paths_default_to_empty() {
        assert!(UserConfig::default().exclude_path_patterns().is_empty());
    }

    #[test]
    fn token_usage_is_disabled_by_default() {
        assert!(!UserConfig::default().token_usage_enabled());
    }

    #[test]
    fn watch_mode_defaults_to_events_and_rejects_unknown() {
        assert_eq!(
            UserConfig::default()
                .index_service_watch_mode()
                .expect("default watch mode"),
            crate::watch::WatchMode::Events
        );
        let config: UserConfig =
            toml::from_str(r#"index_service_watch_mode = "poll""#).expect("parse config");
        assert_eq!(
            config.index_service_watch_mode().expect("poll watch mode"),
            crate::watch::WatchMode::Poll
        );
        let config: UserConfig =
            toml::from_str(r#"index_service_watch_mode = "fsevents""#).expect("parse config");
        assert!(config.index_service_watch_mode().is_err());
    }

    #[test]
    fn resync_interval_falls_back_to_poll_interval_then_default() {
        assert_eq!(UserConfig::default().index_service_resync_interval(), 600);
        let config: UserConfig =
            toml::from_str("index_service_poll_interval = 30").expect("parse config");
        assert_eq!(config.index_service_resync_interval(), 30);
        let config: UserConfig =
            toml::from_str("index_service_poll_interval = 30\nindex_service_resync_interval = 120")
                .expect("parse config");
        assert_eq!(config.index_service_resync_interval(), 120);
    }

    #[test]
    fn mcp_defaults_preserve_disabled_service_and_empty_options() {
        let config = UserConfig::default();

        assert_eq!(config.index_service_mcp, None);
        assert_eq!(config.mcp.listen, None);
        assert!(config.mcp.allowed_hosts.is_empty());
        assert!(config.mcp.allowed_origins.is_empty());
        assert_eq!(config.mcp.public_url, None);
    }

    #[test]
    fn parses_background_mcp_configuration() {
        let config: UserConfig = toml::from_str(
            r#"
                index_service_mcp = true

                [mcp]
                listen = "127.0.0.1:5363"
                allowed_hosts = ["memex.example", "127.0.0.1:5363"]
                allowed_origins = ["https://chat.example"]
                public_url = "https://memex.example"
            "#,
        )
        .expect("parse MCP config");

        assert_eq!(config.index_service_mcp, Some(true));
        assert_eq!(
            config.mcp.listen,
            Some("127.0.0.1:5363".parse().expect("socket address"))
        );
        assert_eq!(
            config.mcp.allowed_hosts,
            ["memex.example", "127.0.0.1:5363"]
        );
        assert_eq!(config.mcp.allowed_origins, ["https://chat.example"]);
        assert_eq!(
            config.mcp.public_url.as_deref(),
            Some("https://memex.example")
        );
    }

    #[test]
    fn parses_ssh_machine_backend_configuration() {
        let config: UserConfig = toml::from_str(
            r#"
                [multi_machine]
                default = ["local", "mini"]
                timeout_seconds = 7

                [[machines]]
                id = "mini"
                label = "Mac mini"

                [machines.control]
                type = "ssh"
                host = "mini.local"

                [machines.index]
                type = "remote"
            "#,
        )
        .expect("parse config");

        assert_eq!(config.multi_machine.default, ["local", "mini"]);
        assert_eq!(config.multi_machine.timeout_seconds(), 7);
        assert_eq!(config.machines[0].ssh_target(), Some("mini.local"));
        assert!(config.machines[0].uses_remote_index());
    }

    #[test]
    fn reasoning_is_opt_in() {
        assert!(!UserConfig::default().include_reasoning_default());
        assert!(
            UserConfig {
                include_reasoning: Some(true),
                ..UserConfig::default()
            }
            .include_reasoning_default()
        );
    }

    #[test]
    fn models_cache_under_the_loaded_data_root() {
        let tmp = tempfile::tempdir().unwrap();
        let without_file = Paths::new(Some(tmp.path().join("bare"))).unwrap();
        let with_file = Paths::new(Some(tmp.path().join("configured"))).unwrap();
        std::fs::create_dir_all(&with_file.root).unwrap();
        std::fs::write(with_file.root.join("config.toml"), "embeddings = true\n").unwrap();

        for paths in [without_file, with_file] {
            let runtime = UserConfig::load(&paths)
                .unwrap()
                .resolve_embed_runtime()
                .unwrap();
            assert_eq!(
                runtime.model_cache_dir,
                Some(paths.root.join("embed-cache"))
            );
        }
    }

    #[test]
    fn token_usage_can_be_enabled() {
        let config = UserConfig {
            token_usage: Some(true),
            ..UserConfig::default()
        };

        assert!(config.token_usage_enabled());
    }

    #[test]
    fn redaction_is_opt_in_at_index_time_and_on_for_egress() {
        let defaults = UserConfig::default();
        let redactor = defaults.redactor().unwrap();
        assert!(!redactor.is_enabled());
        assert!(defaults.egress_redactor().unwrap().is_some());
        // The default leaves every checkpoint version as it was before redaction existed, so
        // upgrading reparses nothing.
        for source in crate::types::SourceKind::ALL {
            for include_reasoning in [false, true] {
                let base = crate::sources::index_state_version_for(source, include_reasoning);
                assert_eq!(redactor.fold_version(base), base, "{source:?}");
            }
        }
        let opencode = crate::sources::opencode::DATABASE_STATE_VERSION;
        assert_eq!(redactor.fold_version(opencode), opencode);

        let opted_in: UserConfig = toml::from_str("[redaction]\nenabled = true\n").unwrap();
        let base = crate::sources::index_state_version(crate::types::SourceKind::Claude);
        assert_ne!(opted_in.redactor().unwrap().fold_version(base), base);

        let config: UserConfig = toml::from_str(
            r#"
            [redaction]
            enabled = false
            egress = false
            patterns = ["corp_[a-z0-9]{12}"]
            sensitive_files = ["*.secret"]
            "#,
        )
        .unwrap();
        assert!(!config.redactor().unwrap().is_enabled());
        assert!(config.egress_redactor().unwrap().is_none());
        assert_eq!(config.redaction.patterns, ["corp_[a-z0-9]{12}"]);

        let invalid: UserConfig =
            toml::from_str("[redaction]\nenabled = true\npatterns = [\"(\"]\n").unwrap();
        assert!(invalid.redactor().is_err());
    }

    #[test]
    fn indexed_tool_content_limits_use_defaults() {
        assert_eq!(
            UserConfig::default()
                .indexed_tool_content_limits()
                .expect("resolve defaults"),
            IndexedToolContentLimits::default()
        );
    }

    #[test]
    fn indexed_tool_content_limits_allow_per_field_overrides() {
        let config = UserConfig {
            max_indexed_tool_input_bytes: Some(96 * 1024),
            max_indexed_tool_output_bytes: Some(384 * 1024),
            ..UserConfig::default()
        };

        assert_eq!(
            config
                .indexed_tool_content_limits()
                .expect("resolve overrides"),
            IndexedToolContentLimits {
                input_bytes: 96 * 1024,
                output_bytes: 384 * 1024,
            }
        );
    }

    #[test]
    fn indexed_tool_content_limits_reject_too_small_values() {
        let config = UserConfig {
            max_indexed_tool_output_bytes: Some(512),
            ..UserConfig::default()
        };

        assert!(
            config
                .indexed_tool_content_limits()
                .expect_err("reject too-small limit")
                .to_string()
                .contains("max_indexed_tool_output_bytes")
        );
    }

    #[test]
    fn resolve_compute_units_prefers_config_over_env() {
        let _guard = env_lock();
        let _env = EnvVarGuard::set(&[("MEMEX_COMPUTE_UNITS", Some("gpu"))]);
        let config = UserConfig {
            compute_units: Some("ane".to_string()),
            ..UserConfig::default()
        };
        assert_eq!(config.resolve_compute_units().as_deref(), Some("ane"));
    }

    #[test]
    fn resolve_compute_units_uses_env_fallback() {
        let _guard = env_lock();
        let _env = EnvVarGuard::set(&[("MEMEX_COMPUTE_UNITS", Some("cpu"))]);
        let config = UserConfig::default();
        assert_eq!(config.resolve_compute_units().as_deref(), Some("cpu"));
    }

    #[test]
    fn resolve_compute_units_none_when_unset() {
        let _guard = env_lock();
        let _env = EnvVarGuard::set(&[("MEMEX_COMPUTE_UNITS", None)]);
        let config = UserConfig::default();
        assert_eq!(config.resolve_compute_units(), None);
    }

    #[test]
    fn resolve_execution_provider_prefers_config_over_env() {
        let _guard = env_lock();
        let _env = EnvVarGuard::set(&[("MEMEX_EXECUTION_PROVIDER", Some("cpu"))]);
        let config = UserConfig {
            execution_provider: Some("cuda".to_string()),
            ..UserConfig::default()
        };
        assert_eq!(
            config
                .resolve_execution_provider()
                .expect("resolve execution provider"),
            ExecutionProviderChoice::Cuda
        );
    }

    #[test]
    fn resolve_execution_provider_uses_env_fallback() {
        let _guard = env_lock();
        let _env = EnvVarGuard::set(&[("MEMEX_EXECUTION_PROVIDER", Some("coreml"))]);
        let config = UserConfig::default();
        assert_eq!(
            config
                .resolve_execution_provider()
                .expect("resolve execution provider"),
            ExecutionProviderChoice::CoreML
        );
    }

    #[test]
    fn resolve_execution_provider_defaults_to_auto() {
        let _guard = env_lock();
        let _env = EnvVarGuard::set(&[("MEMEX_EXECUTION_PROVIDER", None)]);
        let config = UserConfig::default();
        assert_eq!(
            config
                .resolve_execution_provider()
                .expect("resolve execution provider"),
            ExecutionProviderChoice::Auto
        );
    }

    #[test]
    fn resolve_cuda_device_id_prefers_config_over_env() {
        let _guard = env_lock();
        let _env = EnvVarGuard::set(&[("MEMEX_CUDA_DEVICE_ID", Some("1"))]);
        let config = UserConfig {
            cuda_device_id: Some(3),
            ..UserConfig::default()
        };
        assert_eq!(
            config
                .resolve_cuda_device_id()
                .expect("resolve cuda device id"),
            Some(3)
        );
    }

    #[test]
    fn resolve_cuda_device_id_uses_env_fallback() {
        let _guard = env_lock();
        let _env = EnvVarGuard::set(&[("MEMEX_CUDA_DEVICE_ID", Some("2"))]);
        let config = UserConfig::default();
        assert_eq!(
            config
                .resolve_cuda_device_id()
                .expect("resolve cuda device id"),
            Some(2)
        );
    }

    #[test]
    fn resolve_cuda_device_id_none_when_unset() {
        let _guard = env_lock();
        let _env = EnvVarGuard::set(&[("MEMEX_CUDA_DEVICE_ID", None)]);
        let config = UserConfig::default();
        assert_eq!(
            config
                .resolve_cuda_device_id()
                .expect("resolve cuda device id"),
            None
        );
    }

    #[test]
    fn resolve_cuda_library_paths_prefers_config_over_env() {
        let _guard = env_lock();
        let env_paths = std::env::join_paths(["/env/cuda/lib64"]).expect("join env paths");
        let _env = EnvVarGuard::set_os(&[("MEMEX_CUDA_LIBRARY_PATHS", Some(&env_paths))]);
        let config = UserConfig {
            cuda_library_paths: Some(vec![PathBuf::from("/config/cuda/lib64")]),
            ..UserConfig::default()
        };
        assert_eq!(
            config
                .resolve_cuda_library_paths()
                .expect("resolve cuda library paths"),
            vec![PathBuf::from("/config/cuda/lib64")]
        );
    }

    #[test]
    fn resolve_cuda_library_paths_uses_env_fallback() {
        let _guard = env_lock();
        let env_paths =
            std::env::join_paths(["/env/cuda/lib64", "/env/cuda/extras"]).expect("join env paths");
        let _env = EnvVarGuard::set_os(&[("MEMEX_CUDA_LIBRARY_PATHS", Some(&env_paths))]);
        let config = UserConfig::default();
        assert_eq!(
            config
                .resolve_cuda_library_paths()
                .expect("resolve cuda library paths"),
            vec![
                PathBuf::from("/env/cuda/lib64"),
                PathBuf::from("/env/cuda/extras")
            ]
        );
    }

    #[test]
    fn resolve_cudnn_library_paths_prefers_config_over_env() {
        let _guard = env_lock();
        let env_paths = std::env::join_paths(["/env/cudnn/lib64"]).expect("join env paths");
        let _env = EnvVarGuard::set_os(&[("MEMEX_CUDNN_LIBRARY_PATHS", Some(&env_paths))]);
        let config = UserConfig {
            cudnn_library_paths: Some(vec![PathBuf::from("/config/cudnn/lib64")]),
            ..UserConfig::default()
        };
        assert_eq!(
            config
                .resolve_cudnn_library_paths()
                .expect("resolve cudnn library paths"),
            vec![PathBuf::from("/config/cudnn/lib64")]
        );
    }

    #[test]
    fn resolve_cudnn_library_paths_uses_env_fallback() {
        let _guard = env_lock();
        let env_paths = std::env::join_paths(["/env/cudnn/lib64", "/env/cudnn/extras"])
            .expect("join env paths");
        let _env = EnvVarGuard::set_os(&[("MEMEX_CUDNN_LIBRARY_PATHS", Some(&env_paths))]);
        let config = UserConfig::default();
        assert_eq!(
            config
                .resolve_cudnn_library_paths()
                .expect("resolve cudnn library paths"),
            vec![
                PathBuf::from("/env/cudnn/lib64"),
                PathBuf::from("/env/cudnn/extras")
            ]
        );
    }

    #[test]
    fn embeddings_accepts_bool_or_mode_name() {
        for (value, mode) in [
            ("true", EmbeddingsMode::Local),
            ("false", EmbeddingsMode::Off),
            ("\"local\"", EmbeddingsMode::Local),
            ("\"remote\"", EmbeddingsMode::Remote),
        ] {
            let config: UserConfig =
                toml::from_str(&format!("embeddings = {value}")).expect("parse embeddings");
            assert_eq!(config.embeddings_mode(), mode, "{value}");
            assert_eq!(config.embeddings_default(), mode != EmbeddingsMode::Off);
        }
        assert_eq!(UserConfig::default().embeddings_mode(), EmbeddingsMode::Off);
        assert!(toml::from_str::<UserConfig>(r#"embeddings = "cloud""#).is_err());
        assert!(toml::from_str::<UserConfig>("embeddings = 1").is_err());
    }

    fn remote_config() -> UserConfig {
        toml::from_str(
            r#"
                embeddings = "remote"
                model = "text-embedding-3-small"
                embedding_base_url = "https://api.example.test/v1"
                embedding_api_key = "sk-literal"
                embedding_dimensions = 512
                embedding_batch_size = 16
                execution_provider = "not-a-provider"
            "#,
        )
        .expect("parse remote config")
    }

    #[test]
    fn remote_mode_resolves_endpoint_and_ignores_runtime_keys() {
        let config = remote_config();
        assert_eq!(
            config.resolve_model(None).expect("resolve remote model"),
            ModelChoice::Remote("text-embedding-3-small".to_string())
        );
        let runtime = config
            .resolve_embed_runtime()
            .expect("resolve remote runtime");
        assert_eq!(runtime.batch_size, Some(16));
        assert_eq!(runtime.execution_provider, ExecutionProviderChoice::Auto);
        let remote = runtime.remote.expect("remote endpoint");
        assert_eq!(remote.dimensions, Some(512));
        assert_eq!(remote.endpoint.base_url, "https://api.example.test/v1");
        assert_eq!(remote.endpoint.api_key.as_deref(), Some("sk-literal"));
        assert_eq!(remote.endpoint.timeout, Duration::from_secs(60));
        assert_eq!(remote.endpoint.max_retries, 3);
        assert_eq!(
            config
                .resolve_model(Some("remote:other".to_string()))
                .expect("resolve prefixed remote model"),
            ModelChoice::Remote("other".to_string())
        );
    }

    #[test]
    fn remote_mode_requires_model_and_http_base_url() {
        let _guard = env_lock();
        let _env = EnvVarGuard::set(&[("MEMEX_MODEL", None)]);
        let config = UserConfig {
            model: None,
            ..remote_config()
        };
        assert!(
            config
                .resolve_model(None)
                .expect_err("reject remote mode without model")
                .to_string()
                .contains("requires `model`")
        );
        let config = UserConfig {
            embedding_base_url: None,
            ..remote_config()
        };
        assert!(
            config
                .resolve_embed_runtime()
                .expect_err("reject remote mode without base url")
                .to_string()
                .contains("embedding_base_url")
        );
        let config = UserConfig {
            embedding_base_url: Some("ftp://api.example.test".to_string()),
            ..remote_config()
        };
        assert!(
            config
                .resolve_embed_runtime()
                .expect_err("reject non-http base url")
                .to_string()
                .contains("http://")
        );
        let config = UserConfig {
            model: Some(String::new()),
            ..remote_config()
        };
        assert!(config.resolve_model(None).is_err());
    }

    #[test]
    fn embedding_batch_size_and_dimensions_are_validated() {
        for size in [0, MAX_BATCH_SIZE + 1] {
            let config = UserConfig {
                embedding_batch_size: Some(size),
                ..UserConfig::default()
            };
            assert!(
                config
                    .resolve_embed_runtime()
                    .expect_err("reject batch size")
                    .to_string()
                    .contains("embedding_batch_size")
            );
        }
        let config = UserConfig {
            embedding_batch_size: Some(MAX_BATCH_SIZE),
            ..UserConfig::default()
        };
        assert_eq!(
            config
                .resolve_embed_runtime()
                .expect("max batch")
                .batch_size(),
            MAX_BATCH_SIZE
        );
        assert_eq!(
            UserConfig::default()
                .resolve_embed_runtime()
                .expect("default runtime")
                .batch_size(),
            crate::embed::DEFAULT_EMBED_BATCH_SIZE
        );
        for dimensions in [0, MAX_DIMENSIONS + 1] {
            let config = UserConfig {
                embedding_dimensions: Some(dimensions),
                ..remote_config()
            };
            assert!(
                config
                    .resolve_embed_runtime()
                    .expect_err("reject dimensions")
                    .to_string()
                    .contains("embedding_dimensions")
            );
        }
    }

    #[test]
    fn remote_timeout_and_retries_are_bounded() {
        for timeout in [0, 601] {
            let config = UserConfig {
                embedding_timeout_secs: Some(timeout),
                ..remote_config()
            };
            let error = config
                .resolve_embed_runtime()
                .expect_err("reject timeout")
                .to_string();
            assert!(
                error.contains("embedding_timeout_secs must be between 1 and 600"),
                "{error}"
            );
        }
        let config = UserConfig {
            embedding_max_retries: Some(11),
            ..remote_config()
        };
        let error = config
            .resolve_embed_runtime()
            .expect_err("reject retries")
            .to_string();
        assert!(
            error.contains("embedding_max_retries must be between 0 and 10"),
            "{error}"
        );
        let config = UserConfig {
            embedding_timeout_secs: Some(600),
            embedding_max_retries: Some(0),
            ..remote_config()
        };
        let endpoint = config
            .resolve_embed_runtime()
            .expect("accept bounds")
            .remote
            .expect("remote endpoint")
            .endpoint;
        assert_eq!(endpoint.timeout, Duration::from_secs(600));
        assert_eq!(endpoint.max_retries, 0);
        let config = UserConfig {
            embedding_timeout_secs: Some(1),
            embedding_max_retries: Some(10),
            ..remote_config()
        };
        assert!(config.resolve_embed_runtime().is_ok());
    }

    #[test]
    fn unknown_model_name_is_remote_only_while_embeddings_are_off() {
        let _guard = env_lock();
        let _env = EnvVarGuard::set(&[("MEMEX_MODEL", None)]);
        let off: UserConfig = toml::from_str(
            r#"
                embeddings = false
                model = "nomic-embed-text"
            "#,
        )
        .expect("parse config");
        assert_eq!(
            off.resolve_model(None)
                .expect("resolve with embeddings off"),
            ModelChoice::Remote("nomic-embed-text".to_string())
        );
        assert_eq!(
            off.resolve_model(Some("bge".to_string()))
                .expect("local alias"),
            ModelChoice::bge_small()
        );
        assert!(off.resolve_model(Some("a b".to_string())).is_err());
        let unset = UserConfig {
            embeddings: None,
            ..off.clone()
        };
        assert!(unset.resolve_model(None).is_ok());
        {
            let _env = EnvVarGuard::set(&[("MEMEX_MODEL", Some("nomic-embed-text"))]);
            assert_eq!(
                UserConfig::default()
                    .resolve_model(None)
                    .expect("resolve env model"),
                ModelChoice::Remote("nomic-embed-text".to_string())
            );
        }

        let local = UserConfig {
            embeddings: Some(EmbeddingsMode::Local),
            ..off
        };
        let error = local
            .resolve_model(None)
            .expect_err("reject unknown local model")
            .to_string();
        assert!(
            error.starts_with("unknown model 'nomic-embed-text', options: minilm"),
            "{error}"
        );
    }

    #[test]
    fn remote_model_name_rejects_whitespace_and_control_characters() {
        for model in ["a b", "remote:a\nb", "a\tb"] {
            let config = UserConfig {
                model: Some(model.to_string()),
                ..remote_config()
            };
            assert!(config.resolve_model(None).is_err(), "{model:?}");
        }
    }

    #[test]
    fn embedding_dimensions_in_local_mode_names_native_size() {
        let config: UserConfig = toml::from_str(
            r#"
                embeddings = true
                model = "bge"
                embedding_dimensions = 256
            "#,
        )
        .expect("parse local config");
        let error = config
            .resolve_embed_runtime()
            .expect_err("reject local dimensions")
            .to_string();
        assert!(
            error.contains("applies only to remote embeddings"),
            "{error}"
        );
        assert!(
            error.contains("local model bge always produces 384 dimensions"),
            "{error}"
        );
    }

    #[test]
    fn local_mode_ignores_remote_only_keys() {
        let _guard = env_lock();
        let config: UserConfig = toml::from_str(
            r#"
                embeddings = "local"
                model = "minilm"
                embedding_base_url = "not a url"
                embedding_timeout_secs = 0
            "#,
        )
        .expect("parse local config");
        let runtime = config
            .resolve_embed_runtime()
            .expect("resolve local runtime");
        assert_eq!(runtime.remote, None);
        assert_eq!(
            config.resolve_model(None).expect("resolve local model"),
            ModelChoice::minilm()
        );
    }

    #[test]
    fn embedding_api_key_lookup_precedence() {
        let _guard = env_lock();
        let _env = EnvVarGuard::set(&[
            ("MEMEX_EMBEDDING_API_KEY", Some("memex-key")),
            ("OPENAI_API_KEY", Some("openai-key")),
            ("MEMEX_TEST_CUSTOM_KEY", Some("custom-key")),
            ("MEMEX_TEST_MISSING_KEY", None),
        ]);
        let literal = UserConfig {
            embedding_api_key: Some(SecretString("literal-key".to_string())),
            embedding_api_key_env: Some("MEMEX_TEST_CUSTOM_KEY".to_string()),
            ..UserConfig::default()
        };
        assert_eq!(
            literal
                .resolve_embedding_api_key()
                .expect("literal key")
                .as_deref(),
            Some("literal-key")
        );
        let named = UserConfig {
            embedding_api_key_env: Some("MEMEX_TEST_CUSTOM_KEY".to_string()),
            ..UserConfig::default()
        };
        assert_eq!(
            named
                .resolve_embedding_api_key()
                .expect("named key")
                .as_deref(),
            Some("custom-key")
        );
        let missing = UserConfig {
            embedding_api_key_env: Some("MEMEX_TEST_MISSING_KEY".to_string()),
            ..UserConfig::default()
        };
        assert_eq!(
            missing
                .resolve_embedding_api_key()
                .expect("missing named key"),
            None
        );
        assert_eq!(
            UserConfig::default()
                .resolve_embedding_api_key()
                .expect("memex key")
                .as_deref(),
            Some("memex-key")
        );
        let hosts = [
            Some("https://api.openai.com/v1"),
            Some("https://embeddings.example.test/v1"),
            Some("http://127.0.0.1:8080/v1"),
            None,
        ]
        .map(|base_url| UserConfig {
            embedding_base_url: base_url.map(str::to_string),
            ..UserConfig::default()
        });
        for config in &hosts {
            assert_eq!(
                config
                    .resolve_embedding_api_key()
                    .expect("memex key wins")
                    .as_deref(),
                Some("memex-key"),
                "{:?}",
                config.embedding_base_url
            );
        }
        let _env = EnvVarGuard::set(&[("MEMEX_EMBEDDING_API_KEY", None)]);
        for config in &hosts {
            assert_eq!(
                config
                    .resolve_embedding_api_key()
                    .expect("openai key")
                    .as_deref(),
                Some("openai-key"),
                "{:?}",
                config.embedding_base_url
            );
        }
        let _env = EnvVarGuard::set(&[("OPENAI_API_KEY", Some(""))]);
        for config in &hosts {
            assert_eq!(
                config.resolve_embedding_api_key().expect("no key"),
                None,
                "{:?}",
                config.embedding_base_url
            );
        }
    }

    #[test]
    fn debug_output_never_contains_the_api_key() {
        let config = remote_config();
        assert!(!format!("{config:?}").contains("sk-literal"));
        let runtime = config
            .resolve_embed_runtime()
            .expect("resolve remote runtime");
        assert!(!format!("{runtime:?}").contains("sk-literal"));
    }
}
