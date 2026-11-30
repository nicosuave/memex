//! Explicit Chrome imports. Browser credentials never enter this module: the native
//! messaging protocol accepts only conversation responses and small control messages.
use crate::config::Paths;
use crate::sources::{IndexParseOutput, ParseDiagnostics, ParserVersions, SourceFile};
use crate::types::{Record, RecordLinks, SourceKind};
use anyhow::{Context, Result, bail, ensure};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::collections::{HashMap, HashSet};
use std::io::{Read, Write};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};

pub const VERSIONS: ParserVersions = ParserVersions {
    identity: 1,
    index: 1,
    usage: 1,
};
const SNAPSHOT_VERSION: u32 = 1;
const MAX_MESSAGE_BYTES: usize = 32 * 1024 * 1024;
#[cfg(unix)]
const HOST_NAME: &str = "io.memex.history";
const CLAUDE_ROOT: &str = "00000000-0000-4000-8000-000000000000";
const CLAUDE_NIL: &str = "00000000-0000-0000-0000-000000000000";

fn is_claude_root(id: &str) -> bool {
    matches!(id, CLAUDE_ROOT | CLAUDE_NIL)
}

#[derive(Debug, Clone, Copy, clap::ValueEnum, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "kebab-case")]
pub enum Provider {
    Chatgpt,
    ClaudeAi,
}
impl Provider {
    fn source(self) -> SourceKind {
        match self {
            Self::Chatgpt => SourceKind::Chatgpt,
            Self::ClaudeAi => SourceKind::ClaudeAi,
        }
    }
    fn label(self) -> &'static str {
        self.source().storage_label()
    }
    fn project(self) -> &'static str {
        match self {
            Self::Chatgpt => "chatgpt.com",
            Self::ClaudeAi => "claude.ai",
        }
    }
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Snapshot {
    version: u32,
    provider: Provider,
    session_id: String,
    title: String,
    organization_id: Option<String>,
    archived: Option<bool>,
    records: Vec<Record>,
    #[serde(default)]
    freshness: Option<Freshness>,
}

pub fn root(paths: &Paths) -> PathBuf {
    paths.root.join("browser-history")
}

pub fn classify_path(path: &str) -> Option<SourceKind> {
    let path = path.replace('\\', "/");
    if !path.ends_with(".json") {
        return None;
    }
    if path.contains("/browser-history/chatgpt/") {
        Some(SourceKind::Chatgpt)
    } else if path.contains("/browser-history/claude-ai/") {
        Some(SourceKind::ClaudeAi)
    } else {
        None
    }
}

pub(crate) fn discover(paths: &Paths, chatgpt: bool, claude_ai: bool) -> Result<Vec<SourceFile>> {
    let mut files = Vec::new();
    for (provider, enabled) in [
        (Provider::Chatgpt, chatgpt),
        (Provider::ClaudeAi, claude_ai),
    ] {
        if !enabled {
            continue;
        }
        let dir = root(paths).join(provider.label());
        let entries = match std::fs::read_dir(&dir) {
            Ok(entries) => entries,
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => continue,
            Err(error) => return Err(error).with_context(|| format!("read {}", dir.display())),
        };
        for entry in entries {
            let entry = entry?;
            if entry.file_type()?.is_file()
                && entry.path().extension().is_some_and(|ext| ext == "json")
            {
                files.push(SourceFile {
                    source: provider.source(),
                    path: entry.path(),
                });
            }
        }
    }
    files.sort_by(|a, b| a.path.cmp(&b.path));
    Ok(files)
}

fn read_snapshot(path: &Path) -> Result<Snapshot> {
    let file = std::fs::File::open(path)?;
    ensure!(
        file.metadata()?.len() <= MAX_MESSAGE_BYTES as u64,
        "browser snapshot exceeds size limit"
    );
    let snapshot: Snapshot = serde_json::from_reader(file)?;
    ensure!(
        snapshot.version == SNAPSHOT_VERSION,
        "unsupported browser snapshot version"
    );
    ensure!(
        classify_path(&path.to_string_lossy()) == Some(snapshot.provider.source()),
        "browser snapshot provider mismatch"
    );
    Ok(snapshot)
}

pub fn session_title(path: &Path) -> Option<String> {
    read_snapshot(path)
        .ok()
        .map(|s| s.title)
        .filter(|title| !title.trim().is_empty())
}

pub(crate) fn parse_index_records(
    path: &Path,
    include_reasoning: bool,
    next_id: &AtomicU64,
    mut emit: impl FnMut(Record) -> Result<()>,
) -> Result<IndexParseOutput> {
    let snapshot = read_snapshot(path)?;
    ensure!(
        snapshot
            .records
            .iter()
            .all(|record| record.session_id == snapshot.session_id
                && record.source == snapshot.provider.source()),
        "browser record identity mismatch"
    );
    let session_id = snapshot.session_id;
    let source_path = path.to_string_lossy().into_owned();
    let mut turn_id = 0;
    for mut record in snapshot.records {
        if record.role == "thinking" && !include_reasoning {
            continue;
        }
        record.doc_id = next_id.fetch_add(1, Ordering::SeqCst);
        record.source_path = source_path.clone();
        record.turn_id = turn_id;
        turn_id += 1;
        emit(record)?;
    }
    Ok(IndexParseOutput {
        offset: std::fs::metadata(path)?.len(),
        turn_id,
        legacy_turn_id: None,
        pending_tool_calls: HashMap::new(),
        session_id: Some(session_id),
        diagnostics: ParseDiagnostics::default(),
        session_cwd: None,
    })
}

fn string(value: &Value, key: &str) -> Option<String> {
    value
        .get(key)
        .and_then(Value::as_str)
        .filter(|s| !s.is_empty())
        .map(str::to_owned)
}
fn timestamp(value: &Value) -> u64 {
    if let Some(seconds) = value.as_f64().filter(|v| v.is_finite() && *v >= 0.0) {
        return (seconds * 1000.0) as u64;
    }
    value
        .as_str()
        .and_then(|s| chrono::DateTime::parse_from_rfc3339(s).ok())
        .map(|t| t.timestamp_millis().max(0) as u64)
        .unwrap_or(0)
}
fn text_content(value: &Value) -> String {
    match value {
        Value::String(s) => s.clone(),
        Value::Array(parts) => parts
            .iter()
            .map(text_content)
            .filter(|s| !s.is_empty())
            .collect::<Vec<_>>()
            .join("\n"),
        Value::Object(_) => {
            if value["type"] == "image" || value["content_type"] == "image_asset_pointer" {
                "[image unavailable]".into()
            } else {
                string(value, "text")
                    .or_else(|| string(value, "content"))
                    .unwrap_or_default()
            }
        }
        _ => String::new(),
    }
}

impl Snapshot {
    fn record(
        &self,
        role: &str,
        text: String,
        ts: u64,
        event: Option<String>,
        parent: Option<String>,
    ) -> Record {
        Record {
            source: self.provider.source(),
            doc_id: 0,
            ts,
            project: self.provider.project().into(),
            session_id: self.session_id.clone(),
            turn_id: 0,
            role: role.into(),
            text,
            tool_name: None,
            tool_input: None,
            tool_output: None,
            links: RecordLinks {
                event_id: event,
                parent_event_id: parent,
                thread_source: Some("browser".into()),
                conversation_kind: Some("main".into()),
                ..Default::default()
            },
            source_path: String::new(),
        }
    }
}

fn normalize(
    provider: Provider,
    expected_id: &str,
    organization: Option<String>,
    value: &Value,
) -> Result<Snapshot> {
    let id = match provider {
        Provider::Chatgpt => string(value, "conversation_id").or_else(|| string(value, "id")),
        Provider::ClaudeAi => string(value, "uuid"),
    }
    .context("conversation response has no identity")?;
    ensure!(
        id == expected_id && valid_identity(&id),
        "conversation identity differs from requested chat"
    );
    ensure!(
        organization.as_ref().is_none_or(|s| valid_identity(s)),
        "invalid organization identity"
    );
    let session_id = match (&provider, &organization) {
        (Provider::ClaudeAi, Some(org)) => format!("claude-ai:{org}:{id}"),
        _ => format!("{}:{id}", provider.label()),
    };
    let title = string(value, "title")
        .or_else(|| string(value, "name"))
        .unwrap_or_default();
    let mut snapshot = Snapshot {
        version: SNAPSHOT_VERSION,
        provider,
        session_id,
        title,
        organization_id: organization,
        freshness: None,
        archived: value.get("is_archived").and_then(Value::as_bool),
        records: Vec::new(),
    };
    match provider {
        Provider::Chatgpt => normalize_chatgpt(&mut snapshot, value)?,
        Provider::ClaudeAi => normalize_claude(&mut snapshot, value)?,
    }
    ensure!(
        !snapshot.records.is_empty(),
        "conversation has no readable messages; previous copy retained"
    );
    // Retain titles as searchable metadata as well as the session display label.
    if !snapshot.title.is_empty() {
        let ts = snapshot.records.first().map(|r| r.ts).unwrap_or(0);
        let title = snapshot.record(
            "session_meta",
            snapshot.title.clone(),
            ts,
            Some("memex:browser-title".into()),
            None,
        );
        snapshot.records.insert(0, title);
    }
    Ok(snapshot)
}

fn valid_identity(id: &str) -> bool {
    !id.is_empty()
        && id.len() <= 512
        && id
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_'))
}

fn normalize_chatgpt(snapshot: &mut Snapshot, value: &Value) -> Result<()> {
    let mapping = value["mapping"]
        .as_object()
        .context("expected ChatGPT mapping")?;
    let mut id = string(value, "current_node").context("expected ChatGPT visible branch")?;
    let mut seen = HashSet::new();
    let mut chain = Vec::new();
    loop {
        ensure!(seen.insert(id.clone()), "cycle in ChatGPT visible branch");
        let node = mapping
            .get(&id)
            .context("missing ChatGPT branch ancestor")?;
        chain.push((id.clone(), node));
        match node.get("parent") {
            None | Some(Value::Null) => break,
            Some(Value::String(parent)) if parent.is_empty() => break,
            Some(Value::String(parent)) => id = parent.clone(),
            _ => bail!("invalid ChatGPT branch parent"),
        }
    }
    for (node_id, node) in chain.into_iter().rev() {
        let message = &node["message"];
        if message.is_null() {
            continue;
        }
        if message
            .pointer("/metadata/is_visually_hidden_from_conversation")
            .and_then(Value::as_bool)
            == Some(true)
        {
            continue;
        }
        let role = message
            .pointer("/author/role")
            .and_then(Value::as_str)
            .context("ChatGPT message has no role")?;
        ensure!(
            matches!(role, "user" | "assistant" | "system" | "tool"),
            "unsupported ChatGPT message role"
        );
        let content = &message["content"];
        let kind = content["content_type"]
            .as_str()
            .context("ChatGPT content has no type")?;
        let text = match kind {
            "text" | "multimodal_text" => text_content(&content["parts"]),
            "code" | "execution_output" | "system_error" => {
                string(content, "text").unwrap_or_default()
            }
            "tether_quote" => [
                string(content, "text"),
                string(content, "title"),
                string(content, "url"),
            ]
            .into_iter()
            .flatten()
            .collect::<Vec<_>>()
            .join("\n"),
            // These carry recap/UI state or account instructions, not visible turns.
            "reasoning_recap"
            | "user_editable_context"
            | "model_editable_context"
            | "computer_initialize_state" => continue,
            "thoughts" => content["thoughts"]
                .as_array()
                .context("invalid ChatGPT thoughts")?
                .iter()
                .filter_map(|v| string(v, "content"))
                .collect::<Vec<_>>()
                .join("\n"),
            "image_asset_pointer" => "[image unavailable]".into(),
            // Web search results contain a short title and URL, not a downloadable asset.
            "tether_browsing_display" => [string(content, "title"), string(content, "url")]
                .into_iter()
                .flatten()
                .collect::<Vec<_>>()
                .join("\n"),
            _ => {
                // Match the upstream fallback for new text-bearing content without
                // serializing arbitrary metadata. Refuse unreadable payloads so a
                // format change cannot replace a good transcript with a partial one.
                let text =
                    string(content, "text").unwrap_or_else(|| text_content(&content["parts"]));
                if text.is_empty() {
                    if role == "system" || content.as_object().is_some_and(|o| o.len() == 1) {
                        continue;
                    }
                    bail!("unsupported ChatGPT content payload; update Memex before retrying");
                }
                text
            }
        };
        if text.is_empty() {
            continue;
        }
        let ts = timestamp(&message["create_time"]);
        let ts = if ts == 0 {
            timestamp(&value["create_time"])
        } else {
            ts
        };
        let role = if matches!(kind, "thoughts" | "reasoning_recap") {
            "thinking"
        } else if role == "tool" {
            "tool_result"
        } else {
            role
        };
        let mut record = snapshot.record(role, text, ts, Some(node_id), string(node, "parent"));
        record.links.source_record_type = Some(kind.into());
        record.links.source_turn_id = string(message, "id");
        if let Some(model) = message
            .pointer("/metadata/model_slug")
            .and_then(Value::as_str)
        {
            record.links.source_content = Some(json!({"model":model}).to_string());
        }
        if role == "tool_result" {
            record.tool_name = message
                .pointer("/author/name")
                .and_then(Value::as_str)
                .map(str::to_owned);
            record.tool_output = Some(record.text.clone());
        }
        snapshot.records.push(record);
    }
    Ok(())
}

fn normalize_claude(snapshot: &mut Snapshot, value: &Value) -> Result<()> {
    let messages = value["chat_messages"]
        .as_array()
        .context("expected Claude.ai chat_messages")?;
    let mut by_id = HashMap::new();
    for message in messages {
        let id = string(message, "uuid").context("Claude.ai message has no uuid")?;
        ensure!(
            by_id.insert(id, message).is_none(),
            "duplicate Claude.ai message uuid"
        );
    }
    let mut id =
        string(value, "current_leaf_message_uuid").context("expected Claude.ai visible leaf")?;
    let mut seen = HashSet::new();
    let mut chain = Vec::new();
    while !is_claude_root(&id) {
        ensure!(seen.insert(id.clone()), "cycle in Claude.ai visible branch");
        let message = by_id
            .get(&id)
            .context("missing Claude.ai branch ancestor")?;
        chain.push(*message);
        id = string(message, "parent_message_uuid").context("invalid Claude.ai branch parent")?;
    }
    for message in chain.into_iter().rev() {
        let role = match message["sender"].as_str() {
            Some("human") => "user",
            Some("assistant") => "assistant",
            _ => bail!("unsupported Claude.ai sender"),
        };
        let ts = timestamp(&message["created_at"]);
        let event = string(message, "uuid");
        let parent = string(message, "parent_message_uuid").filter(|s| !is_claude_root(s));
        let blocks = message["content"].as_array();
        let mut emitted = false;
        if let Some(blocks) = blocks {
            for (i, block) in blocks.iter().enumerate() {
                let kind = block["type"]
                    .as_str()
                    .context("Claude.ai block has no type")?;
                let (record_role, text) = match kind {
                    "text" => (role, text_content(block)),
                    "thinking" => ("thinking", string(block, "thinking").unwrap_or_default()),
                    "tool_use" => ("tool_use", string(block, "name").unwrap_or_default()),
                    "tool_result" => ("tool_result", text_content(&block["content"])),
                    "redacted_thinking" | "token_budget" => continue,
                    "image" => (role, "[image unavailable]".into()),
                    "voice_note" => (role, text_content(block)),
                    _ => bail!("unsupported Claude.ai content type; update Memex before retrying"),
                };
                if text.is_empty() && !matches!(kind, "tool_use" | "tool_result") {
                    continue;
                }
                let mut record = snapshot.record(
                    record_role,
                    text,
                    ts,
                    event.as_ref().map(|id| format!("{id}:{i}")),
                    parent.clone(),
                );
                record.links.source_turn_id = event.clone();
                record.links.source_record_type = Some(kind.into());
                if kind == "tool_use" {
                    record.tool_name = string(block, "name");
                    // Preserve argument payloads separately, as Claude Code does.
                    record.tool_input = block.get("input").map(|input| {
                        input
                            .as_str()
                            .map(str::to_owned)
                            .unwrap_or_else(|| input.to_string())
                    });
                    // Include the name even for argument-free calls. Keep this as
                    // JSON so the TUI can pretty-print the searchable tool payload.
                    record.text =
                        json!({"name": record.tool_name, "input": block.get("input")}).to_string();
                    record.links.source_tool_use_id = string(block, "id");
                } else if kind == "tool_result" {
                    record.tool_output = Some(record.text.clone());
                    record.links.source_tool_use_id = string(block, "tool_use_id");
                    record.links.tool_result_is_error =
                        block.get("is_error").and_then(Value::as_bool);
                }
                snapshot.records.push(record);
                emitted = true;
            }
        }
        if !emitted && let Some(text) = string(message, "text") {
            snapshot
                .records
                .push(snapshot.record(role, text, ts, event.clone(), parent.clone()));
        }
        if let Some(attachments) = message["attachments"].as_array() {
            for (i, attachment) in attachments.iter().enumerate() {
                if let Some(text) = string(attachment, "extracted_content") {
                    let name =
                        string(attachment, "file_name").unwrap_or_else(|| "attachment".into());
                    snapshot.records.push(snapshot.record(
                        role,
                        format!("[Attachment: {name}]\n{text}"),
                        ts,
                        event.as_ref().map(|id| format!("{id}:attachment:{i}")),
                        parent.clone(),
                    ));
                }
            }
        }
    }
    Ok(())
}

fn publish(paths: &Paths, snapshot: &Snapshot) -> Result<bool> {
    let directory = root(paths).join(snapshot.provider.label());
    std::fs::create_dir_all(&directory)?;
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(&directory, std::fs::Permissions::from_mode(0o700))?;
    }
    let hash = format!("{:x}", Sha256::digest(snapshot.session_id.as_bytes()));
    let path = directory.join(format!("{hash}.json"));
    let bytes = serde_json::to_vec(snapshot)?;
    ensure!(
        bytes.len() <= MAX_MESSAGE_BYTES,
        "normalized browser snapshot exceeds size limit"
    );
    match std::fs::read(&path) {
        Ok(old) if old == bytes => return Ok(false),
        Ok(_) => {}
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
        Err(error) => return Err(error).context("read previous browser snapshot"),
    }
    let mut temp = tempfile::NamedTempFile::new_in(&directory)?;
    temp.write_all(&bytes)?;
    temp.as_file().sync_all()?;
    temp.persist(&path).map_err(|e| e.error)?;
    #[cfg(unix)]
    std::fs::File::open(&directory)?.sync_all()?;
    Ok(true)
}

const EXTENSION_ID: &str = "amfpllaajndgonlahakamfickihmpfbp";

/// Setup is the only operation that writes Chrome registration. Normal indexing
/// never installs an extension, opens Chrome, reads a profile, or makes requests.
pub fn setup(paths: &Paths) -> Result<PathBuf> {
    #[cfg(not(any(target_os = "macos", target_os = "linux")))]
    {
        let _ = paths;
        bail!("Chrome history setup currently supports macOS and Linux");
    }
    #[cfg(any(target_os = "macos", target_os = "linux"))]
    {
        let home = crate::sources::common::home();
        #[cfg(target_os = "macos")]
        let registration =
            home.join("Library/Application Support/Google/Chrome/NativeMessagingHosts");
        #[cfg(target_os = "linux")]
        let registration = std::env::var_os("CHROME_CONFIG_HOME")
            .or_else(|| std::env::var_os("XDG_CONFIG_HOME"))
            .map(PathBuf::from)
            .unwrap_or_else(|| home.join(".config"))
            .join("google-chrome/NativeMessagingHosts");
        setup_at(paths, &std::env::current_exe()?, &registration)
    }
}

#[cfg(unix)]
fn setup_at(paths: &Paths, executable: &Path, registration: &Path) -> Result<PathBuf> {
    use std::os::unix::fs::PermissionsExt;
    let directory = root(paths).join("chrome");
    let extension = directory.join("extension");
    std::fs::create_dir_all(&extension)?;
    std::fs::set_permissions(&directory, std::fs::Permissions::from_mode(0o700))?;
    let directory = directory.canonicalize()?;
    let extension = directory.join("extension");
    for (name, content) in [
        (
            "manifest.json",
            include_str!("../browser/chrome/manifest.json"),
        ),
        ("worker.js", include_str!("../browser/chrome/worker.js")),
        ("sync.js", include_str!("../browser/chrome/sync.js")),
        ("popup.html", include_str!("../browser/chrome/popup.html")),
        ("popup.js", include_str!("../browser/chrome/popup.js")),
    ] {
        std::fs::write(extension.join(name), content)?;
    }
    let launcher = directory.join("host");
    let quote = |path: &Path| -> Result<String> {
        let text = path.to_str().context("Chrome host path must be UTF-8")?;
        Ok(format!("'{}'", text.replace('\'', "'\\''")))
    };
    let executable = executable.canonicalize()?;
    let data_root = paths.root.canonicalize()?;
    std::fs::write(
        &launcher,
        format!(
            "#!/bin/sh\nexec {} --non-interactive --no-update-check browser-history host --root {} \"$@\"\n",
            quote(&executable)?,
            quote(&data_root)?
        ),
    )?;
    std::fs::set_permissions(&launcher, std::fs::Permissions::from_mode(0o700))?;
    std::fs::create_dir_all(registration)?;
    std::fs::write(
        registration.join(format!("{HOST_NAME}.json")),
        serde_json::to_vec_pretty(&json!({
            "name":HOST_NAME, "description":"Memex browser conversation history", "path":launcher,
            "type":"stdio", "allowed_origins":[format!("chrome-extension://{EXTENSION_ID}/")],
        }))?,
    )?;
    Ok(extension)
}

fn sync_lock(paths: &Paths) -> Result<std::fs::File> {
    let dir = root(paths);
    std::fs::create_dir_all(&dir)?;
    let file = std::fs::OpenOptions::new()
        .create(true)
        .truncate(false)
        .read(true)
        .write(true)
        .open(dir.join("sync.lock"))?;
    file.try_lock()
        .context("another browser-history sync is running; retry when it finishes")?;
    Ok(file)
}

#[derive(Deserialize)]
#[serde(tag = "type", rename_all = "snake_case", deny_unknown_fields)]
enum NativeRequest {
    Check {
        provider: Provider,
        id: String,
        updated_at: Option<String>,
        leaf: Option<String>,
        organization_id: Option<String>,
    },
    Conversation {
        provider: Provider,
        id: String,
        updated_at: Option<String>,
        leaf: Option<String>,
        organization_id: Option<String>,
        conversation: Value,
    },
    Finish {
        provider: Provider,
    },
}

fn read_frame(reader: &mut impl Read) -> Result<Option<Vec<u8>>> {
    let mut length = [0u8; 4];
    match reader.read(&mut length[..1])? {
        0 => return Ok(None),
        1 => {}
        _ => unreachable!(),
    }
    reader
        .read_exact(&mut length[1..])
        .context("truncated native message length")?;
    let length = u32::from_ne_bytes(length) as usize;
    ensure!(
        length > 0 && length <= MAX_MESSAGE_BYTES,
        "native message exceeds 32 MiB or is empty"
    );
    let mut bytes = vec![0; length];
    reader
        .read_exact(&mut bytes)
        .context("truncated native message")?;
    Ok(Some(bytes))
}
fn write_frame(writer: &mut impl Write, value: &Value) -> Result<()> {
    let bytes = serde_json::to_vec(value)?;
    writer.write_all(&(bytes.len() as u32).to_ne_bytes())?;
    writer.write_all(&bytes)?;
    writer.flush()?;
    Ok(())
}

pub fn native_host(
    paths: &Paths,
    origin: &str,
    mut index: impl FnMut() -> Result<()>,
) -> Result<()> {
    ensure!(
        origin == format!("chrome-extension://{EXTENSION_ID}/"),
        "unregistered Chrome extension origin"
    );
    let _lock = sync_lock(paths)?;
    let mut reader = std::io::stdin().lock();
    let mut writer = std::io::stdout().lock();
    let mut provider_for_port = None;
    while let Some(bytes) = read_frame(&mut reader)? {
        let result = (|| -> Result<Value> {
            let request: NativeRequest =
                serde_json::from_slice(&bytes).context("invalid native history request")?;
            let provider = match &request {
                NativeRequest::Check { provider, .. }
                | NativeRequest::Conversation { provider, .. }
                | NativeRequest::Finish { provider } => *provider,
            };
            ensure!(
                provider_for_port.is_none_or(|p| p == provider),
                "one provider is allowed per native connection"
            );
            provider_for_port = Some(provider);
            handle_request(paths, request, &mut index)
        })();
        let response = match result {
            Ok(value) => value,
            Err(error) => json!({"ok":false,"error":error.to_string()}),
        };
        write_frame(&mut writer, &response)?;
    }
    Ok(())
}

fn handle_request(
    paths: &Paths,
    request: NativeRequest,
    index: &mut impl FnMut() -> Result<()>,
) -> Result<Value> {
    match request {
        NativeRequest::Check {
            provider,
            id,
            updated_at,
            leaf,
            organization_id,
        } => Ok(
            json!({"ok":true,"unchanged":is_fresh(paths, provider, &id, organization_id.as_deref(), updated_at.as_deref(), leaf.as_deref())}),
        ),
        NativeRequest::Conversation {
            provider,
            id,
            updated_at,
            leaf,
            organization_id,
            conversation,
        } => {
            let mut snapshot = normalize(provider, &id, organization_id, &conversation)?;
            snapshot.freshness = freshness(provider, updated_at, leaf, &conversation);
            let changed = publish(paths, &snapshot)?;
            Ok(json!({"ok":true,"changed":changed}))
        }
        NativeRequest::Finish { .. } => {
            index()?;
            Ok(json!({"ok":true}))
        }
    }
}

#[derive(Debug, Serialize, Deserialize)]
struct Freshness {
    updated_at: String,
    leaf: Option<String>,
}
fn marker_time(text: &str) -> Option<f64> {
    text.parse::<f64>()
        .ok()
        .filter(|n| n.is_finite() && *n >= 0.0)
        .or_else(|| {
            chrono::DateTime::parse_from_rfc3339(text)
                .ok()
                .map(|t| t.timestamp_millis() as f64 / 1000.0)
        })
}
fn freshness(
    provider: Provider,
    updated_at: Option<String>,
    leaf: Option<String>,
    detail: &Value,
) -> Option<Freshness> {
    let updated_at = updated_at?;
    let listed = marker_time(&updated_at)?;
    match provider {
        Provider::Chatgpt => {
            let detailed = detail["update_time"].as_f64()?;
            if !detailed.is_finite() || (listed - detailed).abs() > 5.0 {
                return None;
            }
        }
        Provider::ClaudeAi => {
            let detailed = marker_time(detail["updated_at"].as_str()?)?;
            if (listed - detailed).abs() > 0.001
                || leaf.as_deref() != detail["current_leaf_message_uuid"].as_str()
                || leaf.is_none()
            {
                return None;
            }
        }
    }
    Some(Freshness { updated_at, leaf })
}
fn snapshot_path(paths: &Paths, provider: Provider, id: &str, org: Option<&str>) -> PathBuf {
    let session = match (provider, org) {
        (Provider::ClaudeAi, Some(org)) => format!("claude-ai:{org}:{id}"),
        _ => format!("{}:{id}", provider.label()),
    };
    root(paths)
        .join(provider.label())
        .join(format!("{:x}.json", Sha256::digest(session.as_bytes())))
}
fn is_fresh(
    paths: &Paths,
    provider: Provider,
    id: &str,
    org: Option<&str>,
    updated_at: Option<&str>,
    leaf: Option<&str>,
) -> bool {
    let Some(updated_at) = updated_at.filter(|s| marker_time(s).is_some()) else {
        return false;
    };
    let Ok(snapshot) = read_snapshot(&snapshot_path(paths, provider, id, org)) else {
        return false;
    };
    snapshot
        .freshness
        .is_some_and(|marker| marker.updated_at == updated_at && marker.leaf.as_deref() == leaf)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn chatgpt(content: Value) -> Value {
        json!({"conversation_id":"c","title":"Fixture","create_time":1,"update_time":2,"current_node":"a","mapping":{
            "root":{"parent":null,"message":null},
            "u":{"parent":"root","message":{"id":"u","author":{"role":"user"},"content":{"content_type":"text","parts":["question"]}}},
            "a":{"parent":"u","message":{"id":"a","author":{"role":"assistant"},"content":content}}
        }})
    }

    #[test]
    fn known_content_fallback_and_hidden_context_preserve_visible_text() {
        for (content, expected) in [
            (
                json!({"content_type":"tether_quote","text":"quoted result","title":"source","url":"https://example.test/"}),
                "quoted result",
            ),
            (
                json!({"content_type":"system_error","text":"tool failed"}),
                "tool failed",
            ),
            (
                json!({"content_type":"future_text","parts":["visible fallback"]}),
                "visible fallback",
            ),
            (
                json!({"content_type":"multimodal_text","parts":["caption",{"content_type":"image_asset_pointer","asset_pointer":"private-asset"}]}),
                "[image unavailable]",
            ),
        ] {
            let value = chatgpt(content);
            let snapshot = normalize(Provider::Chatgpt, "c", None, &value).unwrap();
            assert!(snapshot.records.iter().any(|r| r.text.contains(expected)));
        }
        let mut value = chatgpt(
            json!({"content_type":"user_editable_context","user_instructions":"hidden account instructions"}),
        );
        let snapshot = normalize(Provider::Chatgpt, "c", None, &value).unwrap();
        assert!(!snapshot.records.iter().any(|r| r.text.contains("hidden")));
        value["mapping"]["a"]["message"]["content"] =
            json!({"content_type":"text","parts":["hidden assistant"]});
        value["mapping"]["a"]["message"]["metadata"] =
            json!({"is_visually_hidden_from_conversation":true});
        let snapshot = normalize(Provider::Chatgpt, "c", None, &value).unwrap();
        assert!(!snapshot.records.iter().any(|r| r.text.contains("hidden")));
        let opaque = chatgpt(json!({"content_type":"future_binary","opaque_payload":"unreadable"}));
        assert!(normalize(Provider::Chatgpt, "c", None, &opaque).is_err());
    }

    #[test]
    fn native_frames_are_bounded_and_protocol_has_no_fetch_or_credentials() {
        let oversized = ((MAX_MESSAGE_BYTES + 1) as u32).to_ne_bytes();
        assert!(read_frame(&mut oversized.as_slice()).is_err());
        assert!(read_frame(&mut [1u8, 0].as_slice()).is_err());
        assert!(read_frame(&mut [3u8, 0, 0, 0, b'{'].as_slice()).is_err());
        assert!(
            serde_json::from_value::<NativeRequest>(
                json!({"type":"fetch","url":"https://example.test"})
            )
            .is_err()
        );
        assert!(
            serde_json::from_value::<NativeRequest>(
                json!({"type":"finish","provider":"chatgpt","cookie":"fixture"})
            )
            .is_err()
        );
    }

    #[cfg(unix)]
    #[test]
    fn setup_only_registers_the_bundled_origin_and_quotes_host_paths() {
        use std::os::unix::fs::PermissionsExt;
        let temp = tempfile::tempdir().unwrap();
        let paths = Paths::new(Some(temp.path().join("data's space"))).unwrap();
        let executable = temp.path().join("memex's executable");
        std::fs::write(&executable, "#!/bin/sh\n").unwrap();
        let registration = temp.path().join("registration");
        let extension = setup_at(&paths, &executable, &registration).unwrap();
        assert!(extension.join("worker.js").is_file());
        let manifest: Value = serde_json::from_slice(
            &std::fs::read(registration.join("io.memex.history.json")).unwrap(),
        )
        .unwrap();
        assert_eq!(
            manifest["allowed_origins"],
            json!([format!("chrome-extension://{EXTENSION_ID}/")])
        );
        let launcher = Path::new(manifest["path"].as_str().unwrap());
        assert_eq!(
            std::fs::metadata(launcher).unwrap().permissions().mode() & 0o777,
            0o700
        );
        let script = std::fs::read_to_string(launcher).unwrap();
        assert!(script.contains("'\\''"));
        assert!(script.contains("--no-update-check browser-history host"));
        assert!(!paths.index.exists());
    }
}
