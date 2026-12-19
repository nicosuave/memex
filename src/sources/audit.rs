use crate::types::{SourceFilter, SourceKind};
use anyhow::Result;
use serde::Serialize;
use serde_json::Value;
use std::collections::{BTreeMap, HashSet};
use std::io::BufRead;
use std::path::PathBuf;

#[derive(Clone, Debug, Default, Eq, PartialEq, Serialize)]
pub struct SourceAudit {
    pub source: String,
    pub files: u64,
    pub unreadable_files: u64,
    pub valid_json_lines: u64,
    pub malformed_json_lines: u64,
    pub non_object_json_lines: u64,
    pub encrypted_reasoning_rows: u64,
    pub top_level_types: BTreeMap<String, u64>,
    pub semantic_types: BTreeMap<String, u64>,
    pub content_block_types: BTreeMap<String, u64>,
    pub producer_versions: BTreeMap<String, u64>,
}

pub fn audit_installed_sources(
    source: Option<SourceFilter>,
    config: &crate::config::UserConfig,
) -> Result<Vec<SourceAudit>> {
    let mut groups = Vec::new();
    let mut push = |kind: SourceKind, files: Vec<PathBuf>| {
        if source.is_none_or(|filter| filter.matches(kind)) {
            groups.push((kind, files));
        }
    };

    push(
        SourceKind::Claude,
        super::claude::usage_files(&config.claude_sources()),
    );
    push(
        SourceKind::Codex,
        super::codex::discover_rollouts(&config.extra_paths.codex_homes(), None)
            .into_iter()
            .map(|file| file.path)
            .collect(),
    );
    push(
        SourceKind::Opencode,
        super::opencode::discover_sessions()?
            .into_iter()
            .map(|file| file.path)
            .filter(|path| path.extension().and_then(|ext| ext.to_str()) == Some("jsonl"))
            .collect(),
    );
    push(
        SourceKind::Cursor,
        super::cursor::discover_transcripts()
            .into_iter()
            .map(|file| file.path)
            .collect(),
    );
    push(
        SourceKind::Pi,
        super::pi::discover(&config.extra_paths.pi_sessions(), None)
            .into_iter()
            .map(|file| file.path)
            .collect(),
    );
    push(
        SourceKind::OpenClaw,
        super::openclaw::discover()
            .into_iter()
            .map(|file| file.path)
            .collect(),
    );
    push(
        SourceKind::Copilot,
        super::copilot::discover_sessions()
            .into_iter()
            .map(|file| file.path)
            .collect(),
    );
    push(
        SourceKind::Grok,
        super::grok::discover_sessions()
            .into_iter()
            .map(|file| file.path)
            .collect(),
    );
    push(
        SourceKind::Hermes,
        super::hermes::discover()
            .into_iter()
            .map(|file| file.path)
            .collect(),
    );
    push(
        SourceKind::Jcode,
        super::jcode::discover()
            .into_iter()
            .map(|file| file.path)
            .collect(),
    );
    push(
        SourceKind::Kiro,
        super::kiro::discover()
            .into_iter()
            .map(|file| file.path)
            .collect(),
    );
    push(SourceKind::Kimi, super::kimi::usage_files());
    push(
        SourceKind::Muse,
        super::muse::discover(None)
            .into_iter()
            .map(|file| file.path)
            .collect(),
    );
    push(
        SourceKind::Antigravity,
        super::antigravity::discover_in(&super::antigravity::profile_roots_for(
            config.antigravity_paths.as_deref(),
        ))
        .into_iter()
        .map(|file| file.path)
        .collect(),
    );
    push(SourceKind::Bob, super::bob::usage_files());
    push(SourceKind::Zcode, super::zcode::usage_files());
    push(SourceKind::Kilocode, super::kilocode::usage_files());
    push(SourceKind::Goose, super::goose::usage_files());

    push(
        SourceKind::Omp,
        super::omp::discover(None)
            .into_iter()
            .map(|file| file.path)
            .collect(),
    );
    Ok(groups
        .into_iter()
        .map(|(kind, files)| audit_files(kind, &deduplicate(files)))
        .collect())
}

fn deduplicate(files: Vec<PathBuf>) -> Vec<PathBuf> {
    let mut seen = HashSet::new();
    files
        .into_iter()
        .filter(|path| seen.insert(path.clone()))
        .collect()
}

fn audit_files(source: SourceKind, files: &[PathBuf]) -> SourceAudit {
    let mut audit = SourceAudit {
        source: source.storage_label().to_string(),
        files: files.len() as u64,
        ..SourceAudit::default()
    };
    for path in files {
        if matches!(
            source,
            SourceKind::Hermes
                | SourceKind::Bob
                | SourceKind::Zcode
                | SourceKind::Kilocode
                | SourceKind::Goose
        ) {
            // Hermes usage truth, Bob tasks, Zcode, KiloCode, and goose sessions
            // are SQLite data.
            // Audit must not reinterpret the database as JSON, and in particular
            // must not read transcript/message columns: count the file, skip
            // content.
            continue;
        }
        if source == SourceKind::Antigravity && crate::sources::antigravity::is_db_path(path) {
            // Conversation stores are SQLite; audit must not reinterpret the
            // database as JSON. The overview.txt / transcript.jsonl projections
            // are JSONL and audit normally below.
            continue;
        }
        let Ok(file) = std::fs::File::open(path) else {
            audit.unreadable_files += 1;
            continue;
        };
        if source == SourceKind::Hermes {
            // Hermes usage truth is SQLite aggregate data. Audit must not
            // reinterpret the database as JSON, and in particular must not
            // buffer it as lines or read transcript/message columns.
            continue;
        }
        if source == SourceKind::Jcode {
            audit_jcode_file(file, &mut audit);
            continue;
        }
        let reader: Box<dyn BufRead> = if super::common::is_zstd(path) {
            match zstd::stream::read::Decoder::new(file) {
                Ok(decoder) => Box::new(std::io::BufReader::new(decoder)),
                Err(_) => {
                    audit.unreadable_files += 1;
                    continue;
                }
            }
        } else {
            Box::new(std::io::BufReader::new(file))
        };
        for line in reader.lines() {
            let Ok(line) = line else {
                audit.malformed_json_lines += 1;
                continue;
            };
            if line.trim().is_empty() {
                continue;
            }
            let Ok(value) = serde_json::from_str::<Value>(&line) else {
                audit.malformed_json_lines += 1;
                continue;
            };
            let Some(object) = value.as_object() else {
                audit.non_object_json_lines += 1;
                continue;
            };
            audit.valid_json_lines += 1;
            let top_level = object
                .get("type")
                .or_else(|| object.get("kind"))
                .or_else(|| object.get("role"))
                .and_then(Value::as_str)
                .unwrap_or("<missing>");
            increment(&mut audit.top_level_types, top_level);
            if let Some(version) = extract_producer_version(&value, source) {
                increment(&mut audit.producer_versions, &version);
            }
            record_semantics(source, &value, top_level, &mut audit);
        }
    }
    audit
}

/// Audit a Jcode session file as a single JSON document. Jcode sessions are
/// whole objects with roles/content under `messages`, not JSONL transcripts,
/// so per-line parsing would report no semantics (compact files) or mostly
/// malformed lines (pretty-printed files).
fn audit_jcode_file(file: std::fs::File, audit: &mut SourceAudit) {
    let mut bytes = Vec::new();
    let mut file = file;
    if std::io::Read::read_to_end(&mut file, &mut bytes).is_err() {
        audit.malformed_json_lines += 1;
        return;
    }
    let Ok(value) = serde_json::from_slice::<Value>(&bytes) else {
        audit.malformed_json_lines += 1;
        return;
    };
    let Some(doc) = value.as_object() else {
        audit.non_object_json_lines += 1;
        return;
    };
    audit.valid_json_lines += 1;
    let top_level = doc
        .get("type")
        .or_else(|| doc.get("kind"))
        .and_then(Value::as_str)
        .unwrap_or("document");
    increment(&mut audit.top_level_types, top_level);
    if let Some(version) = extract_producer_version(&value, SourceKind::Jcode) {
        increment(&mut audit.producer_versions, &version);
    }
    if let Some(messages) = doc.get("messages").and_then(|v| v.as_array()) {
        for message in messages {
            let Some(object) = message.as_object() else {
                audit.non_object_json_lines += 1;
                continue;
            };
            if let Some(role) = object.get("role").and_then(Value::as_str) {
                increment(&mut audit.semantic_types, role);
            }
            record_content_blocks(object.get("content"), audit);
        }
    } else {
        if let Some(role) = doc.get("role").and_then(Value::as_str) {
            increment(&mut audit.semantic_types, role);
        }
        record_content_blocks(doc.get("content"), audit);
    }
}

fn extract_producer_version(value: &Value, source: SourceKind) -> Option<String> {
    let version = match source {
        SourceKind::Codex => value
            .get("payload")
            .and_then(|payload| payload.get("cli_version"))
            .or_else(|| value.get("version")),
        SourceKind::Cursor => value.get("clientVersion").or_else(|| value.get("version")),
        SourceKind::Copilot => value.get("copilotVersion").or_else(|| value.get("version")),
        SourceKind::Hermes => value.get("profileVersion").or_else(|| value.get("version")),
        SourceKind::Jcode => value.get("version").or_else(|| value.get("jcode_version")),
        SourceKind::Muse => value
            .get("protocol_version")
            .or_else(|| value.get("version")),
        SourceKind::Grok => value.get("grok_version").or_else(|| value.get("version")),
        _ => value.get("version"),
    }?;
    match version {
        Value::String(value) => Some(value.clone()),
        Value::Number(value) => Some(value.to_string()),
        _ => None,
    }
}

fn record_semantics(source: SourceKind, value: &Value, top_level: &str, audit: &mut SourceAudit) {
    match source {
        SourceKind::Codex => {
            if let Some(payload) = value.get("payload").and_then(Value::as_object)
                && let Some(payload_type) = payload.get("type").and_then(Value::as_str)
            {
                increment(
                    &mut audit.semantic_types,
                    &format!("{top_level}/{payload_type}"),
                );
                if payload.contains_key("encrypted_content") {
                    audit.encrypted_reasoning_rows += 1;
                }
                record_content_blocks(payload.get("content"), audit);
            }
        }
        SourceKind::Claude => {
            if matches!(top_level, "user" | "assistant") {
                increment(&mut audit.semantic_types, top_level);
                if let Some(content) = value
                    .get("message")
                    .and_then(|message| message.get("content"))
                {
                    record_content_blocks(Some(content), audit);
                }
            }
        }
        SourceKind::Pi | SourceKind::OpenClaw | SourceKind::Omp => {
            if top_level == "message"
                && let Some(message) = value.get("message").and_then(Value::as_object)
            {
                let role = message
                    .get("role")
                    .and_then(Value::as_str)
                    .unwrap_or("<missing>");
                increment(&mut audit.semantic_types, &format!("message/{role}"));
                record_content_blocks(message.get("content"), audit);
            }
        }
        SourceKind::Opencode | SourceKind::Cursor | SourceKind::Copilot => {
            if let Some(role) = value.get("role").and_then(Value::as_str) {
                increment(&mut audit.semantic_types, role);
            }
            record_content_blocks(value.get("content"), audit);
        }
        // Jcode files are audited whole-document in `audit_jcode_file` and never
        // reach the per-line path.
        SourceKind::Jcode => {}
        SourceKind::Kiro => {
            if let Some(kind) = value.pointer("/payload/type").and_then(Value::as_str) {
                increment(&mut audit.semantic_types, kind);
            }
        }
        SourceKind::Kimi => {
            // Loop events nest the conversation shape one level down.
            if let Some(kind) = value.pointer("/event/type").and_then(Value::as_str) {
                increment(&mut audit.semantic_types, &format!("{top_level}/{kind}"));
            }
        }
        SourceKind::Muse => {
            if let Some(payload) = value.get("payload").and_then(Value::as_object) {
                let kind = payload
                    .get("kind")
                    .and_then(Value::as_str)
                    .unwrap_or("<missing>");
                if let Some(event) = payload.get("event").and_then(Value::as_object) {
                    let ekind = event
                        .get("kind")
                        .and_then(Value::as_str)
                        .unwrap_or("<missing>");
                    increment(&mut audit.semantic_types, &format!("{kind}/{ekind}"));
                } else {
                    increment(&mut audit.semantic_types, kind);
                }
            }
        }
        SourceKind::Grok => {
            if let Some(kind) = value
                .pointer("/params/update/sessionUpdate")
                .and_then(Value::as_str)
            {
                increment(&mut audit.semantic_types, kind);
            }
            record_content_blocks(value.pointer("/params/update/content"), audit);
        }
        SourceKind::Hermes => {
            if value.get("records").and_then(Value::as_array).is_some() {
                increment(&mut audit.semantic_types, "records");
            }
        }
        SourceKind::Antigravity => {
            increment(&mut audit.semantic_types, top_level);
            if value.get("tool_calls").and_then(Value::as_array).is_some() {
                increment(&mut audit.semantic_types, "tool_calls");
            }
        }
        // Bob never reaches here: it contributes no files to the audit.
        SourceKind::Bob => {}
        // Zcode sessions are SQLite rows, not per-line JSON documents.
        SourceKind::Zcode => {}
        // KiloCode sessions are SQLite rows, not per-line JSON documents.
        SourceKind::Kilocode => {}
        // goose sessions are SQLite rows, not per-line JSON documents.
        SourceKind::Goose | SourceKind::Chatgpt | SourceKind::ClaudeAi => {}
    }
}

fn record_content_blocks(content: Option<&Value>, audit: &mut SourceAudit) {
    let Some(array) = content.and_then(Value::as_array) else {
        return;
    };
    for block in array {
        let Some(object) = block.as_object() else {
            continue;
        };
        let block_type = object
            .get("type")
            .and_then(Value::as_str)
            .unwrap_or("<missing>");
        increment(&mut audit.content_block_types, block_type);
        if matches!(block_type, "redacted_thinking" | "encrypted_reasoning")
            || object.contains_key("encrypted_content")
        {
            audit.encrypted_reasoning_rows += 1;
        }
    }
}

fn increment(map: &mut BTreeMap<String, u64>, key: &str) {
    *map.entry(key.to_string()).or_default() += 1;
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::fs;

    #[test]
    fn audit_reports_structure_without_field_values() {
        let temp = tempfile::tempdir().unwrap();
        let path = temp.path().join("codex.jsonl");
        fs::write(
            &path,
            concat!(
                "{\"type\":\"session_meta\",\"payload\":{\"cli_version\":\"1.2.3\"}}\n",
                "{\"type\":\"response_item\",\"payload\":{\"type\":\"reasoning\",",
                "\"encrypted_content\":\"ciphertext\",\"summary\":[]}}\n",
                "not-json\n"
            ),
        )
        .unwrap();

        let audit = audit_files(SourceKind::Codex, &[path]);
        assert_eq!(audit.files, 1);
        assert_eq!(audit.valid_json_lines, 2);
        assert_eq!(audit.malformed_json_lines, 1);
        assert_eq!(audit.encrypted_reasoning_rows, 1);
        assert_eq!(audit.producer_versions.get("1.2.3"), Some(&1));
        let json = serde_json::to_string(&audit).unwrap();
        assert!(!json.contains("ciphertext"));
    }

    #[test]
    fn audit_reports_numeric_producer_versions() {
        let temp = tempfile::tempdir().unwrap();
        let path = temp.path().join("pi.jsonl");
        fs::write(&path, "{\"type\":\"session\",\"version\":3}\n").unwrap();

        let audit = audit_files(SourceKind::Pi, &[path]);
        assert_eq!(audit.producer_versions.get("3"), Some(&1));
    }

    #[test]
    fn audit_skips_hermes_database_content() {
        let temp = tempfile::tempdir().unwrap();
        let path = temp.path().join("state.db");
        // SQLite header plus binary pages: must never be line-read.
        let mut bytes = b"SQLite format 3\0".to_vec();
        bytes.extend([0x7Fu8; 4096]);
        bytes.extend(b"{\"type\":\"should_not_parse\"}\n");
        fs::write(&path, &bytes).unwrap();

        let audit = audit_files(SourceKind::Hermes, &[path]);
        assert_eq!(audit.files, 1);
        assert_eq!(audit.valid_json_lines, 0);
        assert_eq!(audit.malformed_json_lines, 0);
        assert_eq!(audit.unreadable_files, 0);
    }

    #[test]
    fn audit_counts_unreadable_files() {
        let temp = tempfile::tempdir().unwrap();
        let missing = temp.path().join("gone.jsonl");

        let audit = audit_files(SourceKind::Codex, &[missing]);
        assert_eq!(audit.files, 1);
        assert_eq!(audit.unreadable_files, 1);
        assert_eq!(audit.valid_json_lines, 0);
    }
}
