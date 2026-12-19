use super::{IndexParseOutput, IndexParseState, ParserVersions, SourceFile};
use crate::types::{Record, RecordLinks, SourceKind};
use crate::usage::{TokenBuckets, UsageEvent};
use anyhow::Result;
use memchr::memchr;
use rusqlite::{Connection, OpenFlags};
use simd_json::BorrowedValue;
use simd_json::prelude::*;
use std::collections::{HashMap, HashSet};
use std::fs::File;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;
use walkdir::WalkDir;

pub const VERSIONS: ParserVersions = ParserVersions {
    identity: 2,
    // Bumped for per-event subagent origin flags: already-indexed
    // transcripts must reparse so historical inline subagent events
    // classify by event flags instead of path-only logic.
    // Replace inline base64 tool result blocks with placeholders.
    index: 4,
    usage: 3,
};

pub fn matches_path(path: &str) -> bool {
    path.contains(".cursor/projects")
        || path.contains(".cursor\\projects")
        || path.contains("agent-transcripts")
}

pub fn projects_root() -> PathBuf {
    super::common::home().join(".cursor/projects")
}

pub(crate) fn project_roots() -> Vec<PathBuf> {
    super::common::with_data_dir(projects_root(), "CURSOR_DATA_DIR", "projects")
}

pub fn discover_transcripts() -> Vec<SourceFile> {
    discover_in(&project_roots())
}

pub(crate) fn discover_in(roots: &[PathBuf]) -> Vec<SourceFile> {
    super::common::discover_in_roots(roots, discover_from_root)
}

fn discover_from_root(root: &Path) -> Vec<SourceFile> {
    WalkDir::new(root)
        .into_iter()
        .flatten()
        .filter(|entry| {
            entry.file_type().is_file()
                && entry.path().extension().and_then(|ext| ext.to_str()) == Some("jsonl")
                && entry
                    .path()
                    .strip_prefix(root)
                    .is_ok_and(|relative| relative.iter().any(|part| part == "agent-transcripts"))
        })
        .map(|entry| SourceFile {
            source: SourceKind::Cursor,
            path: entry.into_path(),
        })
        .collect()
}

pub fn transcript_id(path: &Path) -> String {
    path.file_stem()
        .and_then(|stem| stem.to_str())
        .filter(|stem| !stem.is_empty())
        .unwrap_or("unknown")
        .to_string()
}

pub fn session_id_from_path(path: &Path) -> String {
    path.ancestors()
        .find(|child| {
            child
                .parent()
                .is_some_and(|p| p.ends_with("agent-transcripts"))
        })
        .and_then(Path::file_stem)
        .and_then(|stem| stem.to_str())
        .filter(|stem| !stem.is_empty())
        .map(str::to_string)
        .or_else(|| crate::sources::codex::session_id_from_path(path))
        .unwrap_or_else(|| transcript_id(path))
}

pub fn project_from_path(path: &Path) -> String {
    // The encoded project directory travels with an archived transcript tree.
    path.ancestors()
        .find(|ancestor| ancestor.ends_with("agent-transcripts"))
        .and_then(Path::parent)
        .and_then(Path::file_name)
        .or_else(|| path.strip_prefix(projects_root()).ok()?.iter().next())
        .and_then(|component| component.to_str())
        .map(|folder| {
            if folder == "empty-window" {
                folder.to_string()
            } else {
                folder
                    .trim_matches('-')
                    .rsplit('-')
                    .find(|part| !part.is_empty())
                    .unwrap_or(folder)
                    .to_string()
            }
        })
        .unwrap_or_else(|| SourceKind::Cursor.label().to_string())
}

const SUBAGENT_TURN_BASE: u32 = 1_000_000_000;
const SUBAGENT_TURN_STRIDE: u32 = 50_000;
const SUBAGENT_TURN_BUCKETS: u32 = 65_536;

pub(crate) fn parse_index_records(
    path: &Path,
    mtime: i64,
    state: IndexParseState,
    next_doc_id: &AtomicU64,
    mut emit: impl FnMut(Record) -> Result<()>,
) -> Result<IndexParseOutput> {
    let file = File::open(path)?;
    let mmap = super::common::map_sequential(&file)?;
    let mut start = super::jsonl::resume_offset(&mmap, state.offset, |line| {
        simd_json::to_borrowed_value(&mut line.to_vec()).is_ok()
    });
    let mut turn_id = initial_turn_id(path, state.turn_id);
    let mut pending_tool_calls = state.pending_tool_calls;
    let source_path = path.to_string_lossy().to_string();
    let session_id = session_id_from_path(path);
    let project = project_from_path(path);
    let timestamp = mtime.max(0) as u64 * 1000;
    let mut buffer = Vec::new();
    while start < mmap.len() {
        let line_start = start;
        let slice = &mmap[start..];
        let relative = memchr(b'\n', slice).unwrap_or(slice.len());
        let line = &slice[..relative];
        start += relative + usize::from(relative < slice.len());
        if line.is_empty() {
            continue;
        }
        buffer.clear();
        buffer.extend_from_slice(line);
        let Ok(value) = simd_json::to_borrowed_value(&mut buffer) else {
            if relative == slice.len() {
                start = line_start;
                break;
            }
            continue;
        };
        let Some(object) = value.as_object() else {
            continue;
        };
        let role = object
            .get("role")
            .and_then(|value| value.as_str())
            .unwrap_or("");
        if role != "user" && role != "assistant" {
            continue;
        }
        let Some(message) = object.get("message").and_then(|value| value.as_object()) else {
            continue;
        };
        let subagent_flag = is_subagent_event(object, Some(message));
        let mut text_parts = Vec::new();
        if let Some(content) = message.get("content") {
            if let Some(text) = content.as_str() {
                text_parts.push(text);
            } else if let Some(array) = content.as_array() {
                for block in array {
                    let Some(block_object) = block.as_object() else {
                        continue;
                    };
                    match block_object
                        .get("type")
                        .and_then(|value| value.as_str())
                        .unwrap_or("")
                    {
                        "text" => {
                            if let Some(text) =
                                block_object.get("text").and_then(|value| value.as_str())
                            {
                                text_parts.push(text);
                            }
                        }
                        "tool_use" => {
                            let tool_name = super::common::borrowed_string(block_object, "name");
                            let tool_input = block_object.get("input").map(ToString::to_string);
                            let tool_id = ["id", "tool_use_id", "toolCallId"]
                                .iter()
                                .find_map(|key| {
                                    block_object.get(*key).and_then(|value| value.as_str())
                                })
                                .map(str::to_string);
                            let mut links = record_links_with_subagent(
                                path,
                                &session_id,
                                turn_id,
                                subagent_flag,
                            );
                            links.event_id = tool_id.clone();
                            let doc_id = next_doc_id.fetch_add(1, Ordering::SeqCst);
                            if let Some(tool_id) = tool_id {
                                pending_tool_calls.insert(
                                    tool_id.clone(),
                                    super::common::pending_tool_call(
                                        tool_name.clone(),
                                        Some(tool_id),
                                        doc_id,
                                        timestamp,
                                        tool_input.as_deref(),
                                        &links,
                                        &session_id,
                                    ),
                                );
                            }
                            emit(Record {
                                source: SourceKind::Cursor,
                                doc_id,
                                ts: timestamp,
                                project: project.clone(),
                                session_id: session_id.clone(),
                                turn_id,
                                role: "tool_use".to_string(),
                                text: tool_input.clone().unwrap_or_default(),
                                tool_name,
                                tool_input,
                                tool_output: None,
                                links,
                                source_path: source_path.clone(),
                            })?;
                            turn_id += 1;
                        }
                        "tool_result" => {
                            let (text, tool_output) =
                                super::common::tool_result_fields(block_object.get("content"));
                            if text.is_empty() {
                                continue;
                            }
                            let tool_use_id = ["tool_use_id", "toolCallId"]
                                .iter()
                                .find_map(|key| {
                                    block_object.get(*key).and_then(|value| value.as_str())
                                })
                                .map(str::to_string);
                            let pending = tool_use_id
                                .as_ref()
                                .and_then(|id| pending_tool_calls.remove(id));
                            let tool_name = super::common::borrowed_string(block_object, "name")
                                .or_else(|| pending.and_then(|call| call.tool_name));
                            let mut links = record_links_with_subagent(
                                path,
                                &session_id,
                                turn_id,
                                subagent_flag,
                            );
                            if let Some(tool_use_id) = tool_use_id {
                                links.parent_event_id = Some(tool_use_id.clone());
                                links.parent_tool_use_id = Some(tool_use_id);
                            }
                            emit(Record {
                                source: SourceKind::Cursor,
                                doc_id: next_doc_id.fetch_add(1, Ordering::SeqCst),
                                ts: timestamp,
                                project: project.clone(),
                                session_id: session_id.clone(),
                                turn_id,
                                role: "tool_result".to_string(),
                                text,
                                tool_name,
                                tool_input: None,
                                tool_output,
                                links,
                                source_path: source_path.clone(),
                            })?;
                            turn_id += 1;
                        }
                        _ => {}
                    }
                }
            }
        }
        let text = text_parts.join("\n").trim().to_string();
        if !text.is_empty() {
            emit(Record {
                source: SourceKind::Cursor,
                doc_id: next_doc_id.fetch_add(1, Ordering::SeqCst),
                ts: timestamp,
                project: project.clone(),
                session_id: session_id.clone(),
                turn_id,
                role: role.to_string(),
                text,
                tool_name: None,
                tool_input: None,
                tool_output: None,
                links: record_links_with_subagent(path, &session_id, turn_id, subagent_flag),
                source_path: source_path.clone(),
            })?;
            turn_id += 1;
        }
    }
    Ok(IndexParseOutput {
        legacy_turn_id: None,
        offset: start as u64,
        turn_id,
        pending_tool_calls,
        session_id: Some(session_id),
        diagnostics: Default::default(),
        session_cwd: None,
    })
}

pub(crate) fn initial_turn_id(path: &Path, cached_turn_id: u32) -> u32 {
    if cached_turn_id != 0 {
        return cached_turn_id;
    }
    subagent_turn_base(path).unwrap_or(cached_turn_id)
}

fn subagent_turn_base(path: &Path) -> Option<u32> {
    if !is_subagent_transcript(path) {
        return None;
    }
    let agent_id = path
        .file_stem()
        .and_then(|stem| stem.to_str())
        .filter(|id| !id.is_empty())?;
    Some(SUBAGENT_TURN_BASE + stable_turn_bucket(agent_id).saturating_mul(SUBAGENT_TURN_STRIDE))
}

fn is_subagent_transcript(path: &Path) -> bool {
    path.components()
        .any(|component| component.as_os_str().to_str() == Some("subagents"))
}

fn is_subagent_event(
    object: &simd_json::borrowed::Object<'_>,
    message: Option<&simd_json::borrowed::Object<'_>>,
) -> bool {
    let check_val = |v: &BorrowedValue<'_>| -> bool {
        if let Some(b) = v.as_bool() {
            return b;
        }
        if let Some(s) = v.as_str() {
            return s.eq_ignore_ascii_case("subagent") || s.eq_ignore_ascii_case("true");
        }
        v.as_object().is_some()
    };

    for key in [
        "is_subagent",
        "isSubagent",
        "subagent",
        "is_subagent_turn",
        "isSubagentTurn",
        "subagentId",
        "subagent_id",
    ] {
        if let Some(v) = object.get(key)
            && check_val(v)
        {
            return true;
        }
        if let Some(msg) = message
            && let Some(v) = msg.get(key)
            && check_val(v)
        {
            return true;
        }
    }
    false
}

pub(crate) fn record_links_with_subagent(
    path: &Path,
    session_id: &str,
    turn_id: u32,
    is_subagent_event: bool,
) -> RecordLinks {
    let is_subagent = is_subagent_transcript(path) || is_subagent_event;
    RecordLinks {
        event_id: Some(format!("{}:{turn_id}", transcript_id(path))),
        parent_session_id: is_subagent.then(|| session_id.to_string()),
        thread_source: is_subagent.then(|| "subagent".to_string()),
        conversation_kind: Some(if is_subagent { "subagent" } else { "main" }.to_string()),
        ..RecordLinks::default()
    }
}

#[allow(dead_code)]
pub(crate) fn record_links(path: &Path, session_id: &str, turn_id: u32) -> RecordLinks {
    record_links_with_subagent(path, session_id, turn_id, false)
}

fn stable_turn_bucket(value: &str) -> u32 {
    let mut hash = 2_166_136_261u32;
    for byte in value.as_bytes() {
        hash ^= *byte as u32;
        hash = hash.wrapping_mul(16_777_619);
    }
    hash % SUBAGENT_TURN_BUCKETS
}

pub fn usage_databases() -> Vec<PathBuf> {
    usage_databases_in(&[])
}

pub(crate) fn usage_databases_in(roots: &[PathBuf]) -> Vec<PathBuf> {
    let user = if cfg!(target_os = "macos") {
        super::common::home().join("Library/Application Support/Cursor/User")
    } else if cfg!(windows) {
        std::env::var_os("APPDATA")
            .filter(|path| !path.is_empty())
            .map(PathBuf::from)
            .unwrap_or_else(|| super::common::home().join("AppData/Roaming"))
            .join("Cursor/User")
    } else {
        super::common::home().join(".config/Cursor/User")
    };
    let mut users = vec![user];
    users.extend_from_slice(roots);
    let mut databases = Vec::new();
    for user in crate::config::unique_roots(users) {
        let global = user.join("globalStorage/state.vscdb");
        if global.is_file() {
            databases.push(global);
        }
        databases.extend(
            WalkDir::new(user.join("workspaceStorage"))
                .max_depth(3)
                .into_iter()
                .flatten()
                .filter(|entry| entry.file_type().is_file() && entry.file_name() == "state.vscdb")
                .map(|entry| entry.into_path()),
        );
    }
    databases.sort();
    databases.dedup();
    databases
}

pub(crate) fn project_by_session_in(roots: &[PathBuf]) -> HashMap<String, String> {
    let mut projects = HashMap::new();
    for file in discover_in(roots) {
        let path = &file.path;
        let project = project_from_path(path);
        projects.insert(session_id_from_path(path), project.clone());
        projects.insert(transcript_id(path), project);
    }
    projects
}

pub(crate) fn apply_projects(
    events: &mut [UsageEvent],
    project_by_session: &HashMap<String, String>,
) {
    for event in events {
        event.project = event
            .session_id
            .as_deref()
            .and_then(|session| project_by_session.get(session))
            .cloned();
    }
}

pub(crate) fn parse_usage_database(path: &Path) -> Result<Vec<UsageEvent>> {
    let connection = Connection::open_with_flags(
        path,
        OpenFlags::SQLITE_OPEN_READ_ONLY | OpenFlags::SQLITE_OPEN_NO_MUTEX,
    )?;
    connection.busy_timeout(Duration::from_secs(1))?;
    let source_path: Arc<str> = Arc::from(path.to_string_lossy());
    let mut events = Vec::new();
    let mut seen = HashSet::new();
    for (table, query) in [
        (
            "cursorDiskKV",
            "SELECT key, value FROM cursorDiskKV WHERE key LIKE 'composerData:%' OR key LIKE 'bubbleId:%'",
        ),
        (
            "ItemTable",
            "SELECT key, value FROM ItemTable WHERE key IN ('aiService.generations', 'workbench.panel.aichat.view.aichat.chatdata')",
        ),
    ] {
        let exists: bool = connection.query_row(
            "SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE type='table' AND name=?1)",
            [table],
            |row| row.get(0),
        )?;
        if !exists {
            continue;
        }
        let mut statement = connection.prepare(query)?;
        let rows = statement.query_map([], |row| {
            Ok((row.get::<_, String>(0)?, row.get::<_, Option<String>>(1)?))
        })?;
        for row in rows {
            let (key, Some(raw)) = row? else {
                continue;
            };
            let mut bytes = raw.into_bytes();
            let Ok(value) = simd_json::to_borrowed_value(&mut bytes) else {
                continue;
            };
            extract_usage(&value, &key, table, &source_path, &mut events, &mut seen);
        }
    }
    Ok(events)
}

fn extract_usage(
    value: &BorrowedValue<'_>,
    fallback_id: &str,
    table: &str,
    source_path: &Arc<str>,
    events: &mut Vec<UsageEvent>,
    seen: &mut HashSet<String>,
) {
    if let Some(array) = value.as_array() {
        for child in array {
            extract_usage(child, fallback_id, table, source_path, events, seen);
        }
        return;
    }
    let Some(object) = value.as_object() else {
        return;
    };
    let input = nested_u64(value, &["inputTokens", "input_tokens"]);
    let output = nested_u64(value, &["outputTokens", "output_tokens"]);
    let session_id = borrowed_string(value, &["sessionId", "composerId"]).or_else(|| {
        fallback_id
            .strip_prefix("composerData:")
            .filter(|id| !id.is_empty())
            .map(str::to_string)
    });
    let counted = input > 0 || output > 0;
    if counted {
        let id = borrowed_string(value, &["generationUUID", "generationId", "bubbleId", "id"])
            .unwrap_or_else(|| {
                let created = object
                    .get("createdAt")
                    .map(ToString::to_string)
                    .unwrap_or_else(|| "null".to_string());
                format!("{fallback_id}:{created}:{}", input + output)
            });
        let dedupe = format!("{id}:{input}:{output}");
        if seen.insert(dedupe) {
            events.push(UsageEvent {
                source: "cursor",
                source_path: source_path.clone(),
                source_record_id: Some(id),
                session_id,
                request_id: None,
                message_id: None,
                timestamp_ms: object
                    .get("createdAt")
                    .or_else(|| object.get("timestamp"))
                    .map(timestamp_millis)
                    .unwrap_or(0),
                project: None,
                provider: None,
                model: borrowed_string(value, &["model", "modelName"])
                    .or_else(|| {
                        object
                            .get("modelInfo")
                            .and_then(|value| borrowed_string(value, &["modelName"]))
                    })
                    .or_else(|| {
                        object
                            .get("modelConfig")
                            .and_then(|value| borrowed_string(value, &["modelName"]))
                    }),
                tokens: TokenBuckets::disjoint(input, 0, 0, output),
                credits: None,
                token_usage_available: true,
                source_cost_usd: None,
                cost_authoritative: false,
                dedupe_confidence: if table == "cursorDiskKV" {
                    "exact"
                } else {
                    "strong"
                },
                conservative_undercount: false,
                cache_chain_excluded: false,
                sidechain: false,
                permission_review: false,
                source_order: 0,
            });
        }
    }
    for (key, child) in object {
        if counted && matches!(key.as_ref(), "usage" | "tokenCount") {
            continue;
        }
        if child.is_array() || child.is_object() {
            extract_usage(child, fallback_id, table, source_path, events, seen);
        }
    }
}

fn nested_u64(value: &BorrowedValue<'_>, aliases: &[&str]) -> u64 {
    aliases
        .iter()
        .find_map(|key| value.get(*key).and_then(|value| value.as_u64()))
        .or_else(|| {
            value.get("tokenCount").and_then(|nested| {
                aliases
                    .iter()
                    .find_map(|key| nested.get(*key).and_then(|value| value.as_u64()))
            })
        })
        .or_else(|| {
            value.get("usage").and_then(|nested| {
                aliases
                    .iter()
                    .find_map(|key| nested.get(*key).and_then(|value| value.as_u64()))
            })
        })
        .unwrap_or(0)
}

fn borrowed_string(value: &BorrowedValue<'_>, aliases: &[&str]) -> Option<String> {
    aliases
        .iter()
        .find_map(|key| value.get(*key).and_then(|value| value.as_str()))
        .map(str::to_string)
}

fn timestamp_millis(value: &BorrowedValue<'_>) -> u64 {
    value
        .as_u64()
        .map(|number| {
            if number < 10_000_000_000 {
                number.saturating_mul(1000)
            } else {
                number
            }
        })
        .or_else(|| {
            value
                .as_i64()
                .filter(|value| *value >= 0)
                .map(|value| value as u64)
        })
        .or_else(|| value.as_str().and_then(super::common::parse_iso_millis))
        .unwrap_or(0)
}

pub(crate) fn reconcile_usage(events: &mut Vec<UsageEvent>) {
    let mut seen = HashSet::new();
    events.retain(|event| {
        event.source != "cursor"
            || event.source_record_id.as_ref().is_none_or(|record| {
                seen.insert((record.clone(), event.tokens.raw_input, event.tokens.output))
            })
    });
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn archive_parent_named_agent_transcripts_does_not_own_the_session() {
        let path = Path::new(
            "agent-transcripts/archive/Users-test-repo/agent-transcripts/session-id/subagents/child.jsonl",
        );
        assert_eq!(session_id_from_path(path), "session-id");
        assert_eq!(project_from_path(path), "repo");
    }

    #[test]
    fn nested_token_containers_are_not_recounted() {
        let temp = tempfile::tempdir().unwrap();
        let path = temp.path().join("state.vscdb");
        let connection = Connection::open(&path).unwrap();
        connection
            .execute_batch(
                r#"CREATE TABLE cursorDiskKV (key TEXT PRIMARY KEY, value TEXT);
                   INSERT INTO cursorDiskKV VALUES (
                     'composerData:composer-main',
                     '[{"generationUUID":"usage-parent","composerId":"composer-main","usage":{"inputTokens":10,"outputTokens":5},"children":[{"generationId":"nested-request","inputTokens":7,"outputTokens":3}]},{"generationUUID":"count-parent","tokenCount":{"input_tokens":20,"output_tokens":8}}]'
                   );"#,
            )
            .unwrap();
        drop(connection);

        let mut events = parse_usage_database(&path).unwrap();
        apply_projects(
            &mut events,
            &HashMap::from([("composer-main".to_string(), "memex".to_string())]),
        );

        assert_eq!(events.len(), 3);
        let ids = events
            .iter()
            .filter_map(|event| event.source_record_id.as_deref())
            .collect::<HashSet<_>>();
        assert_eq!(
            ids,
            HashSet::from(["usage-parent", "nested-request", "count-parent"])
        );
        assert_eq!(
            events.iter().map(|event| event.tokens.total()).sum::<u64>(),
            53
        );
        assert_eq!(events[0].project.as_deref(), Some("memex"));
    }

    #[test]
    fn tool_result_image_is_replaced_by_a_placeholder() {
        let temp = tempfile::tempdir().unwrap();
        let path = temp.path().join("transcript.jsonl");
        let image = serde_json::json!({"type":"image", "source":{"type":"base64", "media_type":"image/png", "data":"iVBORw0KGgo".repeat(400)}});
        let line = serde_json::json!({"role":"user", "message":{"content":[
            {"type":"tool_result", "tool_use_id":"call", "content":[image]},
            {"type":"tool_result", "tool_use_id":"mixed", "content":[
                {"type":"text","text":"first"}, image, {"type":"text","text":"last"}
            ]},
            {"type":"tool_result", "tool_use_id":"plain", "content":"plain\noutput"}
        ]}});
        std::fs::write(&path, line.to_string()).unwrap();

        let mut records = Vec::new();
        parse_index_records(
            &path,
            0,
            IndexParseState::default(),
            &AtomicU64::new(1),
            |record| {
                records.push(record);
                Ok(())
            },
        )
        .unwrap();

        assert_eq!(records.len(), 3);
        assert_eq!(records[0].text, "[image: image/png, 4 KiB]");
        assert_eq!(
            records[0].tool_output.as_deref(),
            Some(r#"[{"type":"text","text":"[image: image/png, 4 KiB]"}]"#)
        );
        assert_eq!(records[1].text, "first\nlast");
        assert!(!records[1].tool_output.as_deref().unwrap().contains("iVBOR"));
        assert_eq!(records[2].tool_output.as_deref(), Some("plain\noutput"));
    }

    #[test]
    fn parses_subagent_flag_from_event_json() {
        let temp = tempfile::tempdir().unwrap();
        let path = temp.path().join("transcript.jsonl");
        std::fs::write(
            &path,
            r#"{"role":"user","is_subagent":true,"message":{"content":"subagent instruction"}}"#
                .as_bytes(),
        )
        .unwrap();

        let mut records = Vec::new();
        let _ = parse_index_records(
            &path,
            0,
            IndexParseState::default(),
            &AtomicU64::new(1),
            |record| {
                records.push(record);
                Ok(())
            },
        )
        .unwrap();

        assert_eq!(records.len(), 1);
        assert_eq!(
            records[0].links.conversation_kind.as_deref(),
            Some("subagent")
        );
    }
}
