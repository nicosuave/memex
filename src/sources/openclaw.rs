use super::{IndexParseOutput, IndexParseState, ParserVersions, SourceFile};
use crate::types::{Record, SourceKind};
use anyhow::Result;
use base64::{Engine, engine::general_purpose::URL_SAFE_NO_PAD};
use std::collections::HashSet;
use std::path::{Path, PathBuf};
use std::sync::atomic::AtomicU64;

mod cold;
mod store;
pub(crate) use store::{inventory, session_cwd};

pub const VERSIONS: ParserVersions = ParserVersions {
    identity: 1,
    // OpenClaw delegates the SessionManager projection to the Pi parser.
    index: 3,
    usage: 5,
};

const DELIVERY_MIRROR_MODEL: &str = "delivery-mirror";
const DATABASE: &str = "openclaw-agent.sqlite";

pub(crate) fn is_database(path: &Path) -> bool {
    path.file_name().is_some_and(|name| name == DATABASE)
}

pub(crate) fn virtual_path(database: &Path, id: &str) -> PathBuf {
    database.join(format!("openclaw-session-{}", URL_SAFE_NO_PAD.encode(id)))
}

pub(crate) fn split_virtual_path(path: &Path) -> Option<(PathBuf, String)> {
    let database = path.parent().filter(|path| is_database(path))?;
    let encoded = path
        .file_name()?
        .to_str()?
        .strip_prefix("openclaw-session-")?;
    let id = String::from_utf8(URL_SAFE_NO_PAD.decode(encoded).ok()?).ok()?;
    Some((database.to_owned(), id))
}

pub fn matches_path(path: &str) -> bool {
    split_virtual_path(Path::new(path)).is_some()
        || (path.contains(".openclaw/agents") || path.contains(".openclaw\\agents"))
        || (path.contains(".clawdbot/agents") || path.contains(".clawdbot\\agents"))
}

pub fn state_dirs() -> Vec<PathBuf> {
    if let Some(path) =
        std::env::var_os("OPENCLAW_STATE_DIR").or_else(|| std::env::var_os("CLAWDBOT_STATE_DIR"))
    {
        return vec![PathBuf::from(path)];
    }
    let home = super::common::home();
    vec![home.join(".openclaw"), home.join(".clawdbot")]
}

pub fn discover() -> Vec<SourceFile> {
    discover_in(&state_dirs())
}

pub(crate) fn discover_in(roots: &[PathBuf]) -> Vec<SourceFile> {
    let mut files = physical_files(roots);
    let mut shadowed = HashSet::new();
    for file in files.iter().filter(|file| is_database(&file.path)) {
        if let Ok(ids) = store::owned_sessions(&file.path) {
            shadowed.extend(ids.iter().filter_map(|id| legacy_path(&file.path, id)));
        }
    }
    files.retain(|file| !shadowed.contains(&file.path));
    files
}

pub(crate) fn legacy_path(database: &Path, id: &str) -> Option<PathBuf> {
    // A database-provided id must never designate a path outside this agent.
    if id.is_empty() || id.contains(['/', '\\', '\0', ':']) {
        return None;
    }
    Some(
        database
            .parent()?
            .parent()?
            .join("sessions")
            .join(format!("{id}.jsonl")),
    )
}

pub(crate) fn physical_files(roots: &[PathBuf]) -> Vec<SourceFile> {
    super::common::discover_in_roots(roots, discover_from_state_dir)
}

pub(crate) fn database_paths(roots: &[PathBuf]) -> Vec<PathBuf> {
    roots
        .iter()
        .filter_map(|root| std::fs::read_dir(root.join("agents")).ok())
        .flatten()
        .flatten()
        .map(|agent| agent.path().join("agent").join(DATABASE))
        .filter(|path| path.is_file())
        .collect()
}

fn discover_from_state_dir(root: &Path) -> Vec<SourceFile> {
    let agents = root.join("agents");
    let Ok(agent_entries) = std::fs::read_dir(agents) else {
        return Vec::new();
    };
    let mut files = Vec::new();
    for agent in agent_entries.flatten() {
        let database = agent.path().join("agent").join(DATABASE);
        files.extend(legacy_files(&database));
        if database.is_file() {
            files.push(SourceFile {
                source: SourceKind::OpenClaw,
                path: database,
            });
        }
    }
    files
}

pub(crate) fn legacy_files(database: &Path) -> Vec<SourceFile> {
    let Some(agent) = database.parent().and_then(Path::parent) else {
        return Vec::new();
    };
    let Ok(entries) = std::fs::read_dir(agent.join("sessions")) else {
        return Vec::new();
    };
    entries
        .flatten()
        .map(|entry| entry.path())
        .filter(|path| path.extension().is_some_and(|ext| ext == "jsonl") && path.is_file())
        .map(|path| SourceFile {
            source: SourceKind::OpenClaw,
            path,
        })
        .collect()
}

pub(crate) fn parse_index_records(
    path: &Path,
    state: IndexParseState,
    include_reasoning: bool,
    next_doc_id: &AtomicU64,
    emit: impl FnMut(Record) -> Result<()>,
) -> Result<IndexParseOutput> {
    if let Some((database, id)) = split_virtual_path(path) {
        let bytes = store::read_session(&database, &id)?;
        return super::pi::parse_index_bytes_for(
            path,
            &bytes,
            state,
            SourceKind::OpenClaw,
            include_reasoning,
            next_doc_id,
            emit,
        );
    }
    super::pi::parse_index_records_for(
        path,
        state,
        SourceKind::OpenClaw,
        include_reasoning,
        next_doc_id,
        emit,
    )
}

pub(crate) fn parse_usage_file(path: &Path) -> Result<super::UsageParseOutput> {
    if is_database(path) {
        return store::usage(path);
    }
    super::pi::parse_usage_file_for(path, "openclaw", &[DELIVERY_MIRROR_MODEL])
        .map(super::UsageParseOutput::cacheable)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::fs;
    use std::sync::atomic::AtomicU64;

    #[test]
    fn discovery_scans_agent_session_files_only() {
        let temp = tempfile::tempdir().unwrap();
        let sessions = temp.path().join("agents/main/sessions");
        fs::create_dir_all(&sessions).unwrap();
        fs::write(sessions.join("one.jsonl"), "{}\n").unwrap();
        fs::write(sessions.join("one.json"), "{}\n").unwrap();
        fs::write(temp.path().join("journal.jsonl"), "{}\n").unwrap();

        let files = discover_from_state_dir(temp.path());
        assert_eq!(files.len(), 1);
        assert_eq!(files[0].source, SourceKind::OpenClaw);
        assert_eq!(
            files[0].path.file_name().and_then(|name| name.to_str()),
            Some("one.jsonl")
        );
    }

    #[test]
    fn discovery_scans_current_and_legacy_stores_together() {
        let temp = tempfile::tempdir().unwrap();
        let current = temp.path().join(".openclaw");
        let legacy = temp.path().join(".clawdbot");
        for (root, name) in [(&current, "current.jsonl"), (&legacy, "legacy.jsonl")] {
            let sessions = root.join("agents/main/sessions");
            fs::create_dir_all(&sessions).unwrap();
            fs::write(sessions.join(name), "{}\n").unwrap();
        }

        let files = discover_in(&[current, legacy]);
        assert_eq!(files.len(), 2);
        assert!(
            files
                .iter()
                .any(|file| file.path.ends_with("current.jsonl"))
        );
        assert!(files.iter().any(|file| file.path.ends_with("legacy.jsonl")));
    }

    #[test]
    fn path_classification_accepts_current_and_legacy_stores() {
        assert!(matches_path(
            "/Users/test/.openclaw/agents/main/sessions/one.jsonl"
        ));
        assert!(matches_path(
            r"C:\Users\test\.clawdbot\agents\main\sessions\one.jsonl"
        ));
    }

    #[test]
    fn parity_fixture_uses_pi_projection_and_filters_placeholder_model() {
        let temp = tempfile::tempdir().unwrap();
        let path = temp.path().join("openclaw.jsonl");
        fs::write(
            &path,
            include_str!("../../fixtures/trajectory_parity/openclaw.jsonl"),
        )
        .unwrap();

        let mut records = Vec::new();
        parse_index_records(
            &path,
            IndexParseState::default(),
            false,
            &AtomicU64::new(1),
            |record| {
                records.push(record);
                Ok(())
            },
        )
        .unwrap();
        assert_eq!(records.len(), 1);
        assert_eq!(records[0].source, SourceKind::OpenClaw);
        assert_eq!(records[0].text, "Mirrored assistant prose");

        let usage = parse_usage_file(&path).unwrap().events;
        assert_eq!(usage.len(), 1);
        assert_eq!(usage[0].source, "openclaw");
        assert_eq!(usage[0].model, None);
    }
}
