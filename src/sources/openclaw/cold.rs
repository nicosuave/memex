//! OpenClaw's cold window payloads. Older agents remove transcript rows
//! entirely, so retain the active branch stored in the archive itself.
//! See upstream session-cold-storage-{codec,chunks}.ts in v2026.12.15.
use anyhow::{Context, Result, ensure};
use rusqlite::{Connection, OptionalExtension};
use serde::Deserialize;
use sha2::{Digest, Sha256};
use std::collections::BTreeMap;
use std::fs;
use std::io::Read;
use std::path::{Path, PathBuf};

// OpenClaw bounds each decoded envelope at 64 MiB. Bound the aggregate we
// materialize as well, including the overhead of many tiny event buffers.
const MAX_CHUNK: usize = 64 * 1024 * 1024;
const MAX_SESSION: usize = 4 * MAX_CHUNK;
const MAX_EVENTS: usize = 1_000_000;

struct Chunk {
    name: String,
    sha256: String,
    first: Option<i64>,
    last: i64,
    count: usize,
    raw_bytes: usize,
    compressed_bytes: usize,
}

impl Chunk {
    fn read(row: &rusqlite::Row<'_>) -> rusqlite::Result<Self> {
        Ok(Self {
            name: row.get(0)?,
            sha256: row.get(1)?,
            first: row.get(2)?,
            last: row.get(3)?,
            count: row.get(4)?,
            raw_bytes: row.get(5)?,
            compressed_bytes: row.get(6)?,
        })
    }
}

struct Manifest {
    generation: String,
    embedded: bool,
    chunks: Vec<Chunk>,
}

pub(super) fn table_exists(db: &Connection, name: &str) -> Result<bool> {
    Ok(db.query_row(
        "select exists(select 1 from sqlite_master where type='table' and name=?1)",
        [name],
        |row| row.get(0),
    )?)
}

fn manifest(db: &Connection, session: &str) -> Result<Option<Manifest>> {
    if !table_exists(db, "session_transcript_cold_archives")? {
        return Ok(None);
    }
    let Some((parent, generation, storage)) = db
        .query_row(
            "select archive_name, archive_sha256, null, last_seq, event_count, raw_bytes,
                archive_bytes, generation, storage
         from session_transcript_cold_archives where session_id=?1",
            [session],
            |row| {
                Ok((
                    Chunk::read(row)?,
                    row.get::<_, String>(7)?,
                    row.get::<_, String>(8)?,
                ))
            },
        )
        .optional()?
    else {
        return Ok(None);
    };
    ensure!(
        matches!(storage.as_str(), "file" | "sqlite"),
        "unknown OpenClaw cold storage"
    );
    ensure!(
        parent.raw_bytes <= MAX_SESSION && (1..=MAX_EVENTS).contains(&parent.count),
        "OpenClaw cold window exceeds the in-memory limit"
    );
    let mut chunks = Vec::new();
    if table_exists(db, "session_transcript_cold_archive_chunks")? {
        let mut stmt = db.prepare(
            "select archive_name, archive_sha256, first_seq, last_seq, event_count,
                    raw_bytes, archive_bytes, chunk_index
             from session_transcript_cold_archive_chunks where session_id=?1 order by chunk_index",
        )?;
        let mut rows = stmt.query([session])?;
        while let Some(row) = rows.next()? {
            let chunk = Chunk::read(row)?;
            ensure!(
                row.get::<_, usize>(7)? == chunks.len()
                    && chunks.len() < 4096
                    && chunk.first.is_some_and(|first| first <= chunk.last
                        && chunks.last().is_none_or(|prev: &Chunk| prev.last < first)),
                "invalid OpenClaw cold chunk sequence"
            );
            chunks.push(chunk);
        }
    }
    if chunks.is_empty() {
        chunks.push(parent);
    } else {
        // The parent of a chunked window hashes an ordered JSON array of
        // descriptors. Its archive_name is not itself a file to read.
        let mut count = 0u128;
        let mut raw = (chunks.len() - 1) as u128;
        let mut compressed = 0u128;
        let mut descriptors = Vec::new();
        for (index, chunk) in chunks.iter().enumerate() {
            count += chunk.count as u128;
            raw += chunk.raw_bytes as u128;
            compressed += chunk.compressed_bytes as u128;
            descriptors.push((
                index,
                &chunk.name,
                &chunk.sha256,
                chunk.first,
                chunk.last,
                chunk.count,
                chunk.raw_bytes,
                chunk.compressed_bytes,
            ));
        }
        let hash = format!("{:x}", Sha256::digest(serde_json::to_vec(&descriptors)?));
        ensure!(
            hash == parent.sha256
                && parent.name == format!("{hash}.jsonl.zst")
                && count == parent.count as u128
                && raw == parent.raw_bytes as u128
                && compressed == parent.compressed_bytes as u128
                && chunks.last().is_some_and(|chunk| chunk.last == parent.last),
            "OpenClaw cold chunks disagree with the window manifest"
        );
    }
    Ok(Some(Manifest {
        generation,
        embedded: storage == "sqlite",
        chunks,
    }))
}

fn file_path(database: &Path, name: &str) -> Result<PathBuf> {
    ensure!(
        name.strip_suffix(".jsonl.zst")
            .is_some_and(|stem| stem.len() == 64
                && stem
                    .bytes()
                    .all(|b| b.is_ascii_digit() || matches!(b, b'a'..=b'f'))),
        "invalid OpenClaw cold file name"
    );
    let agent = database
        .parent()
        .filter(|dir| dir.ends_with("agent"))
        .context("invalid OpenClaw agent directory")?;
    let root = agent.parent().context("missing OpenClaw agent parent")?;
    Ok(root.join("sessions/cold").join(name))
}

pub(super) fn dependencies(
    db: &Connection,
    database: &Path,
    session: &str,
) -> Result<Vec<PathBuf>> {
    let Some(manifest) = manifest(db, session)?.filter(|m| !m.embedded) else {
        return Ok(Vec::new());
    };
    manifest
        .chunks
        .iter()
        .map(|chunk| file_path(database, &chunk.name))
        .collect()
}

fn read_file(database: &Path, name: &str, size: usize) -> Result<Vec<u8>> {
    let path = file_path(database, name)?;
    // A copied database must not redirect archive reads outside the agent.
    for component in path.ancestors().take(3) {
        ensure!(
            !fs::symlink_metadata(component)?.is_symlink(),
            "symlink in OpenClaw cold path"
        );
    }
    let metadata = fs::metadata(&path)?;
    ensure!(
        metadata.is_file() && metadata.len() == size as u64,
        "invalid OpenClaw cold file"
    );
    let mut bytes = Vec::new();
    fs::File::open(path)?
        .take(size as u64 + 1)
        .read_to_end(&mut bytes)?;
    Ok(bytes)
}

#[derive(Deserialize)]
#[serde(tag = "kind", rename_all = "lowercase")]
enum Record {
    Header {
        version: u32,
        #[serde(rename = "sessionId")]
        session: String,
        generation: String,
    },
    Event {
        row: Event,
    },
    Identity,
    Active {
        row: Active,
    },
    Index {
        row: Index,
    },
    Fts,
}

#[derive(Deserialize)]
struct Event {
    seq: i64,
    event_json: String,
}

#[derive(Deserialize)]
struct Active {
    active_position: usize,
    event_seq: i64,
}

#[derive(Deserialize)]
struct Index {
    indexed_seq: i64,
    needs_rebuild: i64,
    active_event_count: usize,
}

pub(super) struct Window {
    events: BTreeMap<i64, Vec<u8>>,
    active: BTreeMap<usize, i64>,
    index: Option<Index>,
}

impl Window {
    pub(super) fn project(mut self, mut emit: impl FnMut(&[u8], bool) -> Result<()>) -> Result<()> {
        if self.index.is_some_and(|index| {
            index.needs_rebuild == 0
                && self.events.keys().next_back() == Some(&index.indexed_seq)
                && index.active_event_count == self.active.len()
        }) {
            // The header may be outside the materialized path.
            if let Some((seq, first)) = self.events.first_key_value()
                && !self.active.values().any(|active| active == seq)
            {
                emit(first, false)?;
            }
            for seq in self.active.into_values() {
                let event = self
                    .events
                    .remove(&seq)
                    .context("missing active OpenClaw cold event")?;
                emit(&event, true)?;
            }
        } else {
            for event in self.events.into_values() {
                emit(&event, true)?;
            }
        }
        Ok(())
    }
}

pub(super) fn load(db: &Connection, database: &Path, session: &str) -> Result<Option<Window>> {
    let Some(manifest) = manifest(db, session)? else {
        return Ok(None);
    };
    let mut events = BTreeMap::new();
    let mut active = BTreeMap::new();
    let mut index = None;
    for chunk in &manifest.chunks {
        let size = chunk.compressed_bytes;
        ensure!(
            (1..=MAX_CHUNK + 1024 * 1024).contains(&size),
            "invalid OpenClaw cold chunk size"
        );
        let bytes = if manifest.embedded {
            let query = if chunk.first.is_some() {
                "select archive_blob from session_transcript_cold_archive_chunks
                 where session_id=?1 and archive_name=?2 and length(archive_blob)=?3"
            } else {
                "select archive_blob from session_transcript_cold_archives
                 where session_id=?1 and archive_name=?2 and length(archive_blob)=?3"
            };
            db.query_row(query, (session, &chunk.name, size), |row| {
                row.get::<_, Vec<u8>>(0)
            })?
        } else {
            read_file(database, &chunk.name, size)?
        };
        ensure!(
            bytes.len() == size && format!("{:x}", Sha256::digest(&bytes)) == chunk.sha256,
            "OpenClaw cold payload failed verification"
        );
        let decoded = zstd::bulk::decompress(&bytes, MAX_CHUNK)?;
        let mut lines = decoded
            .split(|byte| *byte == b'\n')
            .filter(|line| !line.is_empty());
        let header =
            serde_json::from_slice::<Record>(lines.next().context("missing cold header")?)?;
        ensure!(
            matches!(header, Record::Header { version: 1, session: id, generation }
            if id == session && generation == manifest.generation),
            "wrong OpenClaw cold window"
        );
        let mut last = None;
        let mut raw = 0;
        let before = events.len();
        for line in lines {
            let record: Record = serde_json::from_slice(line)?;
            ensure!(
                !matches!(record, Record::Header { .. }),
                "duplicate OpenClaw cold header"
            );
            if let Record::Active { row } = record {
                ensure!(
                    active.len() < MAX_EVENTS
                        && active.insert(row.active_position, row.event_seq).is_none(),
                    "invalid OpenClaw cold active path"
                );
            } else if let Record::Index { row } = record {
                ensure!(
                    index.replace(row).is_none(),
                    "duplicate OpenClaw cold index"
                );
            } else if let Record::Event { row } = record {
                ensure!(
                    last.map_or_else(
                        || chunk.first.is_none_or(|first| first == row.seq),
                        |previous| previous < row.seq
                    ) && events.len() - before < chunk.count,
                    "invalid OpenClaw cold event sequence"
                );
                raw += row.event_json.len() + usize::from(last.is_some());
                ensure!(raw <= chunk.raw_bytes, "oversized OpenClaw cold events");
                last = Some(row.seq);
                events.insert(row.seq, row.event_json.into_bytes());
            }
        }
        ensure!(
            last == Some(chunk.last)
                && events.len() - before == chunk.count
                && raw == chunk.raw_bytes,
            "incomplete OpenClaw cold window"
        );
    }
    Ok(Some(Window {
        events,
        active,
        index,
    }))
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn cold_payloads_follow_the_manifest_for_file_and_embedded_storage() {
        let dir = tempfile::tempdir().unwrap();
        let database = dir.path().join("agent/openclaw-agent.sqlite");
        let db = Connection::open_in_memory().unwrap();
        db.execute_batch(
            "create table session_transcript_cold_archives (
                session_id text primary key, generation text, archive_name text,
                archive_sha256 text, event_count integer, raw_bytes integer,
                archive_bytes integer, last_seq integer, archived_at integer,
                storage text, archive_blob blob);",
        )
        .unwrap();
        let event = r#"{"type":"message","message":{"role":"user","content":"archive"}}"#;
        let text = format!(
            "{}\n{}\n{}\n",
            json!({"kind":"header","version":1,"sessionId":"session","generation":"g"}),
            json!({"kind":"event","row":{"seq":7,"event_json":event,"created_at":123}}),
            json!({"kind":"active","row":{"event_seq":7,"active_position":0,"message_position":0,"context_eligible":1}})
        );
        let bytes = zstd::bulk::compress(text.as_bytes(), 1).unwrap();
        let hash = format!("{:x}", Sha256::digest(&bytes));
        let name = format!("{hash}.jsonl.zst");
        db.execute(
            "insert into session_transcript_cold_archives values
            ('session','g',?1,?2,1,?3,?4,7,123,'sqlite',?5)",
            (&name, &hash, event.len(), bytes.len(), &bytes),
        )
        .unwrap();
        assert!(dependencies(&db, &database, "session").unwrap().is_empty());
        assert_eq!(
            load(&db, &database, "session").unwrap().unwrap().events[&7],
            event.as_bytes()
        );
        db.execute(
            "update session_transcript_cold_archives set storage='file', archive_blob=null",
            [],
        )
        .unwrap();
        let file = dir.path().join("sessions/cold").join(name);
        fs::create_dir_all(file.parent().unwrap()).unwrap();
        fs::write(&file, &bytes).unwrap();
        assert_eq!(
            dependencies(&db, &database, "session").unwrap(),
            [file.clone()]
        );
        assert_eq!(
            load(&db, &database, "session").unwrap().unwrap().events[&7],
            event.as_bytes()
        );
        fs::write(file, vec![0; bytes.len()]).unwrap();
        assert!(load(&db, &database, "session").is_err());
        db.execute(
            "update session_transcript_cold_archives set archive_name='../other.jsonl.zst'",
            [],
        )
        .unwrap();
        assert!(dependencies(&db, &database, "session").is_err());
        assert!(load(&db, &database, "session").is_err());
    }
}
