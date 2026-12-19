use crate::state::PendingToolCall;
use crate::types::RecordLinks;
use chrono::{DateTime, Utc};
use directories::BaseDirs;
use serde_json::Value;
use sha2::{Digest, Sha256};
use std::path::{Path, PathBuf};
use walkdir::WalkDir;

/// Maps a transcript for one sequential pass. On Unix, the hint widens the kernel's
/// read-ahead window beyond what it does around an ordinary fault. A rebuild reads gigabytes
/// of transcripts, so the difference is measurable there.
///
/// Only `MADV_SEQUENTIAL`, which both Linux and Darwin record on the mapping and consult on
/// every fault. `MADV_WILLNEED` is a one-shot request to page the whole mapping in now, which
/// contradicts asking for a sliding window and, on a transcript larger than the free page
/// cache, evicts pages the rest of the refresh still wants.
///
/// The advice is only a hint: `madvise` can refuse it without the mapping becoming any less
/// valid, so a refusal must not fail the parse. It is counted instead, because silently
/// losing it would show up as a slow rebuild and nothing else.
pub(crate) fn map_sequential(file: &std::fs::File) -> std::io::Result<memmap2::Mmap> {
    let mmap = unsafe { memmap2::Mmap::map(file)? };
    #[cfg(unix)]
    let _advice = mmap.advise(memmap2::Advice::Sequential);
    #[cfg(all(unix, feature = "profiling"))]
    if _advice.is_ok() {
        crate::profiling::count!("sources.mmap_advice_accepted", 1);
    } else {
        crate::profiling::count!("sources.mmap_advice_refused", 1);
    }
    Ok(mmap)
}

/// A transcript's bytes for one sequential pass: mapped as stored, or decompressed in memory
/// when the agent archived the file as zstd. Byte offsets always address the uncompressed text.
pub(crate) enum TranscriptBytes {
    Mapped(memmap2::Mmap),
    Decoded(Vec<u8>),
}

impl std::ops::Deref for TranscriptBytes {
    type Target = [u8];

    fn deref(&self) -> &[u8] {
        match self {
            Self::Mapped(mmap) => mmap,
            Self::Decoded(bytes) => bytes,
        }
    }
}

pub(crate) fn is_zstd(path: &Path) -> bool {
    path.extension().is_some_and(|extension| extension == "zst")
}

/// Reads a transcript that may be zstd-compressed. Plain files keep the sequential mapping
/// from [`map_sequential`]; compressed ones are stream-decoded into memory.
pub(crate) fn read_sequential(path: &Path) -> std::io::Result<TranscriptBytes> {
    let file = std::fs::File::open(path)?;
    if !is_zstd(path) {
        return map_sequential(&file).map(TranscriptBytes::Mapped);
    }
    use std::io::Read;
    let mut bytes = Vec::new();
    zstd::stream::read::Decoder::new(file)?.read_to_end(&mut bytes)?;
    crate::profiling::count!("sources.zstd_decoded_bytes", bytes.len());
    Ok(TranscriptBytes::Decoded(bytes))
}

/// A line reader over a transcript that may be zstd-compressed.
pub(crate) fn open_lines(path: &Path) -> std::io::Result<Box<dyn std::io::BufRead>> {
    let file = std::fs::File::open(path)?;
    Ok(if is_zstd(path) {
        Box::new(std::io::BufReader::new(zstd::stream::read::Decoder::new(
            file,
        )?))
    } else {
        Box::new(std::io::BufReader::new(file))
    })
}

pub fn home() -> PathBuf {
    BaseDirs::new()
        .map(|dirs| dirs.home_dir().to_path_buf())
        .unwrap_or_else(|| PathBuf::from("/"))
}

/// Keep previously indexed default stores visible when a shell also selects
/// a different native data directory. Explicit Memex overrides take priority.
pub(crate) fn with_data_dir(default: PathBuf, variable: &str, suffix: &str) -> Vec<PathBuf> {
    let mut roots = vec![default];
    if let Some(dir) = std::env::var_os(variable)
        .map(PathBuf::from)
        .filter(|p| p.is_absolute())
    {
        let path = dir.join(suffix);
        if path != roots[0] {
            roots.push(path);
            return crate::config::unique_roots(roots);
        }
    }
    roots
}

pub fn parse_iso_millis(input: &str) -> Option<u64> {
    DateTime::parse_from_rfc3339(input)
        .ok()
        .map(|date| date.with_timezone(&Utc).timestamp_millis().max(0) as u64)
}

pub fn timestamp_millis(value: &Value) -> u64 {
    value
        .as_u64()
        .or_else(|| value.as_i64().map(|value| value.max(0) as u64))
        .or_else(|| value.as_str().and_then(parse_iso_millis))
        .unwrap_or(0)
}

pub fn jsonl_files(roots: impl IntoIterator<Item = PathBuf>) -> Vec<PathBuf> {
    jsonl_files_with(roots, None)
}

/// A configured directory may also be below another root. Only parse each file once.
pub(crate) fn discover_in_roots(
    roots: &[PathBuf],
    discover: impl Fn(&Path) -> Vec<super::SourceFile>,
) -> Vec<super::SourceFile> {
    let mut files: Vec<_> = roots.iter().flat_map(|root| discover(root)).collect();
    files.sort_by(|a, b| a.path.cmp(&b.path));
    files.dedup_by(|a, b| a.path == b.path);
    files
}

/// `.jsonl` files below `roots`, reusing directory stamps from `walk` when one is supplied.
pub(crate) fn jsonl_files_with(
    roots: impl IntoIterator<Item = PathBuf>,
    mut walk: Option<&mut crate::ingest::directories::StampedWalk>,
) -> Vec<PathBuf> {
    let mut files = Vec::new();
    for root in roots {
        if !root.exists() {
            continue;
        }
        files.extend(
            files_under(&root, walk.as_deref_mut())
                .into_iter()
                .filter(|path| path.extension().and_then(|ext| ext.to_str()) == Some("jsonl")),
        );
    }
    files.sort();
    files.dedup();
    files
}

/// Every regular file below `root`, without following symlinks below it.
pub(crate) fn files_under(
    root: &Path,
    walk: Option<&mut crate::ingest::directories::StampedWalk>,
) -> Vec<PathBuf> {
    match walk {
        Some(walk) => walk.files(root),
        None => WalkDir::new(root)
            .into_iter()
            .flatten()
            .filter(|entry| entry.file_type().is_file())
            .map(|entry| entry.path().to_path_buf())
            .collect(),
    }
}

pub fn project_from_path(path: &str) -> String {
    Path::new(path)
        .file_name()
        .and_then(|name| name.to_str())
        .filter(|name| !name.is_empty())
        .unwrap_or(path)
        .to_string()
}

pub(crate) fn pending_tool_call(
    tool_name: Option<String>,
    event_id: Option<String>,
    doc_id: u64,
    timestamp: u64,
    arguments: Option<&str>,
    links: &RecordLinks,
    session_id: &str,
) -> PendingToolCall {
    PendingToolCall {
        tool_name,
        tool_use_event_id: event_id,
        tool_use_doc_id: Some(doc_id),
        timestamp,
        argument_sha256: arguments.map(|value| format!("{:x}", Sha256::digest(value.as_bytes()))),
        argument_bytes: arguments.map(|value| value.len() as u64),
        parent_event_id: links.parent_event_id.clone(),
        session_id: Some(session_id.to_string()),
        source_tool_use_id: links.source_tool_use_id.clone(),
        source_tool_assistant_uuid: links.source_tool_assistant_uuid.clone(),
        withheld_output: None,
    }
}

pub(crate) fn borrowed_string(
    object: &simd_json::borrowed::Object<'_>,
    key: &str,
) -> Option<String> {
    use simd_json::prelude::*;
    object
        .get(key)
        .and_then(|value| value.as_str())
        .map(str::to_string)
}

/// Preserve string tool payloads verbatim and structured payloads as valid JSON.
pub(crate) fn tool_value_text(value: &simd_json::BorrowedValue<'_>) -> Option<String> {
    use simd_json::prelude::*;
    value
        .as_str()
        .map(str::to_string)
        .or_else(|| serde_json::to_string(value).ok())
}

/// Identify binary blocks by their source, including media types added by new tools.
fn binary_block_placeholder(item: &simd_json::BorrowedValue<'_>) -> Option<String> {
    use simd_json::prelude::*;
    let object = item.as_object()?;
    let source = object.get("source")?.as_object()?;
    if source.get("type")?.as_str()? != "base64" {
        return None;
    }
    let kind = object
        .get("type")
        .and_then(|v| v.as_str())
        .unwrap_or("attachment");
    let media_type = source
        .get("media_type")
        .and_then(|value| value.as_str())
        .unwrap_or("unknown");
    let Some(data) = source.get("data").and_then(|v| v.as_str()) else {
        return Some(format!("[{kind}: {media_type}]"));
    };
    // Each non-padding symbol contributes six bits. Count full bytes without decoding.
    let bytes = data.trim_end_matches('=').len() * 3 / 4;
    Some(format!(
        "[{kind}: {media_type}, {} KiB]",
        bytes.div_ceil(1024)
    ))
}

/// Keep captions searchable as written. For media-only results use the labels
/// as search text, and always replace binary blocks before serializing output.
pub(crate) fn tool_result_fields(
    content: Option<&simd_json::BorrowedValue<'_>>,
) -> (String, Option<String>) {
    use simd_json::prelude::*;
    let Some(content) = content else {
        return (String::new(), None);
    };
    let Some(blocks) = content.as_array() else {
        if let Some(label) = binary_block_placeholder(content) {
            let output = serde_json::json!({"type":"text", "text":label});
            return (label, Some(output.to_string()));
        }
        let output = tool_value_text(content);
        return (output.clone().unwrap_or_default(), output);
    };
    let mut texts = Vec::new();
    let mut labels = Vec::new();
    let mut projected = None;
    for (i, block) in blocks.iter().enumerate() {
        if let Some(label) = binary_block_placeholder(block) {
            // Strings in the cloned blocks still borrow the input line.
            let output = projected.get_or_insert_with(|| blocks.clone());
            output[i] = simd_json::json_typed!(borrowed, {"type":"text", "text": &label});
            labels.push(label);
        } else if let Some(text) = block.get("text").and_then(|v| v.as_str()) {
            texts.push(text);
        }
    }
    let projected = projected.map(simd_json::BorrowedValue::Array);
    let output = tool_value_text(projected.as_ref().unwrap_or(content));
    let mut text = texts.join("\n");
    if !labels.is_empty() && text.trim().is_empty() {
        text = labels.join("\n");
    } else if text.is_empty() {
        text = output.clone().unwrap_or_default();
    }
    (text, output)
}
