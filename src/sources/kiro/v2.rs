//! Kiro CLI --v2 writes cli/<id>.jsonl and cli/<id>.json. Its event
//! envelope calls itself "v1", so the layout distinguishes the CLI versions.
use super::{Metadata, string};
use crate::sources::{ParseDiagnostics, UsageDependency, UsageParseOutput, common};
use crate::usage::{TokenBuckets, UsageEvent};
use anyhow::Result;
use serde_json::{Value, json};
use std::path::Path;

pub(super) fn is_transcript(path: &Path) -> bool {
    path.parent().is_some_and(|dir| dir.ends_with("cli"))
        && path.extension().is_some_and(|ext| ext == "jsonl")
        && !path.ends_with("messages.jsonl")
}

pub(super) fn sidecar(path: &Path) -> Value {
    std::fs::read(path.with_extension("json"))
        .ok()
        .and_then(|bytes| serde_json::from_slice(&bytes).ok())
        .unwrap_or(Value::Null)
}

pub(super) fn metadata(path: &Path, value: &Value) -> Metadata {
    Metadata {
        id: string(value, "session_id").or_else(|| {
            path.file_stem()
                .map(|stem| stem.to_string_lossy().into_owned())
        }),
        cwd: string(value, "cwd"),
        ..Default::default()
    }
}

pub(super) fn timestamp(event: &Value) -> Option<u64> {
    let value = event
        .pointer("/data/meta/timestamp")
        .unwrap_or(&event["timestamp"]);
    match value.as_u64() {
        Some(seconds) if seconds < 10_000_000_000 => Some(seconds * 1000),
        Some(ms) => Some(ms),
        None => value.as_str().and_then(common::parse_iso_millis),
    }
}

// Only prompts normally carry time. Recover the current turn's anchor
// when an assistant or tool response arrives in a later refresh.
pub(super) fn previous_timestamp(file: &std::fs::File, offset: u64) -> Result<u64> {
    let bytes = common::map_sequential(file)?;
    Ok(bytes
        .get(..offset as usize)
        .unwrap_or_default()
        .rsplit(|&b| b == b'\n')
        .filter(|line| memchr::memmem::find(line, b"\"timestamp\"").is_some())
        .find_map(|line| timestamp(&serde_json::from_slice(line).ok()?))
        .unwrap_or(0))
}

// Normalize the content blocks to the existing Kiro projection so that
// incremental call/result links and opt-in reasoning follow the V3 rules.
pub(super) fn payloads(event: &Value, diagnostics: &mut ParseDiagnostics) -> Vec<Value> {
    let data = &event["data"];
    let kind = event["kind"].as_str().unwrap_or("missing_kind");
    let blocks = data["content"].as_array().into_iter().flatten();
    match kind {
        "Prompt" => {
            let mut text = Vec::new();
            let mut images = Vec::new();
            let mut documents = Vec::new();
            for block in blocks {
                match block["kind"].as_str().unwrap_or("missing_block_kind") {
                    "text" => text.extend(block["data"].as_str()),
                    "image" => images.push(&block["data"]),
                    "document" => documents.push(&block["data"]),
                    unknown => diagnostics.increment_unknown_semantic(unknown),
                }
            }
            vec![json!({
                "type":"user", "content":text.join("\n"), "images":images, "documents":documents
            })]
        }
        "AssistantMessage" | "ToolResults" => blocks.filter_map(|block| {
            let item = &block["data"];
            Some(match block["kind"].as_str().unwrap_or("missing_block_kind") {
                "text" => json!({"type":"assistant","operationType":"Say","content":item}),
                "thinking" => {
                    if item.get("redactedContent").is_some_and(|v| !v.is_null()) {
                        diagnostics.encrypted_reasoning_dropped += 1;
                    }
                    json!({"type":"assistant","operationType":"Reasoning","content":item["text"]})
                }
                "toolUse" => json!({
                    "type":"tool_call", "toolCallId":item["toolUseId"],
                    "toolName":item["name"], "args":item["input"]
                }),
                "toolResult" => json!({
                    "type":"tool_result", "toolCallId":item["toolUseId"],
                    "content":tool_output(&item["content"])
                }),
                unknown => {
                    diagnostics.increment_unknown_semantic(unknown);
                    return None;
                }
            })
        }).collect(),
        "Compaction" => vec![json!({
            "type":"assistant", "operationType":"Summary", "content":data["summary"]
        })],
        unknown => {
            diagnostics.increment_unknown_top_level(unknown);
            Vec::new()
        }
    }
}

fn tool_output(content: &Value) -> String {
    let Some(parts) = content.as_array() else {
        return content
            .as_str()
            .map(str::to_owned)
            .unwrap_or_else(|| content.to_string());
    };
    parts
        .iter()
        .map(|part| {
            let value = part.get("data").unwrap_or(part);
            value
                .as_str()
                .map(str::to_owned)
                .unwrap_or_else(|| value.to_string())
        })
        .collect::<Vec<_>>()
        .join("\n")
}

pub(super) fn usage(path: &Path) -> Result<UsageParseOutput> {
    let sidecar_path = path.with_extension("json");
    let dep = UsageDependency::from_path_or_absent(&sidecar_path);
    let mut output = UsageParseOutput::cacheable(Vec::new());
    let value = if dep.exists {
        serde_json::from_slice(&std::fs::read(sidecar_path)?)?
    } else {
        Value::Null
    };
    output.cacheable = dep.is_current();
    output.deps.push(dep);
    let meta = metadata(path, &value);
    let turns = &value["session_state"]["conversation_metadata"]["user_turn_metadatas"];
    for (order, turn) in turns.as_array().into_iter().flatten().enumerate() {
        let Some(timestamp_ms) = turn["end_timestamp"]
            .as_str()
            .and_then(common::parse_iso_millis)
        else {
            continue;
        };
        let credits = turn["metering_usage"]
            .as_array()
            .filter(|items| !items.is_empty())
            .and_then(|items| {
                items.iter().try_fold(0.0, |sum: f64, item| {
                    let value = item["value"].as_f64()?;
                    (matches!(item["unit"].as_str(), Some("credit" | "credits"))
                        && value >= 0.0
                        && (sum + value).is_finite())
                    .then_some(sum + value)
                })
            });
        let count = |key: &str| turn[key].as_u64().unwrap_or_default();
        let tokens = TokenBuckets::disjoint(
            count("input_token_count"),
            count("cache_read_input_token_count"),
            count("cache_write_input_token_count"),
            count("output_token_count"),
        );
        // Auto writes zero placeholders even for metered turns.
        let token_usage_available = tokens.total() > 0;
        if credits.is_none() && !token_usage_available {
            continue;
        }
        let message_id = turn["message_ids"][0]
            .as_str()
            .filter(|id| !id.is_empty())
            .map(str::to_owned);
        output.events.push(UsageEvent {
            source: "kiro",
            source_path: path.to_string_lossy().as_ref().into(),
            source_record_id: message_id
                .clone()
                .or_else(|| string(&turn["result"]["Ok"], "id")),
            session_id: meta.id.clone(),
            request_id: None,
            message_id,
            timestamp_ms,
            project: meta.cwd.clone(),
            provider: None,
            model: string(turn, "model"),
            tokens,
            credits,
            token_usage_available,
            source_cost_usd: None,
            cost_authoritative: false,
            dedupe_confidence: "exact",
            conservative_undercount: false,
            cache_chain_excluded: true,
            sidechain: false,
            permission_review: false,
            source_order: order as u64 + 1,
        });
    }
    Ok(output)
}
