pub mod analytics;
mod ansi;
pub mod browser_history;
pub mod cli;
pub mod config;
pub mod daemon_runtime;
pub mod dream;
pub mod embed;
mod embed_cpu;
mod embed_download;
pub mod herdr;
pub mod index;
pub mod ingest;
pub mod lease;
pub mod machine;
pub mod mcp;
pub mod memory;
pub mod memory_search;
#[cfg(unix)]
mod native;
#[doc(hidden)]
pub mod profiling;
pub mod progress;
pub mod read_budget;
pub mod redact;
pub mod remote_embed;
mod repository;
pub mod resume;
pub mod retrieval;
pub mod retrieval_eval;
pub mod rex;
mod search;
pub mod session_meta;
pub mod sources;
mod sql;
#[doc(hidden)]
pub mod sql_index;
pub(crate) mod sqlite;
pub mod state;
pub mod sync;
mod text_window;
mod tokenizer;
pub mod transfer;
pub mod tui;
pub mod types;
pub mod usage;
pub mod vector;
pub mod vector_backfill;
pub mod watch;
pub mod web;
pub mod web_auth;
#[cfg(windows)]
mod windows;

pub mod vector_transfer;

#[cfg(test)]
mod test_model_cache;
#[cfg(test)]
pub mod test_support;
