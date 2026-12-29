//! Recorded commit provenance, deliberately distinct from line authorship.
use super::surface::{OutputArgs, OutputFormat};
use crate::config::{Paths, UserConfig};
use crate::machine::{
    SearchMode, SearchSpec, SessionPageRequest, federated_search, read_record, session_page_context,
};
use crate::read_budget::ReadField;
use crate::retrieval::{ContextSelector, canonical_record_id};
use crate::types::{MessageOrigin, Record, SourceKind};
use anyhow::{Context, Result, bail};
use clap::Args;
use regex::Regex;
use serde::Serialize;
use serde_json::Value;
use std::collections::{BTreeMap, HashMap, HashSet};
use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::LazyLock;

const MAX_SESSION_RECORDS: usize = 50_000;
const MAX_SESSION_BYTES: usize = 16 * 1024 * 1024;
const MAX_COMMITS: usize = 100;
const MAX_EVIDENCE_CHARS: usize = 4_000;
const MAX_REPORT_CHARS: usize = 1_000_000;
const MAX_SEARCH_CANDIDATES: usize = 20_000;
const SEARCH_PREVIEW_CHARS: usize = 512;
const CANDIDATE_READ_CHARS: usize = 64 * 1024;
const MAX_CANDIDATE_READS: usize = 64;
const MAX_CANDIDATE_CHARS: usize = 1024 * 1024;

#[derive(Args)]
pub(super) struct WhyArgs {
    /// File and one-based inclusive line range, relative to --repo
    #[arg(
        value_name = "PATH:LINE[-LINE]",
        required_unless_present = "commit",
        conflicts_with = "commit"
    )]
    target: Option<String>,
    /// Commit SHA or unambiguous hexadecimal prefix in the local repository
    #[arg(long, value_name = "SHA")]
    commit: Option<String>,
    /// Local repository used to resolve commits and blame (default: current directory)
    #[arg(long, default_value = ".")]
    repo: PathBuf,
    /// Search these machines (repeatable; defaults to configured machines)
    #[arg(long)]
    machine: Vec<String>,
    /// Maximum matching commit headers per commit; additional matches are reported as incomplete
    #[arg(long, default_value_t = 200, value_parser = clap::value_parser!(u32).range(1..=10_000))]
    limit: u32,
    #[arg(long)]
    root: Option<PathBuf>,
    #[command(flatten)]
    output: OutputArgs,
}

#[derive(Debug, Serialize)]
struct WhyReport {
    repository: String,
    /// This is evidence of a commit operation, not authorship or inferred intent.
    evidence_kind: &'static str,
    complete: bool,
    warnings: Vec<String>,
    commits: Vec<CommitProvenance>,
    uncommitted_lines: Vec<usize>,
}

#[derive(Debug, Serialize)]
struct CommitProvenance {
    sha: String,
    lines: Vec<usize>,
    status: &'static str,
    links: Vec<CommitEvidence>,
}

#[derive(Debug, Serialize)]
struct EvidenceRecord {
    record_id: String,
    text: String,
    truncated: bool,
}

impl EvidenceRecord {
    fn bounded(record: &Record, text: &str) -> Self {
        let end = text
            .char_indices()
            .nth(MAX_EVIDENCE_CHARS)
            .map(|(index, _)| index);
        Self {
            record_id: canonical_record_id(record),
            text: text[..end.unwrap_or(text.len())].to_string(),
            truncated: end.is_some(),
        }
    }

    fn bound(&mut self) {
        if let Some((end, _)) = self.text.char_indices().nth(MAX_EVIDENCE_CHARS) {
            self.text.truncate(end);
            self.truncated = true;
        }
    }
}

#[derive(Debug, Serialize)]
struct CommitEvidence {
    machine: String,
    source: SourceKind,
    session_id: String,
    source_path: String,
    project: String,
    cwd: Option<String>,
    command_cwd: Option<String>,
    tool_use_id: String,
    recorded_sha: String,
    ambiguous: bool,
    ambiguity: Option<String>,
    command: EvidenceRecord,
    result: EvidenceRecord,
    /// Nearest preceding real user record, not a claim that it explains every changed line.
    preceding_prompt: Option<EvidenceRecord>,
}

pub(super) fn run(args: WhyArgs) -> Result<()> {
    let output = args.output.resolve(OutputFormat::Json, None, false)?;
    let repo = args
        .repo
        .canonicalize()
        .context("resolve local repository")?;
    git(&repo, &["rev-parse", "--show-toplevel"])?;
    let (commits, uncommitted_lines) = if let Some(sha) = args.commit {
        (
            BTreeMap::from([(resolve_commit(&repo, &sha)?, Vec::new())]),
            Vec::new(),
        )
    } else {
        blame(
            &repo,
            args.target.as_deref().expect("clap requires a target"),
        )?
    };
    if commits.len() > MAX_COMMITS {
        bail!("selected lines span more than {MAX_COMMITS} commits; narrow the line range");
    }
    let paths = Paths::new(args.root)?;
    let config = UserConfig::load(&paths)?;
    let mut report = WhyReport {
        repository: repo.display().to_string(),
        evidence_kind: "recorded_commit_operation_not_line_authorship",
        complete: true,
        warnings: Vec::new(),
        commits: Vec::new(),
        uncommitted_lines,
    };
    let mut report_chars = 0usize;
    for (sha, lines) in commits {
        let mut spec = SearchSpec {
            query: (4..=sha.len())
                .map(|n| format!("\"{}\"", &sha[..n]))
                .collect::<Vec<_>>()
                .join(" OR "),
            project: None,
            roles: Vec::new(),
            role: Some("tool_result".into()),
            tool: None,
            session_id: None,
            session_scope: None,
            cwd: None,
            source: None,
            since: None,
            until: None,
            limit: (args.limit as usize + 1).max(256),
            multi_query_origin: None,
            mode: SearchMode::Lexical,
            recency_weight: 0.0,
            recency_half_life_days: 30.0,
            min_score: None,
            project_grouping: None,
            text_limit: Some(SEARCH_PREVIEW_CHARS),
            strip_ansi: false,
            tags: Vec::new(),
        };
        let mut classifications = HashMap::new();
        let mut remaining_reads = MAX_CANDIDATE_READS;
        let mut candidate_reads_complete = true;
        let mut candidate_budget_reached = false;
        let mut candidate_read_errors = 0;
        let mut search_failures = Vec::new();
        let (mut candidates, search_exhausted) = loop {
            let mut candidates = federated_search(
                &paths,
                &config,
                &args.machine,
                &spec,
                false,
                &search_failures,
            )?;
            search_failures = candidates.failures.clone();
            let exhausted = !candidates.capped && candidates.candidate_count <= spec.limit;
            candidates.items.retain(|candidate| {
                let record = &candidate.record;
                if !matches!(record.source, SourceKind::Claude | SourceKind::Codex)
                    || record.links.tool_result_is_error == Some(true)
                    || record.links.parent_tool_use_id.is_none()
                {
                    return false;
                }
                let key = (candidate.machine.clone(), canonical_record_id(record));
                *classifications.entry(key).or_insert_with(|| {
                    match candidate_has_header(
                        &paths,
                        &config,
                        &candidate.machine,
                        record,
                        &sha,
                        &mut remaining_reads,
                    ) {
                        Ok(Some(found)) => found,
                        Ok(None) => {
                            candidate_reads_complete = false;
                            candidate_budget_reached = true;
                            false
                        }
                        Err(error) => {
                            candidate_reads_complete = false;
                            candidate_read_errors += 1;
                            if candidate_read_errors <= 10 {
                                report.warnings.push(format!(
                                    "{} candidate {}: {error}",
                                    candidate.machine,
                                    canonical_record_id(record)
                                ));
                            }
                            false
                        }
                    }
                })
            });
            if exhausted
                || candidates.items.len() > args.limit as usize
                || spec.limit >= MAX_SEARCH_CANDIDATES
            {
                break (candidates, exhausted);
            }
            spec.limit = (spec.limit * 2).min(MAX_SEARCH_CANDIDATES);
        };
        if candidate_budget_reached {
            report.warnings.push(format!(
                "{sha}: candidate content read budget reached; commit-header search is incomplete"
            ));
        }
        if candidate_read_errors > 10 {
            report.warnings.push(format!(
                "{sha}: {} additional candidate read errors omitted",
                candidate_read_errors - 10
            ));
        }
        let matching_limit_reached = candidates.items.len() > args.limit as usize;
        let mut complete = search_exhausted
            && candidate_reads_complete
            && !matching_limit_reached
            && candidates.failures.is_empty();
        if matching_limit_reached {
            report
                .warnings
                .push(format!("{sha}: candidate limit reached; increase --limit"));
        } else if !search_exhausted {
            report.warnings.push(format!(
                "{sha}: raw search budget reached; additional matching commit headers may exist"
            ));
        }
        candidates.items.truncate(args.limit as usize);
        for (machine, error) in candidates.failures {
            report.warnings.push(format!("{machine}: {error}"));
        }
        let mut links = Vec::new();
        let mut seen_sessions = HashSet::new();
        for candidate in candidates.items {
            let record = candidate.record;
            if !matches!(record.source, SourceKind::Claude | SourceKind::Codex) {
                continue;
            }
            let key = (
                candidate.machine.clone(),
                record.source,
                record.session_id.clone(),
                record.source_path.clone(),
            );
            if !seen_sessions.insert(key.clone()) {
                continue;
            }
            // Keep one bounded session, not all candidate transcripts across commits.
            match load_session(&paths, &config, &key.0, &key.2, &key.3) {
                Ok((records, cwd)) => {
                    let mut matches = session_evidence(&records, &sha, &key.0, cwd.as_deref());
                    matches.retain_mut(|evidence| verify_recorded_sha(evidence, &sha));
                    for mut evidence in matches {
                        // Verify against the complete command before shortening its preview.
                        evidence.command.bound();
                        evidence.result.bound();
                        let chars = evidence.command.text.chars().count()
                            + evidence.result.text.chars().count()
                            + evidence
                                .preceding_prompt
                                .as_ref()
                                .map_or(0, |prompt| prompt.text.chars().count());
                        if report_chars.saturating_add(chars) > MAX_REPORT_CHARS {
                            complete = false;
                            report.warnings.push(format!(
                                "{sha}: report evidence budget reached; narrow the selection"
                            ));
                            continue;
                        }
                        report_chars += chars;
                        links.push(evidence);
                    }
                }
                Err(error) => {
                    complete = false;
                    report
                        .warnings
                        .push(format!("{} session {}: {error}", key.0, key.2));
                }
            }
        }
        links.sort_by(|a, b| {
            (&a.machine, &a.source_path, &a.command.record_id).cmp(&(
                &b.machine,
                &b.source_path,
                &b.command.record_id,
            ))
        });
        let status = if links.len() > 1 || links.iter().any(|link| link.ambiguous) {
            "ambiguous"
        } else if !complete {
            "incomplete"
        } else if links.is_empty() {
            "unmatched"
        } else {
            "matched"
        };
        report.complete &= complete;
        report.commits.push(CommitProvenance {
            sha,
            lines,
            status,
            links,
        });
    }
    report.warnings.sort();
    report.warnings.dedup();
    if output.format == OutputFormat::Text {
        print_text(&report);
    } else {
        output.print_value(&serde_json::to_value(report)?)?;
    }
    Ok(())
}

fn git(repo: &Path, args: &[&str]) -> Result<String> {
    let result = Command::new("git")
        .arg("-C")
        .arg(repo)
        .args(args)
        .output()
        .context("run git")?;
    if !result.status.success() {
        bail!(
            "git {}: {}",
            args.first().unwrap_or(&""),
            String::from_utf8_lossy(&result.stderr).trim()
        );
    }
    String::from_utf8(result.stdout).context("Git output is not UTF-8")
}

fn resolve_commit(repo: &Path, sha: &str) -> Result<String> {
    if !(4..=64).contains(&sha.len()) || !sha.bytes().all(|b| b.is_ascii_hexdigit()) {
        bail!("commit must be a hexadecimal SHA or prefix of at least four characters");
    }
    let resolved = git(
        repo,
        &[
            "rev-parse",
            "--verify",
            "--end-of-options",
            &format!("{sha}^{{commit}}"),
        ],
    )?;
    Ok(resolved.trim().to_string())
}

fn parse_target(target: &str) -> Result<(&str, usize, usize)> {
    let Some((path, range)) = target.rsplit_once(':') else {
        bail!("expected PATH:LINE or PATH:START-END");
    };
    let (start, end) = range.split_once('-').unwrap_or((range, range));
    let start = start.parse::<usize>().context("invalid starting line")?;
    let end = end.parse::<usize>().context("invalid ending line")?;
    if path.is_empty() || start == 0 || end < start {
        bail!("line range must be positive and ordered");
    }
    Ok((path, start, end))
}

type BlameSelection = (BTreeMap<String, Vec<usize>>, Vec<usize>);

fn blame(repo: &Path, target: &str) -> Result<BlameSelection> {
    let (path, start, end) = parse_target(target)?;
    let file = repo
        .join(path)
        .canonicalize()
        .context("resolve selected file")?;
    let root =
        PathBuf::from(git(repo, &["rev-parse", "--show-toplevel"])?.trim()).canonicalize()?;
    if !file.starts_with(&root) || !file.is_file() {
        bail!("selected path must be a file inside the repository");
    }
    let repo = root.as_path();
    let path = file
        .strip_prefix(repo)?
        .to_str()
        .context("file path is not UTF-8")?;
    // A new file has no HEAD entry, whether untracked or already staged. Git blame
    // cannot describe it, but every selected working-tree line is uncommitted.
    let new_file = match git(repo, &["ls-tree", "--name-only", "HEAD", "--", path]) {
        Ok(entries) => entries.trim().is_empty(),
        Err(_) => git(repo, &["rev-parse", "--verify", "HEAD"]).is_err(),
    };
    if new_file {
        let text = std::fs::read_to_string(file).context("read uncommitted file")?;
        if end > text.lines().count() {
            bail!("line range extends past the end of the file");
        }
        return Ok((BTreeMap::new(), (start..=end).collect()));
    }
    let output = git(
        repo,
        &[
            "blame",
            "--line-porcelain",
            "-L",
            &format!("{start},{end}"),
            "--",
            path,
        ],
    )?;
    let mut commits = BTreeMap::<String, Vec<usize>>::new();
    let mut uncommitted = Vec::new();
    // Each porcelain record starts with SHA, original line, final line, and optional count.
    for line in output.lines() {
        if line.starts_with('\t') {
            continue;
        }
        let fields: Vec<_> = line.split_whitespace().collect();
        if fields.len() < 3
            || !matches!(fields[0].len(), 40 | 64)
            || !fields[0].bytes().all(|b| b.is_ascii_hexdigit())
        {
            continue;
        }
        let line = fields[2]
            .parse::<usize>()
            .context("invalid Git blame line")?;
        if fields[0].bytes().all(|b| b == b'0') {
            uncommitted.push(line);
        } else {
            commits.entry(fields[0].to_string()).or_default().push(line);
        }
    }
    Ok((commits, uncommitted))
}

/// Reject ordinary SHA mentions without loading their sessions. Search previews
/// are bounded on the owning machine, including over SSH. Only inconclusive
/// previews need paginated reads, and each record is classified once per commit.
/// `None` means the content budget prevented a definitive classification.
fn candidate_has_header(
    paths: &Paths,
    config: &UserConfig,
    machine: &str,
    record: &Record,
    sha: &str,
    remaining_reads: &mut usize,
) -> Result<Option<bool>> {
    let preview = record.tool_output.as_deref().unwrap_or(&record.text);
    if commit_header(preview, sha).is_some() {
        return Ok(Some(true));
    }
    if !preview.starts_with('…') && !preview.ends_with('…') {
        return Ok(Some(false));
    }
    let field = if record.tool_output.is_some() {
        ReadField::ToolOutput
    } else {
        ReadField::Text
    };
    let selector = ContextSelector::record_id(canonical_record_id(record));
    let mut text = String::new();
    let mut offset = 0;
    loop {
        if *remaining_reads == 0 || offset >= MAX_CANDIDATE_CHARS {
            return Ok(None);
        }
        *remaining_reads -= 1;
        let page = read_record(
            paths,
            config,
            machine,
            &selector,
            Some(field),
            offset,
            Some(CANDIDATE_READ_CHARS),
        )?;
        text.push_str(
            page.record
                .tool_output
                .as_deref()
                .unwrap_or(&page.record.text),
        );
        if commit_header(&text, sha).is_some() {
            return Ok(Some(true));
        }
        if !page.content.truncated {
            return Ok(Some(false));
        }
        if page.content.returned_chars == 0 {
            bail!("candidate content pagination did not advance");
        }
        offset += page.content.returned_chars;
    }
}

fn load_session(
    paths: &Paths,
    config: &UserConfig,
    machine: &str,
    session: &str,
    source_path: &str,
) -> Result<(Vec<Record>, Option<String>)> {
    let mut offset = 0;
    let mut records = Vec::new();
    let mut bytes = 0usize;
    loop {
        let page = session_page_context(
            paths,
            config,
            machine,
            &SessionPageRequest {
                session_id: session.into(),
                source_path: source_path.into(),
                offset,
                limit: 500,
            },
        )?;
        if page.total > MAX_SESSION_RECORDS {
            bail!("session exceeds {MAX_SESSION_RECORDS} records; provenance read is incomplete");
        }
        for record in &page.records {
            bytes = bytes
                .saturating_add(record.text.len())
                .saturating_add(record.tool_input.as_ref().map_or(0, String::len))
                .saturating_add(record.tool_output.as_ref().map_or(0, String::len))
                .saturating_add(record.links.source_content.as_ref().map_or(0, String::len));
        }
        if bytes > MAX_SESSION_BYTES {
            bail!("session exceeds 16 MiB of indexed content; provenance read is incomplete");
        }
        records.extend(page.records);
        match page.next_offset {
            Some(next) if next > offset => offset = next,
            Some(_) => bail!("session pagination did not advance"),
            None => return Ok((records, page.cwd)),
        }
    }
}

fn session_evidence(
    records: &[Record],
    sha: &str,
    machine: &str,
    cwd: Option<&str>,
) -> Vec<CommitEvidence> {
    let mut evidence = Vec::new();
    let mut calls_by_id: HashMap<&str, Vec<(usize, &Record)>> = HashMap::new();
    for (index, record) in records.iter().enumerate() {
        if record.role == "tool_use"
            && let Some(id) = record.links.event_id.as_deref()
        {
            calls_by_id.entry(id).or_default().push((index, record));
        }
    }
    for (result_index, result) in records.iter().enumerate() {
        if result.role != "tool_result"
            || !matches!(result.source, SourceKind::Claude | SourceKind::Codex)
            || result.links.tool_result_is_error == Some(true)
        {
            continue;
        }
        let Some(call_id) = result.links.parent_tool_use_id.as_deref() else {
            continue;
        };
        let calls: Vec<_> = calls_by_id
            .get(call_id)
            .into_iter()
            .flatten()
            .copied()
            .filter(|(index, record)| {
                *index < result_index
                    && record.source == result.source
                    && record.session_id == result.session_id
                    && record.source_path == result.source_path
                    && record.links.event_id.as_deref() == Some(call_id)
            })
            .collect();
        // Reused call IDs cannot safely identify a command.
        if calls.len() != 1 {
            continue;
        }
        let (call_index, call) = calls[0];
        let Some(command) = commit_command(call) else {
            continue;
        };
        let Some((recorded_sha, result_line)) =
            commit_header(result.tool_output.as_deref().unwrap_or(&result.text), sha)
        else {
            continue;
        };
        let prompt = records[..call_index].iter().rev().find(|record| {
            record.role == "user"
                // Older indexes lack origin. Preserve their role-based behavior.
                && matches!(record.links.message_origin, None | Some(MessageOrigin::Human))
                && record.source == call.source
                && record.session_id == call.session_id
                && record.source_path == call.source_path
                && !record.text.trim().is_empty()
        });
        evidence.push(CommitEvidence {
            machine: machine.into(),
            source: call.source,
            session_id: call.session_id.clone(),
            source_path: call.source_path.clone(),
            project: call.project.clone(),
            cwd: cwd.map(str::to_string),
            command_cwd: shell_input(call)
                .and_then(|input| {
                    input
                        .get("workdir")
                        .or_else(|| input.get("cwd"))
                        .and_then(Value::as_str)
                        .map(str::to_string)
                })
                .or_else(|| cwd.map(str::to_string)),
            tool_use_id: call_id.into(),
            recorded_sha,
            ambiguous: false,
            ambiguity: None,
            command: EvidenceRecord {
                record_id: canonical_record_id(call),
                text: command,
                truncated: false,
            },
            result: EvidenceRecord {
                record_id: canonical_record_id(result),
                text: result_line,
                truncated: false,
            },
            preceding_prompt: prompt.map(|record| EvidenceRecord::bounded(record, &record.text)),
        });
    }
    evidence
}

/// Read only known shell tool inputs. Never infer a command from arbitrary transcript prose.
fn shell_input(record: &Record) -> Option<Value> {
    let input = record.tool_input.as_deref()?;
    let name = record.tool_name.as_deref()?.rsplit('.').next()?;
    match name {
        "Bash" | "bash" | "exec_command" | "shell_command" | "shell" => {
            serde_json::from_str(input).ok()
        }
        // Codex's JS orchestration wrapper: accept one literal exec_command input only.
        // Multiple calls or computed arguments cannot be paired with one result safely.
        "exec" => {
            let marker = "tools.exec_command(";
            if input.matches(marker).count() != 1 || input.matches("tools.").count() != 1 {
                return None;
            }
            let (_, rest) = input.split_once(marker)?;
            let value = serde_json::Deserializer::from_str(rest.trim_start())
                .into_iter::<Value>()
                .next()?
                .ok()?;
            Some(value)
        }
        _ => None,
    }
}

fn commit_command(record: &Record) -> Option<String> {
    let input = shell_input(record)?;
    let value = input.get("cmd").or_else(|| input.get("command"))?;
    let command = if let Some(command) = value.as_str() {
        command.to_string()
    } else {
        let argv = value
            .as_array()?
            .iter()
            .map(Value::as_str)
            .collect::<Option<Vec<_>>>()?;
        if argv.len() == 3
            && Path::new(argv[0])
                .file_name()
                .is_some_and(|name| matches!(name.to_str(), Some("sh" | "bash" | "zsh")))
            && matches!(argv[1], "-c" | "-lc" | "-cl")
        {
            argv[2].to_string()
        } else {
            shlex::try_join(argv).ok()?
        }
    };
    is_commit_command(&command).then_some(command)
}

fn verify_recorded_sha(evidence: &mut CommitEvidence, sha: &str) -> bool {
    if evidence.recorded_sha == sha {
        return true;
    }
    // A short prefix in the queried checkout does not identify a commit recorded
    // elsewhere. Resolve only in the recorded command cwd, never a remote path
    // that happens to exist locally. Directory-changing commands remain ambiguous.
    if evidence.machine == crate::machine::LOCAL_MACHINE_ID
        && command_uses_recorded_directory(&evidence.command.text)
        && let Some(directory) = evidence.command_cwd.as_deref()
        && Path::new(directory).is_absolute()
        && let Ok(resolved) = resolve_commit(Path::new(directory), &evidence.recorded_sha)
    {
        return resolved == sha;
    }
    evidence.ambiguous = true;
    evidence.ambiguity = Some("abbreviated SHA cannot be verified in the recorded command repository; a matching prefix in the queried checkout is insufficient".into());
    true
}

fn shell_segments(command: &str) -> Option<Vec<Vec<String>>> {
    // These require interpreting shell programs or heredoc bodies; do not guess.
    if command.contains("<<") || command.contains("$(") || command.contains('`') {
        return None;
    }
    let mut quote = None;
    let mut escaped = false;
    let mut start = 0;
    let mut segments = Vec::new();
    for (index, character) in command.char_indices() {
        if escaped {
            escaped = false;
            continue;
        }
        if character == '\\' && quote != Some('\'') {
            escaped = true;
            continue;
        }
        if let Some(q) = quote {
            if character == q {
                quote = None;
            }
        } else if character == '\'' || character == '"' {
            quote = Some(character);
        } else if matches!(character, ';' | '&' | '|' | '\n' | '(' | ')') {
            segments.push(&command[start..index]);
            start = index + character.len_utf8();
        }
    }
    if quote.is_some() || escaped {
        return None;
    }
    segments.push(&command[start..]);
    segments.into_iter().map(shlex::split).collect()
}

fn command_uses_recorded_directory(command: &str) -> bool {
    let Some(segments) = shell_segments(command) else {
        return false;
    };
    for words in &segments {
        let mut words = words.iter().map(String::as_str).peekable();
        while words.peek().is_some_and(|word| word.contains('=')) {
            let assignment = words.next().unwrap();
            if assignment.starts_with("GIT_DIR=") || assignment.starts_with("GIT_WORK_TREE=") {
                return false;
            }
        }
        let Some(mut program) = words.next() else {
            continue;
        };
        if matches!(program, "builtin" | "command") {
            let Some(wrapped) = words.next() else {
                continue;
            };
            program = wrapped;
        }
        if matches!(
            program,
            "cd" | "pushd" | "popd" | "eval" | "source" | "." | "export" | "unset"
        ) {
            return false;
        }
        if Path::new(program)
            .file_name()
            .is_some_and(|name| name == "git")
        {
            // Only Git's global options can select another repository. A message
            // containing '-C' or 'cd' is ordinary data after the subcommand.
            while let Some(word) = words.next() {
                if word == "-c" {
                    words.next();
                } else if word.starts_with("-C")
                    || word.starts_with("--git-dir")
                    || word.starts_with("--work-tree")
                {
                    return false;
                } else if !word.starts_with('-') {
                    break;
                }
            }
        }
    }
    true
}

fn is_commit_command(command: &str) -> bool {
    let Some(segments) = shell_segments(command) else {
        return false;
    };
    let mut commit_count = 0;
    for words in segments {
        let mut words = words.iter().map(String::as_str).peekable();
        while words
            .peek()
            .is_some_and(|word| word.contains('=') && !word.starts_with('-'))
        {
            words.next();
        }
        if !words.next().is_some_and(|word| {
            Path::new(word)
                .file_name()
                .is_some_and(|name| name == "git")
        }) {
            continue;
        }
        loop {
            match words.next() {
                Some("-C" | "-c" | "--git-dir" | "--work-tree") => {
                    if words.next().is_none() {
                        return false;
                    }
                }
                Some(word)
                    if word.starts_with("--git-dir=")
                        || word.starts_with("--work-tree=")
                        || word == "--no-pager" => {}
                Some("commit") => {
                    if words.any(|word| word == "--dry-run") {
                        return false;
                    }
                    commit_count += 1;
                    break;
                }
                _ => break,
            }
        }
    }
    commit_count == 1
}

fn commit_header(output: &str, sha: &str) -> Option<(String, String)> {
    commit_header_inner(output, sha, 0)
}

fn commit_header_inner(output: &str, sha: &str, depth: usize) -> Option<(String, String)> {
    if depth > 8 {
        return None;
    }
    static HEADER: LazyLock<Regex> = LazyLock::new(|| {
        Regex::new(r"(?m)^\[(?:[^\]\r\n ]+|detached HEAD)(?: \(root-commit\))? ([0-9a-f]{4,64})\] [^\r\n]*\r?$").unwrap()
    });
    for captures in HEADER.captures_iter(output) {
        let prefix = &captures[1];
        if sha.starts_with(prefix) {
            return Some((prefix.into(), captures[0].into()));
        }
    }
    // Tool transport envelopes may JSON-encode stdout. Inspect only output-bearing fields.
    let value: Value = serde_json::from_str(output).ok()?;
    header_in_value(&value, sha, depth + 1)
}

fn header_in_value(value: &Value, sha: &str, depth: usize) -> Option<(String, String)> {
    if depth > 8 {
        return None;
    }
    match value {
        Value::String(text) => commit_header_inner(text, sha, depth + 1),
        Value::Array(values) => values
            .iter()
            .find_map(|value| header_in_value(value, sha, depth + 1)),
        Value::Object(object) => ["output", "stdout", "text", "content"]
            .iter()
            .filter_map(|key| object.get(*key))
            .find_map(|value| header_in_value(value, sha, depth + 1)),
        _ => None,
    }
}

fn print_text(report: &WhyReport) {
    // Escape control characters from source transcripts before writing to a terminal.
    let safe = |text: &str| {
        text.chars()
            .flat_map(char::escape_default)
            .collect::<String>()
    };
    println!("Recorded commit operations (not line authorship)");
    for commit in &report.commits {
        println!(
            "{}  {}  lines {:?}",
            commit.sha, commit.status, commit.lines
        );
        for link in &commit.links {
            println!(
                "  {}  {}  {}",
                safe(&link.machine),
                link.source.label(),
                safe(&link.session_id)
            );
            println!(
                "  command {}: {}",
                link.command.record_id,
                safe(&link.command.text)
            );
            println!(
                "  result {}: {}",
                link.result.record_id,
                safe(&link.result.text)
            );
            if let Some(prompt) = &link.preceding_prompt {
                println!(
                    "  preceding prompt {}: {}",
                    prompt.record_id,
                    safe(&prompt.text)
                );
            } else {
                println!("  No preceding real user prompt recorded.");
            }
            if let Some(reason) = &link.ambiguity {
                println!("  Ambiguous: {}", safe(reason));
            }
            if link.command.truncated
                || link.result.truncated
                || link
                    .preceding_prompt
                    .as_ref()
                    .is_some_and(|prompt| prompt.truncated)
            {
                println!("  Evidence preview shortened; use the record IDs to read full text.");
            }
        }
    }
    if !report.uncommitted_lines.is_empty() {
        println!("Uncommitted lines: {:?}", report.uncommitted_lines);
    }
    for warning in &report.warnings {
        println!("Incomplete: {}", safe(warning));
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::sources::IndexParseState;
    use serde_json::json;
    use std::sync::atomic::AtomicU64;

    const SHA: &str = "abcdef0123456789abcdef0123456789abcdef0123";

    #[test]
    fn accepts_commit_commands_but_not_mentions_or_shell_programs() {
        for command in [
            "git commit -m 'fix'",
            "git add . && git commit -m 'fix; git commit'",
            "git -C /repo -c commit.gpgsign=false commit --amend --no-edit",
            "FOO=bar /usr/bin/git commit -m fix",
        ] {
            assert!(is_commit_command(command), "{command}");
        }
        for command in [
            "echo 'git commit -m fix'",
            "git show abcdef0",
            "printf 'git commit'",
            "git commit --dry-run",
            "cat <<'EOF'\ngit commit -m fix\nEOF",
            "git commit -m a; git commit -m b",
            "sh -c 'git commit -m fix'",
        ] {
            assert!(!is_commit_command(command), "{command}");
        }
    }

    #[test]
    fn matches_git_headers_and_encoded_outputs_only() {
        assert!(commit_header("ordinary abcdef0 mention", SHA).is_none());
        assert!(commit_header("[main fedcba0] other", SHA).is_none());
        assert_eq!(
            commit_header("[main (root-commit) abcdef0] initial", SHA)
                .unwrap()
                .0,
            "abcdef0"
        );
        assert_eq!(
            commit_header(
                &json!({"output":"[detached HEAD abcdef0] fix\n 1 file changed"}).to_string(),
                SHA
            )
            .unwrap()
            .0,
            "abcdef0"
        );
    }

    fn parse(source: SourceKind, values: Vec<Value>) -> Vec<Record> {
        let temp = tempfile::tempdir().unwrap();
        let path = temp.path().join("session.jsonl");
        std::fs::write(
            &path,
            values
                .iter()
                .map(Value::to_string)
                .collect::<Vec<_>>()
                .join("\n"),
        )
        .unwrap();
        let mut records = Vec::new();
        let emit = |record| {
            records.push(record);
            Ok(())
        };
        match source {
            SourceKind::Claude => {
                crate::sources::claude::parse_index_records(
                    &path,
                    IndexParseState::default(),
                    false,
                    &AtomicU64::new(1),
                    emit,
                )
                .unwrap();
            }
            SourceKind::Codex => {
                crate::sources::codex::parse_index_records(
                    &path,
                    IndexParseState::default(),
                    false,
                    &AtomicU64::new(1),
                    emit,
                )
                .unwrap();
            }
            _ => unreachable!(),
        }
        records
    }

    #[test]
    fn claude_links_commit_result_and_real_prompt_not_injected_context() {
        let mut records = parse(
            SourceKind::Claude,
            vec![
                json!({"type":"user","sessionId":"s","uuid":"u","message":{"content":"Fix the crash"}}),
                json!({"type":"user","sessionId":"s","uuid":"meta","isMeta":true,"message":{"content":"Injected skill instructions"}}),
                json!({"type":"attachment","sessionId":"s","uuid":"peer","attachment":{"type":"queued_command","prompt":"Agent assignment","origin":{"kind":"peer"}}}),
                json!({"type":"assistant","sessionId":"s","uuid":"a","message":{"content":[{"type":"tool_use","id":"c","name":"Bash","input":{"command":"git commit -m fix"}}]}}),
                json!({"type":"user","sessionId":"s","uuid":"r","message":{"content":[{"type":"tool_result","tool_use_id":"c","content":"[main abcdef0] fix"}]}}),
            ],
        );
        let evidence = session_evidence(&records, SHA, "nicbook-atm", Some("/repo"));
        assert_eq!(evidence.len(), 1);
        assert_eq!(evidence[0].machine, "nicbook-atm");
        assert_eq!(
            evidence[0].preceding_prompt.as_ref().unwrap().text,
            "Fix the crash"
        );
        assert!(evidence[0].command.record_id.starts_with("rid1_"));
        records.last_mut().unwrap().links.parent_tool_use_id = Some("unrelated".into());
        assert!(session_evidence(&records, SHA, "local", None).is_empty());
    }

    #[test]
    fn codex_links_direct_and_literal_wrapped_calls_but_not_sha_mentions() {
        for (name, input, kind) in [
            (
                "functions.shell",
                json!({"command":["git", "commit", "-m", "fix"]}).to_string(),
                "function_call",
            ),
            (
                "functions.shell",
                json!({"command":["/bin/bash", "-lc", "git commit -m fix"]}).to_string(),
                "function_call",
            ),
            (
                "functions.exec_command",
                json!({"cmd":"git commit -m fix"}).to_string(),
                "function_call",
            ),
            (
                "functions.exec",
                "text(await tools.exec_command({\"cmd\":\"git commit -m fix\"}));".into(),
                "custom_tool_call",
            ),
        ] {
            let mut records = parse(
                SourceKind::Codex,
                vec![
                    json!({"type":"session_meta","payload":{"id":"s","cwd":"/repo"}}),
                    json!({"type":"response_item","payload":{"type":"message","role":"user","content":[{"type":"input_text","text":"Commit the fix"}]}}),
                    json!({"type":"response_item","payload":{"type":kind,"name":name,"call_id":"c","input":input,"arguments":input}}),
                    json!({"type":"response_item","payload":{"type":if kind == "function_call" { "function_call_output" } else { "custom_tool_call_output" },"call_id":"c","output":json!({"output":"[main abcdef0] fix"}).to_string()}}),
                ],
            );
            let evidence = session_evidence(&records, SHA, "local", None);
            assert_eq!(evidence.len(), 1, "{name}");
            assert_eq!(
                evidence[0].preceding_prompt.as_ref().unwrap().text,
                "Commit the fix"
            );
            let result = records.last_mut().unwrap();
            result.text = "mentioned abcdef0".into();
            result.tool_output = Some(result.text.clone());
            assert!(session_evidence(&records, SHA, "local", None).is_empty());
        }
    }

    #[test]
    fn line_ranges_are_positive_inclusive_and_parse_from_the_right() {
        assert_eq!(parse_target("a:b.rs:2-4").unwrap(), ("a:b.rs", 2, 4));
        assert_eq!(parse_target("a.rs:1").unwrap(), ("a.rs", 1, 1));
        for target in ["a.rs", "a.rs:0", "a.rs:5-2", ":1", "a.rs:1-2-3"] {
            assert!(parse_target(target).is_err());
        }
    }

    #[test]
    fn evidence_previews_are_bounded_without_splitting_unicode() {
        let records = parse(
            SourceKind::Claude,
            vec![
                json!({"type":"user","sessionId":"s","uuid":"u","message":{"content":"é".repeat(MAX_EVIDENCE_CHARS + 1)}}),
            ],
        );
        let preview = EvidenceRecord::bounded(&records[0], &records[0].text);
        assert!(preview.truncated);
        assert_eq!(preview.text.chars().count(), MAX_EVIDENCE_CHARS);
        assert_eq!(preview.record_id, canonical_record_id(&records[0]));
    }

    #[test]
    fn short_sha_must_resolve_in_the_recorded_repository() {
        let temp = tempfile::tempdir().unwrap();
        git(temp.path(), &["init", "-q"]).unwrap();
        git(
            temp.path(),
            &[
                "-c",
                "user.name=Fixture",
                "-c",
                "user.email=fixture@example.com",
                "-c",
                "commit.gpgsign=false",
                "-c",
                "core.hooksPath=.git/no-hooks",
                "commit",
                "--allow-empty",
                "-qm",
                "fixture",
            ],
        )
        .unwrap();
        let sha = git(temp.path(), &["rev-parse", "HEAD"])
            .unwrap()
            .trim()
            .to_string();
        let records = parse(
            SourceKind::Claude,
            vec![
                json!({"type":"assistant","sessionId":"s","uuid":"a","message":{"content":[{"type":"tool_use","id":"c","name":"Bash","input":{"command":"git commit -m fixture"}}]}}),
                json!({"type":"user","sessionId":"s","uuid":"r","message":{"content":[{"type":"tool_result","tool_use_id":"c","content":format!("[main {}] fixture", &sha[..7])}]}}),
            ],
        );
        let mut evidence =
            session_evidence(&records, &sha, "local", temp.path().to_str()).remove(0);
        assert!(evidence.preceding_prompt.is_none());
        assert!(verify_recorded_sha(&mut evidence, &sha));
        assert!(!evidence.ambiguous);
        for command in [
            "git commit -m 'document -C /repo and --git-dir usage'",
            "git commit -m 'explain cd /repo; pushd /repo'",
        ] {
            evidence.command.text = command.into();
            assert!(verify_recorded_sha(&mut evidence, &sha));
            assert!(!evidence.ambiguous, "{command}");
        }
        for command in [
            "pushd /other && git commit -m fixture",
            "builtin cd /other && git commit -m fixture",
            "command cd /other && git commit -m fixture",
            "(cd /other && git commit -m fixture)",
            "git -C /other commit -m fixture",
            "GIT_DIR=/other git commit -m fixture",
        ] {
            assert!(is_commit_command(command), "{command}");
            evidence.ambiguous = false;
            evidence.ambiguity = None;
            evidence.command.text = command.into();
            assert!(verify_recorded_sha(&mut evidence, &sha));
            assert!(evidence.ambiguous, "{command}");
        }
        evidence.command.text = "git commit -m fixture".into();
        // The same prefix in another checkout is not enough: the source repository
        // resolves it to this SHA, not an unrelated target sharing its prefix.
        let mut other_sha = sha.clone();
        other_sha.replace_range(39.., if &sha[39..] == "0" { "1" } else { "0" });
        assert!(!verify_recorded_sha(&mut evidence, &other_sha));
        evidence.machine = "nicbook-atm".into();
        assert!(verify_recorded_sha(&mut evidence, &sha));
        assert!(evidence.ambiguous);
        evidence.recorded_sha = sha.clone();
        assert!(verify_recorded_sha(&mut evidence, &sha));
    }
}
