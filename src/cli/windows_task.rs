//! Windows per-user Task Scheduler management for `memex daemon`.
//!
//! Uses `schtasks.exe` with XML task definitions (`InteractiveToken`, `LeastPrivilege`,
//! user-scoped `<LogonTrigger>`) so standard non-admin users can register, inspect,
//! restart, and remove the background daemon without UAC prompts or a visible console window.

use super::*;
use crate::daemon_runtime::current_executable_identity;

pub(super) const DEFAULT_LABEL: &str = "memex-index";
const MIN_INTERVAL_SECS: u64 = 60;
const MAX_INTERVAL_SECS: u64 = 31 * 86_400;
const MAX_PATH_TYPE_LEN: usize = 260;
const HRESULT_FILE_NOT_FOUND: i32 = 0x8007_0002_u32 as i32;
const HRESULT_PATH_NOT_FOUND: i32 = 0x8007_0003_u32 as i32;
const STOP_TIMEOUT: Duration = Duration::from_secs(15);

#[derive(Debug, Clone)]
pub(super) struct WindowsTaskSpec<'a> {
    pub(super) user_id: &'a str,
    pub(super) start_boundary: &'a str,
    pub(super) conhost_exe: &'a str,
    pub(super) memex_exe: &'a Path,
    pub(super) program_args: &'a [String],
    pub(super) working_dir: Option<&'a Path>,
    pub(super) continuous: bool,
    pub(super) interval_secs: u64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct ParsedWindowsTask {
    pub(super) enabled: bool,
    pub(super) continuous: bool,
    pub(super) command: String,
    pub(super) arguments: String,
    pub(super) memex_exe: Option<String>,
    pub(super) memex_args: Vec<String>,
    pub(super) wrapped_in_conhost: bool,
}

pub(super) fn default_task_xml_path(root: &Path) -> PathBuf {
    root.join("index-service.xml")
}

pub(super) fn task_name(label: &str) -> String {
    format!("\\{label}")
}

pub(super) fn resolve_label(config: &UserConfig, label: Option<String>) -> Result<String> {
    let label = label
        .or_else(|| config.index_service_label.clone())
        .unwrap_or_else(|| DEFAULT_LABEL.to_string());
    validate_windows_task_label(&label)?;
    Ok(label)
}

pub(super) fn validate_windows_task_label(label: &str) -> Result<()> {
    validate_service_label(label)?;
    anyhow::ensure!(
        label.trim() == label,
        "service label cannot start or end with whitespace"
    );
    anyhow::ensure!(
        !label
            .chars()
            .any(|ch| ch.is_control() || matches!(ch, '<' | '>' | ':' | '"' | '|' | '?' | '*')),
        "service label contains characters not allowed in Windows Task Scheduler task names"
    );
    Ok(())
}

pub(super) fn format_task_interval(seconds: u64) -> Result<String> {
    anyhow::ensure!(
        seconds >= MIN_INTERVAL_SECS,
        "Windows Task Scheduler requires an interval of at least {MIN_INTERVAL_SECS} seconds (or use --continuous)"
    );
    anyhow::ensure!(
        seconds <= MAX_INTERVAL_SECS,
        "Windows Task Scheduler supports intervals up to 31 days ({MAX_INTERVAL_SECS} seconds)"
    );

    let days = seconds / 86_400;
    let hours = (seconds % 86_400) / 3600;
    let minutes = (seconds % 3600) / 60;
    let secs = seconds % 60;

    let mut out = String::from("P");
    if days > 0 {
        out.push_str(&format!("{days}D"));
    }
    if hours > 0 || minutes > 0 || secs > 0 {
        out.push('T');
        if hours > 0 {
            out.push_str(&format!("{hours}H"));
        }
        if minutes > 0 {
            out.push_str(&format!("{minutes}M"));
        }
        if secs > 0 {
            out.push_str(&format!("{secs}S"));
        }
    }
    Ok(out)
}

pub(super) fn conhost_path() -> String {
    let root = std::env::var("SYSTEMROOT")
        .or_else(|_| std::env::var("WINDIR"))
        .ok()
        .filter(|value| !value.trim().is_empty())
        .unwrap_or_else(|| r"C:\Windows".to_string());
    let root = root.trim_end_matches(['\\', '/']);
    format!(r"{root}\System32\conhost.exe")
}

/// Quote one argument according to Windows `CommandLineToArgvW` rules.
pub(super) fn quote_windows_arg(arg: &str) -> String {
    if !arg.is_empty()
        && !arg
            .chars()
            .any(|ch| matches!(ch, ' ' | '\t' | '\n' | '\r' | '"'))
    {
        return arg.to_string();
    }

    let mut out = String::with_capacity(arg.len() + 2);
    out.push('"');
    let mut backslashes = 0usize;
    for ch in arg.chars() {
        match ch {
            '\\' => backslashes += 1,
            '"' => {
                for _ in 0..(backslashes * 2 + 1) {
                    out.push('\\');
                }
                out.push('"');
                backslashes = 0;
            }
            _ => {
                for _ in 0..backslashes {
                    out.push('\\');
                }
                backslashes = 0;
                out.push(ch);
            }
        }
    }
    for _ in 0..(backslashes * 2) {
        out.push('\\');
    }
    out.push('"');
    out
}

/// Parse a Windows command-line argument string according to `CommandLineToArgvW` rules.
pub(super) fn split_windows_command_line(input: &str) -> Vec<String> {
    let mut args = Vec::new();
    let mut chars = input.chars().peekable();

    while let Some(&ch) = chars.peek() {
        if matches!(ch, ' ' | '\t' | '\n' | '\r') {
            chars.next();
            continue;
        }

        let mut arg = String::new();
        let mut in_quotes = false;
        while let Some(&ch) = chars.peek() {
            if !in_quotes && matches!(ch, ' ' | '\t' | '\n' | '\r') {
                break;
            }
            match ch {
                '\\' => {
                    let mut backslashes = 0usize;
                    while chars.peek() == Some(&'\\') {
                        chars.next();
                        backslashes += 1;
                    }
                    if chars.peek() == Some(&'"') {
                        for _ in 0..(backslashes / 2) {
                            arg.push('\\');
                        }
                        chars.next();
                        if backslashes % 2 == 1 {
                            arg.push('"');
                        } else {
                            in_quotes = !in_quotes;
                        }
                    } else {
                        for _ in 0..backslashes {
                            arg.push('\\');
                        }
                    }
                }
                '"' => {
                    chars.next();
                    if in_quotes && chars.peek() == Some(&'"') {
                        chars.next();
                        arg.push('"');
                    } else {
                        in_quotes = !in_quotes;
                    }
                }
                _ => {
                    chars.next();
                    arg.push(ch);
                }
            }
        }
        args.push(arg);
    }

    args
}

pub(super) fn build_conhost_arguments(exe: &Path, program_args: &[String]) -> String {
    let exe_str = exe.to_string_lossy();
    std::iter::once("--headless".to_string())
        .chain(std::iter::once(quote_windows_arg(&exe_str)))
        .chain(program_args.iter().map(|arg| quote_windows_arg(arg)))
        .collect::<Vec<_>>()
        .join(" ")
}

pub(super) fn build_windows_task_xml(spec: &WindowsTaskSpec<'_>) -> Result<String> {
    let arguments = build_conhost_arguments(spec.memex_exe, spec.program_args);
    let interval_iso = if spec.continuous {
        "PT1M".to_string()
    } else {
        format_task_interval(spec.interval_secs)?
    };

    let mut out = String::new();
    out.push_str("<?xml version=\"1.0\" encoding=\"UTF-16\"?>\r\n");
    out.push_str(
        "<Task version=\"1.2\" xmlns=\"http://schemas.microsoft.com/windows/2004/02/mit/task\">\r\n",
    );
    out.push_str("  <RegistrationInfo>\r\n");
    out.push_str("    <Description>Memex Index Service</Description>\r\n");
    out.push_str("  </RegistrationInfo>\r\n");
    out.push_str("  <Triggers>\r\n");
    if spec.continuous {
        // Scoped to the current user's SID/account so standard non-admin users can register it.
        out.push_str("    <LogonTrigger>\r\n");
        out.push_str("      <Enabled>true</Enabled>\r\n");
        out.push_str(&format!(
            "      <UserId>{}</UserId>\r\n",
            xml_escape(spec.user_id)
        ));
        out.push_str("    </LogonTrigger>\r\n");
    }
    // In continuous mode this 1-minute trigger acts as a crash-recovery backstop paired with
    // MultipleInstancesPolicy=IgnoreNew (no-op while the daemon is running, restarts it if it
    // exits). In interval mode it drives periodic execution on the configured interval.
    out.push_str("    <TimeTrigger>\r\n");
    out.push_str("      <Enabled>true</Enabled>\r\n");
    out.push_str(&format!(
        "      <StartBoundary>{}</StartBoundary>\r\n",
        xml_escape(spec.start_boundary)
    ));
    out.push_str("      <Repetition>\r\n");
    out.push_str(&format!("        <Interval>{interval_iso}</Interval>\r\n"));
    out.push_str("        <StopAtDurationEnd>false</StopAtDurationEnd>\r\n");
    out.push_str("      </Repetition>\r\n");
    out.push_str("    </TimeTrigger>\r\n");
    out.push_str("  </Triggers>\r\n");
    out.push_str("  <Principals>\r\n");
    out.push_str("    <Principal id=\"Author\">\r\n");
    out.push_str(&format!(
        "      <UserId>{}</UserId>\r\n",
        xml_escape(spec.user_id)
    ));
    out.push_str("      <LogonType>InteractiveToken</LogonType>\r\n");
    out.push_str("      <RunLevel>LeastPrivilege</RunLevel>\r\n");
    out.push_str("    </Principal>\r\n");
    out.push_str("  </Principals>\r\n");
    out.push_str("  <Settings>\r\n");
    out.push_str("    <MultipleInstancesPolicy>IgnoreNew</MultipleInstancesPolicy>\r\n");
    out.push_str("    <DisallowStartIfOnBatteries>false</DisallowStartIfOnBatteries>\r\n");
    out.push_str("    <StopIfGoingOnBatteries>false</StopIfGoingOnBatteries>\r\n");
    out.push_str("    <AllowHardTerminate>true</AllowHardTerminate>\r\n");
    out.push_str("    <StartWhenAvailable>true</StartWhenAvailable>\r\n");
    out.push_str("    <RunOnlyIfNetworkAvailable>false</RunOnlyIfNetworkAvailable>\r\n");
    out.push_str("    <AllowStartOnDemand>true</AllowStartOnDemand>\r\n");
    out.push_str("    <Enabled>true</Enabled>\r\n");
    out.push_str("    <Hidden>true</Hidden>\r\n");
    out.push_str("    <RunOnlyIfIdle>false</RunOnlyIfIdle>\r\n");
    out.push_str("    <WakeToRun>false</WakeToRun>\r\n");
    out.push_str("    <ExecutionTimeLimit>PT0S</ExecutionTimeLimit>\r\n");
    if spec.continuous {
        out.push_str("    <RestartOnFailure>\r\n");
        out.push_str("      <Interval>PT1M</Interval>\r\n");
        out.push_str("      <Count>255</Count>\r\n");
        out.push_str("    </RestartOnFailure>\r\n");
    }
    out.push_str("  </Settings>\r\n");
    out.push_str("  <Actions Context=\"Author\">\r\n");
    out.push_str("    <Exec>\r\n");
    out.push_str(&format!(
        "      <Command>{}</Command>\r\n",
        xml_escape(spec.conhost_exe)
    ));
    out.push_str(&format!(
        "      <Arguments>{}</Arguments>\r\n",
        xml_escape(&arguments)
    ));
    if let Some(dir) = spec.working_dir {
        let dir_str = dir.to_string_lossy();
        if !dir_str.is_empty() && dir_str.chars().count() <= MAX_PATH_TYPE_LEN {
            out.push_str(&format!(
                "      <WorkingDirectory>{}</WorkingDirectory>\r\n",
                xml_escape(&dir_str)
            ));
        }
    }
    out.push_str("    </Exec>\r\n");
    out.push_str("  </Actions>\r\n");
    out.push_str("</Task>\r\n");
    Ok(out)
}

pub(super) fn encode_utf16le_bom(text: &str) -> Vec<u8> {
    let mut bytes = Vec::with_capacity(2 + text.len() * 2);
    bytes.extend_from_slice(&[0xFF, 0xFE]);
    for unit in text.encode_utf16() {
        bytes.extend_from_slice(&unit.to_le_bytes());
    }
    bytes
}

pub(super) fn decode_task_xml_bytes(bytes: &[u8]) -> String {
    if let Some(rest) = bytes.strip_prefix(&[0xFF, 0xFE]) {
        let units: Vec<u16> = rest
            .as_chunks::<2>()
            .0
            .iter()
            .copied()
            .map(u16::from_le_bytes)
            .collect();
        return String::from_utf16_lossy(&units);
    }
    if let Some(rest) = bytes.strip_prefix(&[0xFE, 0xFF]) {
        let units: Vec<u16> = rest
            .as_chunks::<2>()
            .0
            .iter()
            .copied()
            .map(u16::from_be_bytes)
            .collect();
        return String::from_utf16_lossy(&units);
    }
    if bytes.len() >= 4 && bytes.len().is_multiple_of(2) && bytes[0] == b'<' && bytes[1] == 0 {
        let units: Vec<u16> = bytes
            .as_chunks::<2>()
            .0
            .iter()
            .copied()
            .map(u16::from_le_bytes)
            .collect();
        return String::from_utf16_lossy(&units);
    }
    let text = String::from_utf8_lossy(bytes);
    text.strip_prefix('\u{FEFF}').unwrap_or(&text).to_string()
}

pub(super) fn xml_unescape(input: &str) -> String {
    let mut out = String::with_capacity(input.len());
    let mut rest = input;
    while let Some(pos) = rest.find('&') {
        out.push_str(&rest[..pos]);
        let after = &rest[pos + 1..];
        if let Some(end) = after.find(';') {
            let entity = &after[..end];
            let decoded = match entity {
                "amp" => Some('&'),
                "lt" => Some('<'),
                "gt" => Some('>'),
                "quot" => Some('"'),
                "apos" => Some('\''),
                _ if entity.starts_with("#x") || entity.starts_with("#X") => {
                    u32::from_str_radix(&entity[2..], 16)
                        .ok()
                        .and_then(char::from_u32)
                }
                _ if entity.starts_with('#') => {
                    entity[1..].parse::<u32>().ok().and_then(char::from_u32)
                }
                _ => None,
            };
            if let Some(ch) = decoded {
                out.push(ch);
                rest = &after[end + 1..];
                continue;
            }
        }
        out.push('&');
        rest = after;
    }
    out.push_str(rest);
    out
}

fn find_xml_tag_span(xml: &str, tag: &str) -> Option<(usize, usize)> {
    let open_prefix = format!("<{tag}");
    let close_tag = format!("</{tag}>");
    let mut search_start = 0;
    while let Some(rel) = xml[search_start..].find(&open_prefix) {
        let tag_start = search_start + rel;
        let after_name = tag_start + open_prefix.len();
        let next = xml[after_name..].chars().next()?;
        if next == '>' || next.is_whitespace() || next == '/' {
            let open_end = after_name + xml[after_name..].find('>')?;
            if xml[..open_end].ends_with('/') {
                search_start = open_end + 1;
                continue;
            }
            let content_start = open_end + 1;
            let content_end = content_start + xml[content_start..].find(&close_tag)?;
            return Some((content_start, content_end));
        }
        search_start = after_name;
    }
    None
}

fn extract_xml_tag<'a>(xml: &'a str, tag: &str) -> Option<&'a str> {
    let (start, end) = find_xml_tag_span(xml, tag)?;
    Some(&xml[start..end])
}

fn is_conhost_command(command: &str) -> bool {
    let base = command
        .rsplit(['\\', '/'])
        .next()
        .unwrap_or(command)
        .trim_matches('"');
    base.eq_ignore_ascii_case("conhost.exe") || base.eq_ignore_ascii_case("conhost")
}

fn is_memex_executable(exe: &str) -> bool {
    let base = exe
        .rsplit(['\\', '/'])
        .next()
        .unwrap_or(exe)
        .trim_matches('"');
    base.eq_ignore_ascii_case("memex.exe") || base.eq_ignore_ascii_case("memex")
}

pub(super) fn parse_task_xml(xml: &str) -> Result<ParsedWindowsTask> {
    let enabled = extract_xml_tag(xml, "Settings")
        .and_then(|settings| extract_xml_tag(settings, "Enabled"))
        .map(|value| !value.trim().eq_ignore_ascii_case("false"))
        .unwrap_or(true);

    let exec = extract_xml_tag(xml, "Actions")
        .and_then(|actions| extract_xml_tag(actions, "Exec"))
        .context("Task Scheduler XML is missing Actions/Exec")?;
    let command = xml_unescape(
        extract_xml_tag(exec, "Command")
            .context("Task Scheduler XML is missing Exec/Command")?
            .trim(),
    );
    let arguments = extract_xml_tag(exec, "Arguments")
        .map(|raw| xml_unescape(raw.trim()))
        .unwrap_or_default();

    let parsed_args = split_windows_command_line(&arguments);
    let (wrapped_in_conhost, memex_exe, memex_args) = if is_conhost_command(&command)
        && parsed_args.len() >= 2
        && parsed_args[0].eq_ignore_ascii_case("--headless")
    {
        (
            true,
            Some(parsed_args[1].clone()),
            parsed_args[2..].to_vec(),
        )
    } else {
        (false, Some(command.clone()), parsed_args)
    };

    let continuous = xml.contains("<LogonTrigger")
        || memex_args
            .iter()
            .any(|arg| arg == "--watch" || arg == "--watch-mode");

    Ok(ParsedWindowsTask {
        enabled,
        continuous,
        command,
        arguments,
        memex_exe,
        memex_args,
        wrapped_in_conhost,
    })
}

pub(super) fn replace_task_xml_executable(xml: &str, new_exe: &Path) -> Result<String> {
    let parsed = parse_task_xml(xml)?;
    let existing = parsed
        .memex_exe
        .as_deref()
        .context("Task Scheduler definition has no daemon executable")?;
    anyhow::ensure!(
        is_memex_executable(existing),
        "service executable is not a mutable Memex installation"
    );

    let (actions_start, actions_end) =
        find_xml_tag_span(xml, "Actions").context("Task Scheduler XML is missing Actions")?;
    let actions = &xml[actions_start..actions_end];
    let (exec_rel_start, exec_rel_end) =
        find_xml_tag_span(actions, "Exec").context("Task Scheduler XML is missing Exec")?;
    let exec_start = actions_start + exec_rel_start;
    let exec_end = actions_start + exec_rel_end;
    let exec = &xml[exec_start..exec_end];

    let updated = if parsed.wrapped_in_conhost {
        let (args_rel_start, args_rel_end) = find_xml_tag_span(exec, "Arguments")
            .context("Task Scheduler XML is missing Exec/Arguments")?;
        let args_start = exec_start + args_rel_start;
        let args_end = exec_start + args_rel_end;
        let new_args = xml_escape(&build_conhost_arguments(new_exe, &parsed.memex_args));
        format!("{}{}{}", &xml[..args_start], new_args, &xml[args_end..])
    } else {
        let (cmd_rel_start, cmd_rel_end) = find_xml_tag_span(exec, "Command")
            .context("Task Scheduler XML is missing Exec/Command")?;
        let cmd_start = exec_start + cmd_rel_start;
        let cmd_end = exec_start + cmd_rel_end;
        let new_cmd = xml_escape(&new_exe.to_string_lossy());
        format!("{}{}{}", &xml[..cmd_start], new_cmd, &xml[cmd_end..])
    };

    Ok(normalize_utf16_xml_declaration(updated))
}

fn normalize_utf16_xml_declaration(xml: String) -> String {
    let trimmed = xml.trim_start_matches('\u{FEFF}');
    if let Some(after_decl) = trimmed.strip_prefix("<?xml")
        && let Some(end) = after_decl.find("?>")
    {
        return format!(
            "<?xml version=\"1.0\" encoding=\"UTF-16\"?>{}",
            &after_decl[end + 2..]
        );
    }
    format!("<?xml version=\"1.0\" encoding=\"UTF-16\"?>\r\n{trimmed}")
}

pub(super) fn parse_whoami_user_sid(output: &str) -> Option<String> {
    let line = output
        .lines()
        .map(str::trim)
        .find(|line| !line.is_empty())?;
    let sid_field = line
        .rsplit_once("\",\"")
        .map(|(_, sid)| sid)
        .or_else(|| line.rsplit_once(',').map(|(_, sid)| sid))?;
    let sid = sid_field.trim().trim_matches('"').trim();
    if sid.starts_with("S-")
        && sid.len() > 2
        && sid[2..].chars().all(|ch| ch.is_ascii_digit() || ch == '-')
    {
        Some(sid.to_string())
    } else {
        None
    }
}

pub(super) fn parse_schtasks_csv_status(output: &str) -> Option<String> {
    let line = output
        .lines()
        .map(str::trim)
        .find(|line| !line.is_empty())?;
    let fields = split_csv_line(line);
    fields
        .get(2)
        .map(|status| status.trim().to_string())
        .filter(|status| !status.is_empty())
}

fn split_csv_line(line: &str) -> Vec<String> {
    let mut fields = Vec::new();
    let mut current = String::new();
    let mut in_quotes = false;
    let mut chars = line.chars().peekable();
    while let Some(ch) = chars.next() {
        match ch {
            '"' => {
                if in_quotes && chars.peek() == Some(&'"') {
                    chars.next();
                    current.push('"');
                } else {
                    in_quotes = !in_quotes;
                }
            }
            ',' if !in_quotes => {
                fields.push(std::mem::take(&mut current));
            }
            _ => current.push(ch),
        }
    }
    fields.push(current);
    fields
}

fn current_user_id() -> Result<String> {
    if let Ok(output) = std::process::Command::new("whoami")
        .args(["/user", "/fo", "csv", "/nh"])
        .output()
        && output.status.success()
    {
        let stdout = String::from_utf8_lossy(&output.stdout);
        if let Some(sid) = parse_whoami_user_sid(&stdout) {
            return Ok(sid);
        }
    }

    let username = std::env::var("USERNAME")
        .ok()
        .filter(|value| !value.trim().is_empty())
        .context("unable to determine current Windows user for Task Scheduler registration")?;
    let domain = std::env::var("USERDOMAIN")
        .ok()
        .filter(|value| !value.trim().is_empty());
    Ok(match domain {
        Some(domain) => format!("{domain}\\{username}"),
        None => username,
    })
}

fn local_start_boundary() -> String {
    chrono::Local::now().format("%Y-%m-%dT%H:%M:%S").to_string()
}

fn is_task_not_found(output: &std::process::Output) -> bool {
    if matches!(
        output.status.code(),
        Some(HRESULT_FILE_NOT_FOUND | HRESULT_PATH_NOT_FOUND)
    ) {
        return true;
    }
    let message = format_command_output(output).to_lowercase();
    message.contains("cannot find the file specified")
        || message.contains("cannot find the path specified")
        || message.contains("does not exist")
}

fn query_task_xml(task: &str) -> Result<Option<String>> {
    let output = std::process::Command::new("schtasks")
        .args(["/Query", "/TN", task, "/XML", "/HRESULT"])
        .output()
        .context("failed to run schtasks /Query")?;
    if output.status.success() {
        return Ok(Some(decode_task_xml_bytes(&output.stdout)));
    }
    if is_task_not_found(&output) {
        return Ok(None);
    }
    Err(anyhow!(
        "schtasks /Query failed: {}",
        format_command_output(&output)
    ))
}

fn query_task_is_running(task: &str) -> bool {
    let Ok(output) = std::process::Command::new("schtasks")
        .args(["/Query", "/TN", task, "/FO", "CSV", "/NH"])
        .output()
    else {
        return false;
    };
    if !output.status.success() {
        return false;
    }
    let stdout = String::from_utf8_lossy(&output.stdout);
    parse_schtasks_csv_status(&stdout).is_some_and(|status| status.eq_ignore_ascii_case("running"))
}

fn write_task_xml_file(path: &Path, xml: &str) -> Result<()> {
    let parent = path
        .parent()
        .context("Task Scheduler XML definition has no parent directory")?;
    std::fs::create_dir_all(parent)?;
    let bytes = encode_utf16le_bom(xml);
    let mut staged = tempfile::NamedTempFile::new_in(parent)?;
    use std::io::Write;
    staged.write_all(&bytes)?;
    staged.flush()?;
    staged.persist(path).map_err(|error| error.error)?;
    Ok(())
}

fn stop_running_daemon(paths: &Paths, task: &str, timeout: Duration) -> Result<()> {
    if let Some(info) = crate::daemon_runtime::read(paths)? {
        crate::daemon_runtime::request_stop(paths, &info.instance_id)?;
        let deadline = Instant::now() + timeout;
        while crate::daemon_runtime::read(paths)?.is_some() && Instant::now() < deadline {
            std::thread::sleep(Duration::from_millis(100));
        }
    }

    // End the Task Scheduler task as well so interval runs and conhost wrappers stop.
    let _ = std::process::Command::new("schtasks")
        .args(["/End", "/TN", task, "/HRESULT"])
        .output();

    if crate::daemon_runtime::read(paths)?.is_some() {
        let deadline = Instant::now() + Duration::from_secs(2);
        while crate::daemon_runtime::read(paths)?.is_some() && Instant::now() < deadline {
            std::thread::sleep(Duration::from_millis(100));
        }
    }

    anyhow::ensure!(
        crate::daemon_runtime::read(paths)?.is_none(),
        "existing Memex daemon did not stop within {} seconds; stop it and retry",
        timeout.as_secs()
    );
    Ok(())
}

fn run_schtasks(args: &[&str], operation: &str) -> Result<()> {
    let output = std::process::Command::new("schtasks")
        .args(args)
        .output()
        .with_context(|| format!("failed to run {operation}"))?;
    anyhow::ensure!(
        output.status.success(),
        "{operation} failed: {}",
        format_command_output(&output)
    );
    Ok(())
}

#[allow(clippy::too_many_arguments)]
pub(super) fn enable(
    config: &UserConfig,
    paths: &Paths,
    label: Option<String>,
    continuous: bool,
    interval: u64,
    exe: &Path,
    program_args: &[String],
) -> Result<()> {
    let label = resolve_label(config, label)?;
    let task = task_name(&label);
    let xml_path = default_task_xml_path(&paths.root);

    let user_id = current_user_id()?;
    let start_boundary = local_start_boundary();
    let conhost = conhost_path();
    let xml = build_windows_task_xml(&WindowsTaskSpec {
        user_id: &user_id,
        start_boundary: &start_boundary,
        conhost_exe: &conhost,
        memex_exe: exe,
        program_args,
        working_dir: Some(&paths.root),
        continuous,
        interval_secs: interval,
    })?;

    stop_running_daemon(paths, &task, STOP_TIMEOUT)?;

    write_task_xml_file(&xml_path, &xml)?;
    println!("wrote Task Scheduler definition: {}", xml_path.display());

    let xml_arg = xml_path.to_string_lossy();
    run_schtasks(
        &["/Create", "/TN", &task, "/XML", &xml_arg, "/F", "/HRESULT"],
        "schtasks /Create",
    )?;
    run_schtasks(&["/Run", "/TN", &task, "/HRESULT"], "schtasks /Run")?;
    println!("enabled Task Scheduler task: {label}");
    Ok(())
}

pub(super) fn disable(config: &UserConfig, paths: &Paths, label: Option<String>) -> Result<()> {
    let label = resolve_label(config, label)?;
    let task = task_name(&label);
    let xml_path = default_task_xml_path(&paths.root);

    stop_running_daemon(paths, &task, STOP_TIMEOUT)?;

    if query_task_xml(&task)?.is_some() {
        run_schtasks(
            &["/Delete", "/TN", &task, "/F", "/HRESULT"],
            "schtasks /Delete",
        )?;
    } else {
        println!("no Task Scheduler task found: {label}");
    }

    if xml_path.exists() {
        std::fs::remove_file(&xml_path)?;
    }

    println!("disabled Task Scheduler task: {label}");
    Ok(())
}

pub(super) fn status(config: &UserConfig, paths: &Paths, label: Option<String>) -> Result<()> {
    let label = resolve_label(config, label)?;
    let task = task_name(&label);
    let xml_path = default_task_xml_path(&paths.root);

    let Some(xml) = query_task_xml(&task)? else {
        println!("Memex daemon: stopped");
        println!("label: {label}");
        println!("definition: {}", xml_path.display());
        return Ok(());
    };

    let parsed = parse_task_xml(&xml)?;
    let state = if !parsed.enabled {
        "disabled"
    } else if crate::daemon_runtime::read(paths)?.is_some() || query_task_is_running(&task) {
        "running"
    } else {
        "ready"
    };

    println!("Memex daemon: {state}");
    println!("label: {label}");
    println!(
        "mode: {}",
        if parsed.continuous {
            "continuous"
        } else {
            "interval"
        }
    );
    let args_output = parsed.memex_args.join("\n");
    print_service_web_ui_status(&args_output);
    print_service_mcp_status(&args_output);
    println!("task: {task}");
    println!("definition: {}", xml_path.display());
    Ok(())
}

pub(super) fn reconcile(config: &UserConfig, paths: &Paths) -> Result<()> {
    let label = resolve_label(config, None)?;
    let task = task_name(&label);
    let xml_path = default_task_xml_path(&paths.root);

    let Some(xml) = query_task_xml(&task)? else {
        println!("daemon: no Memex-owned registration; unchanged");
        return Ok(());
    };

    let parsed = parse_task_xml(&xml)?;
    if !parsed.enabled {
        println!("daemon: disabled; unchanged");
        return Ok(());
    }
    if parsed.continuous
        && crate::daemon_runtime::read(paths)?.is_none()
        && !query_task_is_running(&task)
    {
        println!("daemon: stopped; unchanged");
        return Ok(());
    }

    let exe = daemon_upgrade::service_executable()?;
    let updated = replace_task_xml_executable(&xml, &exe)?;
    let normalized_original = normalize_utf16_xml_declaration(xml);

    if updated == normalized_original
        && parsed.continuous
        && let Some(info) = crate::daemon_runtime::read(paths)?
        && info.executable_id == current_executable_identity()?
    {
        if info.ready {
            println!("daemon: already running installed build");
        } else {
            daemon_upgrade::wait_ready(paths, Duration::from_secs(30))?;
        }
        return Ok(());
    }

    stop_running_daemon(paths, &task, STOP_TIMEOUT)?;
    write_task_xml_file(&xml_path, &updated)?;
    let xml_arg = xml_path.to_string_lossy();
    run_schtasks(
        &["/Create", "/TN", &task, "/XML", &xml_arg, "/F", "/HRESULT"],
        "schtasks /Create",
    )?;

    if parsed.continuous {
        run_schtasks(&["/Run", "/TN", &task, "/HRESULT"], "schtasks /Run")?;
        daemon_upgrade::wait_ready(paths, Duration::from_secs(30))?;
    } else {
        println!("daemon: interval registration updated; next invocation uses installed binary");
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    #[cfg(unix)]
    use crate::test_support::{EnvVarGuard, env_lock};
    use tempfile::TempDir;

    #[test]
    fn task_interval_formats_valid_iso8601_durations_and_rejects_out_of_range() {
        assert!(format_task_interval(0).is_err());
        assert!(format_task_interval(59).is_err());
        assert_eq!(format_task_interval(60).unwrap(), "PT1M");
        assert_eq!(format_task_interval(90).unwrap(), "PT1M30S");
        assert_eq!(format_task_interval(3600).unwrap(), "PT1H");
        assert_eq!(format_task_interval(5400).unwrap(), "PT1H30M");
        assert_eq!(format_task_interval(86_400).unwrap(), "P1D");
        assert_eq!(format_task_interval(90_061).unwrap(), "P1DT1H1M1S");
        assert_eq!(format_task_interval(MAX_INTERVAL_SECS).unwrap(), "P31D");
        assert!(format_task_interval(MAX_INTERVAL_SECS + 1).is_err());
    }

    #[test]
    fn windows_command_line_quoting_round_trips_spaces_quotes_and_backslashes() {
        let cases = [
            vec![
                r"C:\Program Files\Memex\memex.exe",
                "index",
                "--watch",
                "--root",
                r"C:\Users\Alice Smith\.memex\",
                "--exclude",
                r#"~/My "Work" & Stuff/**"#,
                "",
            ],
            vec![
                r"C:\Tools\memex.exe",
                "index",
                "--web-ui",
                "--web-listen",
                "127.0.0.1:6363",
                "--mcp",
                "--mcp-listen",
                "127.0.0.1:5363",
            ],
        ];
        for case in cases {
            let joined = case
                .iter()
                .map(|arg| quote_windows_arg(arg))
                .collect::<Vec<_>>()
                .join(" ");
            let reparsed = split_windows_command_line(&joined);
            let expected: Vec<String> = case.into_iter().map(str::to_string).collect();
            assert_eq!(reparsed, expected, "command line: {joined}");
        }
    }

    #[test]
    fn continuous_task_xml_uses_user_logon_trigger_hidden_conhost_and_restart_policies() {
        let args = vec![
            "index".to_string(),
            "--mcp".to_string(),
            "--mcp-listen".to_string(),
            "127.0.0.1:5363".to_string(),
            "--watch".to_string(),
            "--watch-interval".to_string(),
            "600".to_string(),
            "--web-ui".to_string(),
            "--web-listen".to_string(),
            "127.0.0.1:6363".to_string(),
            "--root".to_string(),
            r"C:\Users\Alice Smith\.memex".to_string(),
        ];
        let xml = build_windows_task_xml(&WindowsTaskSpec {
            user_id: "S-1-5-21-100-200-300-1001",
            start_boundary: "2026-12-28T07:30:00",
            conhost_exe: r"C:\Windows\System32\conhost.exe",
            memex_exe: Path::new(r"C:\Program Files\Memex\memex.exe"),
            program_args: &args,
            working_dir: Some(Path::new(r"C:\Users\Alice Smith\.memex")),
            continuous: true,
            interval_secs: 3600,
        })
        .unwrap();

        assert!(xml.contains("<LogonTrigger>"));
        assert!(xml.contains("<UserId>S-1-5-21-100-200-300-1001</UserId>"));
        assert!(xml.contains("<LogonType>InteractiveToken</LogonType>"));
        assert!(xml.contains("<RunLevel>LeastPrivilege</RunLevel>"));
        assert!(xml.contains("<MultipleInstancesPolicy>IgnoreNew</MultipleInstancesPolicy>"));
        assert!(xml.contains("<DisallowStartIfOnBatteries>false</DisallowStartIfOnBatteries>"));
        assert!(xml.contains("<StopIfGoingOnBatteries>false</StopIfGoingOnBatteries>"));
        assert!(xml.contains("<Hidden>true</Hidden>"));
        assert!(xml.contains("<ExecutionTimeLimit>PT0S</ExecutionTimeLimit>"));
        assert!(xml.contains("<RestartOnFailure>"));
        assert!(xml.contains("<Count>255</Count>"));
        assert!(xml.contains("<Command>C:\\Windows\\System32\\conhost.exe</Command>"));

        let encoded = encode_utf16le_bom(&xml);
        assert_eq!(&encoded[..2], &[0xFF, 0xFE]);
        let decoded = decode_task_xml_bytes(&encoded);
        assert_eq!(decoded, xml);

        let parsed = parse_task_xml(&decoded).unwrap();
        assert!(parsed.enabled);
        assert!(parsed.continuous);
        assert!(parsed.wrapped_in_conhost);
        assert_eq!(
            parsed.memex_exe.as_deref(),
            Some(r"C:\Program Files\Memex\memex.exe")
        );
        assert_eq!(parsed.memex_args, args);

        let args_lines = parsed.memex_args.join("\n");
        assert!(service_output_has_arg(&args_lines, "--web-ui"));
        assert_eq!(
            service_output_arg_value(&args_lines, "--web-listen"),
            Some("127.0.0.1:6363")
        );
        assert!(service_output_has_arg(&args_lines, "--mcp"));
        assert_eq!(
            service_output_arg_value(&args_lines, "--mcp-listen"),
            Some("127.0.0.1:5363")
        );
    }

    #[test]
    fn interval_task_xml_schedules_repetition_without_logon_or_overlap() {
        let args = vec!["index".to_string(), "--no-codex".to_string()];
        let xml = build_windows_task_xml(&WindowsTaskSpec {
            user_id: "S-1-5-21-100-200-300-1001",
            start_boundary: "2026-12-28T07:30:00",
            conhost_exe: r"C:\Windows\System32\conhost.exe",
            memex_exe: Path::new(r"C:\Users\alice\.cargo\bin\memex.exe"),
            program_args: &args,
            working_dir: Some(Path::new(r"C:\Users\alice\.memex")),
            continuous: false,
            interval_secs: 3600,
        })
        .unwrap();

        assert!(!xml.contains("<LogonTrigger>"));
        assert!(!xml.contains("<RestartOnFailure>"));
        assert!(xml.contains("<Interval>PT1H</Interval>"));
        assert!(xml.contains("<MultipleInstancesPolicy>IgnoreNew</MultipleInstancesPolicy>"));
        assert!(xml.contains("<Hidden>true</Hidden>"));

        let parsed = parse_task_xml(&xml).unwrap();
        assert!(parsed.enabled);
        assert!(!parsed.continuous);
        assert_eq!(parsed.memex_args, args);
    }

    #[test]
    fn reconcile_executable_replacement_preserves_arguments_and_rejects_foreign_tasks() {
        let args = vec![
            "index".to_string(),
            "--root".to_string(),
            r"C:\Data\My & Root".to_string(),
            "--watch".to_string(),
        ];
        let xml = build_windows_task_xml(&WindowsTaskSpec {
            user_id: "S-1-5-21-1-2-3-1000",
            start_boundary: "2026-12-28T07:30:00",
            conhost_exe: r"C:\Windows\System32\conhost.exe",
            memex_exe: Path::new(r"C:\Old\memex.exe"),
            program_args: &args,
            working_dir: None,
            continuous: true,
            interval_secs: 3600,
        })
        .unwrap();

        let updated =
            replace_task_xml_executable(&xml, Path::new(r"C:\Program Files\Memex\memex.exe"))
                .unwrap();
        let parsed = parse_task_xml(&updated).unwrap();
        assert!(parsed.wrapped_in_conhost);
        assert_eq!(
            parsed.memex_exe.as_deref(),
            Some(r"C:\Program Files\Memex\memex.exe")
        );
        assert_eq!(parsed.memex_args, args);
        assert!(parsed.continuous);

        let foreign = xml.replace(r"C:\Old\memex.exe", r"C:\Other\tool.exe");
        assert!(replace_task_xml_executable(&foreign, Path::new(r"C:\New\memex.exe")).is_err());
    }

    #[test]
    fn whoami_and_csv_parsers_handle_quoted_fields() {
        assert_eq!(
            parse_whoami_user_sid("\"DESKTOP-1\\Alice\",\"S-1-5-21-111-222-333-1001\"\r\n")
                .as_deref(),
            Some("S-1-5-21-111-222-333-1001")
        );
        assert_eq!(
            parse_whoami_user_sid("\"AzureAD\\Doe, Alice\",\"S-1-12-1-444-555-666-777\"\r\n")
                .as_deref(),
            Some("S-1-12-1-444-555-666-777")
        );
        assert_eq!(parse_whoami_user_sid("not a sid"), None);

        assert_eq!(
            parse_schtasks_csv_status("\"\\memex-index\",\"12/28/2026 8:00:00 AM\",\"Ready\"\r\n")
                .as_deref(),
            Some("Ready")
        );
        assert_eq!(
            parse_schtasks_csv_status("\"\\memex-index\",\"N/A\",\"Running\"\r\n").as_deref(),
            Some("Running")
        );
    }

    #[test]
    fn label_validation_rejects_windows_forbidden_characters() {
        assert!(validate_windows_task_label("memex-index").is_ok());
        assert!(validate_windows_task_label("com.memex.index").is_ok());
        assert!(validate_windows_task_label("").is_err());
        assert!(validate_windows_task_label(" memex-index").is_err());
        assert!(validate_windows_task_label("memex:index").is_err());
        assert!(validate_windows_task_label("memex*index").is_err());
        assert!(validate_windows_task_label("dir\\memex").is_err());
        assert!(validate_windows_task_label("dir/memex").is_err());
    }

    #[test]
    fn disabled_settings_element_is_distinct_from_trigger_enabled() {
        let xml = build_windows_task_xml(&WindowsTaskSpec {
            user_id: "S-1-5-21-1-2-3-1000",
            start_boundary: "2026-12-28T07:30:00",
            conhost_exe: r"C:\Windows\System32\conhost.exe",
            memex_exe: Path::new(r"C:\memex.exe"),
            program_args: &["index".to_string()],
            working_dir: None,
            continuous: false,
            interval_secs: 600,
        })
        .unwrap();
        let disabled = xml.replacen(
            "<AllowStartOnDemand>true</AllowStartOnDemand>\r\n    <Enabled>true</Enabled>",
            "<AllowStartOnDemand>true</AllowStartOnDemand>\r\n    <Enabled>false</Enabled>",
            1,
        );
        assert!(!parse_task_xml(&disabled).unwrap().enabled);
    }

    #[test]
    #[cfg(unix)]
    fn windows_task_lifecycle_invokes_schtasks_and_stops_running_daemon() {
        use std::os::unix::fs::PermissionsExt;

        let _guard = env_lock();
        let temp = TempDir::new().unwrap();
        let bin_dir = temp.path().join("bin");
        let root_dir = temp.path().join("root");
        let log_path = temp.path().join("schtasks.log");
        let task_store = temp.path().join("registered.xml");
        std::fs::create_dir_all(&bin_dir).unwrap();
        std::fs::create_dir_all(&root_dir).unwrap();

        let whoami = bin_dir.join("whoami");
        std::fs::write(
            &whoami,
            "#!/bin/sh\nprintf '\"PC\\\\alice\",\"S-1-5-21-1-2-3-1001\"\\r\\n'\n",
        )
        .unwrap();
        std::fs::set_permissions(&whoami, std::fs::Permissions::from_mode(0o755)).unwrap();

        let schtasks = bin_dir.join("schtasks");
        std::fs::write(
            &schtasks,
            r#"#!/bin/sh
printf '%s\n' "$*" >> "$MEMEX_TEST_SCHTASKS_LOG"
case "$1" in
  /Create)
    while [ $# -gt 0 ]; do
      if [ "$1" = "/XML" ]; then
        cp "$2" "$MEMEX_TEST_TASK_XML"
        break
      fi
      shift
    done
    exit 0
    ;;
  /Query)
    if [ ! -f "$MEMEX_TEST_TASK_XML" ]; then
      printf 'ERROR: The system cannot find the file specified.\n' >&2
      exit 1
    fi
    for arg in "$@"; do
      if [ "$arg" = "/XML" ]; then
        cat "$MEMEX_TEST_TASK_XML"
        exit 0
      fi
    done
    printf '"\memex-index","N/A","Ready"\r\n'
    exit 0
    ;;
  /Run|/End)
    exit 0
    ;;
  /Delete)
    rm -f "$MEMEX_TEST_TASK_XML"
    exit 0
    ;;
  *)
    exit 1
    ;;
esac
"#,
        )
        .unwrap();
        std::fs::set_permissions(&schtasks, std::fs::Permissions::from_mode(0o755)).unwrap();

        let test_path = format!("{}:/usr/bin:/bin", bin_dir.display());
        let _env = EnvVarGuard::set_os(&[
            ("PATH", Some(std::ffi::OsStr::new(&test_path))),
            ("MEMEX_TEST_SCHTASKS_LOG", Some(log_path.as_os_str())),
            ("MEMEX_TEST_TASK_XML", Some(task_store.as_os_str())),
        ]);

        let paths = Paths::new(Some(root_dir.clone())).unwrap();
        let config = UserConfig::default();

        enable(
            &config,
            &paths,
            None,
            true,
            3600,
            Path::new(r"C:\Program Files\Memex\memex.exe"),
            &[
                "index".to_string(),
                "--watch".to_string(),
                "--watch-interval".to_string(),
                "600".to_string(),
            ],
        )
        .unwrap();
        assert!(default_task_xml_path(&paths.root).exists());
        assert!(task_store.exists());

        status(&config, &paths, None).unwrap();

        // Simulate a live continuous daemon holding the runtime lock that honors stop_requested().
        let paths_for_thread = paths.clone();
        let started = std::sync::Arc::new(std::sync::Barrier::new(2));
        let started_bg = std::sync::Arc::clone(&started);
        let handle = std::thread::spawn(move || {
            let runtime = crate::daemon_runtime::DaemonRuntime::start(&paths_for_thread).unwrap();
            started_bg.wait();
            while !runtime.stop_requested() {
                std::thread::sleep(Duration::from_millis(20));
            }
        });
        started.wait();

        // Restarting into interval mode must stop the live continuous daemon first and update the task.
        enable(
            &config,
            &paths,
            None,
            false,
            900,
            Path::new(r"C:\Program Files\Memex\memex.exe"),
            &["index".to_string(), "--no-codex".to_string()],
        )
        .unwrap();
        handle.join().unwrap();
        let registered = decode_task_xml_bytes(&std::fs::read(&task_store).unwrap());
        let parsed = parse_task_xml(&registered).unwrap();
        assert!(!parsed.continuous);
        assert!(registered.contains("<Interval>PT15M</Interval>"));

        status(&config, &paths, None).unwrap();

        disable(&config, &paths, None).unwrap();
        assert!(!default_task_xml_path(&paths.root).exists());
        assert!(!task_store.exists());

        let commands = std::fs::read_to_string(&log_path).unwrap();
        assert!(commands.contains("/Create /TN \\memex-index /XML"));
        assert!(commands.contains("/Run /TN \\memex-index /HRESULT"));
        assert!(commands.contains("/End /TN \\memex-index /HRESULT"));
        assert!(commands.contains("/Delete /TN \\memex-index /F /HRESULT"));
    }

    #[test]
    #[cfg(windows)]
    fn windows_task_xml_round_trips_with_real_schtasks() {
        struct TaskGuard(String);
        impl Drop for TaskGuard {
            fn drop(&mut self) {
                let _ = std::process::Command::new("schtasks")
                    .args(["/Delete", "/TN", &self.0, "/F", "/HRESULT"])
                    .output();
            }
        }

        let temp = TempDir::new().unwrap();
        let label = format!(
            "memex-test-{}-{}",
            std::process::id(),
            chrono::Utc::now().timestamp_millis()
        );
        let task = task_name(&label);
        let _guard = TaskGuard(task.clone());

        let user_id = current_user_id().unwrap();
        let start_boundary = local_start_boundary();
        let conhost = conhost_path();
        let exe = daemon_upgrade::strip_windows_verbatim_prefix(std::env::current_exe().unwrap());
        let xml_path = default_task_xml_path(temp.path());
        let xml_arg = xml_path.to_string_lossy().to_string();

        for (continuous, args) in [
            (
                true,
                vec![
                    "index".to_string(),
                    "--watch".to_string(),
                    "--watch-interval".to_string(),
                    "600".to_string(),
                ],
            ),
            (false, vec!["index".to_string(), "--no-codex".to_string()]),
        ] {
            let xml = build_windows_task_xml(&WindowsTaskSpec {
                user_id: &user_id,
                start_boundary: &start_boundary,
                conhost_exe: &conhost,
                memex_exe: &exe,
                program_args: &args,
                working_dir: Some(temp.path()),
                continuous,
                interval_secs: 3600,
            })
            .unwrap();
            write_task_xml_file(&xml_path, &xml).unwrap();
            run_schtasks(
                &["/Create", "/TN", &task, "/XML", &xml_arg, "/F", "/HRESULT"],
                "schtasks /Create",
            )
            .unwrap();

            let exported = query_task_xml(&task).unwrap().expect("registered task XML");
            let parsed = parse_task_xml(&exported).unwrap();
            assert!(parsed.enabled);
            assert_eq!(parsed.continuous, continuous);
            assert!(parsed.wrapped_in_conhost);
            assert_eq!(parsed.memex_args, args);
        }

        run_schtasks(
            &["/Delete", "/TN", &task, "/F", "/HRESULT"],
            "schtasks /Delete",
        )
        .unwrap();
        assert!(query_task_xml(&task).unwrap().is_none());
    }
}
