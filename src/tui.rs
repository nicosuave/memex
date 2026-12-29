use crate::analytics::{AnalyticsStore, ProjectGrouping, SessionRow, analytics_path};
use crate::ansi::strip_ansi;
use crate::config::{Paths, UserConfig};
use crate::index::{QueryOptions, SearchIndex};
use crate::ingest::{IngestOptions, ingest_if_stale};
use crate::lease::{INGEST_LEASE_TIMEOUT, IngestLease, LeaseAttempt};
use crate::machine::{
    LOCAL_MACHINE_ID, LocatedRecord, LocatedSession, SearchMode, SearchSpec, SessionActivitySpec,
    SessionListSpec, UsageSpec, federated_session_activity, federated_sessions_or_recent,
    federated_usage_activity, machine_by_id, remote_shell_command, session_context,
    session_records,
};
use crate::resume::{find_in_path, resume_template, shell_quote};
use crate::types::{Record, SourceFilter, SourceKind};
use crate::usage::{CostMode, UsageQuery, scan_usage_activity};
use anyhow::Result;
use chrono::SecondsFormat;
use crossterm::event::{
    DisableMouseCapture, EnableMouseCapture, Event, KeyCode, KeyEvent, KeyModifiers, MouseButton,
    MouseEvent, MouseEventKind,
};
use crossterm::{execute, terminal};
use ratatui::Terminal;
use ratatui::backend::CrosstermBackend;
use ratatui::layout::{Alignment, Constraint, Direction, Layout, Rect};
use ratatui::style::{Color, Modifier, Style};
use ratatui::text::{Line, Span};
use ratatui::widgets::{Block, Clear, List, ListItem, ListState, Paragraph, Wrap};
use serde::Deserialize;
use std::borrow::Cow;
use std::collections::{HashMap, HashSet};
#[cfg(not(unix))]
use std::io::Stdout;
use std::io::Write;
use std::path::PathBuf;
use std::time::{Duration, Instant};
use tui_markdown::{AlertKind, Options as MarkdownOptions, StyleSheet, from_str_with_options};

#[cfg(unix)]
use std::ffi::CString;
#[cfg(unix)]
use std::fs::OpenOptions;

type TuiBackend = CrosstermBackend<TuiWriter>;
type TuiTerminal = Terminal<TuiBackend>;

#[cfg(unix)]
type TuiWriter = std::fs::File;
#[cfg(not(unix))]
type TuiWriter = Stdout;

enum IndexUpdate {
    Started,
    Skipped,
    Done { added: usize, embedded: usize },
    Error(String),
}

enum SearchUpdate {
    Results {
        request_id: u64,
        sessions: Vec<SessionSummary>,
        failures: MachineFailures,
    },
    Projects {
        request_id: u64,
        projects: Vec<String>,
        source: SourceChoice,
    },
    Timeline {
        request_id: u64,
        rows: Vec<ProjectTimelineRow>,
        source: SourceChoice,
        range: TimelineRange,
        grouping: ProjectDisplayMode,
        query: String,
        kind: crate::analytics::SessionKindFilter,
    },
    SearchError {
        request_id: u64,
        message: String,
    },
    ProjectsError {
        request_id: u64,
        message: String,
    },
    TimelineError {
        request_id: u64,
        message: String,
    },
    DetailResults {
        request_id: u64,
        lines: Vec<PreviewLine>,
    },
    DetailError {
        request_id: u64,
        message: String,
    },
    HomeActivity {
        request_id: u64,
        points: Vec<HomeChartPoint>,
        partial: bool,
    },
    HomeActivityError {
        request_id: u64,
        message: String,
    },
    HomeTokenActivity {
        request_id: u64,
        points: Vec<HomeChartPoint>,
        partial: bool,
    },
    HomeTokenActivityError {
        request_id: u64,
        message: String,
    },
    HomeFilters {
        request_id: u64,
        sources: Vec<SourceChoice>,
        projects: Vec<String>,
    },
}

type MachineFailures = Vec<(String, String)>;
type SearchRequestResult = Result<(Vec<SessionSummary>, MachineFailures)>;

#[derive(Clone, Debug)]
struct DetailRequest {
    request_id: u64,
    session: SessionSummary,
    mode: PreviewMode,
    query: String,
    show_tools: bool,
}

#[derive(Clone, Debug)]
struct SearchRequest {
    request_id: u64,
    query: String,
    project: String,
    machines: Vec<String>,
    source: SourceChoice,
    since: Option<u64>,
    grouping: ProjectGrouping,
    kind: crate::analytics::SessionKindFilter,
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
enum LoadState {
    #[default]
    Idle,
    Loading,
    Loaded,
    Empty,
    Error(String),
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
enum IndexState {
    #[default]
    Idle,
    Loading,
    Complete,
    Error(String),
}

const RESULT_LIMIT: usize = 200;
const DETAIL_TAIL_LINES: usize = 10;
const MAX_MESSAGE_CHARS: usize = 4000;
const PREVIEW_LINE_MAX_CHARS: usize = 320;
const CONTEXT_AROUND_MATCH: usize = 1;
const RECENT_SESSIONS_LIMIT: usize = 200;
const RECENT_RECORDS_MULTIPLIER: usize = 50;
const HOME_COLUMN_MIN_WIDTH: u16 = 64;
const HOME_COLUMN_MAX_WIDTH: u16 = 112;
const HOME_DROPDOWN_MAX_ROWS: u16 = 8;
// Braille cells fill bottom-up in four dot rows, giving the chart a dotted
// texture at 4x the vertical resolution of the character grid.
const HOME_BRAILLE: [char; 5] = [' ', '⣀', '⣤', '⣶', '⣿'];
const SPINNER_TICK: Duration = Duration::from_millis(80);
const HOME_SEARCH_DEBOUNCE: Duration = Duration::from_millis(100);
const SPINNER_FRAMES: &[char] = &['⠋', '⠙', '⠹', '⠸', '⠼', '⠴', '⠦', '⠧', '⠇', '⠏'];

const OUTER_PAD_X: u16 = 0;
const OUTER_PAD_Y: u16 = 0;
const PANEL_PAD_X: u16 = 2;
const PANEL_SPLIT_PAD_X: u16 = 1;
const PANEL_PAD_Y: u16 = 1;
const PANEL_TITLE_HEIGHT: u16 = 1;
const QUERY_BAR_HEIGHT: u16 = 1;
const FOOTER_HEIGHT: u16 = 1;
const PROJECT_PANEL_HEIGHT: u16 = 6;
const SPLIT_GAP: u16 = 1;

const COLOR_BASE: Color = Color::Reset;
const COLOR_PANEL: Color = Color::Reset;
const COLOR_PANEL_ALT: Color = Color::Reset;
const COLOR_TEXT: Color = Color::Reset;
const COLOR_MUTED: Color = Color::Rgb(140, 140, 140);
const COLOR_ACCENT: Color = Color::Rgb(198, 150, 115);
const COLOR_SELECTION_BG: Color = Color::Rgb(214, 160, 120);
const COLOR_SELECTION_FG: Color = Color::Rgb(20, 20, 20);
const COLOR_DIVIDER: Color = Color::Rgb(36, 36, 36);

#[derive(Clone, Copy, Debug)]
enum Focus {
    Query,
    Project,
    List,
    Preview,
    Find,
}

impl Focus {
    fn next(self) -> Self {
        match self {
            Focus::Query => Focus::Project,
            Focus::Project => Focus::List,
            Focus::List => Focus::Preview,
            Focus::Preview => Focus::Find,
            Focus::Find => Focus::Query,
        }
    }

    fn prev(self) -> Self {
        match self {
            Focus::Query => Focus::Find,
            Focus::Project => Focus::Query,
            Focus::List => Focus::Project,
            Focus::Preview => Focus::List,
            Focus::Find => Focus::Preview,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq)]
enum PreviewMode {
    Matches,
    History,
}

#[derive(Clone, Copy, Debug, PartialEq)]
enum LayoutMode {
    Home,
    Split,
    List,
    Timeline,
    Detail,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum HomeChartMode {
    Sessions,
    Tokens,
}

impl HomeChartMode {
    fn toggle(self) -> Self {
        match self {
            HomeChartMode::Sessions => HomeChartMode::Tokens,
            HomeChartMode::Tokens => HomeChartMode::Sessions,
        }
    }

    fn label(self) -> &'static str {
        match self {
            HomeChartMode::Sessions => "sessions",
            HomeChartMode::Tokens => "tokens",
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct HomeChartPoint {
    source: SourceKind,
    timestamp_ms: u64,
    value: u64,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum TimelineRange {
    Day,
    Week,
    Month,
    All,
}

impl TimelineRange {
    const ALL: [Self; 4] = [Self::Day, Self::Week, Self::Month, Self::All];

    fn next(self) -> Self {
        match self {
            TimelineRange::Day => TimelineRange::Week,
            TimelineRange::Week => TimelineRange::Month,
            TimelineRange::Month => TimelineRange::All,
            TimelineRange::All => TimelineRange::Day,
        }
    }

    fn prev(self) -> Self {
        match self {
            TimelineRange::Day => TimelineRange::All,
            TimelineRange::Week => TimelineRange::Day,
            TimelineRange::Month => TimelineRange::Week,
            TimelineRange::All => TimelineRange::Month,
        }
    }

    fn label(self) -> &'static str {
        match self {
            TimelineRange::Day => "last 24h",
            TimelineRange::Week => "last 7d",
            TimelineRange::Month => "last 30d",
            TimelineRange::All => "all history",
        }
    }

    fn short_label(self) -> &'static str {
        match self {
            TimelineRange::Day => "24h",
            TimelineRange::Week => "7d",
            TimelineRange::Month => "30d",
            TimelineRange::All => "all",
        }
    }

    fn since_ms(self, now_ms: u64) -> Option<u64> {
        let day = 24 * 60 * 60 * 1000;
        match self {
            TimelineRange::Day => Some(now_ms.saturating_sub(day)),
            TimelineRange::Week => Some(now_ms.saturating_sub(7 * day)),
            TimelineRange::Month => Some(now_ms.saturating_sub(30 * day)),
            TimelineRange::All => None,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum TimelineDensityMode {
    Compact,
    Tall,
}

impl TimelineDensityMode {
    fn toggle(self) -> Self {
        match self {
            TimelineDensityMode::Compact => TimelineDensityMode::Tall,
            TimelineDensityMode::Tall => TimelineDensityMode::Compact,
        }
    }

    fn label(self) -> &'static str {
        match self {
            TimelineDensityMode::Compact => "1-row",
            TimelineDensityMode::Tall => "2-row",
        }
    }

    fn row_height(self) -> u16 {
        match self {
            TimelineDensityMode::Compact => 1,
            TimelineDensityMode::Tall => 2,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum ProjectDisplayMode {
    Flat,
    NestedWorktrees,
}

impl ProjectDisplayMode {
    fn toggle(self) -> Self {
        match self {
            ProjectDisplayMode::Flat => ProjectDisplayMode::NestedWorktrees,
            ProjectDisplayMode::NestedWorktrees => ProjectDisplayMode::Flat,
        }
    }

    fn label(self) -> &'static str {
        match self {
            ProjectDisplayMode::Flat => "flat",
            ProjectDisplayMode::NestedWorktrees => "repo",
        }
    }

    fn grouping(self) -> ProjectGrouping {
        match self {
            ProjectDisplayMode::Flat => ProjectGrouping::Flat,
            ProjectDisplayMode::NestedWorktrees => ProjectGrouping::Repository,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq)]
enum HomeDropdown {
    None,
    Range,
    Machine,
    Source,
    Kind,
    Project,
}

#[derive(Clone, Copy, Debug, PartialEq)]
enum SourceChoice {
    All,
    Claude,
    Codex,
    Opencode,
    Cursor,
    Pi,
    Omp,
    OpenClaw,
    Copilot,
    Grok,
    Hermes,
    Jcode,
    Muse,
    Antigravity,
    Bob,
    Zcode,
    Kiro,
    Kilocode,
    Kimi,
    Goose,
    Chatgpt,
    ClaudeAi,
}

impl SourceChoice {
    fn cycle(self) -> Self {
        match self {
            SourceChoice::All => SourceChoice::Claude,
            SourceChoice::Claude => SourceChoice::Codex,
            SourceChoice::Codex => SourceChoice::Opencode,
            SourceChoice::Opencode => SourceChoice::Cursor,
            SourceChoice::Cursor => SourceChoice::Pi,
            SourceChoice::Pi => SourceChoice::Omp,
            SourceChoice::Omp => SourceChoice::OpenClaw,
            SourceChoice::OpenClaw => SourceChoice::Copilot,
            SourceChoice::Copilot => SourceChoice::Grok,
            SourceChoice::Grok => SourceChoice::Hermes,
            SourceChoice::Hermes => SourceChoice::Jcode,
            SourceChoice::Jcode => SourceChoice::Muse,
            SourceChoice::Muse => SourceChoice::Antigravity,
            SourceChoice::Antigravity => SourceChoice::Bob,
            SourceChoice::Bob => SourceChoice::Zcode,
            SourceChoice::Zcode => SourceChoice::Kiro,
            SourceChoice::Kiro => SourceChoice::Kilocode,
            SourceChoice::Kilocode => SourceChoice::Kimi,
            SourceChoice::Kimi => SourceChoice::Goose,
            SourceChoice::Goose => SourceChoice::Chatgpt,
            SourceChoice::Chatgpt => SourceChoice::ClaudeAi,
            SourceChoice::ClaudeAi => SourceChoice::All,
        }
    }

    fn as_filter(self) -> Option<SourceFilter> {
        match self {
            SourceChoice::All => None,
            SourceChoice::Claude => Some(SourceFilter::Claude),
            SourceChoice::Codex => Some(SourceFilter::Codex),
            SourceChoice::Opencode => Some(SourceFilter::Opencode),
            SourceChoice::Cursor => Some(SourceFilter::Cursor),
            SourceChoice::Pi => Some(SourceFilter::Pi),
            SourceChoice::Omp => Some(SourceFilter::Omp),
            SourceChoice::OpenClaw => Some(SourceFilter::OpenClaw),
            SourceChoice::Copilot => Some(SourceFilter::Copilot),
            SourceChoice::Grok => Some(SourceFilter::Grok),
            SourceChoice::Hermes => Some(SourceFilter::Hermes),
            SourceChoice::Jcode => Some(SourceFilter::Jcode),
            SourceChoice::Muse => Some(SourceFilter::Muse),
            SourceChoice::Antigravity => Some(SourceFilter::Antigravity),
            SourceChoice::Bob => Some(SourceFilter::Bob),
            SourceChoice::Zcode => Some(SourceFilter::Zcode),
            SourceChoice::Kiro => Some(SourceFilter::Kiro),
            SourceChoice::Kilocode => Some(SourceFilter::Kilocode),
            SourceChoice::Kimi => Some(SourceFilter::Kimi),
            SourceChoice::Goose => Some(SourceFilter::Goose),
            SourceChoice::Chatgpt => Some(SourceFilter::Chatgpt),
            SourceChoice::ClaudeAi => Some(SourceFilter::ClaudeAi),
        }
    }

    fn label(self) -> &'static str {
        match self {
            SourceChoice::All => "all",
            SourceChoice::Claude => "claude",
            SourceChoice::Codex => "codex",
            SourceChoice::Opencode => "opencode",
            SourceChoice::Cursor => "cursor",
            SourceChoice::Pi => "pi",
            SourceChoice::Omp => "omp",
            SourceChoice::OpenClaw => "openclaw",
            SourceChoice::Copilot => "copilot",
            SourceChoice::Grok => "grok",
            SourceChoice::Hermes => "hermes",
            SourceChoice::Jcode => "jcode",
            SourceChoice::Muse => "muse",
            SourceChoice::Antigravity => "antigravity",
            SourceChoice::Bob => "bob",
            SourceChoice::Zcode => "zcode",
            SourceChoice::Kiro => "kiro",
            SourceChoice::Kilocode => "kilocode",
            SourceChoice::Kimi => "kimi",
            SourceChoice::Goose => "goose",
            SourceChoice::Chatgpt => "chatgpt",
            SourceChoice::ClaudeAi => "claude-ai",
        }
    }

    fn from_source(source: SourceKind) -> Self {
        match source {
            SourceKind::Claude => SourceChoice::Claude,
            SourceKind::Codex => SourceChoice::Codex,
            SourceKind::Opencode => SourceChoice::Opencode,
            SourceKind::Cursor => SourceChoice::Cursor,
            SourceKind::Pi => SourceChoice::Pi,
            SourceKind::Omp => SourceChoice::Omp,
            SourceKind::OpenClaw => SourceChoice::OpenClaw,
            SourceKind::Copilot => SourceChoice::Copilot,
            SourceKind::Grok => SourceChoice::Grok,
            SourceKind::Hermes => SourceChoice::Hermes,
            SourceKind::Jcode => SourceChoice::Jcode,
            SourceKind::Muse => SourceChoice::Muse,
            SourceKind::Antigravity => SourceChoice::Antigravity,
            SourceKind::Bob => SourceChoice::Bob,
            SourceKind::Zcode => SourceChoice::Zcode,
            SourceKind::Kiro => SourceChoice::Kiro,
            SourceKind::Kilocode => SourceChoice::Kilocode,
            SourceKind::Kimi => SourceChoice::Kimi,
            SourceKind::Goose => SourceChoice::Goose,
            SourceKind::Chatgpt => SourceChoice::Chatgpt,
            SourceKind::ClaudeAi => SourceChoice::ClaudeAi,
        }
    }
}

#[derive(Clone, Debug)]
struct SessionSummary {
    best_record_id: Option<String>,
    /// Child session the best hit came from when search rolled it up to this
    /// session; `best_record_id` then names a record of that child.
    matched_in: Option<MatchedChild>,
    best_record_source: Option<SourceKind>,
    machine: String,
    session_id: String,
    project: String,
    source: SourceKind,
    last_ts: u64,
    hit_count: usize,
    top_score: f32,
    title: String,
    snippet: String,
    source_path: String,
    source_dir: String,
    label: Option<String>,
    conversation_kind: Option<String>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct MatchedChild {
    session_id: String,
    kind: String,
}

#[derive(Clone, Debug)]
struct ProjectTimelineRow {
    project: String,
    session_count: usize,
    last_ts: u64,
    session_ts: Vec<u64>,
    session_events: Vec<(SourceKind, u64)>,
}

struct AppChannels {
    index_tx: std::sync::mpsc::Sender<IndexUpdate>,
    index_rx: std::sync::mpsc::Receiver<IndexUpdate>,
    search_tx: std::sync::mpsc::Sender<SearchUpdate>,
    search_rx: std::sync::mpsc::Receiver<SearchUpdate>,
    search_request_tx: std::sync::mpsc::Sender<SearchRequest>,
    detail_tx: std::sync::mpsc::Sender<DetailRequest>,
}

struct App {
    paths: Paths,
    config: UserConfig,
    index: SearchIndex,
    focus: Focus,
    query: String,
    render_matcher_query: Option<String>,
    render_matchers: Vec<regex::Regex>,
    project: String,
    machine: String,
    home_machines: Vec<String>,
    source: SourceChoice,
    session_kind: crate::analytics::SessionKindFilter,
    all_projects: Vec<String>,
    project_options: Vec<String>,
    project_selected: usize,
    project_source: SourceChoice,
    project_state: LoadState,
    active_project_request: u64,
    results: Vec<SessionSummary>,
    sessions_state: LoadState,
    timeline_drill_down_range: Option<TimelineRange>,
    active_search_request: u64,
    pending_home_search: Option<Instant>,
    selected: ListState,
    layout_mode: LayoutMode,
    detail_return_mode: LayoutMode,
    project_display: ProjectDisplayMode,
    timeline_range: TimelineRange,
    timeline_density: TimelineDensityMode,
    timeline_rows: Vec<ProjectTimelineRow>,
    timeline_scroll: usize,
    timeline_selected: usize,
    timeline_loaded: Option<(
        SourceChoice,
        TimelineRange,
        ProjectDisplayMode,
        String,
        crate::analytics::SessionKindFilter,
    )>,
    timeline_displayed: Option<(
        SourceChoice,
        TimelineRange,
        ProjectDisplayMode,
        String,
        crate::analytics::SessionKindFilter,
    )>,
    timeline_state: LoadState,
    active_timeline_request: u64,
    home_activity: Vec<HomeChartPoint>,
    home_activity_partial: bool,
    home_result_activity: Vec<HomeChartPoint>,
    home_activity_range: TimelineRange,
    home_activity_state: LoadState,
    home_token_activity: Vec<HomeChartPoint>,
    home_token_activity_state: LoadState,
    home_token_activity_partial: bool,
    home_chart_mode: HomeChartMode,
    active_home_activity_request: u64,
    active_home_token_activity_request: u64,
    home_input_area: Rect,
    home_list_area: Rect,
    home_dropdown: HomeDropdown,
    home_dropdown_state: ListState,
    home_dropdown_area: Rect,
    home_range_area: Rect,
    home_machine_area: Rect,
    home_source_area: Rect,
    home_kind_area: Rect,
    home_project_area: Rect,
    home_sources: Vec<SourceChoice>,
    home_projects: Vec<String>,
    active_home_filters_request: u64,
    quick_popup: bool,
    quick_scroll: usize,
    quick_lines: Vec<PreviewLine>,
    quick_rendered_height: usize,
    quick_layout_width: u16,
    quick_line_offsets: Vec<usize>,
    preview_mode: PreviewMode,
    show_tools: bool,
    find_query: String,
    detail_lines: Vec<PreviewLine>,
    detail_rendered_height: usize,
    detail_layout_width: u16,
    detail_line_offsets: Vec<usize>,
    detail_state: LoadState,
    active_detail_request: u64,
    detail_scroll: usize,
    last_detail_session: Option<String>,
    last_detail_query: Option<String>,
    last_detail_mode: PreviewMode,
    last_detail_find: Option<String>,
    status: String,
    last_status_at: Option<Instant>,
    update_message: Option<String>,
    index_state: IndexState,
    next_request_id: u64,
    spinner_frame: usize,
    last_spinner_at: Instant,
    index_rx: std::sync::mpsc::Receiver<IndexUpdate>,
    index_tx: std::sync::mpsc::Sender<IndexUpdate>,
    search_rx: std::sync::mpsc::Receiver<SearchUpdate>,
    search_tx: std::sync::mpsc::Sender<SearchUpdate>,
    search_request_tx: std::sync::mpsc::Sender<SearchRequest>,
    detail_tx: std::sync::mpsc::Sender<DetailRequest>,
    update_rx: Option<std::sync::mpsc::Receiver<String>>,
    querybar_area: Rect,
    body_area: Rect,
    list_area: Rect,
    preview_area: Rect,
    project_area: Option<Rect>,
    left_width: Option<u16>,
    dragging: bool,
    text_selection: Option<TextSelection>,
    rendered: ratatui::buffer::Buffer,
    stdio_redirect: Option<StdIoRedirect>,
}

#[derive(Clone, Debug)]
enum PreviewLine {
    SessionHeader {
        project: String,
        source: String,
        session_id: String,
        kind: Option<String>,
    },
    Meta {
        role: String,
        ts: String,
        highlight: bool,
    },
    Text(String),
    Styled {
        spans: Vec<PreviewSpan>,
        alignment: Option<Alignment>,
    },
    Empty,
}

#[derive(Clone, Debug)]
struct PreviewSpan {
    content: String,
    style: Style,
}

#[derive(Clone, Copy, Debug)]
struct TranscriptMarkdownStyle;

impl StyleSheet for TranscriptMarkdownStyle {
    fn heading(&self, level: u8) -> Style {
        let mut style = Style::default()
            .fg(if level <= 2 { COLOR_ACCENT } else { COLOR_TEXT })
            .add_modifier(Modifier::BOLD);
        if level == 1 {
            style = style.add_modifier(Modifier::UNDERLINED);
        }
        style
    }

    fn code(&self) -> Style {
        Style::default().fg(Color::Rgb(185, 185, 185))
    }

    fn link(&self) -> Style {
        Style::default()
            .fg(COLOR_ACCENT)
            .add_modifier(Modifier::UNDERLINED)
    }

    fn blockquote(&self) -> Style {
        Style::default()
            .fg(COLOR_MUTED)
            .add_modifier(Modifier::ITALIC)
    }

    fn heading_meta(&self) -> Style {
        Style::default().fg(COLOR_MUTED).add_modifier(Modifier::DIM)
    }

    fn metadata_block(&self) -> Style {
        Style::default().fg(COLOR_MUTED)
    }

    fn html(&self) -> Style {
        Style::default().fg(COLOR_MUTED).add_modifier(Modifier::DIM)
    }

    fn alert(&self, _kind: AlertKind) -> Style {
        Style::default().fg(COLOR_ACCENT)
    }

    fn table_header(&self) -> Style {
        Style::default()
            .fg(COLOR_ACCENT)
            .add_modifier(Modifier::BOLD)
    }

    fn table_border(&self) -> Style {
        Style::default().fg(COLOR_DIVIDER)
    }

    fn image_alt(&self) -> Style {
        Style::default()
            .fg(COLOR_MUTED)
            .add_modifier(Modifier::ITALIC)
    }
}

struct Theme {
    base: Style,
    panel: Style,
    panel_alt: Style,
    text: Style,
    text_bold: Style,
    muted: Style,
    accent: Style,
    focus: Style,
    selection: Style,
}

impl Theme {
    fn new() -> Self {
        Self {
            base: Style::default().bg(COLOR_BASE).fg(COLOR_TEXT),
            panel: Style::default().bg(COLOR_PANEL).fg(COLOR_TEXT),
            panel_alt: Style::default().bg(COLOR_PANEL_ALT).fg(COLOR_TEXT),
            text: Style::default().fg(COLOR_TEXT),
            text_bold: Style::default().fg(COLOR_TEXT).add_modifier(Modifier::BOLD),
            muted: Style::default().fg(COLOR_MUTED),
            accent: Style::default().fg(COLOR_ACCENT),
            focus: Style::default()
                .fg(COLOR_ACCENT)
                .add_modifier(Modifier::BOLD),
            selection: Style::default()
                .fg(COLOR_SELECTION_FG)
                .bg(COLOR_SELECTION_BG)
                .add_modifier(Modifier::BOLD),
        }
    }
}

#[cfg(unix)]
struct StdIoRedirect {
    stdout_fd: i32,
    stderr_fd: i32,
    devnull_fd: i32,
    active: bool,
}

#[cfg(unix)]
impl StdIoRedirect {
    fn new() -> Result<Self> {
        let devnull = CString::new("/dev/null").unwrap();
        let devnull_fd = unsafe { libc::open(devnull.as_ptr(), libc::O_WRONLY) };
        if devnull_fd < 0 {
            return Err(anyhow::anyhow!("failed to open /dev/null"));
        }
        let stdout_fd = unsafe { libc::dup(libc::STDOUT_FILENO) };
        if stdout_fd < 0 {
            unsafe { libc::close(devnull_fd) };
            return Err(anyhow::anyhow!("failed to dup stdout"));
        }
        let stderr_fd = unsafe { libc::dup(libc::STDERR_FILENO) };
        if stderr_fd < 0 {
            unsafe {
                libc::close(devnull_fd);
                libc::close(stdout_fd);
            }
            return Err(anyhow::anyhow!("failed to dup stderr"));
        }
        Ok(Self {
            stdout_fd,
            stderr_fd,
            devnull_fd,
            active: false,
        })
    }

    fn enable(&mut self) -> Result<()> {
        if self.active {
            return Ok(());
        }
        let stdout_rc = unsafe { libc::dup2(self.devnull_fd, libc::STDOUT_FILENO) };
        if stdout_rc < 0 {
            return Err(anyhow::anyhow!("failed to redirect stdout"));
        }
        let stderr_rc = unsafe { libc::dup2(self.devnull_fd, libc::STDERR_FILENO) };
        if stderr_rc < 0 {
            return Err(anyhow::anyhow!("failed to redirect stderr"));
        }
        self.active = true;
        Ok(())
    }

    fn disable(&mut self) -> Result<()> {
        if !self.active {
            return Ok(());
        }
        let stdout_rc = unsafe { libc::dup2(self.stdout_fd, libc::STDOUT_FILENO) };
        if stdout_rc < 0 {
            return Err(anyhow::anyhow!("failed to restore stdout"));
        }
        let stderr_rc = unsafe { libc::dup2(self.stderr_fd, libc::STDERR_FILENO) };
        if stderr_rc < 0 {
            return Err(anyhow::anyhow!("failed to restore stderr"));
        }
        self.active = false;
        Ok(())
    }
}

#[cfg(unix)]
impl Drop for StdIoRedirect {
    fn drop(&mut self) {
        let _ = self.disable();
        unsafe {
            libc::close(self.devnull_fd);
            libc::close(self.stdout_fd);
            libc::close(self.stderr_fd);
        }
    }
}

#[cfg(not(unix))]
struct StdIoRedirect;

#[cfg(not(unix))]
impl StdIoRedirect {
    fn new() -> Result<Self> {
        Ok(Self)
    }
    fn enable(&mut self) -> Result<()> {
        Ok(())
    }
    fn disable(&mut self) -> Result<()> {
        Ok(())
    }
}

/// The freshness a TUI refresh runs under. `force` is the user asking for one, which runs as
/// `strict` whatever `index_freshness` says; automatic refreshes follow `index_freshness`.
fn index_refresh_freshness(config: &UserConfig, force: bool) -> Result<crate::ingest::Freshness> {
    if force {
        Ok(crate::ingest::Freshness::Strict)
    } else {
        config.index_freshness()
    }
}

fn open_tui_index(paths: &Paths, auto_index: bool) -> Result<SearchIndex> {
    if SearchIndex::exists(&paths.index) {
        return SearchIndex::open_or_create(&paths.index);
    }
    let _lease = IngestLease::acquire(paths, "TUI index initialization", INGEST_LEASE_TIMEOUT)?;
    if auto_index {
        SearchIndex::open_or_create_for_ingest(&paths.index)
    } else {
        SearchIndex::open_or_create(&paths.index)
    }
}

pub fn run(
    root: Option<PathBuf>,
    update_rx: Option<std::sync::mpsc::Receiver<String>>,
    initial_query: Option<String>,
    initial_project: Option<String>,
) -> Result<()> {
    let paths = Paths::new(root)?;
    let config = UserConfig::load(&paths)?;
    let auto_index = config.index_freshness()? != crate::ingest::Freshness::None;
    if auto_index {
        paths.ensure_dirs()?;
    }
    let index = open_tui_index(&paths, auto_index)?;
    let (index_tx, index_rx) = std::sync::mpsc::channel();
    let (search_tx, search_rx) = std::sync::mpsc::channel();
    let (search_request_tx, search_request_rx) = std::sync::mpsc::channel();
    let (detail_tx, detail_rx) = std::sync::mpsc::channel();
    spawn_search_worker(
        paths.clone(),
        config.clone(),
        index.clone(),
        search_request_rx,
        search_tx.clone(),
    );
    spawn_detail_worker(paths.clone(), config.clone(), detail_rx, search_tx.clone());

    let mut app = App::new(
        paths,
        config,
        index,
        AppChannels {
            index_tx,
            index_rx,
            search_tx,
            search_rx,
            search_request_tx,
            detail_tx,
        },
    );
    app.stdio_redirect = Some(StdIoRedirect::new()?);
    app.update_rx = update_rx;
    // Seed filters before the first search so the TUI opens pre-scoped (the
    // herdr plugin uses this for its palette and "recent here" actions).
    if let Some(query) = initial_query {
        app.query = query;
    }
    if let Some(project) = initial_project {
        app.project = project;
    }
    app.kickoff_index_refresh(false);
    app.kickoff_search();
    app.kickoff_home_activity();
    app.kickoff_home_filters();

    let mut terminal = enter_terminal()?;
    app.suppress_stdio()?;
    let res = run_loop(&mut terminal, &mut app);
    app.restore_stdio()?;
    exit_terminal(&mut terminal)?;
    res
}

impl App {
    fn new(paths: Paths, config: UserConfig, index: SearchIndex, channels: AppChannels) -> Self {
        let mut home_machines = vec![LOCAL_MACHINE_ID.to_string()];
        home_machines.extend(
            config
                .machines
                .iter()
                .filter(|machine| machine.enabled())
                .map(|machine| machine.id.clone()),
        );
        Self {
            paths,
            config,
            index,
            focus: Focus::Query,
            query: String::new(),
            render_matcher_query: None,
            render_matchers: Vec::new(),
            project: String::new(),
            machine: String::new(),
            home_machines,
            home_activity: Vec::new(),
            home_activity_partial: false,
            home_result_activity: Vec::new(),
            home_activity_range: TimelineRange::Month,
            home_activity_state: LoadState::Idle,
            home_token_activity: Vec::new(),
            home_token_activity_state: LoadState::Idle,
            home_token_activity_partial: false,
            home_chart_mode: HomeChartMode::Sessions,
            active_home_activity_request: 0,
            active_home_token_activity_request: 0,
            home_input_area: Rect::default(),
            home_list_area: Rect::default(),
            home_dropdown: HomeDropdown::None,
            home_dropdown_state: ListState::default(),
            home_dropdown_area: Rect::default(),
            home_range_area: Rect::default(),
            home_machine_area: Rect::default(),
            home_source_area: Rect::default(),
            home_kind_area: Rect::default(),
            home_project_area: Rect::default(),
            home_sources: Vec::new(),
            home_projects: Vec::new(),
            active_home_filters_request: 0,
            source: SourceChoice::All,
            session_kind: crate::analytics::SessionKindFilter::Primary,
            all_projects: Vec::new(),
            project_options: Vec::new(),
            project_selected: 0,
            project_source: SourceChoice::All,
            project_state: LoadState::Idle,
            active_project_request: 0,
            results: Vec::new(),
            sessions_state: LoadState::Idle,
            timeline_drill_down_range: None,
            active_search_request: 0,
            pending_home_search: None,
            selected: ListState::default(),
            layout_mode: LayoutMode::Home,
            detail_return_mode: LayoutMode::List,
            project_display: ProjectDisplayMode::NestedWorktrees,
            timeline_range: TimelineRange::All,
            timeline_density: TimelineDensityMode::Compact,
            timeline_rows: Vec::new(),
            timeline_scroll: 0,
            timeline_selected: 0,
            timeline_loaded: None,
            timeline_displayed: None,
            timeline_state: LoadState::Idle,
            active_timeline_request: 0,
            quick_popup: false,
            quick_scroll: 0,
            quick_lines: Vec::new(),
            quick_rendered_height: 0,
            quick_layout_width: 0,
            quick_line_offsets: Vec::new(),
            preview_mode: PreviewMode::Matches,
            show_tools: false,
            find_query: String::new(),
            detail_lines: Vec::new(),
            detail_rendered_height: 0,
            detail_layout_width: 0,
            detail_line_offsets: Vec::new(),
            detail_state: LoadState::Idle,
            active_detail_request: 0,
            detail_scroll: 0,
            last_detail_session: None,
            last_detail_query: None,
            last_detail_mode: PreviewMode::Matches,
            last_detail_find: None,
            status: String::new(),
            last_status_at: None,
            update_message: None,
            index_state: IndexState::Idle,
            next_request_id: 0,
            spinner_frame: 0,
            last_spinner_at: Instant::now(),
            index_tx: channels.index_tx,
            index_rx: channels.index_rx,
            search_tx: channels.search_tx,
            search_rx: channels.search_rx,
            search_request_tx: channels.search_request_tx,
            detail_tx: channels.detail_tx,
            update_rx: None,
            querybar_area: Rect::default(),
            body_area: Rect::default(),
            list_area: Rect::default(),
            preview_area: Rect::default(),
            project_area: None,
            left_width: None,
            dragging: false,
            text_selection: None,
            rendered: ratatui::buffer::Buffer::empty(Rect::default()),
            stdio_redirect: None,
        }
    }

    fn refresh_results(&mut self) {
        self.kickoff_search();
    }

    fn refresh_render_matchers(&mut self) {
        if self.render_matcher_query.as_deref() != Some(self.query.as_str()) {
            self.render_matchers = crate::cli::build_matchers(&self.query).unwrap_or_default();
            self.render_matcher_query = Some(self.query.clone());
        }
    }

    fn home_chart_is_filtered(&self) -> bool {
        !self.query.trim().is_empty()
            || !self.machine.is_empty()
            || self.source != SourceChoice::All
            || !self.project.trim().is_empty()
            || self.session_kind != crate::analytics::SessionKindFilter::All
    }

    fn home_chart_uses_search_results(&self) -> bool {
        !self.query.trim().is_empty() || !split_project_filter(&self.project).1.is_empty()
    }

    fn search_since(&self, now: u64) -> Option<u64> {
        self.timeline_drill_down_range
            .unwrap_or(self.home_activity_range)
            .since_ms(now)
    }

    fn home_chart_activity(&self) -> &[HomeChartPoint] {
        match self.home_chart_mode {
            HomeChartMode::Tokens => &self.home_token_activity,
            HomeChartMode::Sessions if self.home_chart_uses_search_results() => {
                &self.home_result_activity
            }
            HomeChartMode::Sessions => &self.home_activity,
        }
    }

    fn next_request_id(&mut self) -> u64 {
        self.next_request_id = self.next_request_id.wrapping_add(1).max(1);
        self.next_request_id
    }

    fn tick_spinner(&mut self) -> bool {
        if !self.has_active_loading() || self.last_spinner_at.elapsed() < SPINNER_TICK {
            return false;
        }
        self.spinner_frame = (self.spinner_frame + 1) % SPINNER_FRAMES.len();
        self.last_spinner_at = Instant::now();
        true
    }

    fn has_active_loading(&self) -> bool {
        self.index_state == IndexState::Loading
            || self.sessions_state == LoadState::Loading
            || self.project_state == LoadState::Loading
            || self.timeline_state == LoadState::Loading
            || self.detail_state == LoadState::Loading
            || self.home_activity_state == LoadState::Loading
            || (self.home_chart_mode == HomeChartMode::Tokens
                && self.home_token_activity_state == LoadState::Loading)
    }

    fn spinner(&self) -> char {
        SPINNER_FRAMES[self.spinner_frame % SPINNER_FRAMES.len()]
    }

    fn kickoff_index_refresh(&mut self, force: bool) {
        let freshness = index_refresh_freshness(&self.config, force);
        if matches!(freshness, Ok(crate::ingest::Freshness::None))
            || self.index_state == IndexState::Loading
        {
            return;
        }
        self.index_state = IndexState::Loading;
        self.last_spinner_at = Instant::now();
        let paths = self.paths.clone();
        let config = self.config.clone();
        let tx = self.index_tx.clone();
        std::thread::spawn(move || {
            let _ = tx.send(IndexUpdate::Started);
            let result = (|| -> Result<Option<crate::ingest::IngestReport>> {
                let embeddings_default = config.embeddings_default();
                let model_choice = config.resolve_model(None)?;
                let tool_content_limits = config.indexed_tool_content_limits()?;
                let opts = IngestOptions {
                    claude_sources: config.claude_sources(),
                    include_agents: false,
                    include_reasoning: config.include_reasoning_default(),
                    include_codex: true,
                    include_opencode: true,
                    include_cursor: true,
                    include_pi: true,
                    include_omp: true,
                    include_openclaw: true,
                    include_copilot: true,
                    include_grok: true,
                    include_hermes: true,
                    include_jcode: true,
                    include_muse: true,
                    include_antigravity: true,
                    antigravity_paths: config.antigravity_paths.clone(),
                    extra_paths: config.extra_paths.clone(),
                    include_bob: true,
                    include_zcode: true,
                    include_kilocode: true,
                    include_kimi: true,
                    include_goose: true,
                    include_chatgpt: true,
                    include_claude_ai: true,
                    include_kiro: true,
                    exclude_patterns: config.exclude_path_patterns(),
                    embeddings: embeddings_default,
                    backfill_embeddings: false,
                    model: model_choice,
                    embed_runtime: config.resolve_embed_runtime()?,
                    tool_content_limits,
                    embedding_budget: Some(crate::ingest::READ_REFRESH_EMBEDDING_BUDGET),
                    redaction: config.redactor()?,
                };
                let journal = crate::ingest::discovery::start_journal_replay(&paths, &opts);
                journal.wait_until_streaming(crate::ingest::journal::REPLAY_BUDGET);
                let lease = match IngestLease::try_acquire(&paths, "TUI auto-index")? {
                    LeaseAttempt::Acquired(lease) => lease,
                    LeaseAttempt::Busy(_) => return Ok(None),
                };
                let index = match SearchIndex::open_or_create(&paths.index) {
                    Ok(index) if !index.is_writable() => index,
                    _ => SearchIndex::open_or_create_for_continuous_ingest(&paths.index)?,
                };
                ingest_if_stale(&paths, &index, &opts, freshness?, &lease, Some(journal))
            })();
            crate::machine::schedule_after_refresh(&paths, result.is_err());
            match result {
                Ok(Some(report)) => {
                    let _ = tx.send(IndexUpdate::Done {
                        added: report.records_added,
                        embedded: report.records_embedded,
                    });
                }
                Ok(None) => {
                    let _ = tx.send(IndexUpdate::Skipped);
                }
                Err(err) => {
                    let _ = tx.send(IndexUpdate::Error(err.to_string()));
                }
            }
        });
    }

    fn update_detail(&mut self) {
        // The home screen has no preview panel; skip preview work until the
        // user drops into the browse layouts.
        if self.layout_mode == LayoutMode::Home {
            return;
        }
        let Some(idx) = self.selected.selected() else {
            self.clear_detail("no session selected");
            return;
        };
        if idx >= self.results.len() {
            self.clear_detail("no session selected");
            return;
        }
        let session = self.results[idx].clone();
        let query_now = self.query.trim().to_string();
        let session_changed = self
            .last_detail_session
            .as_ref()
            .map(|s| s != &format!("{}:{}", session.machine, session.session_id))
            .unwrap_or(true);
        let query_changed = self
            .last_detail_query
            .as_ref()
            .map(|q| q != &query_now)
            .unwrap_or(true);
        let mode_changed = self.preview_mode != self.last_detail_mode;
        let find_now = self.find_query.trim().to_string();
        let find_changed = self
            .last_detail_find
            .as_ref()
            .map(|f| f != &find_now)
            .unwrap_or(true);
        if !session_changed && !query_changed && !mode_changed && !find_changed {
            return;
        }
        let active_query = if self.find_query.trim().is_empty() {
            query_now.clone()
        } else {
            self.find_query.trim().to_string()
        };
        let request_id = self.next_request_id();
        self.active_detail_request = request_id;
        self.detail_state = LoadState::Loading;
        self.detail_lines.clear();
        self.detail_rendered_height = 0;
        self.detail_layout_width = 0;
        self.detail_line_offsets.clear();
        self.detail_scroll = 0;
        self.last_detail_session = Some(format!("{}:{}", session.machine, session.session_id));
        self.last_detail_query = Some(query_now);
        self.last_detail_mode = self.preview_mode;
        self.last_detail_find = Some(find_now);
        let request = DetailRequest {
            request_id,
            session,
            mode: self.preview_mode,
            query: active_query,
            show_tools: self.show_tools,
        };
        if self.detail_tx.send(request).is_err() {
            self.detail_state = LoadState::Error("preview worker stopped".to_string());
        }
    }

    fn clear_detail(&mut self, message: &str) {
        self.active_detail_request = self.next_request_id();
        self.detail_lines = vec![PreviewLine::Text(message.to_string())];
        self.detail_rendered_height = 0;
        self.detail_layout_width = 0;
        self.detail_line_offsets.clear();
        self.detail_state = LoadState::Empty;
        self.detail_scroll = 0;
        self.last_detail_session = None;
        self.last_detail_query = None;
        self.last_detail_find = None;
    }

    fn kickoff_search(&mut self) {
        let was_pending = self.pending_home_search.take().is_some();
        let refresh_home_tokens =
            self.layout_mode == LayoutMode::Home && self.home_chart_mode == HomeChartMode::Tokens;
        if refresh_home_tokens && !was_pending {
            self.invalidate_home_token_activity();
            self.home_token_activity_state = LoadState::Loading;
        }
        let request_id = self.next_request_id();
        self.active_search_request = request_id;
        self.sessions_state = LoadState::Loading;
        self.last_spinner_at = Instant::now();
        let query = self.query.trim().to_string();
        self.set_status("searching...");
        let request = SearchRequest {
            request_id,
            query,
            project: self.project.trim().to_string(),
            machines: self.selected_machines(),
            source: self.source,
            since: self.search_since(now_ms()),
            grouping: self.project_display.grouping(),
            kind: self.session_kind,
        };
        if self.search_request_tx.send(request).is_err() {
            let message = "search worker stopped".to_string();
            self.sessions_state = LoadState::Error(message.clone());
            if refresh_home_tokens {
                self.home_token_activity_state = LoadState::Error(message);
            }
        } else if refresh_home_tokens && !self.home_chart_uses_search_results() {
            self.kickoff_home_token_activity();
        }
    }

    fn schedule_home_search(&mut self) {
        if self.home_chart_mode == HomeChartMode::Tokens {
            self.invalidate_home_token_activity();
            self.home_token_activity_state = LoadState::Loading;
        }
        self.active_search_request = self.next_request_id();
        self.sessions_state = LoadState::Loading;
        self.pending_home_search = Some(Instant::now() + HOME_SEARCH_DEBOUNCE);
        self.last_spinner_at = Instant::now();
        self.set_status("searching...");
    }

    fn flush_home_search_if_due(&mut self) -> bool {
        if self
            .pending_home_search
            .is_some_and(|at| Instant::now() >= at)
        {
            self.kickoff_search();
            return true;
        }
        false
    }

    fn flush_home_search(&mut self) {
        if self.pending_home_search.is_some() {
            self.kickoff_search();
        }
    }

    fn kickoff_project_load(&mut self) {
        let request_id = self.next_request_id();
        self.active_project_request = request_id;
        self.project_state = LoadState::Loading;
        let source = self.source;
        let paths = self.paths.clone();
        let tx = self.search_tx.clone();
        let grouping = self.project_display.grouping();
        std::thread::spawn(move || {
            let result = collect_projects_from_analytics(&paths, source.as_filter(), grouping)
                .or_else(|_| {
                    let index = SearchIndex::open_or_create(&paths.index)?;
                    collect_projects(&index, source.as_filter())
                });
            match result {
                Ok(projects) => {
                    let _ = tx.send(SearchUpdate::Projects {
                        request_id,
                        projects,
                        source,
                    });
                }
                Err(err) => {
                    let _ = tx.send(SearchUpdate::ProjectsError {
                        request_id,
                        message: err.to_string(),
                    });
                }
            }
        });
    }

    fn kickoff_timeline_load(&mut self) {
        let request_id = self.next_request_id();
        self.active_timeline_request = request_id;
        self.timeline_state = LoadState::Loading;
        let source = self.source;
        let range = self.timeline_range;
        let grouping = self.project_display;
        let query = self.query.trim().to_string();
        let paths = self.paths.clone();
        let tx = self.search_tx.clone();
        let kind = self.session_kind;
        self.timeline_loaded = Some((source, range, grouping, query.clone(), kind));
        self.set_status("loading timeline...");
        std::thread::spawn(move || {
            let result =
                build_project_timeline(&paths, source.as_filter(), range, grouping, &query, kind);
            match result {
                Ok(rows) => {
                    let _ = tx.send(SearchUpdate::Timeline {
                        request_id,
                        rows,
                        source,
                        range,
                        grouping,
                        query,
                        kind,
                    });
                }
                Err(err) => {
                    let _ = tx.send(SearchUpdate::TimelineError {
                        request_id,
                        message: err.to_string(),
                    });
                }
            }
        });
    }

    fn kickoff_home_activity(&mut self) {
        if !self.config.tui_show_chart() {
            return;
        }
        let refresh_tokens = self.home_chart_mode == HomeChartMode::Tokens;
        if !refresh_tokens {
            self.invalidate_home_token_activity();
        }
        let request_id = self.next_request_id();
        self.active_home_activity_request = request_id;
        self.home_activity_state = LoadState::Loading;
        self.home_activity_partial = false;
        let paths = self.paths.clone();
        let config = self.config.clone();
        let machines = self.selected_machines();
        let source = self.source.as_filter();
        let session_kind = self.session_kind;
        let project = split_project_filter(&self.project).0;
        let project_grouping = self.project_display.grouping();
        let tx = self.search_tx.clone();
        let range = self.home_activity_range;
        std::thread::spawn(move || {
            let since_ms = range.since_ms(now_ms());
            let result = if config.machines.is_empty() {
                (|| -> Result<(Vec<HomeChartPoint>, bool)> {
                    let store = AnalyticsStore::open_read_only(analytics_path(&paths.state))?;
                    let rows = store.query_source_timestamps_filtered(
                        source,
                        since_ms,
                        None,
                        project.as_deref(),
                        project_grouping,
                        Some(session_kind),
                    )?;
                    Ok((
                        rows.into_iter()
                            .filter(|(_, timestamp_ms)| *timestamp_ms > 0)
                            .map(|(source, timestamp_ms)| HomeChartPoint {
                                source,
                                timestamp_ms,
                                value: 1,
                            })
                            .collect(),
                        false,
                    ))
                })()
            } else {
                federated_session_activity(
                    &paths,
                    &config,
                    &machines,
                    &SessionActivitySpec {
                        source,
                        project,
                        project_grouping,
                        since_ms,
                        until_ms: None,
                        kind: Some(session_kind),
                    },
                )
                .map(|(points, partial)| {
                    (
                        points
                            .into_iter()
                            .filter_map(|point| {
                                Some(HomeChartPoint {
                                    source: SourceKind::from_label(&point.source)?,
                                    timestamp_ms: point.timestamp_ms,
                                    value: 1,
                                })
                            })
                            .collect(),
                        partial,
                    )
                })
            };
            let _ = match result {
                Ok((points, partial)) => tx.send(SearchUpdate::HomeActivity {
                    request_id,
                    points,
                    partial,
                }),
                Err(error) => tx.send(SearchUpdate::HomeActivityError {
                    request_id,
                    message: error.to_string(),
                }),
            };
        });
        if refresh_tokens && !self.home_chart_uses_search_results() {
            self.kickoff_home_token_activity();
        }
    }

    fn kickoff_home_token_activity(&mut self) {
        if !self.config.token_usage_enabled() && self.config.machines.is_empty() {
            self.invalidate_home_token_activity();
            return;
        }
        let request_id = self.next_request_id();
        self.active_home_token_activity_request = request_id;
        self.home_token_activity.clear();
        self.home_token_activity_state = LoadState::Loading;
        self.home_token_activity_partial = false;
        let tx = self.search_tx.clone();
        let paths = self.paths.clone();
        let config = self.config.clone();
        let machines = self.selected_machines();
        let source = self.source.as_filter();
        let project = split_project_filter(&self.project).0;
        let project_grouping = self.project_display.grouping();
        let session_keys = self
            .home_chart_uses_search_results()
            .then(|| home_token_session_keys(&self.results));
        let local_session_keys = session_keys.as_ref().map(|keys| {
            keys.iter()
                .filter(|(machine, _, _)| machine == LOCAL_MACHINE_ID)
                .map(|(_, source, session_id)| (source.clone(), session_id.clone()))
                .collect()
        });
        let session_kind = self.session_kind;
        let mut query = home_token_usage_query(
            self.source,
            split_project_filter(&self.project)
                .0
                .as_deref()
                .unwrap_or(""),
            self.project_display.grouping(),
            local_session_keys,
            self.home_activity_range,
            now_ms(),
            self.paths.state.join("usage-cache.sqlite3"),
        );
        query.include_reviews = session_kind == crate::analytics::SessionKindFilter::All;
        query.claude_sources = Some(config.claude_sources());
        query.extra_paths = config.extra_paths.clone();
        std::thread::spawn(move || {
            if !config.machines.is_empty() {
                let result = federated_usage_activity(
                    &paths,
                    &config,
                    &machines,
                    &UsageSpec {
                        source,
                        project,
                        project_grouping,
                        session_keys: None,
                        machine_session_keys: session_keys.map(|keys| keys.into_iter().collect()),
                        since_ms: query.since_ms,
                        until_ms: query.until_ms,
                        cost_mode: query.cost_mode,
                        include_events: false,
                        memo_ttl_ms: query.memo_ttl_ms,
                        kind: Some(session_kind),
                    },
                )
                .map(|(events, partial)| {
                    let points = events
                        .into_iter()
                        .filter_map(|event| {
                            let source = SourceKind::from_label(&event.source)?;
                            (event.timestamp_ms > 0 && event.total_tokens > 0).then_some(
                                HomeChartPoint {
                                    source,
                                    timestamp_ms: event.timestamp_ms,
                                    value: event.total_tokens,
                                },
                            )
                        })
                        .collect();
                    (points, partial)
                });
                let _ = match result {
                    Ok((points, partial)) => tx.send(SearchUpdate::HomeTokenActivity {
                        request_id,
                        points,
                        partial,
                    }),
                    Err(error) => tx.send(SearchUpdate::HomeTokenActivityError {
                        request_id,
                        message: error.to_string(),
                    }),
                };
                return;
            }
            // A text search already restricts `session_keys` to the
            // origin-filtered results; with an empty query the usage scan
            // is otherwise unfiltered, so resolve the origin here.
            if query.session_keys.is_none()
                && !matches!(
                    session_kind,
                    crate::analytics::SessionKindFilter::All
                        | crate::analytics::SessionKindFilter::Regular
                )
            {
                match crate::machine::usage_session_keys_for_kind(&paths, session_kind) {
                    Ok(keys) => query.session_keys = Some(keys),
                    Err(error) => {
                        let _ = tx.send(SearchUpdate::HomeTokenActivityError {
                            request_id,
                            message: error.to_string(),
                        });
                        return;
                    }
                }
            }
            let result = scan_usage_activity(&query).map(|(events, partial)| {
                let points = events
                    .into_iter()
                    .filter_map(|event| {
                        let source = SourceKind::from_label(event.source)?;
                        (event.timestamp_ms > 0 && event.total_tokens > 0).then_some(
                            HomeChartPoint {
                                source,
                                timestamp_ms: event.timestamp_ms,
                                value: event.total_tokens,
                            },
                        )
                    })
                    .collect();
                (points, partial)
            });
            let _ = match result {
                Ok((points, partial)) => tx.send(SearchUpdate::HomeTokenActivity {
                    request_id,
                    points,
                    partial,
                }),
                Err(error) => tx.send(SearchUpdate::HomeTokenActivityError {
                    request_id,
                    message: error.to_string(),
                }),
            };
        });
    }

    fn kickoff_home_filters(&mut self) {
        let request_id = self.next_request_id();
        self.active_home_filters_request = request_id;
        let paths = self.paths.clone();
        let tx = self.search_tx.clone();
        let grouping = self.project_display.grouping();
        std::thread::spawn(move || {
            let (sources, projects) = (|| -> Result<(Vec<SourceChoice>, Vec<String>)> {
                let store = AnalyticsStore::open_read_only(analytics_path(&paths.state))?;
                let labels = store.query_source_labels()?;
                let sources = SourceKind::ALL
                    .into_iter()
                    .map(SourceChoice::from_source)
                    .filter(|choice| {
                        labels
                            .iter()
                            .any(|label| source_choice_matches_storage_label(*choice, label))
                    })
                    .collect();
                let rows = store.query_project_timestamps(None, None, grouping)?;
                let mut latest: HashMap<String, u64> = HashMap::new();
                for (project, ts) in rows {
                    if project.is_empty() {
                        continue;
                    }
                    latest
                        .entry(project)
                        .and_modify(|v| *v = (*v).max(ts))
                        .or_insert(ts);
                }
                let mut projects: Vec<(String, u64)> = latest.into_iter().collect();
                projects.sort_by(|a, b| b.1.cmp(&a.1).then_with(|| a.0.cmp(&b.0)));
                let mut projects: Vec<String> = projects.into_iter().map(|(p, _)| p).collect();
                projects.extend(tag_filter_options(&store));
                Ok((sources, projects))
            })()
            .unwrap_or_default();
            let _ = tx.send(SearchUpdate::HomeFilters {
                request_id,
                sources,
                projects,
            });
        });
    }

    fn home_dropdown_options(&self) -> Vec<String> {
        match self.home_dropdown {
            HomeDropdown::Range => TimelineRange::ALL
                .iter()
                .map(|range| range.short_label().to_string())
                .collect(),
            HomeDropdown::Machine => {
                let mut options = vec!["default machines".to_string()];
                options.extend(self.home_machines.iter().cloned());
                options
            }
            HomeDropdown::Source => {
                let mut options = vec!["all".to_string()];
                options.extend(self.home_sources.iter().map(|s| s.label().to_string()));
                options
            }
            HomeDropdown::Kind => vec![
                "all".to_string(),
                "interactive".to_string(),
                "subagent".to_string(),
                "regular".to_string(),
            ],
            HomeDropdown::Project => {
                let mut options = vec!["all projects".to_string()];
                options.extend(self.home_projects.iter().cloned());
                options
            }
            HomeDropdown::None => Vec::new(),
        }
    }

    fn open_home_dropdown(&mut self, kind: HomeDropdown) {
        self.quick_popup = false;
        self.quick_lines.clear();
        self.home_dropdown = kind;
        let current = match kind {
            HomeDropdown::Range => TimelineRange::ALL
                .iter()
                .position(|range| *range == self.home_activity_range)
                .unwrap_or(0),
            HomeDropdown::Machine => self
                .home_machines
                .iter()
                .position(|machine| *machine == self.machine)
                .map(|idx| idx + 1)
                .unwrap_or(0),
            HomeDropdown::Source => self
                .home_sources
                .iter()
                .position(|s| *s == self.source)
                .map(|idx| idx + 1)
                .unwrap_or(0),
            HomeDropdown::Kind => match self.session_kind {
                crate::analytics::SessionKindFilter::All => 0,
                crate::analytics::SessionKindFilter::Regular => 3,
                crate::analytics::SessionKindFilter::Primary => 1,
                crate::analytics::SessionKindFilter::Subagent => 2,
            },
            HomeDropdown::Project => self
                .home_projects
                .iter()
                .position(|p| *p == self.project)
                .map(|idx| idx + 1)
                .unwrap_or(0),
            HomeDropdown::None => 0,
        };
        self.home_dropdown_state = ListState::default();
        self.home_dropdown_state.select(Some(current));
    }

    fn close_home_dropdown(&mut self) {
        self.home_dropdown = HomeDropdown::None;
        self.home_dropdown_state = ListState::default();
    }

    fn move_home_dropdown_selection(&mut self, delta: isize) {
        let len = self.home_dropdown_options().len();
        if len == 0 {
            return;
        }
        let idx = self.home_dropdown_state.selected().unwrap_or(0) as isize + delta;
        let next = idx.clamp(0, (len - 1) as isize) as usize;
        self.home_dropdown_state.select(Some(next));
    }

    fn apply_home_dropdown(&mut self) {
        let Some(idx) = self.home_dropdown_state.selected() else {
            self.close_home_dropdown();
            return;
        };
        let range_selection = self.home_dropdown == HomeDropdown::Range;
        let previous_range = self.home_activity_range;
        let machine_selection = self.home_dropdown == HomeDropdown::Machine;
        let previous_machine = self.machine.clone();
        let source_selection = self.home_dropdown == HomeDropdown::Source;
        let previous_source = self.source;
        let kind_selection = self.home_dropdown == HomeDropdown::Kind;
        let previous_kind = self.session_kind;
        let project_selection = self.home_dropdown == HomeDropdown::Project;
        let previous_project = self.project.clone();
        let refresh_search = match self.home_dropdown {
            HomeDropdown::Range => {
                self.home_activity_range = TimelineRange::ALL
                    .get(idx)
                    .copied()
                    .unwrap_or(TimelineRange::Month);
                true
            }
            HomeDropdown::Machine => {
                self.machine = if idx == 0 {
                    String::new()
                } else {
                    self.home_machines.get(idx - 1).cloned().unwrap_or_default()
                };
                true
            }
            HomeDropdown::Source => {
                self.source = if idx == 0 {
                    SourceChoice::All
                } else {
                    self.home_sources
                        .get(idx - 1)
                        .copied()
                        .unwrap_or(SourceChoice::All)
                };
                true
            }
            HomeDropdown::Kind => {
                self.session_kind = match idx {
                    0 => crate::analytics::SessionKindFilter::All,
                    1 => crate::analytics::SessionKindFilter::Primary,
                    2 => crate::analytics::SessionKindFilter::Subagent,
                    3 => crate::analytics::SessionKindFilter::Regular,
                    _ => crate::analytics::SessionKindFilter::Primary,
                };
                true
            }
            HomeDropdown::Project => {
                self.project = if idx == 0 {
                    String::new()
                } else {
                    self.home_projects.get(idx - 1).cloned().unwrap_or_default()
                };
                true
            }
            HomeDropdown::None => false,
        };
        self.close_home_dropdown();
        let source_changed = source_selection && self.source != previous_source;
        let kind_changed = kind_selection && self.session_kind != previous_kind;
        let project_changed = project_selection && self.project != previous_project;
        let machine_changed = machine_selection && self.machine != previous_machine;
        let range_changed = range_selection && self.home_activity_range != previous_range;
        let token_filter_changed =
            machine_changed || source_changed || project_changed || kind_changed;
        if token_filter_changed {
            self.invalidate_home_token_activity();
        }
        if refresh_search {
            self.kickoff_search();
            if token_filter_changed || range_changed {
                self.kickoff_home_activity();
            }
        } else if range_changed {
            self.kickoff_home_activity();
        }
    }

    fn selected_machines(&self) -> Vec<String> {
        if self.machine.is_empty() {
            Vec::new()
        } else {
            vec![self.machine.clone()]
        }
    }

    fn enter_browse(&mut self) {
        self.layout_mode = LayoutMode::Split;
        self.focus = Focus::List;
        if self.selected.selected().is_none() && !self.results.is_empty() {
            self.selected.select(Some(0));
        }
        self.last_detail_session = None;
        self.update_detail();
    }

    fn go_home(&mut self) {
        let had_drill_down_range = self.timeline_drill_down_range.take().is_some();
        self.layout_mode = LayoutMode::Home;
        self.focus = Focus::Query;
        self.quick_popup = false;
        self.quick_lines.clear();
        self.close_home_dropdown();
        if !self.query.is_empty() || !self.find_query.is_empty() || had_drill_down_range {
            self.query.clear();
            self.find_query.clear();
            self.kickoff_search();
        }
        self.kickoff_home_activity();
        self.kickoff_home_filters();
    }

    fn home_chart_state(&self) -> &LoadState {
        match self.home_chart_mode {
            HomeChartMode::Sessions if self.home_chart_uses_search_results() => {
                &self.sessions_state
            }
            HomeChartMode::Sessions => &self.home_activity_state,
            HomeChartMode::Tokens => &self.home_token_activity_state,
        }
    }

    fn toggle_home_chart_mode(&mut self) {
        if !self.config.tui_show_chart()
            || (!self.config.token_usage_enabled() && self.config.machines.is_empty())
        {
            return;
        }
        self.home_chart_mode = self.home_chart_mode.toggle();
        if self.home_chart_mode != HomeChartMode::Tokens {
            return;
        }
        if self.home_chart_uses_search_results() {
            match &self.sessions_state {
                LoadState::Loading => {
                    self.invalidate_home_token_activity();
                    self.home_token_activity_state = LoadState::Loading;
                }
                LoadState::Empty => {
                    self.invalidate_home_token_activity();
                    self.home_token_activity_state = LoadState::Empty;
                }
                LoadState::Error(message) => {
                    let message = message.clone();
                    self.invalidate_home_token_activity();
                    self.home_token_activity_state = LoadState::Error(message);
                }
                _ => self.kickoff_home_token_activity(),
            }
        } else if matches!(
            self.home_token_activity_state,
            LoadState::Idle | LoadState::Error(_)
        ) {
            self.kickoff_home_token_activity();
        }
    }

    fn invalidate_home_token_activity(&mut self) {
        let request_id = self.next_request_id();
        self.active_home_token_activity_request = request_id;
        self.home_token_activity.clear();
        self.home_token_activity_state = LoadState::Idle;
        self.home_token_activity_partial = false;
    }

    fn home_focus_list(&mut self) {
        if self.results.is_empty() {
            return;
        }
        if self.selected.selected().is_none() {
            self.selected.select(Some(0));
        }
        self.focus = Focus::List;
    }

    fn update_project_options(&mut self) {
        let filter = self.project.trim().to_lowercase();
        let mut options = Vec::new();
        for project in &self.all_projects {
            if filter.is_empty() || project.to_lowercase().contains(&filter) {
                options.push(project.clone());
            }
        }
        self.project_options = options;
        if self.project_options.is_empty() || self.project_selected >= self.project_options.len() {
            self.project_selected = 0;
        }
    }

    fn handle_index_update(&mut self, update: IndexUpdate) {
        match update {
            IndexUpdate::Started => {
                self.index_state = IndexState::Loading;
            }
            IndexUpdate::Skipped => {
                self.index_state = IndexState::Complete;
                self.set_status("index up to date");
            }
            IndexUpdate::Done { added, embedded } => {
                self.index_state = IndexState::Complete;
                self.refresh_results();
                if self.layout_mode == LayoutMode::Home {
                    self.kickoff_home_activity();
                    self.kickoff_home_filters();
                }
                self.set_status(format!("indexed {added} records, embedded {embedded}"));
            }
            IndexUpdate::Error(message) => {
                self.index_state = IndexState::Error(message.clone());
                self.set_status(format!("index error: {message}"));
            }
        }
    }

    fn handle_search_update(&mut self, update: SearchUpdate) {
        match update {
            SearchUpdate::Results {
                request_id,
                sessions,
                failures,
            } if request_id == self.active_search_request => {
                for session in &sessions {
                    let source = SourceChoice::from_source(session.source);
                    if !self.home_sources.contains(&source) {
                        self.home_sources.push(source);
                    }
                    if !session.project.is_empty() && !self.home_projects.contains(&session.project)
                    {
                        self.home_projects.push(session.project.clone());
                    }
                }
                self.home_projects.sort();
                if self.config.tui_show_chart() {
                    self.home_result_activity = session_activity(&sessions);
                }
                self.results = sessions;
                self.sessions_state = if self.results.is_empty() {
                    LoadState::Empty
                } else {
                    LoadState::Loaded
                };
                if self.results.is_empty() {
                    self.selected.select(None);
                } else {
                    self.selected.select(Some(0));
                }
                self.quick_popup = false;
                self.quick_scroll = 0;
                self.quick_lines.clear();
                self.last_detail_session = None;
                self.detail_scroll = 0;
                if !self.results.is_empty() || self.index_state != IndexState::Loading {
                    if failures.is_empty() {
                        self.set_status(format!("{} sessions", self.results.len()));
                    } else {
                        let machines = failures
                            .iter()
                            .map(|(machine, _)| machine.as_str())
                            .collect::<Vec<_>>()
                            .join(", ");
                        self.set_status(format!(
                            "{} sessions; unavailable: {machines}",
                            self.results.len()
                        ));
                    }
                }
                self.update_detail();
                if self.layout_mode == LayoutMode::Home
                    && self.home_chart_mode == HomeChartMode::Tokens
                    && self.home_chart_uses_search_results()
                {
                    if self.results.is_empty() {
                        self.invalidate_home_token_activity();
                        self.home_token_activity_state = LoadState::Empty;
                    } else {
                        self.kickoff_home_token_activity();
                    }
                }
            }
            SearchUpdate::Projects {
                request_id,
                projects,
                source,
            } if request_id == self.active_project_request => {
                self.all_projects = projects;
                self.project_state = if self.all_projects.is_empty() {
                    LoadState::Empty
                } else {
                    LoadState::Loaded
                };
                self.project_source = source;
                self.update_project_options();
            }
            SearchUpdate::Timeline {
                request_id,
                rows,
                source,
                range,
                grouping,
                query,
                kind,
            } if request_id == self.active_timeline_request
                && self.timeline_loaded.as_ref().is_some_and(
                    |(loaded_source, loaded_range, loaded_grouping, loaded_query, loaded_kind)| {
                        *loaded_source == source
                            && *loaded_range == range
                            && *loaded_grouping == grouping
                            && loaded_query == &query
                            && *loaded_kind == kind
                    },
                ) =>
            {
                self.timeline_rows = rows;
                self.timeline_state = if self.timeline_rows.is_empty() {
                    LoadState::Empty
                } else {
                    LoadState::Loaded
                };
                self.timeline_scroll = 0;
                self.timeline_selected = 0;
                self.timeline_displayed = Some((source, range, grouping, query, kind));
                self.set_status(format!("{} projects", self.timeline_rows.len()));
            }
            SearchUpdate::SearchError {
                request_id,
                message,
            } if request_id == self.active_search_request => {
                self.sessions_state = LoadState::Error(message.clone());
                if self.layout_mode == LayoutMode::Home
                    && self.home_chart_mode == HomeChartMode::Tokens
                    && self.home_chart_uses_search_results()
                {
                    self.invalidate_home_token_activity();
                    self.home_token_activity_state = LoadState::Error(message.clone());
                }
                self.set_status(format!("search error: {message}"));
            }
            SearchUpdate::ProjectsError {
                request_id,
                message,
            } if request_id == self.active_project_request => {
                self.project_state = LoadState::Error(message.clone());
                self.set_status(format!("project load error: {message}"));
            }
            SearchUpdate::TimelineError {
                request_id,
                message,
            } if request_id == self.active_timeline_request => {
                self.timeline_state = LoadState::Error(message.clone());
                self.set_status(format!("timeline error: {message}"));
            }
            SearchUpdate::DetailResults { request_id, lines }
                if request_id == self.active_detail_request =>
            {
                self.detail_lines = lines;
                self.detail_rendered_height = 0;
                self.detail_layout_width = 0;
                self.detail_line_offsets.clear();
                self.detail_state = if self.detail_lines.is_empty() {
                    LoadState::Empty
                } else {
                    LoadState::Loaded
                };
                self.detail_scroll = 0;
            }
            SearchUpdate::DetailError {
                request_id,
                message,
            } if request_id == self.active_detail_request => {
                self.detail_state = LoadState::Error(message.clone());
                self.detail_lines = vec![PreviewLine::Text(format!("preview error: {message}"))];
                self.detail_rendered_height = 0;
                self.detail_layout_width = 0;
                self.detail_line_offsets.clear();
                self.detail_scroll = 0;
            }
            SearchUpdate::HomeActivity {
                request_id,
                points,
                partial,
            } if request_id == self.active_home_activity_request => {
                self.home_activity = points;
                self.home_activity_partial = partial;
                self.home_activity_state = if self.home_activity.is_empty() {
                    LoadState::Empty
                } else {
                    LoadState::Loaded
                };
            }
            SearchUpdate::HomeActivityError {
                request_id,
                message,
            } if request_id == self.active_home_activity_request => {
                self.home_activity_state = LoadState::Error(message);
            }
            SearchUpdate::HomeTokenActivity {
                request_id,
                points,
                partial,
            } if request_id == self.active_home_token_activity_request => {
                self.home_token_activity = points;
                self.home_token_activity_partial = partial;
                self.home_token_activity_state = if self.home_token_activity.is_empty() {
                    LoadState::Empty
                } else {
                    LoadState::Loaded
                };
            }
            SearchUpdate::HomeTokenActivityError {
                request_id,
                message,
            } if request_id == self.active_home_token_activity_request => {
                self.home_token_activity_state = LoadState::Error(message);
            }
            SearchUpdate::HomeFilters {
                request_id,
                sources,
                projects,
            } if request_id == self.active_home_filters_request => {
                self.home_sources = sources;
                self.home_projects = projects;
            }
            _ => {}
        }
    }

    fn set_status(&mut self, msg: impl Into<String>) {
        self.status = msg.into();
        self.last_status_at = Some(Instant::now());
    }

    fn clear_status_if_old(&mut self) -> bool {
        if let Some(at) = self.last_status_at
            && at.elapsed() > Duration::from_secs(4)
        {
            self.status.clear();
            self.last_status_at = None;
            return true;
        }
        false
    }

    fn move_selection(&mut self, delta: isize) {
        if self.results.is_empty() {
            self.selected.select(None);
            return;
        }
        let idx = self.selected.selected().unwrap_or(0) as isize + delta;
        let next = idx.clamp(0, (self.results.len() - 1) as isize) as usize;
        self.selected.select(Some(next));
        self.quick_scroll = 0;
        self.update_detail();
    }

    fn move_project_selection(&mut self, delta: isize) {
        if self.project_options.is_empty() {
            self.project_selected = 0;
            return;
        }
        let idx = self.project_selected as isize + delta;
        let next = idx.clamp(0, (self.project_options.len() - 1) as isize) as usize;
        self.project_selected = next;
    }

    fn toggle_preview_mode(&mut self) {
        self.preview_mode = match self.preview_mode {
            PreviewMode::Matches => PreviewMode::History,
            PreviewMode::History => PreviewMode::Matches,
        };
        self.last_detail_session = None;
        self.update_detail();
    }

    fn toggle_tools(&mut self) {
        self.show_tools = !self.show_tools;
        self.last_detail_session = None;
        self.update_detail();
    }

    fn focus_next(&mut self) {
        self.focus = match self.layout_mode {
            LayoutMode::Home => match self.focus {
                Focus::Query => Focus::List,
                _ => Focus::Query,
            },
            LayoutMode::Split => self.focus.next(),
            LayoutMode::List => match self.focus {
                Focus::Query => Focus::Project,
                Focus::Project => Focus::List,
                Focus::List | Focus::Preview => Focus::Find,
                Focus::Find => Focus::Query,
            },
            LayoutMode::Timeline => Focus::List,
            LayoutMode::Detail => match self.focus {
                Focus::Preview => Focus::Find,
                Focus::Find | Focus::Query | Focus::Project | Focus::List => Focus::Preview,
            },
        };
    }

    fn focus_prev(&mut self) {
        self.focus = match self.layout_mode {
            LayoutMode::Home => match self.focus {
                Focus::Query => Focus::List,
                _ => Focus::Query,
            },
            LayoutMode::Split => self.focus.prev(),
            LayoutMode::List => match self.focus {
                Focus::Query => Focus::Find,
                Focus::Project => Focus::Query,
                Focus::List | Focus::Preview => Focus::Project,
                Focus::Find => Focus::List,
            },
            LayoutMode::Timeline => Focus::List,
            LayoutMode::Detail => match self.focus {
                Focus::Preview | Focus::Query | Focus::Project | Focus::List => Focus::Find,
                Focus::Find => Focus::Preview,
            },
        };
    }

    fn scroll_detail(&mut self, delta: isize) {
        if self.detail_lines.is_empty() {
            return;
        }
        let view_height = self.preview_area.height as usize;
        let line_count = self.detail_rendered_height.max(self.detail_lines.len());
        let max_scroll = if view_height == 0 {
            line_count.saturating_sub(1)
        } else {
            line_count.saturating_sub(view_height)
        };
        let next = (self.detail_scroll as isize + delta).clamp(0, max_scroll as isize) as usize;
        self.detail_scroll = next;
    }

    fn scroll_quick_popup(&mut self, delta: isize) {
        if self.quick_lines.is_empty() {
            return;
        }
        let view_height = quick_popup_content_height(self.body_area) as usize;
        let line_count = self.quick_rendered_height.max(self.quick_lines.len());
        let max_scroll = if view_height == 0 {
            line_count.saturating_sub(1)
        } else {
            line_count.saturating_sub(view_height)
        };
        let next = (self.quick_scroll as isize + delta).clamp(0, max_scroll as isize) as usize;
        self.quick_scroll = next;
    }

    fn toggle_layout_mode(&mut self) {
        self.layout_mode = match self.layout_mode {
            LayoutMode::Home => LayoutMode::Home,
            LayoutMode::Split => {
                self.focus = Focus::List;
                self.quick_popup = false;
                self.quick_lines.clear();
                LayoutMode::List
            }
            LayoutMode::List => {
                self.focus = Focus::List;
                self.quick_popup = false;
                self.quick_lines.clear();
                self.kickoff_timeline_load();
                LayoutMode::Timeline
            }
            LayoutMode::Timeline | LayoutMode::Detail => LayoutMode::Split,
        };
    }

    fn toggle_project_display(&mut self) {
        self.project_display = self.project_display.toggle();
        self.set_status(format!("projects: {}", self.project_display.label()));
        if matches!(self.layout_mode, LayoutMode::Timeline) {
            self.kickoff_timeline_load();
        } else {
            self.refresh_results();
            self.kickoff_home_activity();
            if self.project_source == self.source {
                self.kickoff_project_load();
            }
        }
    }

    fn cycle_timeline_range(&mut self, delta: isize) {
        self.timeline_range = if delta < 0 {
            self.timeline_range.prev()
        } else {
            self.timeline_range.next()
        };
        if matches!(self.layout_mode, LayoutMode::Timeline) {
            self.timeline_scroll = 0;
            self.timeline_selected = 0;
            self.kickoff_timeline_load();
        }
    }

    fn toggle_timeline_density(&mut self) {
        self.timeline_density = self.timeline_density.toggle();
        self.set_status(format!("density: {}", self.timeline_density.label()));
        if matches!(self.layout_mode, LayoutMode::Timeline) {
            self.scroll_timeline(0);
        }
    }

    fn cycle_session_kind(&mut self) {
        self.session_kind = match self.session_kind {
            crate::analytics::SessionKindFilter::Primary => {
                crate::analytics::SessionKindFilter::All
            }
            crate::analytics::SessionKindFilter::All => {
                crate::analytics::SessionKindFilter::Subagent
            }
            crate::analytics::SessionKindFilter::Regular => {
                crate::analytics::SessionKindFilter::Primary
            }
            crate::analytics::SessionKindFilter::Subagent => {
                crate::analytics::SessionKindFilter::Regular
            }
        };
        let label = match self.session_kind {
            crate::analytics::SessionKindFilter::Primary => "interactive",
            crate::analytics::SessionKindFilter::All => "all",
            crate::analytics::SessionKindFilter::Regular => "regular",
            crate::analytics::SessionKindFilter::Subagent => "subagent",
        };
        self.set_status(format!("sessions: {label}"));
        if self.layout_mode == LayoutMode::Timeline {
            self.kickoff_timeline_load();
        }
        self.kickoff_search();
        self.kickoff_home_activity();
    }

    fn scroll_timeline(&mut self, delta: isize) {
        if self.timeline_rows.is_empty() {
            self.timeline_scroll = 0;
            return;
        }
        let view_height = self.list_area.height.saturating_sub(1) as usize;
        let row_height = self.timeline_density.row_height().max(1) as usize;
        let view_rows = if view_height == 0 {
            0
        } else {
            (view_height / row_height).max(1)
        };
        let max_scroll = if view_rows == 0 {
            self.timeline_rows.len().saturating_sub(1)
        } else {
            self.timeline_rows.len().saturating_sub(view_rows)
        };
        self.timeline_scroll =
            (self.timeline_scroll as isize + delta).clamp(0, max_scroll as isize) as usize;
    }

    fn move_timeline_selection(&mut self, delta: isize) {
        if self.timeline_rows.is_empty() {
            self.timeline_selected = 0;
            self.timeline_scroll = 0;
            return;
        }
        self.timeline_selected = (self.timeline_selected as isize + delta)
            .clamp(0, (self.timeline_rows.len() - 1) as isize)
            as usize;

        // The first line is the source legend; the remaining height is the
        // selectable viewport.
        let row_height = self.timeline_density.row_height().max(1) as usize;
        let visible = (self.list_area.height.saturating_sub(1) as usize / row_height).max(1);
        if self.timeline_selected < self.timeline_scroll {
            self.timeline_scroll = self.timeline_selected;
        } else if self.timeline_selected >= self.timeline_scroll + visible {
            self.timeline_scroll = self.timeline_selected + 1 - visible;
        }
    }

    fn open_selected_timeline_project(&mut self) {
        let Some(row) = self.timeline_rows.get(self.timeline_selected) else {
            self.set_status("no project selected");
            return;
        };
        let project = row.project.clone();
        let Some((source, range, display, query, kind)) = self.timeline_displayed.clone() else {
            self.set_status("timeline context unavailable");
            return;
        };
        self.source = source;
        self.project_display = display;
        self.session_kind = kind;
        self.query = query;
        self.project = project;
        self.timeline_drill_down_range = Some(range);
        self.layout_mode = LayoutMode::List;
        self.focus = Focus::List;
        self.quick_popup = false;
        self.quick_lines.clear();
        self.kickoff_search();
    }

    fn toggle_quick_popup(&mut self) {
        if self.quick_popup {
            self.quick_popup = false;
            self.quick_scroll = 0;
            self.quick_lines.clear();
            return;
        }
        self.update_quick_lines();
        self.quick_popup = !self.quick_popup;
        self.quick_scroll = 0;
    }

    fn update_quick_lines(&mut self) {
        self.quick_rendered_height = 0;
        self.quick_layout_width = 0;
        self.quick_line_offsets.clear();
        let Some(idx) = self.selected.selected() else {
            self.quick_lines = vec![PreviewLine::Text("no session selected".to_string())];
            return;
        };
        let Some(session) = self.results.get(idx) else {
            self.quick_lines = vec![PreviewLine::Text("no session selected".to_string())];
            return;
        };
        let active_query = if self.find_query.trim().is_empty() {
            self.query.trim()
        } else {
            self.find_query.trim()
        };
        self.quick_lines = match build_detail_lines(
            &self.index,
            session,
            PreviewMode::Matches,
            active_query,
            self.show_tools,
        ) {
            Ok(lines) => lines,
            Err(err) => vec![PreviewLine::Text(format!("detail error: {err}"))],
        };
    }

    fn enter_preview(&mut self) {
        self.layout_mode = LayoutMode::Split;
        self.quick_popup = false;
        self.quick_lines.clear();
        self.focus = Focus::Preview;
    }

    fn enter_full_history(&mut self) {
        self.detail_return_mode = if self.layout_mode == LayoutMode::Home {
            LayoutMode::Home
        } else {
            LayoutMode::List
        };
        self.layout_mode = LayoutMode::Detail;
        self.quick_popup = false;
        self.quick_lines.clear();
        self.preview_mode = PreviewMode::History;
        self.focus = Focus::Preview;
        self.last_detail_session = None;
        self.update_detail();
    }

    fn return_to_list(&mut self) {
        self.layout_mode = LayoutMode::List;
        self.quick_popup = false;
        self.quick_lines.clear();
        self.focus = Focus::List;
    }

    fn return_to_home_from_detail(&mut self) {
        self.layout_mode = LayoutMode::Home;
        self.focus = Focus::List;
        self.quick_popup = false;
        self.quick_scroll = 0;
        self.quick_lines.clear();
        self.close_home_dropdown();
    }

    fn exit_detail(&mut self) {
        if self.detail_return_mode == LayoutMode::Home {
            self.return_to_home_from_detail();
        } else {
            self.return_to_list();
        }
    }

    fn update_find(&mut self) {
        self.last_detail_session = None;
        self.update_detail();
    }

    fn resume_selected(&mut self, terminal: &mut TuiTerminal) -> Result<()> {
        let Some(idx) = self.selected.selected() else {
            self.set_status("no session selected");
            return Ok(());
        };
        let Some(session) = self.results.get(idx).cloned() else {
            self.set_status("no session selected");
            return Ok(());
        };
        let remote = session.machine != LOCAL_MACHINE_ID;
        if crate::sync::is_depot_id(&session.machine) {
            // Its harness and files are on the other machine, which may be gone.
            self.set_status(format!(
                "to continue it here: memex transfer {} --machine {}",
                session.session_id, session.machine
            ));
            return Ok(());
        }
        if !remote
            && !crate::resume::resume_enabled(&self.config, session.source, &session.source_path)
        {
            self.set_status("resume disabled for this profile");
            return Ok(());
        }
        let Some(template) = resume_template(&self.config, session.source, remote) else {
            self.set_status("resume command not configured in config.toml");
            return Ok(());
        };
        let (cwd, recorded_cwd, claude_config_dir) = if remote {
            let context = match session_context(
                &self.paths,
                &self.config,
                &session.machine,
                &session.session_id,
                &session.source_path,
            ) {
                Ok(context) => context,
                Err(err) => {
                    self.set_status(format!("cannot resolve remote resume directory: {err}"));
                    return Ok(());
                }
            };
            if context.resume_disabled {
                self.set_status("resume disabled for this profile on the remote machine");
                return Ok(());
            }
            let Some(cwd) = context.resume_cwd.filter(|dir| !dir.is_empty()) else {
                self.set_status(
                    "remote resume directory unavailable; update memex on the remote machine",
                );
                return Ok(());
            };
            (cwd, context.cwd, None)
        } else {
            let roots = crate::resume::ResumeRoots::new(&self.config);
            let recorded_cwd = resolve_session_cwd(&session);
            let cwd = crate::resume::resume_cwd(
                recorded_cwd.as_deref(),
                &session.source_dir,
                &roots.stores,
            );
            let claude_config_dir = crate::resume::claude_config_dir(
                session.source,
                &session.source_path,
                &roots.claude,
            );
            (cwd, recorded_cwd, claude_config_dir)
        };
        let local_command = crate::resume::expand_resume_template(
            &template,
            &crate::resume::ResumeSession {
                source: session.source,
                session_id: &session.session_id,
                project: &session.project,
                source_path: &session.source_path,
                source_dir: &session.source_dir,
                recorded_cwd: recorded_cwd.as_deref(),
                claude_config_dir,
            },
            &cwd,
        );
        let command = if remote {
            let machine = machine_by_id(&self.config, &session.machine)
                .ok_or_else(|| anyhow::anyhow!("unknown machine '{}'", session.machine))?;
            remote_shell_command(&machine, &local_command)?
        } else {
            local_command
        };
        // Inside a herdr pane, open the session in a new herdr tab/split so
        // the browser stays up; fall back to inline suspend on any failure.
        if crate::herdr::inside_herdr() {
            let placement = crate::herdr::resume_placement(&self.config);
            if placement != crate::herdr::ResumePlacement::Off {
                // Already open in a herdr pane: jump there instead of opening a duplicate.
                if !remote
                    && let Some(pane_id) = crate::herdr::pane_running_session(&session.session_id)
                    && crate::herdr::focus_pane(&pane_id).is_ok()
                {
                    self.set_status(format!(
                        "{} is already open; focused herdr pane {pane_id}",
                        session.session_id
                    ));
                    return Ok(());
                }
                let herdr_cwd = (!remote).then_some(cwd.as_str());
                match crate::herdr::open_resume_pane(
                    placement,
                    herdr_cwd,
                    &session.project,
                    &command,
                ) {
                    Ok(_) => {
                        self.set_status(format!(
                            "resumed {} in a new herdr {}",
                            session.session_id,
                            if placement == crate::herdr::ResumePlacement::Split {
                                "split"
                            } else {
                                "tab"
                            }
                        ));
                        return Ok(());
                    }
                    Err(err) => {
                        self.set_status(format!("herdr resume failed ({err}); running inline"));
                    }
                }
            }
        } else if let Some(rex_session) = crate::rex::current_session() {
            // Inside a Rex terminal, the same: a new Rex tab/split, or the block
            // already running the session.
            let placement = crate::rex::resume_placement(&self.config);
            if placement != crate::rex::ResumePlacement::Off {
                if !remote
                    && let Some(block_id) =
                        crate::rex::block_running_session(&rex_session, &session.session_id)
                    && crate::rex::focus_block(&rex_session, &block_id).is_ok()
                {
                    self.set_status(format!(
                        "{} is already open; focused Rex block {block_id}",
                        session.session_id
                    ));
                    return Ok(());
                }
                let rex_cwd = (!remote).then_some(cwd.as_str());
                match crate::rex::open_resume_block(
                    placement,
                    &rex_session,
                    crate::rex::current_block().as_deref(),
                    rex_cwd,
                    &session.project,
                    &command,
                ) {
                    Ok(_) => {
                        self.set_status(format!(
                            "resumed {} in a new Rex {}",
                            session.session_id,
                            if placement == crate::rex::ResumePlacement::Split {
                                "split"
                            } else {
                                "tab"
                            }
                        ));
                        return Ok(());
                    }
                    Err(err) => {
                        self.set_status(format!("Rex resume failed ({err}); running inline"));
                    }
                }
            }
        }
        run_external_command(self, terminal, &command, (!remote).then_some(cwd.as_str()))?;
        self.set_status(format!("ran: {command}"));
        Ok(())
    }

    fn share_selected(&mut self) -> Result<()> {
        let Some(idx) = self.selected.selected() else {
            self.set_status("no session selected");
            return Ok(());
        };
        let Some(session) = self.results.get(idx).cloned() else {
            self.set_status("no session selected");
            return Ok(());
        };

        if matches!(session.source, SourceKind::Chatgpt | SourceKind::ClaudeAi) {
            self.set_status(
                "sharing browser-history snapshots through agentexport is not supported",
            );
            return Ok(());
        }

        // Check if agentexport is installed
        if session.machine == LOCAL_MACHINE_ID && find_in_path("agentexport").is_none() {
            self.set_status("agentexport not found (brew install nicosuave/tap/agentexport)");
            return Ok(());
        }

        let tool = match session.source {
            SourceKind::Claude => "claude",
            SourceKind::Codex => "codex",
            SourceKind::Opencode => "opencode",
            SourceKind::Cursor => "cursor",
            SourceKind::Pi => "pi",
            SourceKind::OpenClaw => "pi",
            SourceKind::Copilot => "copilot",
            SourceKind::Grok => "grok",
            SourceKind::Omp => "omp",
            SourceKind::Hermes => "hermes",
            SourceKind::Jcode => "jcode",
            SourceKind::Muse => "muse",
            SourceKind::Antigravity => "antigravity",
            SourceKind::Bob => "bob",
            SourceKind::Zcode => "zcode",
            SourceKind::Kilocode => "kilocode",
            SourceKind::Kiro => "kiro",
            SourceKind::Kimi => "kimi",
            SourceKind::Goose => "goose",
            SourceKind::Chatgpt => "chatgpt",
            SourceKind::ClaudeAi => "claude-ai",
        };
        let source_path = session.source_path.clone();

        self.set_status("sharing...");

        // Run agentexport in background
        let output = if session.machine == LOCAL_MACHINE_ID {
            std::process::Command::new("agentexport")
                .args(["publish", "--tool", tool, "--transcript", &source_path])
                .output()
        } else {
            let Some(machine) = machine_by_id(&self.config, &session.machine) else {
                self.set_status(format!("unknown machine '{}'", session.machine));
                return Ok(());
            };
            let Some(target) = machine.ssh_target() else {
                self.set_status(format!(
                    "machine '{}' has no SSH transport",
                    session.machine
                ));
                return Ok(());
            };
            let command = format!(
                "agentexport publish --tool {} --transcript {}",
                shell_quote(tool),
                shell_quote(&source_path)
            );
            std::process::Command::new("ssh")
                .arg("-T")
                .args(crate::machine::ssh_connection_options(
                    &self.paths.state,
                    Duration::from_secs(self.config.multi_machine.timeout_seconds()),
                ))
                .args(["--", target, &command])
                .output()
        };

        match output {
            Ok(output) if output.status.success() => {
                let url = String::from_utf8_lossy(&output.stdout);
                let url = url.trim();
                if url.is_empty() {
                    self.set_status("share failed: no URL returned");
                } else {
                    self.set_status(format!("shared: {url}"));
                }
            }
            Ok(output) => {
                let stderr = String::from_utf8_lossy(&output.stderr);
                self.set_status(format!(
                    "share failed: {}",
                    stderr.lines().next().unwrap_or("unknown error")
                ));
            }
            Err(err) => {
                self.set_status(format!("share failed: {err}"));
            }
        }
        Ok(())
    }

    fn suppress_stdio(&mut self) -> Result<()> {
        if let Some(redirect) = self.stdio_redirect.as_mut() {
            redirect.enable()?;
        }
        Ok(())
    }

    fn restore_stdio(&mut self) -> Result<()> {
        if let Some(redirect) = self.stdio_redirect.as_mut() {
            redirect.disable()?;
        }
        Ok(())
    }
}

fn run_loop(terminal: &mut TuiTerminal, app: &mut App) -> Result<()> {
    terminal.draw(|frame| draw_ui(frame, app))?;
    loop {
        let mut dirty = app.clear_status_if_old() || app.tick_spinner();
        if app.flush_home_search_if_due() {
            dirty = true;
        }
        if let Some(update_rx) = app.update_rx.as_ref() {
            while let Ok(message) = update_rx.try_recv() {
                app.update_message = Some(message);
                dirty = true;
            }
        }
        if let Ok(update) = app.index_rx.try_recv() {
            app.handle_index_update(update);
            dirty = true;
        }
        while let Ok(update) = app.search_rx.try_recv() {
            app.handle_search_update(update);
            dirty = true;
        }
        let mut should_quit = false;
        if crossterm::event::poll(Duration::from_millis(16))? {
            loop {
                match crossterm::event::read()? {
                    Event::Key(key) => {
                        dirty = true;
                        if handle_key(key, terminal, app)? {
                            should_quit = true;
                            break;
                        }
                    }
                    Event::Mouse(mouse) => {
                        // Mouse capture also reports pure motion; only redraw
                        // when the handler actually changed something.
                        if handle_mouse(mouse, terminal, app)? {
                            dirty = true;
                        }
                    }
                    Event::Resize(_, _) => {
                        app.text_selection = None;
                        dirty = true;
                    }
                    _ => {
                        dirty = true;
                    }
                }
                if !crossterm::event::poll(Duration::from_millis(0))? {
                    break;
                }
            }
        }
        if should_quit {
            break;
        }
        if dirty {
            terminal.draw(|f| draw_ui(f, app))?;
        }
    }
    Ok(())
}

fn handle_key(key: KeyEvent, terminal: &mut TuiTerminal, app: &mut App) -> Result<bool> {
    app.text_selection = None;
    if key.modifiers.contains(KeyModifiers::CONTROL)
        && matches!(
            key.code,
            KeyCode::Char('q') | KeyCode::Char('c') | KeyCode::Char('d')
        )
    {
        return Ok(true);
    }

    if app.quick_popup {
        match key.code {
            KeyCode::Esc | KeyCode::Char(' ') => {
                app.quick_popup = false;
            }
            KeyCode::Enter | KeyCode::Char('l') => {
                app.enter_full_history();
            }
            KeyCode::Up | KeyCode::Char('k') => {
                app.scroll_quick_popup(-1);
            }
            KeyCode::Down | KeyCode::Char('j') => {
                app.scroll_quick_popup(1);
            }
            KeyCode::PageUp => {
                app.scroll_quick_popup(-8);
            }
            KeyCode::PageDown => {
                app.scroll_quick_popup(8);
            }
            _ => {}
        }
        return Ok(false);
    }

    if app.layout_mode == LayoutMode::Home {
        return handle_home_key(key, terminal, app);
    }

    if matches!(key.code, KeyCode::Esc) {
        if app.layout_mode == LayoutMode::Detail && !matches!(app.focus, Focus::Find) {
            app.exit_detail();
        } else if matches!(app.focus, Focus::Find) {
            app.focus = if app.layout_mode == LayoutMode::List {
                Focus::List
            } else {
                Focus::Preview
            };
        } else if matches!(app.focus, Focus::List) {
            app.go_home();
        } else {
            app.focus = Focus::List;
        }
        return Ok(false);
    }

    if matches!(app.focus, Focus::Query | Focus::Project) {
        match key.code {
            KeyCode::Tab => {
                app.focus_next();
            }
            KeyCode::BackTab => {
                app.focus_prev();
            }
            KeyCode::Enter => {
                if matches!(app.focus, Focus::Project)
                    && let Some(project) = app.project_options.get(app.project_selected)
                {
                    app.project = project.clone();
                }
                app.set_status("searching...");
                terminal.draw(|f| draw_ui(f, app))?;
                if app.layout_mode == LayoutMode::Timeline {
                    app.kickoff_timeline_load();
                } else {
                    app.refresh_results();
                }
                app.focus = if app.layout_mode == LayoutMode::Detail {
                    Focus::Preview
                } else {
                    Focus::List
                };
            }
            KeyCode::Backspace => match app.focus {
                Focus::Query => {
                    app.query.pop();
                }
                Focus::Project => {
                    app.project.pop();
                    app.update_project_options();
                }
                Focus::List => {}
                Focus::Preview => {}
                Focus::Find => {}
            },
            KeyCode::Up => {
                if matches!(app.focus, Focus::Project) {
                    app.move_project_selection(-1);
                }
            }
            KeyCode::Down => {
                if matches!(app.focus, Focus::Project) {
                    app.move_project_selection(1);
                }
            }
            KeyCode::Char(ch) if !key.modifiers.contains(KeyModifiers::CONTROL) => {
                match app.focus {
                    Focus::Query => app.query.push(ch),
                    Focus::Project => {
                        app.project.push(ch);
                        app.update_project_options();
                    }
                    Focus::List => {}
                    Focus::Preview => {}
                    Focus::Find => {}
                }
            }
            _ => {}
        }
        return Ok(false);
    }

    if matches!(app.focus, Focus::Find) {
        match key.code {
            KeyCode::Tab => {
                app.focus_next();
            }
            KeyCode::BackTab => {
                app.focus_prev();
            }
            KeyCode::Enter => {
                app.update_find();
                app.focus = if app.layout_mode == LayoutMode::List {
                    Focus::List
                } else {
                    Focus::Preview
                };
            }
            KeyCode::Backspace => {
                app.find_query.pop();
                app.update_find();
            }
            KeyCode::Esc => {
                app.focus = if app.layout_mode == LayoutMode::List {
                    Focus::List
                } else {
                    Focus::Preview
                };
            }
            KeyCode::Char(ch) if !key.modifiers.contains(KeyModifiers::CONTROL) => {
                app.find_query.push(ch);
                app.update_find();
            }
            _ => {}
        }
        return Ok(false);
    }

    match key.code {
        KeyCode::Tab => {
            app.focus_next();
        }
        KeyCode::BackTab => {
            app.focus_prev();
        }
        KeyCode::Up => {
            if matches!(app.layout_mode, LayoutMode::Timeline) {
                app.move_timeline_selection(-1);
            } else if matches!(app.focus, Focus::List) {
                app.move_selection(-1);
            }
        }
        KeyCode::Down => {
            if matches!(app.layout_mode, LayoutMode::Timeline) {
                app.move_timeline_selection(1);
            } else if matches!(app.focus, Focus::List) {
                app.move_selection(1);
            }
        }
        KeyCode::Char('j') => {
            if matches!(app.layout_mode, LayoutMode::Timeline) {
                app.move_timeline_selection(1);
            } else if matches!(app.focus, Focus::Preview) {
                app.scroll_detail(1);
            } else {
                app.move_selection(1);
            }
        }
        KeyCode::Char('k') => {
            if matches!(app.layout_mode, LayoutMode::Timeline) {
                app.move_timeline_selection(-1);
            } else if matches!(app.focus, Focus::Preview) {
                app.scroll_detail(-1);
            } else {
                app.move_selection(-1);
            }
        }
        KeyCode::Char('h') => {
            if matches!(app.focus, Focus::Preview) {
                if app.layout_mode == LayoutMode::Detail {
                    app.exit_detail();
                } else {
                    app.focus = Focus::List;
                }
            }
        }
        KeyCode::Char('l') => {
            if matches!(app.focus, Focus::List) {
                if app.layout_mode == LayoutMode::Timeline {
                    app.open_selected_timeline_project();
                } else if app.layout_mode == LayoutMode::List {
                    app.enter_full_history();
                } else {
                    app.enter_preview();
                }
            }
        }
        KeyCode::Enter => {
            if matches!(app.focus, Focus::List) {
                if app.layout_mode == LayoutMode::Timeline {
                    app.open_selected_timeline_project();
                } else if app.layout_mode == LayoutMode::List {
                    app.enter_full_history();
                } else {
                    app.enter_preview();
                }
            }
        }
        KeyCode::PageDown => {
            if matches!(app.layout_mode, LayoutMode::Timeline) {
                app.move_timeline_selection(8);
            } else if matches!(app.focus, Focus::Preview) {
                app.scroll_detail(8);
            }
        }
        KeyCode::PageUp => {
            if matches!(app.layout_mode, LayoutMode::Timeline) {
                app.move_timeline_selection(-8);
            } else if matches!(app.focus, Focus::Preview) {
                app.scroll_detail(-8);
            }
        }
        KeyCode::Char('s') => {
            app.source = app.source.cycle();
            app.set_status("searching...");
            terminal.draw(|f| draw_ui(f, app))?;
            if matches!(app.layout_mode, LayoutMode::Timeline) {
                app.kickoff_timeline_load();
            } else {
                app.refresh_results();
                app.kickoff_home_activity();
            }
        }
        KeyCode::Char('c') => {
            app.cycle_session_kind();
        }
        KeyCode::Char('[') => {
            app.cycle_timeline_range(-1);
        }
        KeyCode::Char(']') => {
            app.cycle_timeline_range(1);
        }
        KeyCode::Char('d') if matches!(app.layout_mode, LayoutMode::Timeline) => {
            app.toggle_timeline_density();
        }
        KeyCode::Char('g') => {
            app.toggle_project_display();
        }
        KeyCode::Char('m') => {
            app.toggle_preview_mode();
        }
        KeyCode::Char('v') => {
            app.toggle_layout_mode();
        }
        KeyCode::Char(' ')
            if app.layout_mode == LayoutMode::List && matches!(app.focus, Focus::List) =>
        {
            app.toggle_quick_popup();
        }
        KeyCode::Char('t') => {
            app.toggle_tools();
        }
        KeyCode::Char('r') => {
            let _ = app.resume_selected(terminal);
        }
        KeyCode::Char('/') => {
            if matches!(app.focus, Focus::Preview) {
                app.focus = Focus::Find;
                app.find_query.clear();
                app.update_find();
            } else {
                app.focus = Focus::Query;
                app.query.clear();
            }
        }
        KeyCode::Char('p') => {
            app.focus = Focus::Project;
            if app.all_projects.is_empty() || app.project_source != app.source {
                app.kickoff_project_load();
            }
        }
        KeyCode::Char('f') => {
            app.focus = Focus::Find;
            app.find_query.clear();
            app.update_find();
        }
        KeyCode::Char('i') => {
            app.kickoff_index_refresh(true);
        }
        KeyCode::Char('S') => {
            let _ = app.share_selected();
        }
        _ => {}
    }
    Ok(false)
}

fn handle_home_key(key: KeyEvent, terminal: &mut TuiTerminal, app: &mut App) -> Result<bool> {
    if app.home_dropdown != HomeDropdown::None {
        match key.code {
            KeyCode::Esc => {
                app.close_home_dropdown();
            }
            // `c` toggles the kind dropdown closed; `k` must keep moving
            // the selection up like in every other dropdown.
            KeyCode::Char('c') if app.home_dropdown == HomeDropdown::Kind => {
                app.close_home_dropdown();
            }
            KeyCode::Up | KeyCode::Char('k') => {
                app.move_home_dropdown_selection(-1);
            }
            KeyCode::Down | KeyCode::Char('j') => {
                app.move_home_dropdown_selection(1);
            }
            KeyCode::Enter => {
                app.apply_home_dropdown();
            }
            KeyCode::Char('t') if app.home_dropdown == HomeDropdown::Range => {
                app.close_home_dropdown();
            }
            KeyCode::Char('m') if app.home_dropdown == HomeDropdown::Machine => {
                app.close_home_dropdown();
            }
            KeyCode::Char('s') if app.home_dropdown == HomeDropdown::Source => {
                app.close_home_dropdown();
            }
            KeyCode::Char('p') if app.home_dropdown == HomeDropdown::Project => {
                app.close_home_dropdown();
            }
            _ => {}
        }
        return Ok(false);
    }

    if key.code == KeyCode::Char('t') && key.modifiers.contains(KeyModifiers::CONTROL) {
        app.toggle_home_chart_mode();
        return Ok(false);
    }

    if matches!(app.focus, Focus::Query) {
        match key.code {
            KeyCode::Esc if !app.query.is_empty() => {
                app.query.clear();
                app.schedule_home_search();
            }
            KeyCode::Enter => {
                app.flush_home_search();
                if !app.query.trim().is_empty() {
                    app.enter_browse();
                } else {
                    app.home_focus_list();
                }
            }
            KeyCode::Down => {
                app.home_focus_list();
            }
            KeyCode::Tab | KeyCode::BackTab => {
                app.enter_browse();
            }
            KeyCode::Backspace if app.query.pop().is_some() => {
                app.schedule_home_search();
            }
            KeyCode::Char(ch) if !key.modifiers.contains(KeyModifiers::CONTROL) => {
                app.query.push(ch);
                app.schedule_home_search();
            }
            _ => {}
        }
        return Ok(false);
    }

    match key.code {
        KeyCode::Up | KeyCode::Char('k') => {
            if app.selected.selected().unwrap_or(0) == 0 {
                app.focus = Focus::Query;
            } else {
                app.move_selection(-1);
            }
        }
        KeyCode::Down | KeyCode::Char('j') => {
            app.move_selection(1);
        }
        KeyCode::PageDown => {
            app.move_selection(8);
        }
        KeyCode::PageUp => {
            app.move_selection(-8);
        }
        KeyCode::Enter | KeyCode::Char('r') => {
            let _ = app.resume_selected(terminal);
        }
        KeyCode::Tab | KeyCode::BackTab | KeyCode::Char('l') => {
            app.enter_browse();
        }
        KeyCode::Esc | KeyCode::Char('/') => {
            app.focus = Focus::Query;
        }
        KeyCode::Char(' ') => {
            app.toggle_quick_popup();
        }
        KeyCode::Char('t') if app.home_range_area.width > 0 => {
            app.open_home_dropdown(HomeDropdown::Range);
        }
        KeyCode::Char('m') if app.home_machine_area.width > 0 => {
            app.open_home_dropdown(HomeDropdown::Machine);
        }
        KeyCode::Char('s') => {
            app.open_home_dropdown(HomeDropdown::Source);
        }
        KeyCode::Char('c') => {
            app.open_home_dropdown(HomeDropdown::Kind);
        }
        KeyCode::Char('p') => {
            app.open_home_dropdown(HomeDropdown::Project);
        }
        KeyCode::Char('S') => {
            let _ = app.share_selected();
        }
        _ => {}
    }
    Ok(false)
}

fn draw_ui(frame: &mut ratatui::Frame, app: &mut App) {
    draw_content(frame, app);
    if let Some(selection) = &app.text_selection {
        selection.render(frame.buffer_mut());
    } else {
        app.rendered = frame.buffer_mut().clone();
    }
}

fn draw_content(frame: &mut ratatui::Frame, app: &mut App) {
    let theme = Theme::new();
    frame.render_widget(Block::default().style(theme.base), frame.area());
    let area = inset(
        frame.area(),
        OUTER_PAD_X,
        OUTER_PAD_X,
        OUTER_PAD_Y,
        OUTER_PAD_Y,
    );

    if app.layout_mode == LayoutMode::Home {
        let root = Layout::default()
            .direction(Direction::Vertical)
            .constraints([Constraint::Min(5), Constraint::Length(FOOTER_HEIGHT)])
            .split(area);
        app.body_area = root[0];
        app.querybar_area = Rect::default();
        draw_home(frame, app, &theme, root[0]);
        draw_footer(frame, app, &theme, root[1]);
        if app.quick_popup {
            draw_quick_popup(frame, app, &theme, app.body_area);
        }
        return;
    }

    // The query bar only pops up while a text field is focused, so browsing
    // stays at a single row of chrome and typing is unmistakably in a box.
    let editing = matches!(app.focus, Focus::Query | Focus::Project | Focus::Find);
    let querybar_height = if editing { QUERY_BAR_HEIGHT } else { 0 };

    let root = Layout::default()
        .direction(Direction::Vertical)
        .constraints([
            Constraint::Min(5),
            Constraint::Length(querybar_height),
            Constraint::Length(FOOTER_HEIGHT),
        ])
        .split(area);

    app.body_area = root[0];
    app.querybar_area = if editing { root[1] } else { Rect::default() };

    draw_body(frame, app, &theme, root[0]);
    if editing {
        draw_query_bar(frame, app, &theme, root[1]);
    }
    draw_footer(frame, app, &theme, root[2]);
    if app.quick_popup {
        draw_quick_popup(frame, app, &theme, app.body_area);
    }
}

fn home_column_width(area_width: u16) -> u16 {
    let available = area_width.saturating_sub(4);
    let responsive = ((u32::from(area_width) * 2) / 3) as u16;
    responsive
        .clamp(HOME_COLUMN_MIN_WIDTH, HOME_COLUMN_MAX_WIDTH)
        .min(available)
        .max(area_width.min(24))
}

fn home_chart_height(area_height: u16) -> u16 {
    if area_height < 14 {
        0
    } else {
        (area_height / 6).clamp(2, 10)
    }
}

fn home_list_capacity(area_height: u16) -> u16 {
    (((u32::from(area_height) * 3) / 5) as u16).clamp(8, 48)
}

fn draw_home(frame: &mut ratatui::Frame, app: &mut App, theme: &Theme, area: Rect) {
    frame.render_widget(Block::default().style(theme.panel), area);
    app.home_input_area = Rect::default();
    app.home_list_area = Rect::default();
    app.home_range_area = Rect::default();
    app.home_machine_area = Rect::default();
    app.home_source_area = Rect::default();
    app.home_kind_area = Rect::default();
    app.home_project_area = Rect::default();
    app.home_dropdown_area = Rect::default();
    if area.width < 8 || area.height < 4 {
        return;
    }

    let col_width = home_column_width(area.width);
    let col_x = area.x + (area.width - col_width) / 2;
    let col = |y: u16, h: u16| Rect {
        x: col_x,
        y,
        width: col_width,
        height: h,
    };

    let show_chart = app.config.tui_show_chart();
    let filtered_chart =
        app.home_chart_mode == HomeChartMode::Sessions && app.home_chart_is_filtered();
    let chart_activity = app.home_chart_activity();
    let now = now_ms();
    let bounds = home_activity_bounds_at(chart_activity, app.home_activity_range, now);
    let plotted_count = activity_count_in_bounds(chart_activity, bounds);
    let total_count = chart_activity.len();

    // Chart grows with the terminal: each braille row adds 4 dot levels. Keep
    // its space while a filtered search has no matches so the input does not
    // jump vertically as results arrive.
    let chart_height: u16 = if show_chart
        && (!chart_activity.is_empty()
            || filtered_chart
            || app.home_chart_state() == &LoadState::Loading)
    {
        home_chart_height(area.height)
    } else {
        0
    };
    let caption_height = u16::from(show_chart && area.height >= 9);
    let fixed = chart_height + caption_height + 9;
    let top_pad = (area.height.saturating_sub(fixed) / 4).min(4);
    let mut y = area.y + top_pad;

    if chart_height > 0 {
        let grid = home_chart_grid(
            chart_activity,
            bounds,
            col_width as usize,
            chart_height as usize,
        );
        for row in grid {
            frame.render_widget(Paragraph::new(home_chart_row_line(&row)), col(y, 1));
            y += 1;
        }
    }

    let range_word = format!("{} ▾", app.home_activity_range.short_label());
    let range_width = range_word.chars().count() as u16;
    if caption_height > 0 {
        // Legend: one colored dot per agent, largest volume first — the same
        // order the chart stacks bottom-up.
        let groups = home_chart_groups(chart_activity, bounds);
        let mut spans: Vec<Span> = Vec::new();
        match app.home_chart_state() {
            LoadState::Loading => {
                // A cold usage cache re-parses whole log corpora, which can take minutes;
                // show which source is being backfilled so the scan doesn't read as a hang.
                let label = match crate::usage::usage_scan_progress() {
                    Some(progress) if app.home_chart_mode == HomeChartMode::Tokens => format!(
                        "{} scanning {} logs {}/{}…",
                        app.spinner(),
                        progress.source,
                        progress.done,
                        progress.total
                    ),
                    _ => format!("{} loading {}…", app.spinner(), app.home_chart_mode.label()),
                };
                spans.push(Span::styled(label, theme.muted));
            }
            LoadState::Loaded | LoadState::Empty => {
                let metric = match app.home_chart_mode {
                    HomeChartMode::Sessions if filtered_chart => {
                        format!(
                            "{plotted_count}/{total_count} matches{}",
                            if app.home_activity_partial && !app.home_chart_uses_search_results() {
                                " · partial"
                            } else {
                                ""
                            }
                        )
                    }
                    HomeChartMode::Sessions => format!(
                        "{plotted_count} sessions{}",
                        if app.home_activity_partial && !app.home_chart_uses_search_results() {
                            " · partial"
                        } else {
                            ""
                        }
                    ),
                    HomeChartMode::Tokens
                        if app.source == SourceChoice::Kiro
                            && activity_value_in_bounds(chart_activity, bounds) == 0 =>
                    {
                        "Token usage unavailable · Kiro reports credits".into()
                    }
                    HomeChartMode::Tokens => {
                        let total = activity_value_in_bounds(chart_activity, bounds);
                        format!(
                            "{} tokens{}",
                            compact_metric(total),
                            if app.home_token_activity_partial {
                                " · partial"
                            } else {
                                ""
                            }
                        )
                    }
                };
                spans.push(Span::styled(metric, theme.muted));
            }
            LoadState::Error(_) => spans.push(Span::styled(
                format!("{} unavailable", app.home_chart_mode.label()),
                theme.muted,
            )),
            _ => {}
        }
        if !groups.is_empty() {
            spans.push(Span::raw("  ·  "));
            for (label, color, _) in &groups {
                spans.push(Span::styled("● ", Style::default().fg(*color)));
                spans.push(Span::styled((*label).to_string(), theme.text));
                spans.push(Span::raw("  "));
            }
        }
        if spans.is_empty() {
            spans.push(Span::styled("memex", theme.focus));
        }
        let caption_cols = Layout::default()
            .direction(Direction::Horizontal)
            .constraints([
                Constraint::Min(1),
                Constraint::Length(2),
                Constraint::Length(range_width),
            ])
            .split(col(y, 1));
        frame.render_widget(
            Paragraph::new(Line::from(spans)).alignment(Alignment::Center),
            caption_cols[0],
        );
        app.home_range_area = caption_cols[2];
        y += 2;
    }

    // opencode-style input: a left accent bar spanning a padded three-row box.
    let input_area = col(y, 3);
    app.home_input_area = input_area;
    let input_focused = matches!(app.focus, Focus::Query);
    let bar_style = if input_focused {
        theme.accent
    } else {
        theme.muted
    };
    frame.render_widget(
        Paragraph::new(Line::from(Span::styled("▌", bar_style))),
        col(y, 1),
    );
    let mut input_spans = vec![Span::styled("▌  ", bar_style)];
    if app.query.is_empty() {
        if input_focused {
            input_spans.push(Span::styled(" ", theme.selection));
            input_spans.push(Span::styled(" search your sessions", theme.muted));
        } else {
            input_spans.push(Span::styled("search your sessions", theme.muted));
        }
    } else {
        input_spans.push(Span::styled(app.query.clone(), theme.text_bold));
        if input_focused {
            input_spans.push(Span::styled(" ", theme.selection));
        }
    }
    frame.render_widget(Paragraph::new(Line::from(input_spans)), col(y + 1, 1));
    frame.render_widget(
        Paragraph::new(Line::from(Span::styled("▌", bar_style))),
        col(y + 2, 1),
    );
    y += 4;

    // Header row: label on the left, machine/source/kind/project dropdown anchors on the right.
    let searching = !app.query.trim().is_empty();
    let mut header_area = col(y, 1);
    // The range filters the session list even when there is no chart caption.
    if !show_chart {
        let cols = Layout::horizontal([
            Constraint::Min(4),
            Constraint::Length(3),
            Constraint::Length(range_width),
        ])
        .split(header_area);
        header_area = cols[0];
        app.home_range_area = cols[2];
    }
    if app.home_range_area.width > 0 {
        frame.render_widget(
            Paragraph::new(Line::from(Span::styled(range_word, theme.accent)))
                .alignment(Alignment::Right),
            app.home_range_area,
        );
    }
    let mut header_spans = vec![Span::styled(
        if searching { "matches" } else { "recent" },
        theme.text_bold,
    )];
    if !app.results.is_empty() {
        header_spans.push(Span::styled(format!(" {}", app.results.len()), theme.muted));
    }
    if app.sessions_state == LoadState::Loading && !app.results.is_empty() {
        header_spans.push(Span::styled(format!("  {}", app.spinner()), theme.muted));
    }
    let machine_word = if app.home_machines.len() > 1 {
        format!(
            "{} ▾",
            if app.machine.is_empty() {
                "machines".to_string()
            } else {
                truncate_end(&app.machine, 12)
            }
        )
    } else {
        String::new()
    };
    let source_word = format!("{} ▾", app.source.label());
    let origin_word = format!(
        "{} ▾",
        match app.session_kind {
            crate::analytics::SessionKindFilter::Primary => "interactive",
            crate::analytics::SessionKindFilter::All => "all",
            crate::analytics::SessionKindFilter::Regular => "regular",
            crate::analytics::SessionKindFilter::Subagent => "subagent",
        }
    );
    let project_word = format!(
        "{} ▾",
        if app.project.trim().is_empty() {
            "projects".to_string()
        } else {
            truncate_end(&app.project, 16)
        }
    );
    let machine_width = machine_word.chars().count() as u16;
    let source_width = source_word.chars().count() as u16;
    let origin_width = origin_word.chars().count() as u16;
    let project_width_hdr = project_word.chars().count() as u16;
    let header_cols = Layout::default()
        .direction(Direction::Horizontal)
        .constraints([
            Constraint::Min(4),
            Constraint::Length(machine_width),
            Constraint::Length(if machine_width > 0 { 3 } else { 0 }),
            Constraint::Length(source_width),
            Constraint::Length(3),
            Constraint::Length(origin_width),
            Constraint::Length(3),
            Constraint::Length(project_width_hdr),
        ])
        .split(header_area);
    app.home_machine_area = header_cols[1];
    app.home_source_area = header_cols[3];
    app.home_kind_area = header_cols[5];
    app.home_project_area = header_cols[7];
    frame.render_widget(Paragraph::new(Line::from(header_spans)), header_cols[0]);
    let machine_style = if app.machine.is_empty() {
        theme.muted
    } else {
        theme.accent
    };
    let source_style = if app.source == SourceChoice::All {
        theme.muted
    } else {
        theme.accent
    };
    let kind_style = if app.session_kind == crate::analytics::SessionKindFilter::All {
        theme.muted
    } else {
        theme.accent
    };
    let project_style = if app.project.trim().is_empty() {
        theme.muted
    } else {
        theme.accent
    };
    if machine_width > 0 {
        frame.render_widget(
            Paragraph::new(Line::from(Span::styled(machine_word, machine_style))),
            header_cols[1],
        );
    }
    frame.render_widget(
        Paragraph::new(Line::from(Span::styled(source_word, source_style))),
        header_cols[3],
    );
    frame.render_widget(
        Paragraph::new(Line::from(Span::styled(origin_word, kind_style))),
        header_cols[5],
    );
    frame.render_widget(
        Paragraph::new(Line::from(Span::styled(project_word, project_style))),
        header_cols[7],
    );
    y += 1;

    // Grow the list with the terminal instead of a fixed sliver, but keep
    // breathing room below so the layout never runs to the very edge.
    let mut list_cap = home_list_capacity(area.height);
    if !show_chart {
        list_cap += home_chart_height(area.height) + 2; // chart, caption and spacer
    }
    let list_height = (area.y + area.height).saturating_sub(y).min(list_cap);
    if list_height == 0 {
        draw_home_dropdown(frame, app, theme, area);
        return;
    }
    let list_area = col(y, list_height);
    app.home_list_area = list_area;

    if app.results.is_empty() {
        let message = match &app.sessions_state {
            LoadState::Loading | LoadState::Empty if app.index_state == IndexState::Loading => {
                format!("{} Building conversation index…", app.spinner())
            }
            LoadState::Loading => format!("{} Loading conversations…", app.spinner()),
            LoadState::Error(message) => format!("Couldn’t load conversations: {message}"),
            _ if searching => "No matching conversations".to_string(),
            _ => "No conversations indexed yet".to_string(),
        };
        frame.render_widget(
            Paragraph::new(Line::from(Span::styled(message, theme.muted))),
            list_area,
        );
        draw_home_dropdown(frame, app, theme, area);
        return;
    }

    let (project_width, detail_width) = session_row_layout(&app.results, col_width as usize);
    app.refresh_render_matchers();
    let matchers = &app.render_matchers;
    let items: Vec<ListItem> = app
        .results
        .iter()
        .map(|session| {
            ListItem::new(session_result_line(
                session,
                matchers,
                project_width,
                detail_width,
                theme,
            ))
        })
        .collect();
    let highlight = if matches!(app.focus, Focus::List) {
        theme.selection
    } else {
        Style::default()
    };
    let list = List::new(items)
        .style(theme.text)
        .highlight_style(highlight)
        .highlight_symbol("");
    frame.render_stateful_widget(list, list_area, &mut app.selected);

    draw_home_dropdown(frame, app, theme, area);
}

fn draw_home_dropdown(frame: &mut ratatui::Frame, app: &mut App, theme: &Theme, area: Rect) {
    if app.home_dropdown == HomeDropdown::None {
        return;
    }
    let options = app.home_dropdown_options();
    if options.is_empty() {
        return;
    }
    let anchor = match app.home_dropdown {
        HomeDropdown::Range => app.home_range_area,
        HomeDropdown::Machine => app.home_machine_area,
        HomeDropdown::Source => app.home_source_area,
        HomeDropdown::Kind => app.home_kind_area,
        HomeDropdown::Project => app.home_project_area,
        HomeDropdown::None => Rect::default(),
    };
    if anchor.width == 0 {
        return;
    }
    let max_len = options.iter().map(|o| o.chars().count()).max().unwrap_or(8);
    let width = ((max_len as u16).clamp(8, 42) + 2).min(area.width);
    let x = anchor
        .right()
        .saturating_sub(width)
        .max(area.x)
        .min(area.right().saturating_sub(width));
    let y = anchor.bottom();
    let max_height = area.bottom().saturating_sub(y);
    let height = (options.len() as u16)
        .min(HOME_DROPDOWN_MAX_ROWS)
        .min(max_height);
    if height == 0 {
        return;
    }
    let popup = Rect {
        x,
        y,
        width,
        height,
    };
    app.home_dropdown_area = popup;
    frame.render_widget(Clear, popup);
    frame.render_widget(Block::default().style(theme.panel_alt), popup);
    let items: Vec<ListItem> = options
        .into_iter()
        .map(|option| ListItem::new(Line::from(Span::styled(format!(" {option}"), theme.text))))
        .collect();
    let list = List::new(items)
        .style(theme.text)
        .highlight_style(theme.selection)
        .highlight_symbol("");
    frame.render_stateful_widget(list, popup, &mut app.home_dropdown_state);
}

fn home_activity_bounds_at(
    points: &[HomeChartPoint],
    range: TimelineRange,
    now: u64,
) -> (u64, u64) {
    if let Some(since) = range.since_ms(now) {
        return (since, now.max(since.saturating_add(1)));
    }
    let min_seen = points
        .iter()
        .map(|point| point.timestamp_ms)
        .filter(|ts| *ts > 0)
        .min()
        .unwrap_or(now);
    let max_seen = points
        .iter()
        .map(|point| point.timestamp_ms)
        .filter(|ts| *ts > 0)
        .max()
        .unwrap_or(now);
    (min_seen, max_seen.max(min_seen.saturating_add(1)))
}

fn home_token_usage_query(
    source: SourceChoice,
    project: &str,
    grouping: ProjectGrouping,
    session_keys: Option<HashSet<(String, String)>>,
    range: TimelineRange,
    now: u64,
    cache_path: PathBuf,
) -> UsageQuery {
    UsageQuery {
        source: source.as_filter(),
        project: (!project.trim().is_empty()).then(|| project.to_string()),
        project_grouping: grouping,
        session_keys,
        since_ms: range.since_ms(now),
        until_ms: None,
        cost_mode: CostMode::Source,
        // The chart consumes `scan_usage_activity`, which projects points straight from
        // the memoized assembly; full event details are never materialized.
        include_events: false,
        include_reviews: false,
        cache_path: Some(cache_path),
        claude_sources: None,
        extra_paths: Default::default(),
        hourly: None,
        // Keystrokes and result updates re-run this query with different post-assembly
        // filters; reuse the assembled scan between them instead of re-reading logs. On a
        // large corpus assembly takes seconds even warm, so favor staleness (the chart lags
        // live sessions by up to a minute) over re-paying it on every interaction.
        memo_ttl_ms: 60_000,
    }
}

fn home_token_session_keys(sessions: &[SessionSummary]) -> HashSet<(String, String, String)> {
    sessions
        .iter()
        .map(|session| {
            (
                session.machine.clone(),
                session.source.label().to_string(),
                session.session_id.clone(),
            )
        })
        .collect()
}

fn activity_count_in_bounds(points: &[HomeChartPoint], bounds: (u64, u64)) -> usize {
    points
        .iter()
        .filter(|point| point.timestamp_ms >= bounds.0 && point.timestamp_ms <= bounds.1)
        .count()
}

fn activity_value_in_bounds(points: &[HomeChartPoint], bounds: (u64, u64)) -> u64 {
    points
        .iter()
        .filter(|point| point.timestamp_ms >= bounds.0 && point.timestamp_ms <= bounds.1)
        .fold(0u64, |sum, point| sum.saturating_add(point.value))
}

/// Per-agent totals for the visible home chart window, largest volume first.
/// Codex session and history records collapse into one "codex" group via their
/// shared label.
fn home_chart_groups(
    points: &[HomeChartPoint],
    bounds: (u64, u64),
) -> Vec<(&'static str, Color, u64)> {
    let mut totals: Vec<(&'static str, Color, u64)> = Vec::new();
    for point in points {
        if point.timestamp_ms < bounds.0 || point.timestamp_ms > bounds.1 {
            continue;
        }
        let label = point.source.label();
        if let Some(entry) = totals.iter_mut().find(|(l, _, _)| *l == label) {
            entry.2 = entry.2.saturating_add(point.value);
        } else {
            totals.push((label, source_color(point.source), point.value));
        }
    }
    totals.sort_by(|a, b| b.2.cmp(&a.2).then_with(|| a.0.cmp(b.0)));
    totals
}

/// Builds the stacked activity chart: each column is a time bucket whose dot
/// levels are split among agents proportionally, biggest group at the bottom.
/// Returns rows top-to-bottom of (glyph, color) cells.
fn home_chart_grid(
    points: &[HomeChartPoint],
    bounds: (u64, u64),
    width: usize,
    height: usize,
) -> Vec<Vec<(char, Color)>> {
    let height = height.max(1);
    if width == 0 {
        return Vec::new();
    }
    let groups = home_chart_groups(points, bounds);
    let group_buckets: Vec<Vec<u64>> = groups
        .iter()
        .map(|(label, _, _)| home_bucket_values(points, label, bounds, width))
        .collect();
    let totals: Vec<u64> = (0..width)
        .map(|col| {
            group_buckets
                .iter()
                .fold(0u64, |sum, buckets| sum.saturating_add(buckets[col]))
        })
        .collect();
    let max_total = totals.iter().copied().max().unwrap_or(0);
    let mut grid = vec![vec![(' ', COLOR_MUTED); width]; height];
    for col in 0..width {
        let total = totals[col];
        if total == 0 {
            continue;
        }
        let level = weighted_density_level(total, max_total, height * 4);
        let mut dot_colors: Vec<Color> = Vec::with_capacity(level);
        let mut cum = 0u64;
        for (group_idx, (_, color, _)) in groups.iter().enumerate() {
            cum = cum.saturating_add(group_buckets[group_idx][col]);
            let boundary = ((cum as u128 * level as u128) / total as u128) as usize;
            while dot_colors.len() < boundary {
                dot_colors.push(*color);
            }
        }
        for (row_idx, row) in grid.iter_mut().enumerate() {
            let base = (height - 1 - row_idx) * 4;
            let fill = level.saturating_sub(base).min(4);
            if fill == 0 {
                continue;
            }
            let color = dot_colors[base + (fill - 1) / 2];
            row[col] = (HOME_BRAILLE[fill], color);
        }
    }
    grid
}

fn home_bucket_values(
    points: &[HomeChartPoint],
    label: &str,
    bounds: (u64, u64),
    width: usize,
) -> Vec<u64> {
    if width == 0 {
        return Vec::new();
    }
    let mut buckets = vec![0u64; width];
    let span = bounds.1.saturating_sub(bounds.0).max(1);
    for point in points.iter().filter(|point| {
        point.source.label() == label
            && point.timestamp_ms >= bounds.0
            && point.timestamp_ms <= bounds.1
    }) {
        let offset = point.timestamp_ms.saturating_sub(bounds.0);
        let mut idx = ((offset as u128 * width as u128) / span as u128) as usize;
        if idx >= width {
            idx = width - 1;
        }
        buckets[idx] = buckets[idx].saturating_add(point.value);
    }
    buckets
}

fn weighted_density_level(value: u64, max: u64, levels: usize) -> usize {
    if value == 0 || max == 0 || levels == 0 {
        return 0;
    }
    (value as u128 * levels as u128).div_ceil(max as u128) as usize
}

fn compact_metric(value: u64) -> String {
    const UNITS: [(u64, &str); 4] = [
        (1_000_000_000_000, "T"),
        (1_000_000_000, "B"),
        (1_000_000, "M"),
        (1_000, "K"),
    ];
    for (divisor, suffix) in UNITS {
        if value >= divisor {
            let scaled = value as f64 / divisor as f64;
            if scaled >= 10.0 {
                return format!("{scaled:.0}{suffix}");
            }
            return format!("{scaled:.1}{suffix}");
        }
    }
    value.to_string()
}

fn session_chart_groups(events: &[(SourceKind, u64)]) -> Vec<(&'static str, Color, usize)> {
    let mut totals: Vec<(&'static str, Color, usize)> = Vec::new();
    for (kind, _) in events {
        let label = kind.label();
        if let Some(entry) = totals.iter_mut().find(|(l, _, _)| *l == label) {
            entry.2 += 1;
        } else {
            totals.push((label, source_color(*kind), 1));
        }
    }
    totals.sort_by(|a, b| b.2.cmp(&a.2).then_with(|| a.0.cmp(b.0)));
    totals
}

fn home_chart_row_line(cells: &[(char, Color)]) -> Line<'static> {
    let mut spans = Vec::new();
    let mut run = String::new();
    let mut run_color: Option<Color> = None;
    for (ch, color) in cells {
        if run_color != Some(*color) {
            if !run.is_empty() {
                spans.push(Span::styled(
                    std::mem::take(&mut run),
                    Style::default().fg(run_color.unwrap_or(COLOR_MUTED)),
                ));
            }
            run_color = Some(*color);
        }
        run.push(*ch);
    }
    if !run.is_empty() {
        spans.push(Span::styled(
            run,
            Style::default().fg(run_color.unwrap_or(COLOR_MUTED)),
        ));
    }
    Line::from(spans)
}

fn timeline_chart_grid(
    events: &[(SourceKind, u64)],
    bounds: (u64, u64),
    width: usize,
    height: usize,
    density_max: usize,
) -> Vec<Vec<(char, Color)>> {
    let height = height.max(1);
    if width == 0 {
        return Vec::new();
    }
    let groups = session_chart_groups(events);
    let group_buckets: Vec<Vec<usize>> = groups
        .iter()
        .map(|(label, _, _)| {
            let timestamps: Vec<u64> = events
                .iter()
                .filter(|(kind, _)| kind.label() == *label)
                .map(|(_, ts)| *ts)
                .collect();
            timeline_bucket_counts(&timestamps, bounds, width)
        })
        .collect();
    let mut grid = vec![vec![(' ', COLOR_MUTED); width]; height];
    for col in 0..width {
        let total: usize = group_buckets.iter().map(|buckets| buckets[col]).sum();
        let level = timeline_density_level(total, density_max, height * 4);
        if level == 0 {
            continue;
        }
        let mut colors = Vec::with_capacity(level);
        let mut cumulative = 0usize;
        for (group_idx, (_, color, _)) in groups.iter().enumerate() {
            cumulative += group_buckets[group_idx][col];
            let boundary = (cumulative * level) / total;
            while colors.len() < boundary {
                colors.push(*color);
            }
        }
        for (row_idx, row) in grid.iter_mut().enumerate() {
            let base = (height - 1 - row_idx) * 4;
            let fill = level.saturating_sub(base).min(4);
            if fill > 0 {
                row[col] = (HOME_BRAILLE[fill], colors[base + (fill - 1) / 2]);
            }
        }
    }
    grid
}

fn timeline_chart_row_line(cells: &[(char, Color)], selected: bool) -> Line<'static> {
    let mut line = home_chart_row_line(cells);
    if selected {
        for span in &mut line.spans {
            span.style = span
                .style
                .bg(COLOR_SELECTION_BG)
                .add_modifier(Modifier::BOLD);
        }
    }
    line
}

/// Renders a window of `text` around the first query-term hit, with every
/// term occurrence inside the window emphasized. Falls back to a plain
/// truncated snippet when no term matches literally (e.g. embedding hits).
fn match_context_spans(
    text: &str,
    matchers: &[regex::Regex],
    width: usize,
    theme: &Theme,
) -> Vec<Span<'static>> {
    if width == 0 {
        return Vec::new();
    }
    let chars: Vec<char> = text.chars().collect();
    let mut matches: Vec<(usize, usize, usize)> = matchers
        .iter()
        .enumerate()
        .flat_map(|(matcher_index, matcher)| {
            matcher.find_iter(text).map(move |found| {
                let start = text[..found.start()].chars().count();
                let len = text[found.start()..found.end()].chars().count();
                (start, start + len, matcher_index)
            })
        })
        .collect();
    matches.sort_unstable_by_key(|(start, _, matcher_index)| (*start, *matcher_index));
    let first = matches.first().map(|(start, _, _)| *start);
    let Some(first) = first else {
        return vec![Span::styled(truncate_end(text, width), theme.muted)];
    };
    let start = first.saturating_sub(width / 3);
    let end = (start + width).min(chars.len());

    let mut spans = Vec::new();
    if start > 0 {
        spans.push(Span::styled("…", theme.muted));
    }
    let mut i = start;
    while i < end {
        let next = matches
            .iter()
            .find(|(match_start, _, _)| *match_start >= i && *match_start < end);
        match next {
            Some(&(pos, match_end, _)) => {
                if pos > i {
                    spans.push(Span::styled(
                        chars[i..pos].iter().collect::<String>(),
                        theme.muted,
                    ));
                }
                let match_end = match_end.min(end);
                spans.push(Span::styled(
                    chars[pos..match_end].iter().collect::<String>(),
                    theme.text_bold,
                ));
                i = match_end;
            }
            None => {
                spans.push(Span::styled(
                    chars[i..end].iter().collect::<String>(),
                    theme.muted,
                ));
                i = end;
            }
        }
    }
    if end < chars.len() {
        spans.push(Span::styled("…", theme.muted));
    }
    spans
}

fn source_choice_matches_storage_label(choice: SourceChoice, label: &str) -> bool {
    match choice {
        SourceChoice::Claude => label == "claude",
        SourceChoice::Codex => SourceFilter::Codex.storage_labels().contains(&label),
        SourceChoice::Opencode => label == "opencode",
        SourceChoice::Cursor => label == "cursor",
        SourceChoice::Pi => label == "pi",
        SourceChoice::Omp => label == "omp",
        SourceChoice::OpenClaw => label == "openclaw",
        SourceChoice::Copilot => label == "copilot",
        SourceChoice::Grok => label == "grok",
        SourceChoice::Hermes => label == "hermes",
        SourceChoice::Jcode => label == "jcode",
        SourceChoice::Muse => label == "muse",
        SourceChoice::Antigravity => label == "antigravity",
        SourceChoice::Bob => label == "bob",
        SourceChoice::Zcode => label == "zcode",
        SourceChoice::Kilocode => label == "kilocode",
        SourceChoice::Kimi => label == "kimi",
        SourceChoice::Goose => label == "goose",
        SourceChoice::Chatgpt => label == "chatgpt",
        SourceChoice::ClaudeAi => label == "claude-ai",
        SourceChoice::Kiro => label == "kiro",
        SourceChoice::All => false,
    }
}

fn source_color(source: SourceKind) -> Color {
    match source {
        SourceKind::Claude => Color::Rgb(214, 138, 88),
        SourceKind::Codex => Color::Rgb(160, 180, 200),
        SourceKind::Opencode => Color::Rgb(150, 180, 150),
        SourceKind::Cursor => Color::Rgb(170, 150, 200),
        SourceKind::Pi => Color::Rgb(120, 190, 190),
        SourceKind::Omp => Color::Rgb(100, 170, 170),
        SourceKind::OpenClaw => Color::Rgb(235, 160, 110),
        SourceKind::Copilot => Color::Rgb(140, 160, 220),
        SourceKind::Grok => Color::Rgb(255, 120, 90),
        SourceKind::Hermes => Color::Rgb(190, 150, 220),
        SourceKind::Jcode => Color::Rgb(220, 140, 180),
        SourceKind::Muse => Color::Rgb(180, 130, 240),
        SourceKind::Antigravity => Color::Rgb(120, 200, 140),
        SourceKind::Bob => Color::Rgb(100, 150, 255),
        SourceKind::Zcode => Color::Rgb(96, 222, 228),
        SourceKind::Kilocode => Color::Rgb(255, 122, 189),
        SourceKind::Kimi => Color::Rgb(86, 170, 255),
        SourceKind::Goose => Color::Rgb(255, 173, 66),
        SourceKind::Chatgpt => Color::Rgb(116, 170, 156),
        SourceKind::ClaudeAi => Color::Rgb(204, 120, 92),
        SourceKind::Kiro => Color::Rgb(180, 130, 240),
    }
}

/// Widest project name among the visible results, clamped so one long name
/// can't push the detail column off screen.
fn results_project_width(results: &[SessionSummary]) -> usize {
    results
        .iter()
        .take(60)
        .map(|session| displayed_project(session).chars().count())
        .max()
        .unwrap_or(8)
        .clamp(6, 24)
}

/// Columns consumed by everything before the detail text in a session row:
/// relative time, source dot + label, project column, and the gaps between.
const SESSION_SOURCE_WIDTH: usize = 11;

fn session_row_fixed_cols(project_width: usize) -> usize {
    4 + 2 + 2 + SESSION_SOURCE_WIDTH + 1 + project_width + 2
}

/// Splits a row of `total_width` cells into (project_width, detail_width):
/// the project column takes its natural width, shrinking on narrow rows so
/// the match-context detail keeps a readable minimum.
fn session_row_layout(results: &[SessionSummary], total_width: usize) -> (usize, usize) {
    const MIN_DETAIL: usize = 16;
    let project_width = results_project_width(results)
        .min(total_width.saturating_sub(session_row_fixed_cols(0) + MIN_DETAIL))
        .max(8);
    let detail_width = total_width.saturating_sub(session_row_fixed_cols(project_width));
    (project_width, detail_width)
}

/// One session as a mini search result — the home-screen list row, shared by
/// the browse Sessions panel: time, source, project, then the match context
/// (or the session id when there's no snippet to show).
fn session_result_line(
    session: &SessionSummary,
    matchers: &[regex::Regex],
    project_width: usize,
    detail_width: usize,
    theme: &Theme,
) -> Line<'static> {
    let ts = format_relative_ts(session.last_ts);
    let project = displayed_project(session);
    let mut spans = vec![
        Span::styled(format!("{ts:>4}"), theme.accent),
        Span::raw("  "),
        Span::styled("●", Style::default().fg(source_color(session.source))),
        Span::raw(" "),
        Span::styled(
            format!(
                "{:<width$}",
                session.source.label(),
                width = SESSION_SOURCE_WIDTH
            ),
            theme.muted,
        ),
        Span::raw(" "),
        Span::styled(
            format!(
                "{:<width$}",
                truncate_middle(&project, project_width),
                width = project_width
            ),
            theme.text,
        ),
        Span::raw("  "),
    ];
    // Show label/title when there is no search snippet (recent/home view), badge subagents
    let is_subagent = session
        .conversation_kind
        .as_deref()
        .is_some_and(|k| k != "main");
    if session.snippet.is_empty() {
        if let Some(label) = session.label.as_deref().filter(|s| !s.is_empty()) {
            let mut detail = truncate_middle(&strip_ansi_and_controls(label), detail_width);
            if is_subagent {
                // Prepend a subtle subagent indicator; keep width calculation simple
                detail = format!("[sub] {detail}");
                if detail.chars().count() > detail_width {
                    detail = truncate_middle(&detail, detail_width);
                }
            }
            spans.push(Span::styled(detail, theme.text));
        } else if !session.title.is_empty() {
            let title = strip_ansi_and_controls(&session.title);
            let mut detail = truncate_end(&title, detail_width);
            if is_subagent {
                detail = format!("[sub] {detail}");
                if detail.chars().count() > detail_width {
                    detail = truncate_middle(&detail, detail_width);
                }
            }
            spans.push(Span::styled(detail, theme.text));
        } else {
            spans.push(Span::styled(
                truncate_middle(&session.session_id, detail_width),
                theme.muted,
            ));
        }
    } else {
        let snippet = strip_ansi_and_controls(&session.snippet);
        let badge = match &session.matched_in {
            // The hit came from a child rolled up onto this session.
            Some(child) => Some(format!("[via {}] ", short_kind(&child.kind))),
            None => is_subagent.then(|| "[sub] ".to_string()),
        };
        let mut snippet_width = detail_width;
        if let Some(badge) = badge {
            snippet_width = snippet_width.saturating_sub(badge.chars().count());
            spans.push(Span::styled(
                badge,
                Style::default().fg(Color::Rgb(160, 120, 80)),
            ));
        }
        spans.extend(match_context_spans(
            &snippet,
            matchers,
            snippet_width,
            theme,
        ));
    }
    Line::from(spans)
}

fn short_kind(kind: &str) -> &str {
    match kind {
        "subagent" => "sub",
        "sidechain" => "side",
        "compaction" => "compact",
        other => other,
    }
}

fn displayed_project(session: &SessionSummary) -> String {
    if session.machine == LOCAL_MACHINE_ID {
        session.project.clone()
    } else {
        format!("{}:{}", session.machine, session.project)
    }
}

fn truncate_end(value: &str, width: usize) -> String {
    if width == 0 {
        return String::new();
    }
    if value.chars().count() <= width {
        return value.to_string();
    }
    if width <= 1 {
        return "…".to_string();
    }
    let mut out: String = value.chars().take(width - 1).collect();
    out.push('…');
    out
}

fn draw_query_bar(frame: &mut ratatui::Frame, app: &App, theme: &Theme, area: Rect) {
    frame.render_widget(Block::default().style(theme.panel), area);
    let inner = inset(area, PANEL_PAD_X, PANEL_PAD_X, 0, 0);

    // Active field: bold label, bright value, and a single block-cursor cell so
    // it reads like a standard terminal input; inactive fields stay muted context.
    let mut left: Vec<Span> = Vec::new();
    let mut push_field =
        |label: &str, value: &str, placeholder: &str, active: bool, first: bool| {
            if !first {
                left.push(Span::raw("   "));
            }
            left.push(Span::styled(
                format!("{label} "),
                if active { theme.focus } else { theme.muted },
            ));
            if active {
                if !value.is_empty() {
                    left.push(Span::styled(value.to_string(), theme.text_bold));
                }
                // A reverse-video space is the conventional block cursor.
                left.push(Span::styled(" ", theme.selection));
            } else if value.is_empty() {
                left.push(Span::styled(placeholder.to_string(), theme.muted));
            } else {
                left.push(Span::styled(value.to_string(), theme.text));
            }
        };

    push_field(
        "query",
        &app.query,
        "<empty>",
        matches!(app.focus, Focus::Query),
        true,
    );
    push_field(
        "project",
        &app.project,
        "<any>",
        matches!(app.focus, Focus::Project),
        false,
    );
    push_field(
        "find",
        &app.find_query,
        "<none>",
        matches!(app.focus, Focus::Find),
        false,
    );

    let right = Line::from(vec![
        Span::styled("source ", theme.muted),
        Span::styled(app.source.label(), theme.accent),
    ]);
    let right_width = right.width() as u16;

    let cols = Layout::default()
        .direction(Direction::Horizontal)
        .constraints([Constraint::Min(10), Constraint::Length(right_width)])
        .split(inner);

    frame.render_widget(Paragraph::new(Line::from(left)), cols[0]);
    frame.render_widget(Paragraph::new(right).alignment(Alignment::Right), cols[1]);
}

fn draw_body(frame: &mut ratatui::Frame, app: &mut App, theme: &Theme, area: Rect) {
    if app.layout_mode == LayoutMode::Detail {
        app.list_area = Rect::default();
        app.project_area = None;
        app.dragging = false;
        app.preview_area = draw_preview_panel(frame, app, theme, area);
        return;
    }

    if app.layout_mode == LayoutMode::List {
        app.preview_area = Rect::default();
        app.dragging = false;
        let mut project_area = None;
        let mut sessions_area = area;
        if matches!(app.focus, Focus::Project) {
            let chunks = Layout::default()
                .direction(Direction::Vertical)
                .constraints([Constraint::Length(PROJECT_PANEL_HEIGHT), Constraint::Min(5)])
                .split(area);
            project_area = Some(chunks[0]);
            sessions_area = chunks[1];
        }
        if let Some(project_area) = project_area {
            let content_area = draw_project_panel(frame, app, theme, project_area);
            app.project_area = Some(content_area);
        } else {
            app.project_area = None;
        }
        app.list_area = draw_sessions_panel(frame, app, theme, sessions_area);
        return;
    }

    if app.layout_mode == LayoutMode::Timeline {
        app.preview_area = Rect::default();
        app.project_area = None;
        app.dragging = false;
        app.list_area = draw_project_timeline(frame, app, theme, area);
        return;
    }

    let min_left = 20u16;
    let min_right = 24u16;
    let total = area.width.max(min_left + min_right + SPLIT_GAP);
    let mut left_width = app.left_width.unwrap_or(total.saturating_mul(45) / 100);
    left_width = left_width.clamp(min_left, total.saturating_sub(min_right + SPLIT_GAP));
    app.left_width = Some(left_width);

    let chunks = Layout::default()
        .direction(Direction::Horizontal)
        .constraints([
            Constraint::Length(left_width),
            Constraint::Length(SPLIT_GAP),
            Constraint::Min(min_right),
        ])
        .split(area);

    if SPLIT_GAP > 0 {
        draw_split_divider(frame, chunks[1]);
    }

    let mut project_area = None;
    let mut sessions_area = chunks[0];
    if matches!(app.focus, Focus::Project) {
        let left_chunks = Layout::default()
            .direction(Direction::Vertical)
            .constraints([Constraint::Length(PROJECT_PANEL_HEIGHT), Constraint::Min(5)])
            .split(chunks[0]);
        project_area = Some(left_chunks[0]);
        sessions_area = left_chunks[1];
    }

    if let Some(project_area) = project_area {
        let content_area = draw_project_panel(frame, app, theme, project_area);
        app.project_area = Some(content_area);
    } else {
        app.project_area = None;
    }

    let list_content = draw_sessions_panel(frame, app, theme, sessions_area);
    app.list_area = list_content;
    app.preview_area = draw_preview_panel(frame, app, theme, chunks[2]);
}

fn draw_sessions_panel(
    frame: &mut ratatui::Frame,
    app: &mut App,
    theme: &Theme,
    area: Rect,
) -> Rect {
    frame.render_widget(Block::default().style(theme.panel), area);
    let right_pad = if app.layout_mode == LayoutMode::Split {
        PANEL_SPLIT_PAD_X
    } else {
        PANEL_PAD_X
    };
    let inner = inset(area, PANEL_PAD_X, right_pad, 0, 0);
    let header = Rect {
        x: inner.x,
        y: inner.y,
        width: inner.width,
        height: PANEL_TITLE_HEIGHT.min(inner.height),
    };
    let content = Rect {
        x: inner.x,
        y: inner.y.saturating_add(PANEL_TITLE_HEIGHT),
        width: inner.width,
        height: inner.height.saturating_sub(PANEL_TITLE_HEIGHT),
    };
    let title_style = if matches!(app.focus, Focus::List) {
        theme.focus
    } else {
        theme.text_bold
    };
    let mut title_spans = vec![Span::styled("Sessions", title_style)];
    if app.sessions_state == LoadState::Loading && !app.results.is_empty() {
        title_spans.push(Span::styled(
            format!("  {} loading", app.spinner()),
            theme.muted,
        ));
    }
    let title = Paragraph::new(Line::from(title_spans));
    frame.render_widget(title, header);

    let list_items: Vec<ListItem> = if app.results.is_empty() {
        let message = match &app.sessions_state {
            LoadState::Loading | LoadState::Empty if app.index_state == IndexState::Loading => {
                format!("{} Building conversation index…", app.spinner())
            }
            LoadState::Loading => format!("{} Loading conversations…", app.spinner()),
            LoadState::Error(message) => format!("Couldn’t load conversations: {message}"),
            LoadState::Empty | LoadState::Loaded | LoadState::Idle => match &app.index_state {
                IndexState::Error(message) => {
                    format!("Couldn’t build conversation index: {message}")
                }
                IndexState::Idle
                    if app.query.trim().is_empty()
                        && app.project.trim().is_empty()
                        && app.source == SourceChoice::All =>
                {
                    "No conversations indexed · press i to index".to_string()
                }
                _ => "No conversations found".to_string(),
            },
        };
        vec![ListItem::new(Line::from(Span::styled(
            message,
            theme.muted,
        )))]
    } else {
        // Same mini-search-result rows as the home screen list.
        let (project_width, detail_width) =
            session_row_layout(&app.results, content.width as usize);
        app.refresh_render_matchers();
        let matchers = &app.render_matchers;
        app.results
            .iter()
            .map(|session| {
                ListItem::new(session_result_line(
                    session,
                    matchers,
                    project_width,
                    detail_width,
                    theme,
                ))
            })
            .collect()
    };

    let list = List::new(list_items)
        .style(theme.text)
        .highlight_style(theme.selection)
        .highlight_symbol("");

    frame.render_stateful_widget(list, content, &mut app.selected);
    content
}

fn draw_project_timeline(
    frame: &mut ratatui::Frame,
    app: &mut App,
    theme: &Theme,
    area: Rect,
) -> Rect {
    frame.render_widget(Block::default().style(theme.panel), area);
    let inner = inset(area, PANEL_PAD_X, PANEL_PAD_X, PANEL_PAD_Y, PANEL_PAD_Y);
    let content = Rect {
        x: inner.x,
        y: inner.y,
        width: inner.width,
        height: inner.height,
    };

    if app.timeline_rows.is_empty() {
        let message = match &app.timeline_state {
            LoadState::Loading => format!("{} Loading project timeline…", app.spinner()),
            LoadState::Error(message) => format!("Couldn’t load timeline: {message}"),
            _ => "No sessions in this window".to_string(),
        };
        frame.render_widget(
            Paragraph::new(Line::from(Span::styled(message, theme.muted))),
            content,
        );
        return content;
    }

    let all_events: Vec<(SourceKind, u64)> = app
        .timeline_rows
        .iter()
        .flat_map(|row| row.session_events.iter().copied())
        .collect();
    let range = timeline_bounds(&app.timeline_rows, app.timeline_range);
    let groups = session_chart_groups(&all_events);
    let legend = Line::from(
        groups
            .iter()
            .flat_map(|(label, color, _)| {
                [
                    Span::styled("● ", Style::default().fg(*color)),
                    Span::styled((*label).to_string(), theme.text),
                    Span::raw("  "),
                ]
            })
            .collect::<Vec<_>>(),
    );
    frame.render_widget(
        Paragraph::new(legend),
        Rect {
            height: 1,
            ..content
        },
    );

    let rows_area = Rect {
        x: content.x,
        y: content.y.saturating_add(1),
        width: content.width,
        height: content.height.saturating_sub(1),
    };
    let row_height = app
        .timeline_density
        .row_height()
        .min(rows_area.height.max(1));
    let rows_visible = if rows_area.height == 0 {
        0
    } else {
        (rows_area.height / row_height).max(1) as usize
    };
    let start = app.timeline_scroll.min(app.timeline_rows.len());
    let end = if rows_visible == 0 {
        start
    } else {
        (start + rows_visible).min(app.timeline_rows.len())
    };
    let project_width = timeline_project_width(&app.timeline_rows[start..end], content.width);
    let count_width = 5u16;
    let last_width = 4u16;
    let chart_width = timeline_chart_width(content.width, project_width, count_width, last_width);
    let row_widths = [
        Constraint::Length(project_width),
        Constraint::Length(chart_width as u16),
        Constraint::Length(1),
        Constraint::Length(count_width),
        Constraint::Length(1),
        Constraint::Length(last_width),
    ];
    let density_max = timeline_density_max(&app.timeline_rows[start..end], range, chart_width);

    for (line_idx, row) in app.timeline_rows[start..end].iter().enumerate() {
        let absolute_idx = start + line_idx;
        let is_selected = absolute_idx == app.timeline_selected;
        let row_area = Rect {
            x: rows_area.x,
            y: rows_area
                .y
                .saturating_add((line_idx as u16).saturating_mul(row_height)),
            width: rows_area.width,
            height: row_height,
        };
        if is_selected {
            frame.render_widget(Block::default().style(theme.selection), row_area);
        }
        let cols = Layout::default()
            .direction(Direction::Horizontal)
            .constraints(row_widths)
            .split(row_area);
        let label_area = Rect {
            height: 1,
            ..cols[0]
        };
        let count_area = Rect {
            height: 1,
            ..cols[3]
        };
        let last_area = Rect {
            height: 1,
            ..cols[5]
        };
        frame.render_widget(
            Paragraph::new(truncate_middle(&row.project, label_area.width as usize)).style(
                if is_selected {
                    theme.selection
                } else {
                    theme.text
                },
            ),
            label_area,
        );
        let chart_lines = timeline_chart_grid(
            &row.session_events,
            range,
            cols[1].width as usize,
            row_height as usize,
            density_max,
        );
        for (chart_idx, chart) in chart_lines.into_iter().enumerate() {
            let chart_area = Rect {
                y: cols[1].y.saturating_add(chart_idx as u16),
                height: 1,
                ..cols[1]
            };
            frame.render_widget(
                Paragraph::new(timeline_chart_row_line(&chart, is_selected)),
                chart_area,
            );
        }
        frame.render_widget(
            Paragraph::new(row.session_count.to_string())
                .style(if is_selected {
                    theme.selection
                } else {
                    theme.accent
                })
                .alignment(Alignment::Right),
            count_area,
        );
        frame.render_widget(
            Paragraph::new(format_relative_ts(row.last_ts)).style(if is_selected {
                theme.selection
            } else {
                theme.accent
            }),
            last_area,
        );
    }
    content
}

fn draw_project_panel(
    frame: &mut ratatui::Frame,
    app: &mut App,
    theme: &Theme,
    area: Rect,
) -> Rect {
    frame.render_widget(Block::default().style(theme.panel_alt), area);
    let inner = panel_inner_before_split(area, app.layout_mode == LayoutMode::Split);
    let header = Rect {
        x: inner.x,
        y: inner.y,
        width: inner.width,
        height: PANEL_TITLE_HEIGHT.min(inner.height),
    };
    let content = Rect {
        x: inner.x,
        y: inner.y.saturating_add(PANEL_TITLE_HEIGHT),
        width: inner.width,
        height: inner.height.saturating_sub(PANEL_TITLE_HEIGHT),
    };
    let title_style = if matches!(app.focus, Focus::Project) {
        theme.focus
    } else {
        theme.text_bold
    };
    let title = Paragraph::new(Line::from(Span::styled("Projects", title_style)));
    frame.render_widget(title, header);

    let project_items: Vec<ListItem> = if app.project_options.is_empty() {
        let message = match &app.project_state {
            LoadState::Loading => format!("{} Loading projects…", app.spinner()),
            LoadState::Error(message) => format!("Couldn’t load projects: {message}"),
            _ if !app.project.is_empty() => "No matching projects".to_string(),
            _ => "No projects found".to_string(),
        };
        vec![ListItem::new(Line::from(Span::styled(
            message,
            theme.muted,
        )))]
    } else {
        app.project_options
            .iter()
            .map(|project| ListItem::new(Line::from(Span::styled(project.as_str(), theme.text))))
            .collect()
    };
    let project_list = List::new(project_items)
        .style(theme.text)
        .highlight_style(theme.selection)
        .highlight_symbol("");
    let mut project_state = ListState::default();
    if !app.project_options.is_empty() {
        project_state.select(Some(
            app.project_selected
                .min(app.project_options.len().saturating_sub(1)),
        ));
    }
    frame.render_stateful_widget(project_list, content, &mut project_state);
    content
}

fn draw_preview_panel(
    frame: &mut ratatui::Frame,
    app: &mut App,
    theme: &Theme,
    area: Rect,
) -> Rect {
    frame.render_widget(Block::default().style(theme.panel_alt), area);
    let inner = panel_inner_after_split(area);
    let header = Rect {
        x: inner.x,
        y: inner.y,
        width: inner.width,
        height: PANEL_TITLE_HEIGHT.min(inner.height),
    };
    let content = Rect {
        x: inner.x,
        y: inner.y.saturating_add(PANEL_TITLE_HEIGHT),
        width: inner.width,
        height: inner.height.saturating_sub(PANEL_TITLE_HEIGHT),
    };
    let detail_title = match app.preview_mode {
        PreviewMode::Matches => "Preview · Matches",
        PreviewMode::History => "Preview · History",
    };
    let title_style = if matches!(app.focus, Focus::Preview | Focus::Find) {
        theme.focus
    } else {
        theme.text_bold
    };
    let title = Paragraph::new(Line::from(Span::styled(detail_title, title_style)));
    frame.render_widget(title, header);
    if app.detail_state == LoadState::Loading {
        frame.render_widget(
            Paragraph::new(Line::from(Span::styled(
                format!("{} Loading preview…", app.spinner()),
                theme.muted,
            ))),
            content,
        );
        return content;
    }
    if let LoadState::Error(message) = &app.detail_state
        && app.detail_lines.is_empty()
    {
        frame.render_widget(
            Paragraph::new(Line::from(Span::styled(
                format!("Couldn’t load preview: {message}"),
                theme.muted,
            ))),
            content,
        );
        return content;
    }
    if app.detail_layout_width != content.width {
        app.detail_line_offsets = preview_line_offsets(&app.detail_lines, theme, content.width);
        app.detail_rendered_height = app.detail_line_offsets.last().copied().unwrap_or(0);
        app.detail_layout_width = content.width;
    }
    let max_scroll = app
        .detail_rendered_height
        .saturating_sub(content.height as usize);
    app.detail_scroll = app.detail_scroll.min(max_scroll);
    let (visible_range, local_scroll) = preview_line_window(
        &app.detail_line_offsets,
        app.detail_scroll,
        content.height as usize,
    );
    let rendered_lines: Vec<Line> = app.detail_lines[visible_range]
        .iter()
        .map(|line| render_preview_line(line, theme))
        .collect();
    let detail = Paragraph::new(rendered_lines)
        .style(theme.text)
        .wrap(Wrap { trim: true })
        .scroll((local_scroll.min(u16::MAX as usize) as u16, 0));
    frame.render_widget(detail, content);
    content
}

fn draw_quick_popup(frame: &mut ratatui::Frame, app: &mut App, theme: &Theme, area: Rect) -> Rect {
    let popup = quick_popup_area(area);
    frame.render_widget(Clear, popup);
    frame.render_widget(Block::default().style(theme.panel_alt), popup);

    let inner = panel_inner(popup);
    let header = Rect {
        x: inner.x,
        y: inner.y,
        width: inner.width,
        height: PANEL_TITLE_HEIGHT.min(inner.height),
    };
    let content = Rect {
        x: inner.x,
        y: inner.y.saturating_add(PANEL_TITLE_HEIGHT),
        width: inner.width,
        height: inner.height.saturating_sub(PANEL_TITLE_HEIGHT),
    };

    let title = Line::from(vec![
        Span::styled("Quick matches", theme.text_bold),
        Span::styled("  enter history  esc close", theme.muted),
    ]);
    frame.render_widget(Paragraph::new(title), header);

    if app.quick_layout_width != content.width {
        app.quick_line_offsets = preview_line_offsets(&app.quick_lines, theme, content.width);
        app.quick_rendered_height = app.quick_line_offsets.last().copied().unwrap_or(0);
        app.quick_layout_width = content.width;
    }
    let max_scroll = app
        .quick_rendered_height
        .saturating_sub(content.height as usize);
    app.quick_scroll = app.quick_scroll.min(max_scroll);
    let (visible_range, local_scroll) = preview_line_window(
        &app.quick_line_offsets,
        app.quick_scroll,
        content.height as usize,
    );
    let rendered_lines: Vec<Line> = app.quick_lines[visible_range]
        .iter()
        .map(|line| render_preview_line(line, theme))
        .collect();
    let detail = Paragraph::new(rendered_lines)
        .style(theme.text)
        .wrap(Wrap { trim: true })
        .scroll((local_scroll.min(u16::MAX as usize) as u16, 0));
    frame.render_widget(detail, content);
    content
}

fn draw_footer(frame: &mut ratatui::Frame, app: &App, theme: &Theme, area: Rect) {
    frame.render_widget(Block::default().style(theme.panel), area);
    let inner = inset(area, PANEL_PAD_X, PANEL_PAD_X, 0, 0);

    let mode = match app.preview_mode {
        PreviewMode::Matches => "matches",
        PreviewMode::History => "history",
    };
    let view = match app.layout_mode {
        LayoutMode::Home => "home",
        LayoutMode::Split => "split",
        LayoutMode::List => "list",
        LayoutMode::Timeline => "timeline",
        LayoutMode::Detail => "detail",
    };
    let mut right_spans = vec![Span::styled("drag to copy   ", theme.muted)];
    if !app.status.is_empty() {
        right_spans.push(Span::styled("\u{25cf} ", theme.accent));
        right_spans.push(Span::styled(app.status.as_str(), theme.text));
        right_spans.push(Span::raw("   "));
    }
    if app.timeline_state == LoadState::Loading
        && app.layout_mode == LayoutMode::Timeline
        && !app.timeline_rows.is_empty()
    {
        right_spans.push(Span::styled(
            format!("{} loading timeline", app.spinner()),
            theme.accent,
        ));
        right_spans.push(Span::raw("   "));
    }
    if let LoadState::Error(message) = &app.timeline_state
        && app.layout_mode == LayoutMode::Timeline
        && !app.timeline_rows.is_empty()
    {
        right_spans.push(Span::styled(
            format!("timeline error: {message}"),
            theme.muted,
        ));
        right_spans.push(Span::raw("   "));
    }
    if let IndexState::Error(message) = &app.index_state
        && !app.results.is_empty()
    {
        right_spans.push(Span::styled(format!("index error: {message}"), theme.muted));
        right_spans.push(Span::raw("   "));
    }
    if let LoadState::Error(message) = &app.sessions_state
        && !app.results.is_empty()
    {
        right_spans.push(Span::styled(format!("load error: {message}"), theme.muted));
        right_spans.push(Span::raw("   "));
    }
    if app.index_state == IndexState::Loading {
        right_spans.push(Span::styled(
            format!("{} indexing", app.spinner()),
            theme.accent,
        ));
        right_spans.push(Span::raw("   "));
    }
    if app.sessions_state == LoadState::Loading && !app.results.is_empty() {
        right_spans.push(Span::styled(
            format!("{} loading", app.spinner()),
            theme.accent,
        ));
        right_spans.push(Span::raw("   "));
    }
    // Keep an active source filter visible while browsing, when the query bar
    // (the other source readout) is hidden. Omit it when unfiltered.
    if app.source != SourceChoice::All && app.layout_mode != LayoutMode::Timeline {
        right_spans.push(Span::styled("source ", theme.muted));
        right_spans.push(Span::styled(app.source.label(), theme.accent));
        right_spans.push(Span::raw("   "));
    }
    if app.session_kind != crate::analytics::SessionKindFilter::All
        || app.layout_mode == LayoutMode::Home
        || app.layout_mode == LayoutMode::List
        || app.layout_mode == LayoutMode::Split
    {
        let kind_label = match app.session_kind {
            crate::analytics::SessionKindFilter::Primary => "interactive",
            crate::analytics::SessionKindFilter::Subagent => "subagent",
            crate::analytics::SessionKindFilter::All => "all",
            crate::analytics::SessionKindFilter::Regular => "regular",
        };
        right_spans.push(Span::styled("origin ", theme.muted));
        right_spans.push(Span::styled("(c) ", theme.accent));
        right_spans.push(Span::styled(kind_label, theme.text));
        right_spans.push(Span::raw("   "));
    }
    if app.layout_mode == LayoutMode::Timeline {
        right_spans.push(Span::styled("source", theme.muted));
        right_spans.push(Span::styled("(s) ", theme.accent));
        right_spans.push(Span::styled(app.source.label(), theme.accent));
        right_spans.push(Span::raw("   "));
        right_spans.push(Span::styled("range", theme.muted));
        right_spans.push(Span::styled("([]) ", theme.accent));
        right_spans.push(Span::styled(app.timeline_range.label(), theme.text));
        right_spans.push(Span::raw("   "));
        right_spans.push(Span::styled("dates ", theme.muted));
        right_spans.push(Span::styled(
            timeline_date_range(&app.timeline_rows, app.timeline_range),
            theme.text,
        ));
        right_spans.push(Span::raw("   "));
        right_spans.push(Span::styled("group", theme.muted));
        right_spans.push(Span::styled("(g) ", theme.accent));
        right_spans.push(Span::styled(app.project_display.label(), theme.text));
        right_spans.push(Span::raw("   "));
        right_spans.push(Span::styled("density", theme.muted));
        right_spans.push(Span::styled("(d) ", theme.accent));
        right_spans.push(Span::styled(app.timeline_density.label(), theme.text));
        right_spans.push(Span::raw("   "));
    }
    right_spans.push(Span::styled("view", theme.muted));
    if app.layout_mode == LayoutMode::Timeline {
        right_spans.push(Span::styled("(v) ", theme.accent));
    } else {
        right_spans.push(Span::raw(" "));
    }
    right_spans.push(Span::styled(view, theme.text));
    if app.layout_mode == LayoutMode::Home && app.config.tui_show_chart() {
        right_spans.push(Span::raw("   "));
        right_spans.push(Span::styled("chart", theme.muted));
        if app.config.token_usage_enabled() || !app.config.machines.is_empty() {
            right_spans.push(Span::styled("(^t) ", theme.accent));
        } else {
            right_spans.push(Span::raw(" "));
        }
        right_spans.push(Span::styled(app.home_chart_mode.label(), theme.text));
    }
    if !matches!(app.layout_mode, LayoutMode::Timeline | LayoutMode::Home) {
        right_spans.push(Span::raw("   "));
        right_spans.push(Span::styled("mode ", theme.muted));
        right_spans.push(Span::styled(mode, theme.text));
    }
    let right = Line::from(right_spans);
    let right_width = right.width() as u16;
    let shortcut_width = inner.width.saturating_sub(right_width);
    let shortcuts = footer_shortcuts(app, theme, shortcut_width);

    let cols = Layout::default()
        .direction(Direction::Horizontal)
        .constraints([Constraint::Min(10), Constraint::Length(right_width)])
        .split(inner);

    frame.render_widget(Paragraph::new(shortcuts), cols[0]);
    frame.render_widget(Paragraph::new(right).alignment(Alignment::Right), cols[1]);
}

fn footer_shortcuts<'a>(app: &App, theme: &Theme, width: u16) -> Line<'a> {
    if app.layout_mode == LayoutMode::Home {
        if app.home_dropdown != HomeDropdown::None {
            return Line::from(vec![
                Span::styled("↑↓", theme.accent),
                Span::styled(" move  ", theme.muted),
                Span::styled("enter", theme.accent),
                Span::styled(" select  ", theme.muted),
                Span::styled("esc", theme.accent),
                Span::styled(" close", theme.muted),
            ]);
        }
        if matches!(app.focus, Focus::Query) {
            return Line::from(vec![
                Span::styled("type", theme.accent),
                Span::styled(" to search  ", theme.muted),
                Span::styled("↓", theme.accent),
                Span::styled(" sessions  ", theme.muted),
                Span::styled("enter", theme.accent),
                Span::styled(" open results  ", theme.muted),
                Span::styled("tab", theme.accent),
                Span::styled(" browse", theme.muted),
            ]);
        }
        return Line::from(vec![
            Span::styled("enter", theme.accent),
            Span::styled(" resume  ", theme.muted),
            Span::styled("space", theme.accent),
            Span::styled(" peek  ", theme.muted),
            Span::styled("↑↓", theme.accent),
            Span::styled(" move  ", theme.muted),
            Span::styled("t", theme.accent),
            Span::styled(" timeframe  ", theme.muted),
            Span::styled("s", theme.accent),
            Span::styled(" source  ", theme.muted),
            Span::styled("c", theme.accent),
            Span::styled(" origin  ", theme.muted),
            Span::styled("p", theme.accent),
            Span::styled(" projects  ", theme.muted),
            Span::styled("/", theme.accent),
            Span::styled(" search  ", theme.muted),
            Span::styled("tab", theme.accent),
            Span::styled(" browse", theme.muted),
        ]);
    }

    if app.layout_mode == LayoutMode::Detail {
        return Line::from(vec![
            Span::styled("h", theme.accent),
            Span::styled(" list  ", theme.muted),
            Span::styled("j/k", theme.accent),
            Span::styled(" scroll  ", theme.muted),
            Span::styled("f", theme.accent),
            Span::styled(" find  ", theme.muted),
            Span::styled("t", theme.accent),
            Span::styled(
                if app.show_tools {
                    " tools:on"
                } else {
                    " tools:off"
                },
                theme.muted,
            ),
        ]);
    }

    let tools_hint = if app.show_tools {
        " tools:on  "
    } else {
        " tools:off  "
    };

    if app.layout_mode == LayoutMode::Split {
        if width >= 110 {
            return Line::from(vec![
                Span::styled("tab", theme.accent),
                Span::styled(" focus  ", theme.muted),
                Span::styled("/", theme.accent),
                Span::styled(" query  ", theme.muted),
                Span::styled("f", theme.accent),
                Span::styled(" find  ", theme.muted),
                Span::styled("p", theme.accent),
                Span::styled(" project  ", theme.muted),
                Span::styled("s", theme.accent),
                Span::styled(" source  ", theme.muted),
                Span::styled("m", theme.accent),
                Span::styled(" mode  ", theme.muted),
                Span::styled("v", theme.accent),
                Span::styled(" list  ", theme.muted),
                Span::styled("t", theme.accent),
                Span::styled(tools_hint, theme.muted),
                Span::styled("r", theme.accent),
                Span::styled(" resume  ", theme.muted),
                Span::styled("S", theme.accent),
                Span::styled(" share", theme.muted),
            ]);
        }

        return Line::from(vec![
            Span::styled("tab", theme.accent),
            Span::styled(" focus  ", theme.muted),
            Span::styled("/", theme.accent),
            Span::styled(" query  ", theme.muted),
            Span::styled("v", theme.accent),
            Span::styled(" list  ", theme.muted),
            Span::styled("r", theme.accent),
            Span::styled(" resume", theme.muted),
        ]);
    }

    if app.layout_mode == LayoutMode::Timeline {
        return Line::from(vec![
            Span::styled("j/k", theme.accent),
            Span::styled(" select  ", theme.muted),
            Span::styled("/", theme.accent),
            Span::styled(" search  ", theme.muted),
            Span::styled("enter", theme.accent),
            Span::styled(" sessions", theme.muted),
        ]);
    }

    if width >= 130 {
        return Line::from(vec![
            Span::styled("tab", theme.accent),
            Span::styled(" focus  ", theme.muted),
            Span::styled("/", theme.accent),
            Span::styled(" query  ", theme.muted),
            Span::styled("f", theme.accent),
            Span::styled(" find  ", theme.muted),
            Span::styled("p", theme.accent),
            Span::styled(" project  ", theme.muted),
            Span::styled("s", theme.accent),
            Span::styled(" source  ", theme.muted),
            Span::styled("m", theme.accent),
            Span::styled(" mode  ", theme.muted),
            Span::styled("v", theme.accent),
            Span::styled(" view  ", theme.muted),
            Span::styled("space", theme.accent),
            Span::styled(" peek  ", theme.muted),
            Span::styled("enter", theme.accent),
            Span::styled(" history  ", theme.muted),
            Span::styled("t", theme.accent),
            Span::styled(tools_hint, theme.muted),
            Span::styled("r", theme.accent),
            Span::styled(" resume  ", theme.muted),
            Span::styled("S", theme.accent),
            Span::styled(" share", theme.muted),
        ]);
    }

    if width >= 90 {
        return Line::from(vec![
            Span::styled("tab", theme.accent),
            Span::styled(" focus  ", theme.muted),
            Span::styled("/", theme.accent),
            Span::styled(" query  ", theme.muted),
            Span::styled("v", theme.accent),
            Span::styled(" view  ", theme.muted),
            Span::styled("space", theme.accent),
            Span::styled(" peek  ", theme.muted),
            Span::styled("enter", theme.accent),
            Span::styled(" history  ", theme.muted),
            Span::styled("r", theme.accent),
            Span::styled(" resume", theme.muted),
        ]);
    }

    Line::from(vec![
        Span::styled("tab", theme.accent),
        Span::styled(" focus  ", theme.muted),
        Span::styled("/", theme.accent),
        Span::styled(" query  ", theme.muted),
        Span::styled("v", theme.accent),
        Span::styled(" view  ", theme.muted),
        Span::styled("sp", theme.accent),
        Span::styled(" peek  ", theme.muted),
        Span::styled("enter", theme.accent),
        Span::styled(" history", theme.muted),
    ])
}

fn sessions_from_query(
    index: &SearchIndex,
    query: &str,
    source: Option<SourceFilter>,
    project: Option<&str>,
    since: Option<u64>,
    limit: usize,
) -> Result<Vec<SessionSummary>> {
    let options = QueryOptions {
        query: query.to_string(),
        project: project.map(|s| s.to_string()),
        roles: Vec::new(),
        tool: None,
        session_id: None,
        session_scope: None,
        source,
        since,
        until: None,
        limit: limit.max(20),
    };
    let results = index.search(&options)?;
    let mut sessions: HashMap<String, SessionSummary> = HashMap::new();
    let matchers = crate::cli::build_matchers(query)?;
    for (score, record) in results {
        add_record_to_session(&mut sessions, score, record, &matchers);
    }
    let mut out: Vec<SessionSummary> = sessions.into_values().collect();
    out.sort_by(|a, b| {
        b.top_score
            .partial_cmp(&a.top_score)
            .unwrap_or(std::cmp::Ordering::Equal)
            .then_with(|| b.last_ts.cmp(&a.last_ts))
    });
    if out.len() > limit {
        out.truncate(limit);
    }
    Ok(out)
}

/// Reduces accepted search results to the only two values the home chart
/// needs. This is computed once per completed search, not once per frame.
fn session_activity(sessions: &[SessionSummary]) -> Vec<HomeChartPoint> {
    sessions
        .iter()
        .filter(|session| session.last_ts > 0)
        .map(|session| HomeChartPoint {
            source: session.source,
            timestamp_ms: session.last_ts,
            value: 1,
        })
        .collect()
}

/// The project filter doubles as the tag filter: `#tag` selects sessions carrying that
/// user tag instead of a project.
fn split_project_filter(value: &str) -> (Option<String>, Vec<String>) {
    let value = value.trim();
    if let Some(tag) = value.strip_prefix('#') {
        return (
            None,
            crate::session_meta::normalize_tag(tag)
                .into_iter()
                .collect(),
        );
    }
    ((!value.is_empty()).then(|| value.to_string()), Vec::new())
}

/// Tag entries for the project dropdowns, most used first.
fn tag_filter_options(store: &AnalyticsStore) -> Vec<String> {
    store
        .query_tags()
        .unwrap_or_default()
        .into_iter()
        .map(|(tag, _)| format!("#{tag}"))
        .collect()
}

fn sessions_from_recent(
    index: &SearchIndex,
    source: Option<SourceFilter>,
    since: Option<u64>,
    project: Option<&str>,
) -> Result<Vec<SessionSummary>> {
    let record_limit = (RECENT_SESSIONS_LIMIT * RECENT_RECORDS_MULTIPLIER).max(200);
    let records = index.recent_records(record_limit)?;
    let mut sessions: HashMap<String, SessionSummary> = HashMap::new();
    for record in records {
        if since.is_some_and(|start| record.ts < start) {
            continue;
        }
        if let Some(source_filter) = source
            && !source_filter.matches(record.source)
        {
            continue;
        }
        if let Some(project_filter) = project
            && record.project != project_filter
        {
            continue;
        }
        add_record_to_session(&mut sessions, 0.0, record, &[]);
        if sessions.len() >= RECENT_SESSIONS_LIMIT {
            break;
        }
    }
    let mut out: Vec<SessionSummary> = sessions.into_values().collect();
    out.sort_by_key(|summary| std::cmp::Reverse(summary.last_ts));
    Ok(out)
}

#[allow(dead_code)]
fn sessions_from_analytics(
    paths: &Paths,
    source: Option<SourceFilter>,
    since: Option<u64>,
    project: Option<&str>,
    grouping: ProjectGrouping,
) -> Result<Vec<SessionSummary>> {
    sessions_from_analytics_filtered(paths, source, since, project, grouping, None)
}

fn sessions_from_analytics_filtered(
    paths: &Paths,
    source: Option<SourceFilter>,
    since: Option<u64>,
    project: Option<&str>,
    grouping: ProjectGrouping,
    kind: Option<crate::analytics::SessionKindFilter>,
) -> Result<Vec<SessionSummary>> {
    let store = AnalyticsStore::open_read_only(analytics_path(&paths.state))?;
    let rows = if kind.is_some() {
        store.query_sessions_filtered(
            source,
            since,
            project,
            grouping,
            kind,
            Some(RECENT_SESSIONS_LIMIT),
        )?
    } else {
        store.query_sessions(
            source,
            since,
            project,
            grouping,
            Some(RECENT_SESSIONS_LIMIT),
        )?
    };
    if rows.is_empty() {
        anyhow::bail!("no analytics sessions");
    }
    Ok(rows.into_iter().map(session_summary_from_row).collect())
}

fn session_matches_kind(filter: crate::analytics::SessionKindFilter, kind: Option<&str>) -> bool {
    filter.matches_kind(kind)
}

fn session_summary_from_row(row: SessionRow) -> SessionSummary {
    SessionSummary {
        best_record_id: None,
        matched_in: None,
        best_record_source: None,
        machine: LOCAL_MACHINE_ID.to_string(),
        session_id: row.session_id,
        project: row.display_project,
        source: row.source,
        last_ts: row.last_at,
        hit_count: row.message_count.max(1) as usize,
        top_score: 0.0,
        title: row.label.clone().unwrap_or_default(),
        snippet: String::new(),
        source_dir: row
            .cwd
            .clone()
            .unwrap_or_else(|| parent_dir(&row.source_path)),
        source_path: row.source_path,
        label: row.label,
        conversation_kind: row.conversation_kind,
    }
}

fn enrich_session_titles(index: &SearchIndex, sessions: &mut [SessionSummary]) {
    let titles = crate::analytics::SessionTitleLookup::new(
        sessions
            .iter()
            .map(|session| (session.source, &session.session_id, &session.source_path)),
    );
    for session in sessions {
        let opening = session
            .label
            .clone()
            .or_else(|| first_user_prompt(index, session));
        session.title = titles
            .resolve(
                session.source,
                &session.session_id,
                &session.source_path,
                opening.as_deref(),
            )
            .map(|title| summarize(&strip_ansi(&title), 120))
            .unwrap_or_default();
    }
}

fn first_user_prompt(index: &SearchIndex, session: &SessionSummary) -> Option<String> {
    let mut records = index.records_by_session_id(&session.session_id).ok()?;
    records.retain(|record| {
        record.source_path == session.source_path
            && record.role == "user"
            && !record.text.trim().is_empty()
    });
    records.sort_by(|left, right| {
        left.turn_id
            .cmp(&right.turn_id)
            .then_with(|| left.ts.cmp(&right.ts))
            .then_with(|| left.doc_id.cmp(&right.doc_id))
    });
    records
        .into_iter()
        .map(|record| crate::analytics::sanitize_label(&record.text))
        .find(|text| !text.is_empty())
}

fn enrich_session_projects(
    paths: &Paths,
    sessions: &mut [SessionSummary],
    grouping: ProjectGrouping,
) {
    if grouping == ProjectGrouping::Flat {
        return;
    }
    let Ok(store) = AnalyticsStore::open_read_only(analytics_path(&paths.state)) else {
        return;
    };
    let keys: Vec<_> = sessions
        .iter()
        .map(|session| {
            (
                session.source,
                session.session_id.clone(),
                session.source_path.clone(),
            )
        })
        .collect();
    let Ok(projects) = store.query_session_projects(&keys, grouping) else {
        return;
    };
    for session in sessions {
        let key = (
            session.source,
            session.session_id.clone(),
            session.source_path.clone(),
        );
        if let Some(project) = projects.get(&key) {
            session.project.clone_from(project);
        }
    }
}

fn collect_projects_from_analytics(
    paths: &Paths,
    source: Option<SourceFilter>,
    grouping: ProjectGrouping,
) -> Result<Vec<String>> {
    let store = AnalyticsStore::open_read_only(analytics_path(&paths.state))?;
    let mut projects = store.query_projects(source, grouping)?;
    if projects.is_empty() {
        anyhow::bail!("no analytics projects");
    }
    projects.extend(tag_filter_options(&store));
    Ok(projects)
}

fn build_project_timeline(
    paths: &Paths,
    source: Option<SourceFilter>,
    range: TimelineRange,
    display: ProjectDisplayMode,
    query: &str,
    kind: crate::analytics::SessionKindFilter,
) -> Result<Vec<ProjectTimelineRow>> {
    let now = now_ms();
    let since = range.since_ms(now);
    let rows: Vec<SessionSummary> = if query.trim().is_empty() {
        // The timeline only counts sessions per project and time.
        let store = AnalyticsStore::open_read_only(analytics_path(&paths.state))?.without_titles();
        store
            .query_sessions_filtered(source, since, None, display.grouping(), Some(kind), None)?
            .into_iter()
            .map(session_summary_from_row)
            .collect()
    } else {
        let index = SearchIndex::open_or_create(&paths.index)?;
        let record_limit = if kind == crate::analytics::SessionKindFilter::All {
            RESULT_LIMIT
        } else {
            RESULT_LIMIT * 5
        };
        let mut sessions = sessions_from_query(&index, query, source, None, since, record_limit)?;
        sessions.retain(|session| kind.matches_kind(session.conversation_kind.as_deref()));
        sessions.truncate(RESULT_LIMIT);
        enrich_session_projects(paths, &mut sessions, display.grouping());
        sessions
    };
    let mut projects: HashMap<String, ProjectTimelineRow> = HashMap::new();
    for session in rows {
        if session.last_ts == 0 || session.project.is_empty() {
            continue;
        }
        let entry = projects
            .entry(session.project.clone())
            .or_insert_with(|| ProjectTimelineRow {
                project: session.project.clone(),
                session_count: 0,
                last_ts: 0,
                session_ts: Vec::new(),
                session_events: Vec::new(),
            });
        entry.session_count += 1;
        entry.last_ts = entry.last_ts.max(session.last_ts);
        entry.session_ts.push(session.last_ts);
        entry.session_events.push((session.source, session.last_ts));
    }
    let mut out: Vec<ProjectTimelineRow> = projects.into_values().collect();
    for row in &mut out {
        row.session_ts.sort_unstable();
    }
    out.sort_by(|a, b| {
        b.session_count
            .cmp(&a.session_count)
            .then_with(|| b.last_ts.cmp(&a.last_ts))
            .then_with(|| a.project.cmp(&b.project))
    });
    Ok(out)
}

fn add_record_to_session(
    sessions: &mut HashMap<String, SessionSummary>,
    score: f32,
    record: Record,
    matchers: &[regex::Regex],
) {
    let label = record.links.conversation_kind.clone();
    let entry = sessions
        .entry(record.session_id.clone())
        .or_insert(SessionSummary {
            best_record_id: Some(crate::retrieval::canonical_record_id(&record)),
            matched_in: None,
            best_record_source: Some(record.source),
            machine: LOCAL_MACHINE_ID.to_string(),
            session_id: record.session_id.clone(),
            project: record.project.clone(),
            source: record.source,
            last_ts: record.ts,
            hit_count: 0,
            top_score: score,
            title: String::new(),
            snippet: String::new(),
            source_path: record.source_path.clone(),
            source_dir: parent_dir(&record.source_path),
            label: None,
            conversation_kind: label.clone(),
        });
    entry.hit_count += 1;
    // Prefer an explicit "main": sidechain/compaction lines inside a primary
    // session must not determine the grouped kind (mirrors the analytics
    // accumulator).
    let main_claim = record.links.conversation_kind.as_deref() == Some("main");
    if (entry.conversation_kind.is_none() || main_claim) && record.links.conversation_kind.is_some()
    {
        entry.conversation_kind = record.links.conversation_kind.clone();
    }
    if record.ts > entry.last_ts {
        entry.last_ts = record.ts;
    }
    if entry.hit_count == 1 || score >= entry.top_score {
        entry.top_score = score;
        entry.best_record_id = Some(crate::retrieval::canonical_record_id(&record));
        entry.best_record_source = Some(record.source);
        let snippet = crate::cli::match_preview(&strip_ansi(&record.text), matchers, 160);
        if !snippet.is_empty() {
            entry.snippet = snippet;
        }
        entry.source_path = record.source_path;
        entry.source_dir = parent_dir(&entry.source_path);
    }
}

fn add_located_record_to_session(
    sessions: &mut HashMap<String, SessionSummary>,
    located: crate::machine::LocatedRecord,
    matchers: &[regex::Regex],
) {
    let machine = located.machine;
    let score = located.score;
    let record = located.record;
    // A rolled-up child hit is listed on its root session, which is what
    // opening and resuming the row reach; the child stays named on the row.
    let (session_id, source_path, matched_in, record_kind) = match located.rollup {
        Some(rollup) => (
            rollup.session_id,
            rollup.source_path,
            Some(MatchedChild {
                session_id: record.session_id.clone(),
                kind: rollup.matched_kind,
            }),
            None,
        ),
        None => (
            record.session_id.clone(),
            record.source_path.clone(),
            None,
            record.links.conversation_kind.clone(),
        ),
    };
    let key = format!(
        "{}\0{}\0{}\0{}",
        machine,
        record.source.storage_label(),
        session_id,
        source_path
    );
    let entry = sessions.entry(key).or_insert(SessionSummary {
        best_record_id: Some(crate::retrieval::canonical_record_id(&record)),
        matched_in: matched_in.clone(),
        best_record_source: Some(record.source),
        machine,
        session_id,
        project: record.project.clone(),
        source: record.source,
        last_ts: record.ts,
        hit_count: 0,
        top_score: score,
        title: String::new(),
        snippet: String::new(),
        source_path: source_path.clone(),
        source_dir: parent_dir(&source_path),
        label: None,
        conversation_kind: record_kind.clone(),
    });
    entry.hit_count += 1;
    // Prefer an explicit "main": sidechain/compaction lines inside a primary
    // session must not determine the grouped kind (mirrors the analytics
    // accumulator).
    let main_claim = record_kind.as_deref() == Some("main");
    if (entry.conversation_kind.is_none() || main_claim) && record_kind.is_some() {
        entry.conversation_kind = record_kind;
    }
    entry.last_ts = entry.last_ts.max(record.ts);
    if entry.hit_count == 1 || score >= entry.top_score {
        entry.top_score = score;
        entry.best_record_id = Some(crate::retrieval::canonical_record_id(&record));
        entry.best_record_source = Some(record.source);
        entry.matched_in = matched_in;
        let snippet = crate::cli::match_preview(&strip_ansi(&record.text), matchers, 160);
        if !snippet.is_empty() {
            entry.snippet = snippet;
        }
    }
}

fn spawn_search_worker(
    paths: Paths,
    config: UserConfig,
    index: SearchIndex,
    rx: std::sync::mpsc::Receiver<SearchRequest>,
    tx: std::sync::mpsc::Sender<SearchUpdate>,
) {
    std::thread::spawn(move || {
        while let Ok(mut request) = rx.recv() {
            // Keep only the newest queued query so fast typing cannot build a
            // backlog of obsolete searches.
            while let Ok(newer) = rx.try_recv() {
                request = newer;
            }
            let request_id = request.request_id;
            let update = match run_search_request(&paths, &config, &index, request) {
                Ok((sessions, failures)) => SearchUpdate::Results {
                    request_id,
                    sessions,
                    failures,
                },
                Err(err) => SearchUpdate::SearchError {
                    request_id,
                    message: err.to_string(),
                },
            };
            if tx.send(update).is_err() {
                break;
            }
        }
    });
}

pub(crate) fn evaluate_search(
    paths: &Paths,
    query: &str,
    project: Option<&str>,
    source: Option<SourceFilter>,
    origin: crate::analytics::SessionKindFilter,
    limit: usize,
) -> Result<crate::retrieval_eval::EvaluationResults> {
    anyhow::ensure!(!query.trim().is_empty(), "TUI evaluation requires a query");
    anyhow::ensure!(
        limit <= RESULT_LIMIT,
        "TUI evaluation limit cannot exceed {RESULT_LIMIT}"
    );
    let config = UserConfig::load(paths)?;
    let index = open_tui_index(paths, false)?;
    let source = source
        .map(|source| {
            SourceKind::from_label(source.as_str())
                .map(SourceChoice::from_source)
                .ok_or_else(|| anyhow::anyhow!("unsupported TUI source: {}", source.as_str()))
        })
        .transpose()?
        .unwrap_or(SourceChoice::All);
    let (sessions, failures) = run_search_request(
        paths,
        &config,
        &index,
        SearchRequest {
            request_id: 0,
            query: query.to_string(),
            project: project.unwrap_or_default().to_string(),
            machines: Vec::new(),
            source,
            since: None,
            grouping: ProjectDisplayMode::NestedWorktrees.grouping(),
            kind: origin,
        },
    )?;
    anyhow::ensure!(
        failures.is_empty(),
        "TUI evaluation search failed on machines: {failures:?}"
    );
    let mut hits = Vec::new();
    let mut snippets = Vec::new();
    for session in sessions.into_iter().take(limit) {
        let id = session
            .best_record_id
            .ok_or_else(|| anyhow::anyhow!("TUI search result has no representative record"))?;
        let record_session = session
            .matched_in
            .map_or(session.session_id, |child| child.session_id);
        let selector = crate::retrieval::ContextSelector::record_id(id)
            .with_scope(Some(record_session), session.best_record_source);
        let record = if session.machine == LOCAL_MACHINE_ID {
            crate::retrieval::resolve_record(&index, &selector)?
        } else {
            crate::machine::record_by_selector(paths, &config, &session.machine, &selector)?
        };
        hits.push(crate::machine::LocatedRecord {
            machine: session.machine,
            score: session.top_score,
            record,
            rollup: None,
        });
        snippets.push(session.snippet);
    }
    Ok(crate::retrieval_eval::EvaluationResults { hits, snippets })
}

fn run_search_request(
    paths: &Paths,
    config: &UserConfig,
    index: &SearchIndex,
    request: SearchRequest,
) -> SearchRequestResult {
    let (project, tags) = split_project_filter(&request.project);
    // Tags live only in the assignment store; the shared search path scopes them.
    if !request.query.is_empty() || !tags.is_empty() {
        let result = crate::search::collect(
            paths,
            config,
            &request.machines,
            std::slice::from_ref(&request.query),
            &SearchSpec {
                query: request.query.clone(),
                project,
                roles: Vec::new(),
                role: None,
                tool: None,
                session_id: None,
                session_scope: None,
                cwd: None,
                source: request.source.as_filter(),
                since: request.since,
                until: None,
                limit: RESULT_LIMIT,
                multi_query_origin: None,
                mode: SearchMode::Lexical,
                recency_weight: crate::search::DEFAULT_RECENCY_WEIGHT,
                recency_half_life_days: 30.0,
                min_score: None,
                project_grouping: Some(request.grouping),
                text_limit: Some(crate::machine::SEARCH_TEXT_BUDGET),
                strip_ansi: true,
                tags,
            },
            &crate::search::Selection::conversations(RESULT_LIMIT, request.kind),
            false,
        )?;
        let matchers = crate::cli::build_matchers(&request.query)?;
        let sessions = result
            .items
            .into_iter()
            .map(|record| {
                let mut session = HashMap::new();
                add_located_record_to_session(&mut session, record, &matchers);
                session.into_values().next().expect("one representative")
            })
            .collect();
        return Ok((sessions, result.failures));
    }
    let project = project.as_deref();
    if !config.machines.is_empty() {
        return federated_recent_sessions(paths, config, index, &request, project);
    }
    let mut sessions = sessions_from_analytics_filtered(
        paths,
        request.source.as_filter(),
        request.since,
        project,
        request.grouping,
        Some(request.kind),
    )
    .or_else(|_| {
        let sessions = sessions_from_index(index, &request, project)?;
        if sessions.is_empty() {
            anyhow::bail!("no analytics sessions");
        }
        Ok(sessions)
    })?;
    sessions
        .retain(|session| session_matches_kind(request.kind, session.conversation_kind.as_deref()));
    Ok((sessions, Vec::new()))
}

/// This machine's sessions from its newest index records, for when it has no session
/// catalog to list them from.
fn sessions_from_index(
    index: &SearchIndex,
    request: &SearchRequest,
    project: Option<&str>,
) -> Result<Vec<SessionSummary>> {
    let mut sessions =
        sessions_from_recent(index, request.source.as_filter(), request.since, project)?;
    sessions
        .retain(|session| session_matches_kind(request.kind, session.conversation_kind.as_deref()));
    enrich_session_titles(index, &mut sessions);
    Ok(sessions)
}

/// The unqueried session list across machines: each machine filters and limits its own
/// session catalog, a peer too old to list it sends its newest records instead, and this
/// machine falls back to its index while it has no catalog.
fn federated_recent_sessions(
    paths: &Paths,
    config: &UserConfig,
    index: &SearchIndex,
    request: &SearchRequest,
    project: Option<&str>,
) -> SearchRequestResult {
    let listed = federated_sessions_or_recent(
        paths,
        config,
        &request.machines,
        &SessionListSpec {
            origin: Some(request.kind),
            session_id: None,
            session_ids: Vec::new(),
            source_path: None,
            source: request.source.as_filter(),
            profile: None,
            project: project.map(str::to_string),
            project_grouping: Some(request.grouping),
            cwd: None,
            since_ms: request.since,
            limit: RECENT_SESSIONS_LIMIT,
            tags: Vec::new(),
        },
        (RECENT_SESSIONS_LIMIT * RECENT_RECORDS_MULTIPLIER).max(200),
    )?;
    let mut sessions: Vec<_> = listed
        .sessions
        .items
        .into_iter()
        // Peers that predate grouped project filters already had their rows matched under
        // the requested grouping; this keeps the list right if one answers differently.
        .filter(|located| {
            project
                .is_none_or(|project| located.session.grouped_project(request.grouping) == project)
        })
        .map(|located| session_summary_from_located(located, request.grouping))
        .collect();
    sessions.extend(sessions_from_located_records(
        listed.recent,
        request,
        project,
    ));
    let mut failures = listed.sessions.failures;
    if listed.local_without_catalog {
        match sessions_from_index(index, request, project) {
            Ok(local) => sessions.extend(local),
            Err(error) => failures.push((LOCAL_MACHINE_ID.to_string(), error.to_string())),
        }
    }
    sessions.sort_by_key(|session| std::cmp::Reverse(session.last_ts));
    sessions.truncate(RESULT_LIMIT);
    Ok((sessions, failures))
}

fn session_summary_from_located(
    located: LocatedSession,
    grouping: ProjectGrouping,
) -> SessionSummary {
    SessionSummary {
        machine: located.machine,
        ..session_summary_from_row(located.session.into_session_row(grouping))
    }
}

/// Group the newest records of machines that cannot list sessions into the request's sessions.
fn sessions_from_located_records(
    records: Vec<LocatedRecord>,
    request: &SearchRequest,
    project: Option<&str>,
) -> Vec<SessionSummary> {
    let mut by_session = HashMap::new();
    for located in records {
        if request.since.is_some_and(|since| located.record.ts < since) {
            continue;
        }
        if request
            .source
            .as_filter()
            .is_some_and(|source| !source.matches(located.record.source))
        {
            continue;
        }
        add_located_record_to_session(&mut by_session, located, &[]);
    }
    let mut sessions: Vec<_> = by_session.into_values().collect();
    sessions.sort_by_key(|session| std::cmp::Reverse(session.last_ts));
    if let Some(project) = project {
        sessions.retain(|session| session.project == project);
    }
    sessions
        .retain(|session| session_matches_kind(request.kind, session.conversation_kind.as_deref()));
    sessions.truncate(RESULT_LIMIT);
    sessions
}

fn spawn_detail_worker(
    paths: Paths,
    config: UserConfig,
    rx: std::sync::mpsc::Receiver<DetailRequest>,
    tx: std::sync::mpsc::Sender<SearchUpdate>,
) {
    std::thread::spawn(move || {
        while let Ok(mut request) = rx.recv() {
            while let Ok(newer) = rx.try_recv() {
                request = newer;
            }
            let records = session_records(
                &paths,
                &config,
                &request.session.machine,
                &request.session.session_id,
                &request.session.source_path,
            );
            let update = match records.and_then(|records| {
                build_detail_lines_from_records(
                    records,
                    &request.session,
                    request.mode,
                    &request.query,
                    request.show_tools,
                )
            }) {
                Ok(lines) => SearchUpdate::DetailResults {
                    request_id: request.request_id,
                    lines,
                },
                Err(err) => SearchUpdate::DetailError {
                    request_id: request.request_id,
                    message: err.to_string(),
                },
            };
            if tx.send(update).is_err() {
                break;
            }
        }
    });
}

fn build_detail_lines(
    index: &SearchIndex,
    session: &SessionSummary,
    mode: PreviewMode,
    query: &str,
    show_tools: bool,
) -> Result<Vec<PreviewLine>> {
    let records = index.records_by_session_id(&session.session_id)?;
    build_detail_lines_from_records(records, session, mode, query, show_tools)
}

fn build_detail_lines_from_records(
    mut records: Vec<Record>,
    session: &SessionSummary,
    mode: PreviewMode,
    query: &str,
    show_tools: bool,
) -> Result<Vec<PreviewLine>> {
    records.retain(|record| record.source_path == session.source_path);
    records.sort_by(|a, b| {
        a.turn_id
            .cmp(&b.turn_id)
            .then_with(|| a.ts.cmp(&b.ts))
            .then_with(|| a.doc_id.cmp(&b.doc_id))
    });
    let mut lines = vec![PreviewLine::SessionHeader {
        project: session.project.clone(),
        source: if session.machine == LOCAL_MACHINE_ID {
            session.source.label().to_string()
        } else {
            format!("{}:{}", session.machine, session.source.label())
        },
        session_id: session.session_id.clone(),
        kind: session.conversation_kind.clone(),
    }];
    if records.is_empty() {
        lines.push(PreviewLine::Text("no records in session".to_string()));
        return Ok(lines);
    }
    if !session.snippet.is_empty() {
        let snippet = strip_ansi_and_controls(&session.snippet);
        lines.push(PreviewLine::Text(format!("top hit: {snippet}")));
    }
    if let Some(child) = &session.matched_in {
        lines.push(PreviewLine::Text(format!(
            "matched in {} {}",
            child.kind, child.session_id
        )));
    }
    lines.push(PreviewLine::Empty);

    match mode {
        PreviewMode::Matches => {
            let query = query.trim();
            if query.is_empty() {
                let tail = records
                    .into_iter()
                    .rev()
                    .take(DETAIL_TAIL_LINES)
                    .collect::<Vec<_>>();
                append_records(&mut lines, tail.iter().rev());
            } else {
                let matchers = build_matchers(query)?;
                if matchers.is_empty() {
                    lines.push(PreviewLine::Text("no valid query terms".to_string()));
                } else {
                    let mut hidden_match = false;
                    let mut indices = Vec::new();
                    for (idx, record) in records.iter().enumerate() {
                        if !matches_any(&strip_ansi(&record.text), &matchers) {
                            continue;
                        }
                        if !show_tools && is_tool_role(&record.role) {
                            hidden_match = true;
                        } else {
                            indices.push(idx);
                        }
                    }
                    if indices.is_empty() {
                        let message = if hidden_match {
                            "matches only in tool messages (press t to show)"
                        } else {
                            "no literal matches (search matched via tokenizer)"
                        };
                        lines.push(PreviewLine::Text(message.to_string()));
                    } else {
                        let mut last_added: Option<usize> = None;
                        for idx in indices {
                            let start = idx.saturating_sub(CONTEXT_AROUND_MATCH);
                            let end = (idx + CONTEXT_AROUND_MATCH).min(records.len() - 1);
                            for (i, record) in records.iter().enumerate().take(end + 1).skip(start)
                            {
                                if !show_tools && is_tool_role(&record.role) {
                                    continue;
                                }
                                if let Some(last) = last_added
                                    && i <= last
                                {
                                    continue;
                                }
                                last_added = Some(i);
                                append_record(&mut lines, record, true);
                            }
                        }
                    }
                }
            }
        }
        PreviewMode::History => {
            for record in records.iter() {
                if !show_tools && is_tool_role(&record.role) {
                    continue;
                }
                append_record(&mut lines, record, false);
            }
        }
    }
    Ok(lines)
}

fn run_external_command(
    app: &mut App,
    terminal: &mut TuiTerminal,
    command: &str,
    cwd: Option<&str>,
) -> Result<()> {
    app.restore_stdio()?;
    exit_terminal(terminal)?;
    let mut shell = std::process::Command::new("sh");
    shell.args(["-lc", command]);
    if let Some(cwd) = cwd {
        shell.current_dir(cwd);
    }
    let status = shell.status();
    match status {
        Ok(status) => {
            println!("command exited with {status}");
        }
        Err(err) => {
            println!("command failed: {err}");
        }
    }
    println!("press Enter to return to memex");
    let _ = std::io::stdin().read_line(&mut String::new());
    *terminal = enter_terminal()?;
    app.suppress_stdio()?;
    Ok(())
}

#[cfg(unix)]
fn open_tty() -> Result<TuiWriter> {
    Ok(OpenOptions::new().read(true).write(true).open("/dev/tty")?)
}

#[cfg(not(unix))]
fn open_tty() -> Result<TuiWriter> {
    Ok(std::io::stdout())
}

fn enter_terminal() -> Result<TuiTerminal> {
    let mut writer = open_tty()?;
    terminal::enable_raw_mode()?;
    execute!(writer, terminal::EnterAlternateScreen, EnableMouseCapture)?;
    let backend = CrosstermBackend::new(writer);
    let mut terminal = Terminal::new(backend)?;
    terminal.clear()?;
    Ok(terminal)
}

fn exit_terminal(terminal: &mut TuiTerminal) -> Result<()> {
    terminal::disable_raw_mode()?;
    execute!(
        terminal.backend_mut(),
        terminal::LeaveAlternateScreen,
        DisableMouseCapture
    )?;
    terminal.backend_mut().flush()?;
    Ok(())
}

fn summarize(text: &str, max: usize) -> String {
    if max == 0 {
        return String::new();
    }
    let mut out = String::new();
    let mut count = 0usize;
    let mut last_space = false;
    let mut truncated = false;
    for ch in text.chars() {
        if count >= max {
            truncated = true;
            break;
        }
        if ch.is_whitespace() {
            if out.is_empty() || last_space {
                continue;
            }
            out.push(' ');
            last_space = true;
            count += 1;
            continue;
        }
        out.push(ch);
        last_space = false;
        count += 1;
    }
    if truncated && max >= 3 {
        let keep = max.saturating_sub(3);
        let mut short = String::new();
        for (i, ch) in out.chars().enumerate() {
            if i >= keep {
                break;
            }
            short.push(ch);
        }
        short.push_str("...");
        return short.trim().to_string();
    }
    out.trim().to_string()
}

fn format_ts(ts: u64) -> String {
    if ts == 0 {
        return "-".to_string();
    }
    let Some(dt) = chrono::DateTime::<chrono::Utc>::from_timestamp_millis(ts as i64) else {
        return "-".to_string();
    };
    dt.to_rfc3339_opts(SecondsFormat::Secs, true)
}

fn format_relative_ts(ts: u64) -> String {
    let now = chrono::Utc::now().timestamp_millis();
    let now = u64::try_from(now).unwrap_or(0);
    format_relative_ts_at(ts, now)
}

fn format_relative_ts_at(ts: u64, now: u64) -> String {
    if ts == 0 {
        return "-".to_string();
    }
    if ts >= now {
        return "now".to_string();
    }

    let age_secs = (now - ts) / 1000;
    const MINUTE: u64 = 60;
    const HOUR: u64 = MINUTE * 60;
    const DAY: u64 = HOUR * 24;
    const MONTH: u64 = DAY * 30;
    const YEAR: u64 = DAY * 365;

    if age_secs < MINUTE {
        "now".to_string()
    } else if age_secs < HOUR {
        format!("{}m", age_secs / MINUTE)
    } else if age_secs < DAY {
        format!("{}h", age_secs / HOUR)
    } else if age_secs < MONTH {
        format!("{}d", age_secs / DAY)
    } else if age_secs < YEAR {
        format!("{}mo", age_secs / MONTH)
    } else {
        format!("{}y", age_secs / YEAR)
    }
}

fn now_ms() -> u64 {
    let now = chrono::Utc::now().timestamp_millis();
    u64::try_from(now).unwrap_or(0)
}

fn timeline_bounds(rows: &[ProjectTimelineRow], range: TimelineRange) -> (u64, u64) {
    let now = now_ms();
    let min_seen = rows
        .iter()
        .flat_map(|row| row.session_ts.iter())
        .copied()
        .filter(|ts| *ts > 0)
        .min()
        .unwrap_or(now);
    let max_seen = rows
        .iter()
        .flat_map(|row| row.session_ts.iter())
        .copied()
        .filter(|ts| *ts > 0)
        .max()
        .unwrap_or(now);
    match range.since_ms(now) {
        Some(since) => (since, now.max(since.saturating_add(1))),
        None => (min_seen, max_seen.max(min_seen.saturating_add(1))),
    }
}

fn timeline_date_range(rows: &[ProjectTimelineRow], range: TimelineRange) -> String {
    let (start, end) = timeline_bounds(rows, range);
    format!("{}..{}", format_day(start), format_day(end))
}

fn format_day(ts: u64) -> String {
    chrono::DateTime::<chrono::Utc>::from_timestamp_millis(ts as i64)
        .map(|dt| dt.format("%Y-%m-%d").to_string())
        .unwrap_or_else(|| "-".to_string())
}

fn timeline_project_width(rows: &[ProjectTimelineRow], total_width: u16) -> u16 {
    let max_sessions = rows.iter().map(|row| row.session_count).max().unwrap_or(0);
    let significant_sessions = (max_sessions / 20).max(3);
    let mut widths: Vec<usize> = rows
        .iter()
        .filter(|row| row.session_count >= significant_sessions)
        .map(|row| row.project.chars().count().saturating_add(1))
        .collect();
    if widths.is_empty() {
        widths = rows
            .iter()
            .map(|row| row.project.chars().count().saturating_add(1))
            .collect();
    }
    let width = widths.iter().max().copied().unwrap_or(12);
    let max_project = total_width.saturating_sub(24).clamp(12, 32);
    (width as u16).clamp(12, max_project)
}

fn timeline_chart_width(
    total_width: u16,
    project_width: u16,
    count_width: u16,
    last_width: u16,
) -> usize {
    let gutter_width = 2u16;
    total_width
        .saturating_sub(project_width)
        .saturating_sub(gutter_width)
        .saturating_sub(count_width)
        .saturating_sub(last_width) as usize
}

fn timeline_density_max(rows: &[ProjectTimelineRow], bounds: (u64, u64), width: usize) -> usize {
    rows.iter()
        .flat_map(|row| timeline_bucket_counts(&row.session_ts, bounds, width))
        .max()
        .unwrap_or(0)
}

fn timeline_bucket_counts(session_ts: &[u64], bounds: (u64, u64), width: usize) -> Vec<usize> {
    if width == 0 {
        return Vec::new();
    }
    let mut buckets = vec![0usize; width];
    let span = bounds.1.saturating_sub(bounds.0).max(1);
    for &ts in session_ts {
        if ts < bounds.0 || ts > bounds.1 {
            continue;
        }
        let offset = ts.saturating_sub(bounds.0);
        let mut idx = ((offset as u128 * width as u128) / span as u128) as usize;
        if idx >= width {
            idx = width - 1;
        }
        buckets[idx] += 1;
    }
    buckets
}

fn timeline_density_level(count: usize, max: usize, levels: usize) -> usize {
    if count == 0 || max == 0 || levels == 0 {
        return 0;
    }
    if max == 1 {
        return 1;
    }
    ((count * levels).saturating_add(max - 1)) / max
}

fn truncate_middle(value: &str, width: usize) -> String {
    let len = value.chars().count();
    if len <= width {
        return value.to_string();
    }
    if width <= 1 {
        return "…".to_string();
    }
    let keep = width.saturating_sub(1);
    let head = keep / 2;
    let tail = keep.saturating_sub(head);
    let mut out = String::new();
    out.extend(value.chars().take(head));
    out.push('…');
    let tail_chars: Vec<char> = value.chars().rev().take(tail).collect();
    out.extend(tail_chars.into_iter().rev());
    out
}

fn build_matchers(query: &str) -> Result<Vec<regex::Regex>> {
    let mut terms = Vec::new();
    let mut seen = std::collections::HashSet::new();
    for part in query.split_whitespace() {
        let cleaned = part.trim_matches(|c: char| !c.is_alphanumeric());
        if cleaned.len() < 2 {
            continue;
        }
        let key = cleaned.to_lowercase();
        if seen.insert(key.clone()) {
            terms.push(key);
        }
    }
    let mut out = Vec::new();
    for term in terms {
        let re = regex::RegexBuilder::new(&regex::escape(&term))
            .case_insensitive(true)
            .build()?;
        out.push(re);
    }
    Ok(out)
}

fn matches_any(text: &str, matchers: &[regex::Regex]) -> bool {
    matchers.iter().any(|re| re.is_match(text))
}

fn append_records<'a, I>(lines: &mut Vec<PreviewLine>, records: I)
where
    I: IntoIterator<Item = &'a Record>,
{
    for record in records {
        append_record(lines, record, false);
    }
}

fn append_record(lines: &mut Vec<PreviewLine>, record: &Record, highlight: bool) {
    append_record_with_markdown(lines, record, highlight, true);
}

fn append_record_with_markdown(
    lines: &mut Vec<PreviewLine>,
    record: &Record,
    highlight: bool,
    render_markdown: bool,
) {
    let role = if record.role.is_empty() {
        "unknown"
    } else {
        record.role.as_str()
    };
    let ts = format_ts(record.ts);
    lines.push(PreviewLine::Meta {
        role: role.to_string(),
        ts,
        highlight,
    });
    let sanitized = sanitize_preview_lines(&record_preview_text(record));
    if sanitized.is_empty() {
        lines.push(PreviewLine::Text("<empty>".to_string()));
    } else if render_markdown && supports_markdown_preview(role) {
        append_markdown(lines, &sanitized.join("\n"));
    } else {
        for line in sanitized {
            lines.push(PreviewLine::Text(line));
        }
    }
    lines.push(PreviewLine::Empty);
}

fn supports_markdown_preview(role: &str) -> bool {
    matches!(role, "user" | "assistant")
}

fn append_markdown(lines: &mut Vec<PreviewLine>, markdown: &str) {
    let options = MarkdownOptions::new(TranscriptMarkdownStyle);
    let rendered = from_str_with_options(markdown, &options);
    if rendered.lines.is_empty() {
        lines.push(PreviewLine::Text("<empty>".to_string()));
        return;
    }

    for line in rendered.lines {
        let line_style = line.style;
        let spans = line
            .spans
            .into_iter()
            .map(|span| PreviewSpan {
                content: span.content.into_owned(),
                style: line_style.patch(span.style),
            })
            .collect();
        lines.push(PreviewLine::Styled {
            spans,
            alignment: line.alignment,
        });
    }
}

fn sanitize_preview_lines(text: &str) -> Vec<String> {
    // A control string can span lines or cross the preview cutoff.
    let text = strip_ansi(text);
    let text = if text.len() > MAX_MESSAGE_CHARS {
        let trimmed = summarize(&text, MAX_MESSAGE_CHARS);
        Cow::Owned(format!("{trimmed} …"))
    } else {
        text
    };
    text.split('\n').map(strip_controls).collect()
}

fn record_preview_text(record: &Record) -> Cow<'_, str> {
    if is_tool_role(&record.role)
        && let Some(pretty) = pretty_json_text(&record.text)
    {
        return Cow::Owned(pretty);
    }
    Cow::Borrowed(&record.text)
}

fn pretty_json_text(text: &str) -> Option<String> {
    if text.len() > MAX_MESSAGE_CHARS {
        return None;
    }
    let trimmed = text.trim();
    if !(trimmed.starts_with('{') || trimmed.starts_with('[')) {
        return None;
    }
    if !is_valid_json(trimmed) {
        return None;
    }
    Some(format_json_preserving_order(trimmed))
}

fn is_valid_json(text: &str) -> bool {
    let mut deserializer = serde_json::Deserializer::from_str(text);
    serde::de::IgnoredAny::deserialize(&mut deserializer).is_ok() && deserializer.end().is_ok()
}

fn format_json_preserving_order(text: &str) -> String {
    let chars: Vec<char> = text.chars().collect();
    let mut out = String::with_capacity(text.len());
    let mut indent = 0usize;
    let mut in_string = false;
    let mut escaped = false;

    for (idx, ch) in chars.iter().copied().enumerate() {
        if in_string {
            out.push(ch);
            if escaped {
                escaped = false;
            } else if ch == '\\' {
                escaped = true;
            } else if ch == '"' {
                in_string = false;
            }
            continue;
        }

        match ch {
            '"' => {
                in_string = true;
                out.push(ch);
            }
            '{' | '[' => {
                out.push(ch);
                indent += 1;
                if !next_significant_char(&chars, idx + 1)
                    .is_some_and(|next| is_matching_close(ch, next))
                {
                    push_json_indent(&mut out, indent);
                }
            }
            '}' | ']' => {
                indent = indent.saturating_sub(1);
                if !last_significant_char(&out).is_some_and(|last| is_matching_open(last, ch)) {
                    push_json_indent(&mut out, indent);
                }
                out.push(ch);
            }
            ',' => {
                out.push(ch);
                push_json_indent(&mut out, indent);
            }
            ':' => out.push_str(": "),
            ch if ch.is_whitespace() => {}
            _ => out.push(ch),
        }
    }

    out
}

fn next_significant_char(chars: &[char], start: usize) -> Option<char> {
    chars
        .iter()
        .skip(start)
        .copied()
        .find(|ch| !ch.is_whitespace())
}

fn last_significant_char(text: &str) -> Option<char> {
    text.chars().rev().find(|ch| !ch.is_whitespace())
}

fn is_matching_close(open: char, close: char) -> bool {
    matches!((open, close), ('{', '}') | ('[', ']'))
}

fn is_matching_open(open: char, close: char) -> bool {
    is_matching_close(open, close)
}

fn push_json_indent(out: &mut String, indent: usize) {
    out.push('\n');
    for _ in 0..indent {
        out.push_str("  ");
    }
}

fn role_color(role: &str) -> Color {
    match role {
        "user" => Color::Rgb(198, 150, 115),
        "assistant" => Color::Rgb(160, 180, 200),
        "system" => Color::Rgb(170, 150, 200),
        "tool_use" | "tool_result" | "tool" => Color::Rgb(150, 180, 150),
        _ => COLOR_MUTED,
    }
}

fn preview_line_offsets(lines: &[PreviewLine], theme: &Theme, width: u16) -> Vec<usize> {
    let mut offsets = Vec::with_capacity(lines.len().saturating_add(1));
    offsets.push(0);
    for line in lines {
        let rendered = render_preview_line(line, theme);
        let height = Paragraph::new(rendered)
            .style(theme.text)
            .wrap(Wrap { trim: true })
            .line_count(width)
            .max(1);
        offsets.push(
            offsets
                .last()
                .copied()
                .unwrap_or(0usize)
                .saturating_add(height),
        );
    }
    offsets
}

fn preview_line_window(
    offsets: &[usize],
    scroll: usize,
    viewport_height: usize,
) -> (std::ops::Range<usize>, usize) {
    let line_count = offsets.len().saturating_sub(1);
    if line_count == 0 {
        return (0..0, 0);
    }

    let first = offsets[1..]
        .partition_point(|end| *end <= scroll)
        .min(line_count.saturating_sub(1));
    let local_scroll = scroll.saturating_sub(offsets[first]);
    let viewport_end = scroll.saturating_add(viewport_height.max(1));
    let end = offsets[..line_count]
        .partition_point(|start| *start < viewport_end)
        .max(first.saturating_add(1))
        .min(line_count);
    (first..end, local_scroll)
}

fn render_preview_line<'a>(line: &'a PreviewLine, theme: &Theme) -> Line<'a> {
    match line {
        PreviewLine::SessionHeader {
            project,
            source,
            session_id,
            kind,
        } => {
            let mut spans = vec![
                Span::styled("project ", theme.muted),
                Span::styled(project.as_str(), theme.accent),
                Span::raw("  "),
                Span::styled("source ", theme.muted),
                Span::styled(source.as_str(), theme.muted),
                Span::raw("  "),
                Span::styled("session ", theme.muted),
                Span::styled(session_id.as_str(), theme.text),
            ];
            if let Some(kind_str) = kind.as_deref().filter(|s| !s.is_empty()) {
                spans.push(Span::raw("  "));
                spans.push(Span::styled("origin ", theme.muted));
                spans.push(Span::styled(kind_str, theme.accent));
            }
            Line::from(spans)
        }
        PreviewLine::Meta {
            role,
            ts,
            highlight,
        } => {
            let meta_style = if *highlight {
                Style::default().fg(COLOR_ACCENT)
            } else {
                Style::default().fg(COLOR_MUTED)
            };
            let mut role_style = Style::default().fg(role_color(role));
            if *highlight {
                role_style = role_style.add_modifier(Modifier::BOLD);
            }
            Line::from(vec![
                Span::styled(role.as_str(), role_style),
                Span::raw(" "),
                Span::styled(ts.as_str(), meta_style),
            ])
        }
        PreviewLine::Text(text) => Line::from(Span::raw(text.as_str())),
        PreviewLine::Styled { spans, alignment } => {
            let mut line = Line::from(
                spans
                    .iter()
                    .map(|span| Span::styled(span.content.as_str(), span.style))
                    .collect::<Vec<_>>(),
            );
            if let Some(alignment) = alignment {
                line = line.alignment(*alignment);
            }
            line
        }
        PreviewLine::Empty => Line::from(""),
    }
}

fn strip_ansi_and_controls(line: &str) -> String {
    strip_controls(&strip_ansi(line))
}

fn strip_controls(line: &str) -> String {
    let mut out = String::with_capacity(line.len());
    let mut count = 0usize;
    for ch in line.chars() {
        if ch == '\t' {
            out.push(' ');
            count += 1;
            continue;
        }
        if ch.is_control() {
            continue;
        }
        out.push(ch);
        count += 1;
        if count >= PREVIEW_LINE_MAX_CHARS {
            out.push_str("...");
            break;
        }
    }
    out
}

fn is_tool_role(role: &str) -> bool {
    role == "tool_use" || role == "tool_result"
}

fn parent_dir(path: &str) -> String {
    std::path::Path::new(path)
        .parent()
        .map(|p| p.to_string_lossy().to_string())
        .unwrap_or_default()
}

fn resolve_session_cwd(session: &SessionSummary) -> Option<String> {
    crate::sources::session_cwd(
        session.source,
        std::path::Path::new(&session.source_path),
        &session.session_id,
    )
}
fn collect_projects(index: &SearchIndex, source: Option<SourceFilter>) -> Result<Vec<String>> {
    let mut set = HashSet::new();
    index.for_each_record(|record| {
        if let Some(source_filter) = source
            && !source_filter.matches(record.source)
        {
            return Ok(());
        }
        if !record.project.is_empty() {
            set.insert(record.project);
        }
        Ok(())
    })?;
    let mut projects: Vec<String> = set.into_iter().collect();
    projects.sort();
    Ok(projects)
}

/// A snapshot keeps asynchronous search updates from changing text mid-drag.
struct TextSelection {
    buffer: ratatui::buffer::Buffer,
    area: Rect,
    anchor: ratatui::layout::Position,
    end: ratatui::layout::Position,
    press: MouseEvent,
    dragged: bool,
}

impl TextSelection {
    fn update(&mut self, column: u16, row: u16) {
        self.end = ratatui::layout::Position::new(
            column.clamp(self.area.x, self.area.right() - 1),
            row.clamp(self.area.y, self.area.bottom() - 1),
        );
        self.dragged |= self.end != self.anchor;
    }

    fn selected(&self, x: u16, y: u16) -> bool {
        let mut start = (self.anchor.y, self.anchor.x);
        let mut end = (self.end.y, self.end.x);
        if start > end {
            std::mem::swap(&mut start, &mut end);
        }
        (y, x) >= start && (y, x) <= end
    }

    fn text(&self) -> String {
        let mut lines = Vec::new();
        for y in self.anchor.y.min(self.end.y)..=self.anchor.y.max(self.end.y) {
            let mut line = String::new();
            let mut x = self.area.x;
            while x < self.area.right() {
                let cell = &self.buffer[(x, y)];
                let width = Span::raw(cell.symbol()).width().max(1) as u16;
                // Include a wide glyph if either of its terminal cells is selected.
                if (x..x.saturating_add(width).min(self.area.right()))
                    .any(|column| self.selected(column, y))
                {
                    line.push_str(cell.symbol());
                }
                x = x.saturating_add(width);
            }
            lines.push(line.trim_end().to_string());
        }
        lines.join("\n")
    }

    fn render(&self, buffer: &mut ratatui::buffer::Buffer) {
        for y in self.area.y..self.area.bottom().min(buffer.area.bottom()) {
            for x in self.area.x..self.area.right().min(buffer.area.right()) {
                buffer[(x, y)] = self.buffer[(x, y)].clone();
                if self.dragged && self.selected(x, y) {
                    buffer[(x, y)]
                        .set_style(Style::default().fg(Color::Black).bg(Color::LightCyan));
                }
            }
        }
    }
}

fn handle_mouse(mouse: MouseEvent, terminal: &mut TuiTerminal, app: &mut App) -> Result<bool> {
    match mouse.kind {
        MouseEventKind::Down(MouseButton::Left) => {
            app.text_selection = None;
            if !app.quick_popup && app.home_dropdown != HomeDropdown::None {
                return handle_mouse_action(mouse, terminal, app);
            }
            let pos = ratatui::layout::Position::new(mouse.column, mouse.row);
            if !app.quick_popup
                && app.layout_mode == LayoutMode::Split
                && app.body_area.contains(pos)
                && near_divider(mouse.column, app.body_area, app.left_width.unwrap_or(0))
            {
                return handle_mouse_action(mouse, terminal, app);
            }
            let area = if app.quick_popup {
                quick_popup_area(app.body_area)
            } else if app.layout_mode == LayoutMode::Home {
                app.home_list_area
            } else {
                [
                    app.preview_area,
                    app.list_area,
                    app.project_area.unwrap_or_default(),
                ]
                .into_iter()
                .find(|area| area.contains(pos))
                .unwrap_or_default()
            };
            if area.contains(pos) && app.rendered.area.contains(pos) {
                let area = area.intersection(app.rendered.area);
                app.text_selection = Some(TextSelection {
                    buffer: app.rendered.clone(),
                    area,
                    anchor: pos,
                    end: pos,
                    press: mouse,
                    dragged: false,
                });
                return Ok(true);
            }
        }
        MouseEventKind::Drag(MouseButton::Left) => {
            if let Some(selection) = app.text_selection.as_mut() {
                selection.update(mouse.column, mouse.row);
                return Ok(true);
            }
        }
        MouseEventKind::Up(MouseButton::Left) => {
            if let Some(mut selection) = app.text_selection.take() {
                selection.update(mouse.column, mouse.row);
                if selection.dragged {
                    let text = selection.text();
                    if !text.trim().is_empty() {
                        match execute!(
                            terminal.backend_mut(),
                            crossterm::clipboard::CopyToClipboard::to_clipboard_from(text)
                        ) {
                            Ok(()) => app.set_status("selection sent to terminal clipboard"),
                            Err(err) => app.set_status(format!("copy failed: {err}")),
                        }
                    }
                    return Ok(true);
                }
                return handle_mouse_action(selection.press, terminal, app);
            }
        }
        MouseEventKind::ScrollUp | MouseEventKind::ScrollDown => {
            app.text_selection = None;
        }
        _ => {}
    }
    handle_mouse_action(mouse, terminal, app)
}

const WHEEL_SCROLL_LINES: isize = 3;

/// Returns whether the event changed any visible state; pure motion events
/// return false so the caller can skip redrawing.
fn handle_mouse_action(
    mouse: MouseEvent,
    terminal: &mut TuiTerminal,
    app: &mut App,
) -> Result<bool> {
    if app.quick_popup {
        return Ok(match mouse.kind {
            MouseEventKind::ScrollDown => {
                app.scroll_quick_popup(WHEEL_SCROLL_LINES);
                true
            }
            MouseEventKind::ScrollUp => {
                app.scroll_quick_popup(-WHEEL_SCROLL_LINES);
                true
            }
            MouseEventKind::Down(MouseButton::Left) => {
                let pos = ratatui::layout::Position::new(mouse.column, mouse.row);
                if !quick_popup_area(app.body_area).contains(pos) {
                    app.quick_popup = false;
                    app.quick_scroll = 0;
                    app.quick_lines.clear();
                    true
                } else {
                    false
                }
            }
            _ => false,
        });
    }
    if app.layout_mode == LayoutMode::Home {
        return handle_home_mouse(mouse, terminal, app);
    }
    match mouse.kind {
        MouseEventKind::Down(MouseButton::Left) => {
            if app.layout_mode == LayoutMode::Split
                && near_divider(mouse.column, app.body_area, app.left_width.unwrap_or(0))
            {
                app.dragging = true;
                return Ok(true);
            }
            let pos = ratatui::layout::Position::new(mouse.column, mouse.row);
            if app.list_area.contains(pos) {
                app.focus = Focus::List;
                if app.layout_mode == LayoutMode::Timeline {
                    let legend_rows = 1u16;
                    let y = pos.y.saturating_sub(app.list_area.y + legend_rows);
                    let row_height = app.timeline_density.row_height().max(1);
                    let idx = app.timeline_scroll + (y / row_height) as usize;
                    if pos.y >= app.list_area.y + legend_rows && idx < app.timeline_rows.len() {
                        app.timeline_selected = idx;
                    }
                    return Ok(true);
                }
                if let Some(idx) = list_index_from_mouse(pos, app.list_area, app.results.len()) {
                    app.selected.select(Some(idx));
                    app.last_detail_session = None;
                    app.update_detail();
                }
            } else if app.preview_area.contains(pos) {
                app.focus = Focus::Preview;
            } else if let Some(project_area) = app.project_area
                && project_area.contains(pos)
            {
                app.focus = Focus::Project;
                if let Some(idx) =
                    list_index_from_mouse(pos, project_area, app.project_options.len())
                {
                    app.project_selected = idx;
                }
            } else if app.querybar_area.contains(pos) {
                app.focus = query_bar_focus_from_mouse(app, mouse.column);
            }
            Ok(true)
        }
        MouseEventKind::Drag(MouseButton::Left) => {
            if app.dragging && app.layout_mode == LayoutMode::Split {
                resize_split(mouse.column, app);
                Ok(true)
            } else {
                Ok(false)
            }
        }
        MouseEventKind::Up(MouseButton::Left) => {
            let was_dragging = app.dragging;
            app.dragging = false;
            Ok(was_dragging)
        }
        MouseEventKind::ScrollDown | MouseEventKind::ScrollUp => {
            let delta: isize = if mouse.kind == MouseEventKind::ScrollDown {
                1
            } else {
                -1
            };
            let pos = ratatui::layout::Position::new(mouse.column, mouse.row);
            if app.preview_area.contains(pos) {
                app.focus = Focus::Preview;
                app.scroll_detail(delta * WHEEL_SCROLL_LINES);
            } else if app.list_area.contains(pos) {
                app.focus = Focus::List;
                if app.layout_mode == LayoutMode::Timeline {
                    app.move_timeline_selection(delta * WHEEL_SCROLL_LINES);
                } else {
                    app.move_selection(delta);
                }
            } else if let Some(project_area) = app.project_area
                && project_area.contains(pos)
            {
                app.focus = Focus::Project;
                app.move_project_selection(delta);
            } else {
                return Ok(false);
            }
            Ok(true)
        }
        _ => Ok(false),
    }
}

fn handle_home_mouse(mouse: MouseEvent, terminal: &mut TuiTerminal, app: &mut App) -> Result<bool> {
    if app.home_dropdown != HomeDropdown::None {
        return Ok(match mouse.kind {
            MouseEventKind::Down(MouseButton::Left) => {
                let pos = ratatui::layout::Position::new(mouse.column, mouse.row);
                if app.home_dropdown_area.contains(pos) {
                    let row = (pos.y - app.home_dropdown_area.y) as usize;
                    let idx = app.home_dropdown_state.offset() + row;
                    if idx < app.home_dropdown_options().len() {
                        app.home_dropdown_state.select(Some(idx));
                        app.apply_home_dropdown();
                    }
                } else {
                    app.close_home_dropdown();
                }
                true
            }
            MouseEventKind::ScrollDown => {
                app.move_home_dropdown_selection(1);
                true
            }
            MouseEventKind::ScrollUp => {
                app.move_home_dropdown_selection(-1);
                true
            }
            _ => false,
        });
    }
    match mouse.kind {
        MouseEventKind::Down(MouseButton::Left) => {
            let pos = ratatui::layout::Position::new(mouse.column, mouse.row);
            if app.home_range_area.contains(pos) {
                app.open_home_dropdown(HomeDropdown::Range);
            } else if app.home_machine_area.contains(pos) {
                app.open_home_dropdown(HomeDropdown::Machine);
            } else if app.home_source_area.contains(pos) {
                app.open_home_dropdown(HomeDropdown::Source);
            } else if app.home_kind_area.contains(pos) {
                app.open_home_dropdown(HomeDropdown::Kind);
            } else if app.home_project_area.contains(pos) {
                app.open_home_dropdown(HomeDropdown::Project);
            } else if app.home_list_area.contains(pos) && app.home_list_area.height > 0 {
                let row = (pos.y - app.home_list_area.y) as usize;
                let idx = app.selected.offset() + row;
                if idx < app.results.len() {
                    // First click selects; a second click on the selected row resumes.
                    if app.selected.selected() == Some(idx) && matches!(app.focus, Focus::List) {
                        app.resume_selected(terminal)?;
                    } else {
                        app.selected.select(Some(idx));
                        app.focus = Focus::List;
                    }
                }
            } else if app.home_input_area.contains(pos) {
                app.focus = Focus::Query;
            } else {
                return Ok(false);
            }
            Ok(true)
        }
        MouseEventKind::ScrollDown => {
            app.home_focus_list();
            app.move_selection(1);
            Ok(true)
        }
        MouseEventKind::ScrollUp => {
            app.home_focus_list();
            app.move_selection(-1);
            Ok(true)
        }
        _ => Ok(false),
    }
}

fn near_divider(x: u16, body: Rect, left_width: u16) -> bool {
    if body.width == 0 {
        return false;
    }
    let divider_x = body
        .x
        .saturating_add(left_width)
        .saturating_add(SPLIT_GAP / 2);
    x == divider_x
}

fn resize_split(x: u16, app: &mut App) {
    let min_left = 20u16;
    let min_right = 24u16;
    let total = app.body_area.width.max(min_left + min_right + SPLIT_GAP);
    let mut left = x.saturating_sub(app.body_area.x);
    if left < min_left {
        left = min_left;
    }
    if left > total.saturating_sub(min_right + SPLIT_GAP) {
        left = total.saturating_sub(min_right + SPLIT_GAP);
    }
    app.left_width = Some(left);
}

fn inset(area: Rect, left: u16, right: u16, top: u16, bottom: u16) -> Rect {
    let x = area.x.saturating_add(left);
    let y = area.y.saturating_add(top);
    let width = area.width.saturating_sub(left + right);
    let height = area.height.saturating_sub(top + bottom);

    Rect {
        x,
        y,
        width,
        height,
    }
}

fn query_bar_focus_from_mouse(app: &App, x: u16) -> Focus {
    let mut field_x = app.querybar_area.x.saturating_add(PANEL_PAD_X);
    for (focus, width) in [
        (
            Focus::Query,
            query_bar_field_width(
                "query",
                &app.query,
                "<empty>",
                matches!(app.focus, Focus::Query),
            ),
        ),
        (
            Focus::Project,
            query_bar_field_width(
                "project",
                &app.project,
                "<any>",
                matches!(app.focus, Focus::Project),
            ),
        ),
        (
            Focus::Find,
            query_bar_field_width(
                "find",
                &app.find_query,
                "<none>",
                matches!(app.focus, Focus::Find),
            ),
        ),
    ] {
        let field_end = field_x.saturating_add(width);
        if x >= field_x && x < field_end {
            return focus;
        }
        field_x = field_end.saturating_add(3);
    }
    Focus::Query
}

fn query_bar_field_width(label: &str, value: &str, placeholder: &str, active: bool) -> u16 {
    let value_width = if active {
        value.chars().count().saturating_add(1)
    } else if value.is_empty() {
        placeholder.chars().count()
    } else {
        value.chars().count()
    };
    label
        .chars()
        .count()
        .saturating_add(1)
        .saturating_add(value_width)
        .try_into()
        .unwrap_or(u16::MAX)
}

fn panel_inner(area: Rect) -> Rect {
    inset(area, PANEL_PAD_X, PANEL_PAD_X, PANEL_PAD_Y, PANEL_PAD_Y)
}

fn quick_popup_area(area: Rect) -> Rect {
    // Scale with the terminal instead of capping at a fixed size: keep a
    // slim margin all around so it still reads as a popup.
    let width = area
        .width
        .saturating_mul(4)
        .saturating_div(5)
        .clamp(40, 120);
    let height = area.height.saturating_mul(4).saturating_div(5).max(10);
    Rect {
        x: area.x + area.width.saturating_sub(width) / 2,
        y: area.y + area.height.saturating_sub(height) / 2,
        width: width.min(area.width),
        height: height.min(area.height),
    }
}

fn quick_popup_content_height(area: Rect) -> u16 {
    let popup = quick_popup_area(area);
    let inner = panel_inner(popup);
    inner.height.saturating_sub(PANEL_TITLE_HEIGHT)
}

fn panel_inner_before_split(area: Rect, compact: bool) -> Rect {
    let right_pad = if compact {
        PANEL_SPLIT_PAD_X
    } else {
        PANEL_PAD_X
    };
    inset(area, PANEL_PAD_X, right_pad, PANEL_PAD_Y, PANEL_PAD_Y)
}

fn panel_inner_after_split(area: Rect) -> Rect {
    inset(
        area,
        PANEL_SPLIT_PAD_X,
        PANEL_PAD_X,
        PANEL_PAD_Y,
        PANEL_PAD_Y,
    )
}

fn draw_split_divider(frame: &mut ratatui::Frame, area: Rect) {
    let style = Style::default().fg(COLOR_DIVIDER);
    for y in area.y..area.y.saturating_add(area.height) {
        let row = Rect {
            x: area.x,
            y,
            width: area.width,
            height: 1,
        };
        frame.render_widget(
            Paragraph::new(ratatui::symbols::line::VERTICAL).style(style),
            row,
        );
    }
}

fn list_index_from_mouse(pos: ratatui::layout::Position, area: Rect, len: usize) -> Option<usize> {
    if len == 0 {
        return None;
    }
    if area.height == 0 || area.width == 0 {
        return None;
    }
    if !area.contains(pos) {
        return None;
    }
    let row = (pos.y - area.y) as usize;
    if row < len { Some(row) } else { None }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::types::{RecordLinks, SourceKind};
    #[cfg(unix)]
    use ratatui::{TerminalOptions, Viewport};
    use ratatui::{backend::TestBackend, buffer::Buffer, widgets::Widget};
    use std::hint::black_box;

    fn create_stale_schema_index(dir: &std::path::Path) {
        std::fs::create_dir_all(dir).expect("create index dir");
        let mut builder = tantivy::schema::SchemaBuilder::default();
        builder.add_u64_field("doc_id", tantivy::schema::INDEXED | tantivy::schema::STORED);
        let index =
            tantivy::Index::create_in_dir(dir, builder.build()).expect("create stale schema index");
        drop(index);
        std::fs::write(dir.join("sentinel"), "stale").expect("write sentinel");
    }

    fn test_app() -> (tempfile::TempDir, App) {
        let tmp = tempfile::tempdir().expect("tempdir");
        let paths = Paths::new(Some(tmp.path().join("memex"))).expect("paths");
        paths.ensure_dirs().expect("dirs");
        let index = SearchIndex::open_or_create_for_ingest(&paths.index).expect("index");
        let (index_tx, index_rx) = std::sync::mpsc::channel();
        let (search_tx, search_rx) = std::sync::mpsc::channel();
        let (search_request_tx, search_request_rx) = std::sync::mpsc::channel();
        let (detail_tx, _detail_rx) = std::sync::mpsc::channel();
        spawn_search_worker(
            paths.clone(),
            UserConfig::default(),
            index.clone(),
            search_request_rx,
            search_tx.clone(),
        );
        let app = App::new(
            paths,
            UserConfig::default(),
            index,
            AppChannels {
                index_tx,
                index_rx,
                search_tx,
                search_rx,
                search_request_tx,
                detail_tx,
            },
        );
        (tmp, app)
    }

    #[test]
    fn manual_refreshes_always_run_and_automatic_ones_follow_index_freshness() {
        use crate::ingest::Freshness;
        let off = UserConfig {
            auto_index_on_search: Some(false),
            ..UserConfig::default()
        };
        assert_eq!(
            index_refresh_freshness(&off, false).unwrap(),
            Freshness::None
        );
        assert_eq!(
            index_refresh_freshness(&off, true).unwrap(),
            Freshness::Strict
        );
        let bounded = UserConfig {
            index_freshness: Some("bounded".to_string()),
            scan_cache_ttl: Some(60),
            ..off
        };
        assert_eq!(
            index_refresh_freshness(&bounded, false).unwrap(),
            Freshness::Bounded { ttl_seconds: 60 }
        );
    }

    #[test]
    fn text_selection_handles_reverse_multiline_and_wide_glyphs() {
        use ratatui::{buffer::Buffer, layout::Position};
        let buffer = Buffer::with_lines(["hello   outside", "界e\u{301}nd   outside"]);
        let mut selection = TextSelection {
            buffer,
            area: Rect::new(0, 0, 8, 2),
            anchor: Position::new(3, 1),
            end: Position::new(3, 1),
            press: MouseEvent {
                kind: MouseEventKind::Down(MouseButton::Left),
                column: 3,
                row: 1,
                modifiers: KeyModifiers::empty(),
            },
            dragged: false,
        };
        selection.update(1, 0);
        assert_eq!(selection.text(), "ello\n界e\u{301}n");
        selection.anchor = Position::new(1, 1);
        selection.update(1, 1);
        assert_eq!(selection.text(), "界");
        selection.update(100, 100);
        assert_eq!(selection.end, Position::new(7, 1));
        assert_eq!(selection.text(), "界e\u{301}nd");
    }

    #[cfg(unix)]
    #[test]
    fn mouse_drag_copies_on_release_and_click_preserves_focus_behavior() {
        use std::io::{Read, Seek, SeekFrom};
        let (_tmp, mut app) = test_app();
        let mut output = tempfile::tempfile().unwrap();
        let mut terminal = Terminal::with_options(
            CrosstermBackend::new(output.try_clone().unwrap()),
            TerminalOptions {
                viewport: Viewport::Fixed(Rect::new(0, 0, 80, 24)),
            },
        )
        .unwrap();
        app.layout_mode = LayoutMode::Detail;
        app.preview_area = Rect::new(0, 0, 10, 1);
        app.rendered = ratatui::buffer::Buffer::with_lines(["hello text"]);
        let mouse = |kind, column| MouseEvent {
            kind,
            column,
            row: 0,
            modifiers: KeyModifiers::empty(),
        };
        handle_mouse(
            mouse(MouseEventKind::Down(MouseButton::Left), 0),
            &mut terminal,
            &mut app,
        )
        .unwrap();
        handle_mouse(
            mouse(MouseEventKind::Drag(MouseButton::Left), 4),
            &mut terminal,
            &mut app,
        )
        .unwrap();
        assert_eq!(output.metadata().unwrap().len(), 0);
        assert!(app.text_selection.as_ref().unwrap().dragged);
        let mut highlighted = app.rendered.clone();
        app.text_selection
            .as_ref()
            .unwrap()
            .render(&mut highlighted);
        assert_eq!(highlighted[(2, 0)].bg, Color::LightCyan);
        handle_mouse(
            mouse(MouseEventKind::Up(MouseButton::Left), 4),
            &mut terminal,
            &mut app,
        )
        .unwrap();
        output.seek(SeekFrom::Start(0)).unwrap();
        let mut copied = String::new();
        output.read_to_string(&mut copied).unwrap();
        assert_eq!(copied, "\x1b]52;c;aGVsbG8=\x1b\\");
        assert!(app.text_selection.is_none());
        let length = output.metadata().unwrap().len();
        handle_mouse(
            mouse(MouseEventKind::Down(MouseButton::Left), 1),
            &mut terminal,
            &mut app,
        )
        .unwrap();
        handle_mouse(
            mouse(MouseEventKind::Up(MouseButton::Left), 1),
            &mut terminal,
            &mut app,
        )
        .unwrap();
        assert!(matches!(app.focus, Focus::Preview));
        assert_eq!(output.metadata().unwrap().len(), length);
        app.layout_mode = LayoutMode::Split;
        app.body_area = Rect::new(0, 0, 80, 24);
        app.left_width = Some(30);
        handle_mouse(
            mouse(MouseEventKind::Down(MouseButton::Left), 30),
            &mut terminal,
            &mut app,
        )
        .unwrap();
        assert!(app.dragging);
        assert!(app.text_selection.is_none());
        handle_mouse(
            mouse(MouseEventKind::Drag(MouseButton::Left), 40),
            &mut terminal,
            &mut app,
        )
        .unwrap();
        handle_mouse(
            mouse(MouseEventKind::Up(MouseButton::Left), 40),
            &mut terminal,
            &mut app,
        )
        .unwrap();
        assert!(!app.dragging);
        assert_eq!(output.metadata().unwrap().len(), length);
    }

    #[test]
    fn resolve_session_cwd_reads_antigravity_tool_cwd() {
        let temp = tempfile::tempdir().expect("tempdir");
        let path = temp.path().join("transcript.jsonl");
        std::fs::write(
            &path,
            r#"{"type":"PLANNER_RESPONSE","tool_calls":[{"name":"run_command","args":{"Cwd":"/work/repo"}}]}"#,
        )
        .expect("write transcript");
        let session = SessionSummary {
            best_record_id: None,
            matched_in: None,
            best_record_source: None,
            machine: LOCAL_MACHINE_ID.to_string(),
            session_id: "session".to_string(),
            project: "repo".to_string(),
            source: SourceKind::Antigravity,
            last_ts: 0,
            hit_count: 0,
            top_score: 0.0,
            title: String::new(),
            snippet: String::new(),
            source_path: path.to_string_lossy().into_owned(),
            source_dir: temp.path().to_string_lossy().into_owned(),
            label: None,
            conversation_kind: None,
        };
        assert_eq!(resolve_session_cwd(&session).as_deref(), Some("/work/repo"));
    }

    #[test]
    fn tui_startup_preserves_stale_schema_with_or_without_auto_index() {
        let tmp = tempfile::tempdir().expect("tempdir");
        let paths = Paths::new(Some(tmp.path().join("memex"))).expect("paths");
        create_stale_schema_index(&paths.index);
        let metadata = std::fs::read(paths.index.join("meta.json")).unwrap();

        for auto_index in [true, false] {
            let error = open_tui_index(&paths, auto_index)
                .err()
                .expect("stale schema error");
            assert!(error.to_string().contains("vector-preserving migration"));
            assert_eq!(
                std::fs::read(paths.index.join("meta.json")).unwrap(),
                metadata
            );
            assert_eq!(
                std::fs::read_to_string(paths.index.join("sentinel")).unwrap(),
                "stale"
            );
            assert!(!paths.index.join("generations").exists());
        }
    }

    fn record(role: &str, text: &str) -> Record {
        Record {
            source: SourceKind::Codex,
            doc_id: 1,
            ts: 0,
            project: "project".to_string(),
            session_id: "session".to_string(),
            turn_id: 1,
            role: role.to_string(),
            text: text.to_string(),
            tool_name: None,
            tool_input: None,
            tool_output: None,
            links: RecordLinks::default(),
            source_path: "source.jsonl".to_string(),
        }
    }

    #[test]
    fn configured_local_search_keeps_relevance_order_instead_of_boosting_recency() {
        let temp = tempfile::tempdir().unwrap();
        let paths = Paths::new(Some(temp.path().to_path_buf())).unwrap();
        paths.ensure_dirs().unwrap();
        let index = SearchIndex::open_or_create_for_ingest(&paths.index).unwrap();
        let mut writer = index.writer().unwrap();
        let query = "prepare the amber gallery display";
        for (id, text, ts) in [
            (1, query.to_string(), 1),
            (
                2,
                format!("{query}. Background instructions for catalog maintenance."),
                chrono::Utc::now().timestamp_millis() as u64,
            ),
        ] {
            let mut hit = record("user", &text);
            hit.doc_id = id;
            hit.ts = ts;
            hit.session_id = format!("gallery-{id}");
            index.add_record(&mut writer, &hit).unwrap();
        }
        writer.commit().unwrap();
        writer.wait_merging_threads().unwrap();
        index.publish_generation().unwrap();
        let index = open_tui_index(&paths, false).unwrap();
        // A disabled peer takes the configured-machine path without remote I/O.
        let configured: UserConfig = toml::from_str(
            "auto_index_on_search = false\n[[machines]]\nid = 'unused'\nenabled = false\n",
        )
        .unwrap();
        for config in [UserConfig::default(), configured] {
            let (sessions, failures) = run_search_request(
                &paths,
                &config,
                &index,
                SearchRequest {
                    request_id: 0,
                    query: query.into(),
                    project: String::new(),
                    machines: Vec::new(),
                    source: SourceChoice::Codex,
                    since: None,
                    grouping: ProjectDisplayMode::NestedWorktrees.grouping(),
                    kind: crate::analytics::SessionKindFilter::All,
                },
            )
            .unwrap();
            assert!(failures.is_empty());
            assert_eq!(sessions.len(), 2);
            assert_eq!(sessions[0].session_id, "gallery-1");
        }
    }

    /// `(source, session id, flat project, repository project, last activity, kind)`.
    #[cfg(unix)]
    type FixtureSession = (
        SourceKind,
        &'static str,
        &'static str,
        &'static str,
        u64,
        Option<&'static str>,
    );

    /// One session per entry, each a single user record in the index and, unless named in
    /// `index_only`, in the session catalog. Refreshing before a read is off.
    #[cfg(unix)]
    fn seed_machine(root: &std::path::Path, sessions: &[FixtureSession], index_only: &[&str]) {
        use crate::analytics::AnalyticsWriter;

        let paths = Paths::new(Some(root.to_path_buf())).unwrap();
        paths.ensure_dirs().unwrap();
        std::fs::write(root.join("config.toml"), "auto_index_on_search = false\n").unwrap();
        let index = SearchIndex::open_or_create_for_ingest(&paths.index).unwrap();
        let mut writer = index.writer().unwrap();
        let mut analytics = AnalyticsWriter::open(analytics_path(&paths.state)).unwrap();
        for (doc_id, &(source, session_id, project, _, ts, kind)) in (1..).zip(sessions) {
            let mut event = record("user", &format!("opening of {session_id}"));
            event.doc_id = doc_id;
            event.source = source;
            event.ts = ts;
            event.project = project.to_string();
            event.session_id = session_id.to_string();
            event.source_path = format!("/{session_id}.jsonl");
            event.links.conversation_kind = kind.map(str::to_string);
            index.add_record(&mut writer, &event).unwrap();
            if !index_only.contains(&session_id) {
                analytics.record(&event).unwrap();
            }
        }
        writer.commit().unwrap();
        writer.wait_merging_threads().unwrap();
        index.publish_generation().unwrap();
        analytics.flush().unwrap();
        let catalog = rusqlite::Connection::open(analytics_path(&paths.state)).unwrap();
        for &(_, session_id, _, repository, ..) in sessions {
            catalog
                .execute(
                    "UPDATE sessions SET repo_project = ?1 WHERE session_id = ?2",
                    rusqlite::params![repository, session_id],
                )
                .unwrap();
        }
    }

    /// The local machine and four peers behind a fake `ssh` that runs
    /// `machine::tests::rpc_peer_child` on each peer's own root: `mini` runs this Memex,
    /// `legacy` ignores the project grouping as Memex 0.24 through 0.33 do, `old` predates the
    /// sessions operation, and `offline` is unreachable. The fake `ssh` logs every host it is
    /// asked to reach.
    #[cfg(unix)]
    struct FederatedFixture {
        paths: Paths,
        config: UserConfig,
        index: SearchIndex,
        _path: crate::test_support::EnvVarGuard,
        _source_roots: crate::test_support::EnvVarGuard,
        temp: tempfile::TempDir,
    }

    #[cfg(unix)]
    impl FederatedFixture {
        /// Callers hold `env_lock()` for as long as the fixture lives: it prepends the fake
        /// `ssh` to `PATH` and pins every machine's source roots inside its directory.
        fn new() -> Self {
            use SourceKind::{Claude, Codex};

            let temp = tempfile::tempdir().unwrap();
            let source_roots = crate::test_support::pin_source_roots(&temp.path().join("roots"));
            let local = temp.path().join("local");
            let peers = temp.path().join("peers");
            seed_machine(
                &local,
                &[
                    (Codex, "local-new", "alpha", "alpha", 3_000, None),
                    (Claude, "local-old", "beta", "beta", 1_000, None),
                    (Codex, "local-unlisted", "alpha", "alpha", 9_000, None),
                ],
                &["local-unlisted"],
            );
            seed_machine(
                &peers.join("mini"),
                &[
                    (Codex, "mini-a", "alpha-wt", "alpha", 4_000, None),
                    (
                        Codex,
                        "mini-review",
                        "alpha",
                        "alpha",
                        5_000,
                        Some("guardian_review"),
                    ),
                ],
                &[],
            );
            seed_machine(
                &peers.join("legacy"),
                &[(Codex, "legacy-a", "alpha-old", "alpha", 1_500, None)],
                &[],
            );
            seed_machine(
                &peers.join("old"),
                &[
                    (Claude, "old-a", "alpha", "alpha", 2_000, None),
                    (Codex, "old-b", "gamma", "gamma", 6_000, None),
                ],
                &[],
            );

            let bin = temp.path().join("bin");
            std::fs::create_dir(&bin).unwrap();
            let ssh = bin.join("ssh");
            std::fs::write(
                &ssh,
                format!(
                    r#"#!/bin/sh
# Called as `ssh [options] -- <host> <remote command>`.
for argument in "$@"; do host="$previous"; previous="$argument"; done
echo "$host" >> '{log}'
request=$(cat)
case "$host" in
  offline) echo "ssh: Could not resolve hostname offline" >&2; exit 255;;
  legacy) request=$(printf '%s' "$request" | sed 's/,"project_grouping":"[a-z]*"//');;
  old) case "$request" in *'"op":"sessions"'*)
    printf 'Error: invalid memex RPC request\n\nCaused by:\n    unknown variant `sessions`\n' >&2
    exit 1;;
  esac;;
esac
printf '%s' "$request" | MEMEX_TEST_PEER_ROOT='{peers}'/"$host" \
  MEMEX_TEST_PEER_RESPONSE='{peers}'/"$host.response" \
  '{exe}' --exact machine::tests::rpc_peer_child >/dev/null 2>&1 || exit 1
cat '{peers}'/"$host.response"
"#,
                    log = temp.path().join("ssh.log").display(),
                    peers = peers.display(),
                    exe = std::env::current_exe().unwrap().display(),
                ),
            )
            .unwrap();
            std::fs::set_permissions(&ssh, std::os::unix::fs::PermissionsExt::from_mode(0o755))
                .unwrap();
            let path = std::env::join_paths(std::iter::once(bin).chain(std::env::split_paths(
                &std::env::var_os("PATH").unwrap_or_default(),
            )))
            .unwrap();

            let paths = Paths::new(Some(local)).unwrap();
            std::fs::write(
                paths.root.join("config.toml"),
                "auto_index_on_search = false\n[multi_machine]\ntimeout_seconds = 60\n\
                 [[machines]]\nid = 'mini'\nssh = 'mini'\n\
                 [[machines]]\nid = 'legacy'\nssh = 'legacy'\n\
                 [[machines]]\nid = 'old'\nssh = 'old'\n\
                 [[machines]]\nid = 'offline'\nssh = 'offline'\n",
            )
            .unwrap();
            Self {
                config: UserConfig::load(&paths).unwrap(),
                index: open_tui_index(&paths, false).unwrap(),
                paths,
                _path: crate::test_support::EnvVarGuard::set_os(&[(
                    "PATH",
                    Some(path.as_os_str()),
                )]),
                _source_roots: source_roots,
                temp,
            }
        }

        /// The unqueried session list for `machines` (empty: the default selection), after
        /// `change` adjusts the request's filters.
        fn sessions(
            &self,
            machines: &[&str],
            change: impl FnOnce(&mut SearchRequest),
        ) -> (Vec<SessionSummary>, MachineFailures) {
            let mut request = SearchRequest {
                request_id: 0,
                query: String::new(),
                project: String::new(),
                machines: machines.iter().map(|id| id.to_string()).collect(),
                source: SourceChoice::All,
                since: None,
                grouping: ProjectGrouping::Repository,
                kind: crate::analytics::SessionKindFilter::Regular,
            };
            change(&mut request);
            run_search_request(&self.paths, &self.config, &self.index, request).unwrap()
        }

        /// [`Self::sessions`] as rows and the machines that failed.
        fn list(
            &self,
            machines: &[&str],
            change: impl FnOnce(&mut SearchRequest),
        ) -> (Vec<ListedRow>, Vec<String>) {
            let (sessions, failures) = self.sessions(machines, change);
            (
                sessions
                    .into_iter()
                    .map(|session| {
                        (
                            session.machine,
                            session.session_id,
                            session.project,
                            session.last_ts,
                        )
                    })
                    .collect(),
                failures.into_iter().map(|(machine, _)| machine).collect(),
            )
        }

        fn take_ssh_log(&self) -> Vec<String> {
            let log = self.temp.path().join("ssh.log");
            let mut hosts: Vec<String> = std::fs::read_to_string(&log)
                .unwrap_or_default()
                .lines()
                .map(str::to_string)
                .collect();
            let _ = std::fs::remove_file(log);
            hosts.sort();
            hosts
        }
    }

    /// A listed session as `(machine, session id, project, last activity)`.
    #[cfg(unix)]
    type ListedRow = (String, String, String, u64);

    #[cfg(unix)]
    fn row(machine: &str, session_id: &str, project: &str, ts: u64) -> ListedRow {
        (
            machine.to_string(),
            session_id.to_string(),
            project.to_string(),
            ts,
        )
    }

    #[cfg(unix)]
    #[test]
    fn federated_home_list_reads_session_catalogs_and_falls_back_for_old_peers() {
        let _lock = crate::test_support::env_lock();
        let fixture = FederatedFixture::new();

        let (rows, failures) = fixture.list(&[], |_| {});
        // Catalog rows from local, mini and legacy; old-* grouped from the old peer's records.
        assert_eq!(
            rows,
            [
                row("old", "old-b", "gamma", 6_000),
                row("mini", "mini-a", "alpha", 4_000),
                row("local", "local-new", "alpha", 3_000),
                row("old", "old-a", "alpha", 2_000),
                row("legacy", "legacy-a", "alpha", 1_500),
                row("local", "local-old", "beta", 1_000),
            ]
        );
        assert_eq!(failures, ["offline"]);
        // The old peer is asked for sessions, then for records; an unreachable one only once.
        assert_eq!(
            fixture.take_ssh_log(),
            ["legacy", "mini", "offline", "old", "old"]
        );

        // Catalog rows carry the session title, as the single-machine list does; rows grouped
        // from records keep the record excerpt.
        let (sessions, _) = fixture.sessions(&["mini", "old"], |_| {});
        let mini = sessions.iter().find(|session| session.machine == "mini");
        let mini = mini.expect("mini lists its session");
        assert_eq!(mini.title, "opening of mini-a");
        assert_eq!(mini.label.as_deref(), Some("opening of mini-a"));
        assert!(mini.snippet.is_empty());
        let old = sessions.iter().find(|session| session.machine == "old");
        let old = old.expect("old lists its sessions");
        assert!(old.title.is_empty());
        assert_eq!(old.snippet, format!("opening of {}", old.session_id));
    }

    #[cfg(unix)]
    #[test]
    fn federated_home_list_applies_every_filter_on_each_machine() {
        use crate::analytics::SessionKindFilter;

        let _lock = crate::test_support::env_lock();
        let fixture = FederatedFixture::new();

        let (rows, _) = fixture.list(&[], |request| request.source = SourceChoice::Claude);
        assert_eq!(
            rows,
            [
                row("old", "old-a", "alpha", 2_000),
                row("local", "local-old", "beta", 1_000),
            ]
        );
        let (rows, _) = fixture.list(&[], |request| request.since = Some(2_500));
        assert_eq!(
            rows,
            [
                row("old", "old-b", "gamma", 6_000),
                row("mini", "mini-a", "alpha", 4_000),
                row("local", "local-new", "alpha", 3_000),
            ]
        );
        let (rows, _) = fixture.list(&[], |request| request.project = "alpha".to_string());
        assert_eq!(
            rows,
            [
                row("mini", "mini-a", "alpha", 4_000),
                row("local", "local-new", "alpha", 3_000),
                row("old", "old-a", "alpha", 2_000),
                row("legacy", "legacy-a", "alpha", 1_500),
            ]
        );
        let (rows, _) = fixture.list(&["mini"], |request| request.kind = SessionKindFilter::All);
        assert_eq!(
            rows,
            [
                row("mini", "mini-review", "alpha", 5_000),
                row("mini", "mini-a", "alpha", 4_000),
            ]
        );
        // Flat projects; legacy-a is filed under alpha only by repository, which the legacy
        // peer still compares against.
        let flat = |project: &str| {
            fixture
                .list(&[], |request| {
                    request.grouping = ProjectGrouping::Flat;
                    request.project = project.to_string();
                })
                .0
        };
        assert_eq!(
            flat("alpha"),
            [
                row("local", "local-new", "alpha", 3_000),
                row("old", "old-a", "alpha", 2_000),
            ]
        );
        assert_eq!(flat("alpha-wt"), [row("mini", "mini-a", "alpha-wt", 4_000)]);
        // The legacy peer compares the flat name against repository projects and finds
        // nothing, so it is asked again without the filter and its rows are matched here.
        let _ = fixture.take_ssh_log();
        assert_eq!(
            flat("alpha-old"),
            [row("legacy", "legacy-a", "alpha-old", 1_500)]
        );
        assert_eq!(
            fixture.take_ssh_log(),
            ["legacy", "legacy", "mini", "offline", "old", "old"]
        );
    }

    #[cfg(unix)]
    #[test]
    fn federated_home_list_for_only_local_contacts_no_peer() {
        let _lock = crate::test_support::env_lock();
        let fixture = FederatedFixture::new();

        let (rows, failures) = fixture.list(&[LOCAL_MACHINE_ID], |_| {});
        // From the session catalog: the record of a session missing from it is not read.
        assert_eq!(
            rows,
            [
                row("local", "local-new", "alpha", 3_000),
                row("local", "local-old", "beta", 1_000),
            ]
        );
        assert!(failures.is_empty());
        assert!(fixture.take_ssh_log().is_empty());
    }

    #[cfg(unix)]
    #[test]
    fn federated_home_list_lists_local_from_its_index_without_a_session_catalog() {
        let _lock = crate::test_support::env_lock();
        let fixture = FederatedFixture::new();
        let catalog = analytics_path(&fixture.paths.state);
        for suffix in ["", "-wal", "-shm"] {
            let mut path = catalog.clone().into_os_string();
            path.push(suffix);
            let _ = std::fs::remove_file(path);
        }
        assert!(!catalog.exists());

        // As the single-machine list does, every session in the local index is listed,
        // including the one the catalog never had, under its indexed project.
        let local = [
            row("local", "local-unlisted", "alpha", 9_000),
            row("local", "local-new", "alpha", 3_000),
            row("local", "local-old", "beta", 1_000),
        ];
        let (rows, failures) = fixture.list(&[LOCAL_MACHINE_ID], |_| {});
        assert_eq!(rows, local);
        assert!(failures.is_empty());
        assert!(fixture.take_ssh_log().is_empty());
        let (sessions, _) = fixture.sessions(&[LOCAL_MACHINE_ID], |_| {});
        assert_eq!(sessions[0].title, "opening of local-unlisted");

        let (rows, failures) = fixture.list(&[], |_| {});
        assert_eq!(
            rows,
            [
                local[0].clone(),
                row("old", "old-b", "gamma", 6_000),
                row("mini", "mini-a", "alpha", 4_000),
                local[1].clone(),
                row("old", "old-a", "alpha", 2_000),
                row("legacy", "legacy-a", "alpha", 1_500),
                local[2].clone(),
            ]
        );
        assert_eq!(failures, ["offline"]);

        let (rows, _) = fixture.list(&[LOCAL_MACHINE_ID], |request| {
            request.source = SourceChoice::Claude;
        });
        assert_eq!(rows, local[2..]);
    }

    #[test]
    fn evaluation_search_preserves_grouped_winners_and_snippets() {
        let temp = tempfile::tempdir().unwrap();
        let paths = Paths::new(Some(temp.path().to_path_buf())).unwrap();
        paths.ensure_dirs().unwrap();
        let index = SearchIndex::open_or_create_for_ingest(&paths.index).unwrap();
        let mut writer = index.writer().unwrap();
        let long_link = format!(
            "\x1b]8;;https://example.com/{}\x07needle\x1b]8;;\x07",
            "x".repeat(3000)
        );
        for (id, session, role, text) in [
            (6, "session-link", "assistant", long_link.as_str()),
            (1, "session-a", "assistant", "background context"),
            (2, "session-a", "tool", "needle needle tool output"),
            (
                3,
                "session-a",
                "assistant",
                "needle with a longer explanatory response",
            ),
            (
                4,
                "session-b",
                "assistant",
                "needle in another session with more context",
            ),
            (
                5,
                "session-c",
                "tool",
                "needle only available in tool output",
            ),
        ] {
            let mut hit = record(role, text);
            hit.doc_id = id;
            hit.turn_id = id as u32;
            hit.ts = id;
            hit.session_id = session.to_string();
            index.add_record(&mut writer, &hit).unwrap();
        }
        writer.commit().unwrap();
        writer.wait_merging_threads().unwrap();
        index.publish_generation().unwrap();
        let index = open_tui_index(&paths, false).unwrap();
        let (expected, failures) = run_search_request(
            &paths,
            &UserConfig::default(),
            &index,
            SearchRequest {
                request_id: 0,
                query: "needle".to_string(),
                project: String::new(),
                machines: Vec::new(),
                source: SourceChoice::Codex,
                since: None,
                grouping: ProjectDisplayMode::NestedWorktrees.grouping(),
                kind: crate::analytics::SessionKindFilter::All,
            },
        )
        .unwrap();
        assert!(failures.is_empty());
        let actual = evaluate_search(
            &paths,
            "needle",
            None,
            Some(SourceFilter::Codex),
            crate::analytics::SessionKindFilter::All,
            20,
        )
        .unwrap();
        assert_eq!(actual.hits.len(), 4);
        let link_index = actual
            .hits
            .iter()
            .position(|h| h.record.session_id == "session-link")
            .unwrap();
        assert_eq!(actual.snippets[link_index], "needle");
        assert_eq!(actual.hits[link_index].record.text, long_link);
        assert!(actual.hits.iter().any(|hit| hit.record.role == "tool"));
        for ((hit, snippet), summary) in actual.hits.iter().zip(&actual.snippets).zip(expected) {
            assert_eq!(
                Some(crate::retrieval::canonical_record_id(&hit.record)),
                summary.best_record_id
            );
            assert_eq!(hit.score, summary.top_score);
            assert_eq!(*snippet, summary.snippet);
        }
    }

    #[test]
    fn rolled_up_hits_list_the_root_session_and_name_the_child() {
        let matchers = crate::cli::build_matchers("widget").unwrap();
        let mut child = record("assistant", "fix the flaky widget");
        child.session_id = "agent-a".to_string();
        child.source_path = "agent-a.jsonl".to_string();
        child.links.conversation_kind = Some("subagent".to_string());
        let child_id = crate::retrieval::canonical_record_id(&child);
        let mut sessions = HashMap::new();
        add_located_record_to_session(
            &mut sessions,
            crate::machine::LocatedRecord {
                machine: "remote".to_string(),
                score: 1.0,
                record: child,
                rollup: Some(crate::search::SessionRollup {
                    session_id: "parent".to_string(),
                    source_path: "parent.jsonl".to_string(),
                    matched_kind: "subagent".to_string(),
                }),
            },
            &matchers,
        );
        let summary = sessions.values().next().unwrap();
        assert_eq!(
            (summary.session_id.as_str(), summary.source_path.as_str()),
            ("parent", "parent.jsonl")
        );
        assert_eq!(
            summary.conversation_kind, None,
            "no [sub] badge on the root"
        );
        assert_eq!(summary.best_record_id.as_deref(), Some(child_id.as_str()));
        assert_eq!(
            summary.matched_in,
            Some(MatchedChild {
                session_id: "agent-a".to_string(),
                kind: "subagent".to_string(),
            })
        );
    }

    #[test]
    fn transcript_matches_use_visible_text_and_respect_tool_visibility() {
        let visible = record("tool_result", "nee\x1b[31mdle\x1b[0m");
        let hidden = record("user", "\x1b]8;;https://needle\x07label\x1b]8;;\x07");
        let mut sessions = HashMap::new();
        add_record_to_session(&mut sessions, 1.0, visible.clone(), &[]);
        let session = sessions.values().next().unwrap();
        let detail = |records, tools| {
            build_detail_lines_from_records(records, session, PreviewMode::Matches, "needle", tools)
                .unwrap()
        };
        let has = |lines: &[PreviewLine], prefix: &str| {
            lines
                .iter()
                .any(|line| matches!(line, PreviewLine::Text(text) if text.starts_with(prefix)))
        };
        assert!(has(
            &detail(vec![hidden.clone()], true),
            "no literal matches"
        ));
        assert!(has(
            &detail(vec![hidden, visible.clone()], false),
            "matches only in tool messages"
        ));
        assert!(has(&detail(vec![visible], true), "needle"));
    }

    #[test]
    fn transcript_controls_are_stripped_before_rendering_and_truncation() {
        let link = format!(
            "\x1b]8;;https://example.com/{}\x07hello\x1b]8;;\x1b\\",
            "x".repeat(200)
        );
        let text = format!("{link}\t\x1b[200~12345 \x1b[2@世界\x1b[201~\x1bPdata\nmore\x1b\\!");
        let hit = record("tool_result", &text);
        let mut lines = Vec::new();
        append_record(&mut lines, &hit, false);
        assert!(matches!(&lines[1], PreviewLine::Text(value) if value == "hello 12345 世界!"));
        let mut sessions = HashMap::new();
        add_record_to_session(&mut sessions, 1.0, hit, &build_matchers("hello").unwrap());
        let summary = sessions.values_mut().next().unwrap();
        assert_eq!(summary.snippet, "hello 12345 世界!");
        summary.snippet.clear();
        summary.label = Some(link);
        let line = session_result_line(summary, &[], 8, 10, &Theme::new());
        assert_eq!(line.spans.last().unwrap().content, "hello");
    }

    #[test]
    fn grouped_search_previews_keep_late_matches_visible() {
        let theme = Theme::new();
        let matchers = crate::cli::build_matchers("fireduck").unwrap();
        for federated in [false, true] {
            let mut sessions = HashMap::new();
            // Exercise both initial insertion and replacement by a better hit.
            for (score, word) in [(1.0, "fireduck"), (2.0, "FIREDUCK")] {
                let text = format!(
                    "{} {word} matching output",
                    "Script completed 日志 ".repeat(100)
                );
                let mut hit = record("tool", &text);
                hit.turn_id = score as u32;
                let expected_id = crate::retrieval::canonical_record_id(&hit);
                if federated {
                    add_located_record_to_session(
                        &mut sessions,
                        crate::machine::LocatedRecord {
                            machine: "remote".to_string(),
                            score,
                            record: hit,
                            rollup: None,
                        },
                        &matchers,
                    );
                } else {
                    add_record_to_session(&mut sessions, score, hit, &matchers);
                }
                let summary = sessions.values().next().unwrap();
                assert_eq!(
                    summary.best_record_id.as_deref(),
                    Some(expected_id.as_str())
                );
                assert!(summary.snippet.contains(word));
                assert!(summary.snippet.chars().count() <= 160);
                let spans = match_context_spans(&summary.snippet, &matchers, 50, &theme);
                assert!(spans.iter().any(|span| {
                    span.content == word && span.style.add_modifier.contains(Modifier::BOLD)
                }));
            }
        }
    }

    #[test]
    fn fielded_query_session_row_keeps_late_match_visible_at_minimum_width() {
        let theme = Theme::new();
        let matchers = crate::cli::build_matchers("text:fireduck").unwrap();
        let text = format!(
            "{}fireduck matching output",
            "far away context ".repeat(100)
        );
        let mut sessions = HashMap::new();
        add_record_to_session(&mut sessions, 1.0, record("assistant", &text), &matchers);

        let line = session_result_line(&sessions["session"], &matchers, 8, 16, &theme);
        let rendered: String = line
            .spans
            .iter()
            .map(|span| span.content.as_ref())
            .collect();

        assert!(rendered.contains("fireduck"));
        assert!(line.spans.iter().any(|span| {
            span.content == "fireduck" && span.style.add_modifier.contains(Modifier::BOLD)
        }));
    }

    #[test]
    fn plain_quoted_query_keeps_component_matches_highlighted() {
        let theme = Theme::new();
        let matchers = crate::cli::build_matchers("\"fireduck engine\"").unwrap();
        let spans = match_context_spans(
            "context before fireduck engine context after",
            &matchers,
            40,
            &theme,
        );

        for expected in ["fireduck", "engine"] {
            assert!(spans.iter().any(|span| {
                span.content == expected && span.style.add_modifier.contains(Modifier::BOLD)
            }));
        }
    }

    #[test]
    fn grouped_preview_without_literal_match_keeps_prefix() {
        for query in ["", "project:memex", "absent"] {
            let matchers = crate::cli::build_matchers(query).unwrap();
            let mut sessions = HashMap::new();
            add_record_to_session(
                &mut sessions,
                1.0,
                record("assistant", "Readable message prefix"),
                &matchers,
            );
            assert_eq!(sessions["session"].snippet, "Readable message prefix");
        }
    }

    #[test]
    fn grouped_session_prefers_main_over_side_records() {
        let mut sessions = std::collections::HashMap::new();
        let mut side = record("assistant", "sidechain output");
        side.links.conversation_kind = Some("sidechain".to_string());
        add_record_to_session(&mut sessions, 1.0, side, &[]);
        let mut main = record("user", "please fix the parser");
        main.links.conversation_kind = Some("main".to_string());
        add_record_to_session(&mut sessions, 0.5, main, &[]);
        let summary = sessions.get("session").expect("grouped");
        assert_eq!(summary.conversation_kind.as_deref(), Some("main"));
        assert!(session_matches_kind(
            crate::analytics::SessionKindFilter::Primary,
            summary.conversation_kind.as_deref()
        ));
    }

    fn markdown_perf_records() -> Vec<Record> {
        (0..96)
            .map(|idx| {
                record(
                    if idx % 4 == 0 { "user" } else { "assistant" },
                    &format!(
                        "## Transcript item {idx}\n\n\
                         This message contains **strong text**, _emphasis_, an \
                         [external link](https://example.com/{idx}), and `inline_code({idx})`.\n\n\
                         - first list item with enough prose to wrap in a narrow preview\n\
                         - second list item with ~~removed~~ and ==highlighted== content\n\n\
                         ```rust\n\
                         fn transcript_item_{idx}() -> usize {{\n    {idx}\n}}\n\
                         ```\n\n\
                         | field | value |\n\
                         | --- | ---: |\n\
                         | item | {idx} |"
                    ),
                )
            })
            .collect()
    }

    fn build_perf_preview(records: &[Record], render_markdown: bool) -> Vec<PreviewLine> {
        let mut lines = Vec::new();
        for record in records {
            append_record_with_markdown(&mut lines, record, false, render_markdown);
        }
        lines
    }

    fn median_duration(mut operation: impl FnMut()) -> Duration {
        const SAMPLE_COUNT: usize = 5;
        const SAMPLE_TIME: Duration = Duration::from_millis(60);

        operation();
        let mut samples = Vec::with_capacity(SAMPLE_COUNT);
        for _ in 0..SAMPLE_COUNT {
            let started = Instant::now();
            let mut iterations = 0u32;
            while started.elapsed() < SAMPLE_TIME {
                operation();
                iterations = iterations.saturating_add(1);
            }
            samples.push(started.elapsed() / iterations.max(1));
        }
        samples.sort_unstable();
        samples[SAMPLE_COUNT / 2]
    }

    fn assert_perf_bound(
        label: &str,
        markdown: Duration,
        plain: Duration,
        max_ratio: u32,
        slack: Duration,
    ) {
        let budget = plain.saturating_mul(max_ratio).saturating_add(slack);
        let ratio = markdown.as_secs_f64() / plain.as_secs_f64().max(f64::EPSILON);
        eprintln!(
            "{label}: markdown={markdown:?}/iter plain={plain:?}/iter ratio={ratio:.2}x \
             budget={budget:?}"
        );
        assert!(
            markdown <= budget,
            "{label} Markdown path took {markdown:?}; expected <= {budget:?} \
             ({max_ratio}x plain {plain:?} plus {slack:?})"
        );
    }

    fn render_perf_viewports(
        lines: &[PreviewLine],
        offsets: &[usize],
        theme: &Theme,
        width: u16,
        height: u16,
    ) {
        let total_height = offsets.last().copied().unwrap_or(0);
        let max_scroll = total_height.saturating_sub(height as usize);
        for scroll in [
            0,
            max_scroll / 4,
            max_scroll / 2,
            max_scroll.saturating_mul(3) / 4,
            max_scroll,
        ] {
            let (range, local_scroll) = preview_line_window(offsets, scroll, height as usize);
            let rendered = lines[range]
                .iter()
                .map(|line| render_preview_line(line, theme))
                .collect::<Vec<_>>();
            let paragraph = Paragraph::new(rendered)
                .style(theme.text)
                .wrap(Wrap { trim: true })
                .scroll((local_scroll.min(u16::MAX as usize) as u16, 0));
            let area = Rect::new(0, 0, width, height);
            let mut buffer = Buffer::empty(area);
            Widget::render(paragraph, area, &mut buffer);
            black_box(buffer);
        }
    }

    #[test]
    #[ignore = "CI-only Markdown performance comparison"]
    fn transcript_markdown_perf_build() {
        let records = markdown_perf_records();
        let plain = median_duration(|| {
            black_box(build_perf_preview(black_box(&records), false));
        });
        let markdown = median_duration(|| {
            black_box(build_perf_preview(black_box(&records), true));
        });

        // Parsing Markdown is expected to be slower than copying plain lines. This broad ceiling
        // catches accidental repeated parsing or superlinear behavior without making shared CI
        // runners fail over ordinary scheduling noise.
        assert_perf_bound(
            "transcript build",
            markdown,
            plain,
            40,
            Duration::from_millis(2),
        );
    }

    #[test]
    #[ignore = "CI-only Markdown performance comparison"]
    fn transcript_markdown_perf_viewport() {
        let records = markdown_perf_records();
        let plain_lines = build_perf_preview(&records, false);
        let markdown_lines = build_perf_preview(&records, true);
        let theme = Theme::new();
        let width = 80;
        let height = 24;
        let plain_offsets = preview_line_offsets(&plain_lines, &theme, width);
        let markdown_offsets = preview_line_offsets(&markdown_lines, &theme, width);

        let plain = median_duration(|| {
            render_perf_viewports(
                black_box(&plain_lines),
                black_box(&plain_offsets),
                &theme,
                width,
                height,
            );
        });
        let markdown = median_duration(|| {
            render_perf_viewports(
                black_box(&markdown_lines),
                black_box(&markdown_offsets),
                &theme,
                width,
                height,
            );
        });

        assert_perf_bound(
            "cached viewport render",
            markdown,
            plain,
            12,
            Duration::from_micros(500),
        );
    }

    #[test]
    fn tui_starts_on_home_with_search_focused_and_uses_the_displayed_range() {
        let (_tmp, mut app) = test_app();
        let (tx, rx) = std::sync::mpsc::channel();
        app.search_request_tx = tx;
        let now = now_ms();
        app.kickoff_search();
        assert_eq!(app.layout_mode, LayoutMode::Home);
        assert!(matches!(app.focus, Focus::Query));
        assert_eq!(app.home_activity_range, TimelineRange::Month);
        let since = rx.try_recv().unwrap().since.unwrap();
        assert!(since >= TimelineRange::Month.since_ms(now).unwrap());
        assert!(since <= TimelineRange::Month.since_ms(now_ms()).unwrap());
    }

    #[test]
    fn render_matcher_cache_refreshes_for_exact_query_changes() {
        let (_tmp, mut app) = test_app();
        app.query = "text:fireduck".to_string();
        app.refresh_render_matchers();
        assert_eq!(app.render_matcher_query.as_deref(), Some("text:fireduck"));
        assert!(
            app.render_matchers
                .iter()
                .any(|matcher| matcher.is_match("FIREDUCK"))
        );

        app.query = "text:needlé".to_string();
        app.refresh_render_matchers();
        assert_eq!(app.render_matcher_query.as_deref(), Some("text:needlé"));
        assert!(
            app.render_matchers
                .iter()
                .any(|matcher| matcher.is_match("NEEDLÉ"))
        );
        assert!(
            !app.render_matchers
                .iter()
                .any(|matcher| matcher.is_match("fireduck"))
        );
    }

    #[test]
    fn recent_session_row_shows_title_instead_of_uuid() {
        let session = SessionSummary {
            best_record_id: None,
            matched_in: None,
            best_record_source: None,
            machine: LOCAL_MACHINE_ID.to_string(),
            session_id: "01a00000-0000-0000-0000-000000000000".to_string(),
            project: "memex".to_string(),
            source: SourceKind::Codex,
            last_ts: 1,
            hit_count: 1,
            top_score: 0.0,
            title: "Readable session title".to_string(),
            snippet: String::new(),
            source_path: "source.jsonl".to_string(),
            source_dir: String::new(),
            label: None,
            conversation_kind: None,
        };

        let line = session_result_line(&session, &[], 8, 40, &Theme::new());
        let rendered = line
            .spans
            .iter()
            .map(|span| span.content.as_ref())
            .collect::<String>();

        assert!(rendered.contains("Readable session title"));
        assert!(!rendered.contains("01a00000"));
    }

    #[test]
    fn session_source_column_accommodates_every_source_label() {
        assert!(
            SourceKind::ALL
                .iter()
                .all(|source| source.label().chars().count() <= SESSION_SOURCE_WIDTH)
        );

        let session = SessionSummary {
            best_record_id: None,
            matched_in: None,
            best_record_source: None,
            machine: LOCAL_MACHINE_ID.to_string(),
            session_id: "session".to_string(),
            project: "BenchBox".to_string(),
            source: SourceKind::Codex,
            last_ts: 1,
            hit_count: 1,
            top_score: 0.0,
            title: "Title".to_string(),
            snippet: String::new(),
            source_path: "source.jsonl".to_string(),
            source_dir: String::new(),
            label: None,
            conversation_kind: None,
        };
        let render = |session: &SessionSummary| {
            session_result_line(session, &[], 8, 40, &Theme::new())
                .spans
                .iter()
                .map(|span| span.content.as_ref())
                .collect::<String>()
        };

        let codex = render(&session);
        let mut antigravity_session = session;
        antigravity_session.source = SourceKind::Antigravity;
        let antigravity = render(&antigravity_session);

        assert_eq!(codex.find("BenchBox"), antigravity.find("BenchBox"));
    }

    #[test]
    fn browser_snapshot_sharing_is_rejected_before_local_or_remote_launch() {
        let (_tmp, mut app) = test_app();
        app.results.push(SessionSummary {
            best_record_id: None,
            matched_in: None,
            best_record_source: None,
            machine: LOCAL_MACHINE_ID.to_string(),
            session_id: "session".to_string(),
            project: "project".to_string(),
            source: SourceKind::Claude,
            last_ts: 1,
            hit_count: 1,
            top_score: 0.0,
            title: String::new(),
            snippet: String::new(),
            source_path: "source.jsonl".to_string(),
            source_dir: String::new(),
            label: None,
            conversation_kind: None,
        });
        app.selected.select(Some(0));
        for source in [SourceKind::Chatgpt, SourceKind::ClaudeAi] {
            for machine in [LOCAL_MACHINE_ID, "unknown-remote"] {
                app.results[0].source = source;
                app.results[0].machine = machine.to_string();
                app.share_selected().unwrap();
                assert_eq!(
                    app.status,
                    "sharing browser-history snapshots through agentexport is not supported"
                );
            }
        }
    }

    #[test]
    fn enter_browse_switches_to_split_and_selects_first() {
        let (_tmp, mut app) = test_app();
        app.results.push(SessionSummary {
            best_record_id: None,
            matched_in: None,
            best_record_source: None,
            machine: LOCAL_MACHINE_ID.to_string(),
            session_id: "session".to_string(),
            project: "project".to_string(),
            source: SourceKind::Claude,
            last_ts: 1,
            hit_count: 1,
            top_score: 0.0,
            title: String::new(),
            snippet: String::new(),
            source_path: "source.jsonl".to_string(),
            source_dir: String::new(),
            label: None,
            conversation_kind: None,
        });
        app.enter_browse();
        assert_eq!(app.layout_mode, LayoutMode::Split);
        assert!(matches!(app.focus, Focus::List));
        assert_eq!(app.selected.selected(), Some(0));
    }

    #[test]
    fn go_home_clears_query_and_returns_focus_to_search() {
        let (_tmp, mut app) = test_app();
        app.layout_mode = LayoutMode::Split;
        app.focus = Focus::List;
        app.query = "foo".to_string();
        app.timeline_drill_down_range = Some(TimelineRange::All);
        app.go_home();
        assert_eq!(app.layout_mode, LayoutMode::Home);
        assert!(matches!(app.focus, Focus::Query));
        assert!(app.query.is_empty());
        assert_eq!(app.timeline_drill_down_range, None);
        assert_eq!(app.search_since(0), app.home_activity_range.since_ms(0));
    }

    #[test]
    fn full_history_from_home_exits_directly_to_home() {
        let (_tmp, mut app) = test_app();
        app.query = "ghostree".to_string();
        app.focus = Focus::List;

        app.enter_full_history();
        assert_eq!(app.layout_mode, LayoutMode::Detail);
        assert_eq!(app.detail_return_mode, LayoutMode::Home);

        app.exit_detail();
        assert_eq!(app.layout_mode, LayoutMode::Home);
        assert!(matches!(app.focus, Focus::List));
        assert_eq!(app.query, "ghostree");
    }

    #[test]
    fn full_history_from_browse_exits_to_list() {
        let (_tmp, mut app) = test_app();
        app.layout_mode = LayoutMode::Split;

        app.enter_full_history();
        assert_eq!(app.detail_return_mode, LayoutMode::List);

        app.exit_detail();
        assert_eq!(app.layout_mode, LayoutMode::List);
    }

    #[test]
    fn home_layout_scales_up_on_large_terminals() {
        assert_eq!(home_column_width(100), 66);
        assert_eq!(home_column_width(200), HOME_COLUMN_MAX_WIDTH);
        assert!(home_chart_height(72) > home_chart_height(36));
        assert!(home_list_capacity(72) > home_list_capacity(36));
    }

    #[test]
    fn hiding_home_chart_shows_more_results_and_keeps_range_filter() {
        let (_tmp, mut app) = test_app();
        let mut terminal = Terminal::new(TestBackend::new(140, 48)).unwrap();
        let mut render = |app: &mut App| {
            terminal.draw(|frame| draw_ui(frame, app)).unwrap();
            app.rendered
                .content
                .iter()
                .map(|cell| cell.symbol())
                .collect::<String>()
        };
        let mut sessions = HashMap::new();
        for i in 0..60 {
            let mut prompt = record("user", "sample prompt");
            prompt.session_id = format!("session-{i}");
            prompt.ts = now_ms();
            add_record_to_session(&mut sessions, 1.0, prompt, &[]);
        }
        app.results = sessions.into_values().collect();
        app.session_kind = crate::analytics::SessionKindFilter::All;
        app.home_activity = session_activity(&app.results);
        app.home_activity_state = LoadState::Loaded;
        let visible = render(&mut app);
        assert!(visible.contains("60 sessions"));
        assert!(visible.contains("chart sessions"));
        assert!(app.home_range_area.y < app.home_input_area.y);

        std::fs::write(
            app.paths.root.join("config.toml"),
            "tui_show_chart = false\ntoken_usage = true\n",
        )
        .unwrap();
        app.config = UserConfig::load(&app.paths).unwrap();
        let hidden = render(&mut app);
        assert!(!hidden.contains("60 sessions"));
        assert!(!hidden.contains("chart"));
        assert!(hidden.matches("sample prompt").count() > visible.matches("sample prompt").count());
        assert!(app.home_range_area.width > 0);
        assert_eq!(app.home_range_area.y, app.home_source_area.y);
        app.toggle_home_chart_mode();
        assert_eq!(app.home_chart_mode, HomeChartMode::Sessions);
        assert_eq!(app.home_token_activity_state, LoadState::Idle);

        app.open_home_dropdown(HomeDropdown::Range);
        app.move_home_dropdown_selection(1);
        app.apply_home_dropdown();
        assert_eq!(app.search_since(now_ms()), None);
        assert_eq!(app.active_home_activity_request, 0);
    }

    #[test]
    fn home_chart_groups_order_by_volume_and_merge_codex() {
        let points = vec![
            HomeChartPoint {
                source: SourceKind::Claude,
                timestamp_ms: 1,
                value: 2,
            },
            HomeChartPoint {
                source: SourceKind::Claude,
                timestamp_ms: 2,
                value: 3,
            },
            HomeChartPoint {
                source: SourceKind::Codex,
                timestamp_ms: 4,
                value: 1,
            },
            HomeChartPoint {
                source: SourceKind::Codex,
                timestamp_ms: 5,
                value: 1,
            },
        ];
        let groups = home_chart_groups(&points, (0, 10));
        assert_eq!(groups.len(), 2);
        assert_eq!(groups[0].0, "claude");
        assert_eq!(groups[0].2, 5);
        assert_eq!(groups[1].0, "codex");
        assert_eq!(groups[1].2, 2);
    }

    #[test]
    fn home_chart_uses_search_results_for_text_and_tags() {
        let (_tmp, mut app) = test_app();
        app.home_activity = vec![HomeChartPoint {
            source: SourceKind::Claude,
            timestamp_ms: 10,
            value: 1,
        }];
        app.home_result_activity = vec![HomeChartPoint {
            source: SourceKind::Codex,
            timestamp_ms: 20,
            value: 1,
        }];

        assert_eq!(app.home_chart_activity(), app.home_activity.as_slice());

        app.query = "rust".to_string();
        assert_eq!(
            app.home_chart_activity(),
            app.home_result_activity.as_slice()
        );

        app.query.clear();
        app.project = "#release".into();
        assert_eq!(
            app.home_chart_activity(),
            app.home_result_activity.as_slice()
        );
        app.project.clear();
        app.source = SourceChoice::Codex;
        assert_eq!(app.home_chart_activity(), app.home_activity.as_slice());

        app.source = SourceChoice::All;
        app.session_kind = crate::analytics::SessionKindFilter::All;
        app.config.machines.push(crate::config::MachineConfig {
            id: "mini".to_string(),
            label: None,
            ssh: Some("mini".to_string()),
            command: None,
            enabled: None,
            control: None,
            index: None,
        });
        assert!(!app.home_chart_is_filtered());
        assert_eq!(app.home_chart_activity(), app.home_activity.as_slice());

        app.session_kind = crate::analytics::SessionKindFilter::Primary;
        assert!(app.home_chart_is_filtered());
    }

    #[test]
    fn accepted_search_results_refresh_home_chart_activity() {
        let (_tmp, mut app) = test_app();
        app.active_search_request = 3;
        app.handle_search_update(SearchUpdate::Results {
            request_id: 3,
            sessions: vec![SessionSummary {
                best_record_id: None,
                matched_in: None,
                best_record_source: None,
                machine: LOCAL_MACHINE_ID.to_string(),
                session_id: "session".to_string(),
                project: "project".to_string(),
                source: SourceKind::Pi,
                last_ts: 42,
                hit_count: 1,
                top_score: 1.0,
                title: String::new(),
                snippet: String::new(),
                source_path: "source.jsonl".to_string(),
                source_dir: String::new(),
                label: None,
                conversation_kind: None,
            }],
            failures: Vec::new(),
        });

        assert_eq!(
            app.home_result_activity,
            vec![HomeChartPoint {
                source: SourceKind::Pi,
                timestamp_ms: 42,
                value: 1,
            }]
        );
    }

    #[test]
    fn home_chart_grid_scales_with_height() {
        let points = vec![HomeChartPoint {
            source: SourceKind::Claude,
            timestamp_ms: 500,
            value: 4,
        }];
        let grid = home_chart_grid(&points, (0, 1000), 1, 4);
        assert_eq!(grid.len(), 4);
        assert!(grid.iter().all(|row| row[0].0 == '⣿'));
        assert!(
            grid.iter()
                .all(|row| row[0].1 == source_color(SourceKind::Claude))
        );
    }

    #[test]
    fn home_chart_grid_stacks_sources_bottom_up() {
        let points = vec![
            HomeChartPoint {
                source: SourceKind::Claude,
                timestamp_ms: 500,
                value: 2,
            },
            HomeChartPoint {
                source: SourceKind::Codex,
                timestamp_ms: 500,
                value: 2,
            },
        ];
        // Height 2 → 8 dot levels split evenly: claude fills the bottom cell,
        // codex the top cell.
        let grid = home_chart_grid(&points, (0, 1000), 1, 2);
        assert_eq!(grid[1][0].1, source_color(SourceKind::Claude));
        assert_eq!(grid[0][0].1, source_color(SourceKind::Codex));
    }

    #[test]
    fn home_chart_excludes_activity_outside_selected_range() {
        let points = vec![
            HomeChartPoint {
                source: SourceKind::Claude,
                timestamp_ms: 10,
                value: 2,
            },
            HomeChartPoint {
                source: SourceKind::Codex,
                timestamp_ms: 50,
                value: 3,
            },
            HomeChartPoint {
                source: SourceKind::Pi,
                timestamp_ms: 90,
                value: 4,
            },
        ];
        let bounds = (25, 75);

        assert_eq!(activity_count_in_bounds(&points, bounds), 1);
        assert_eq!(activity_value_in_bounds(&points, bounds), 3);
        let groups = home_chart_groups(&points, bounds);
        assert_eq!(groups.len(), 1);
        assert_eq!(groups[0].0, "codex");
        assert_eq!(home_bucket_values(&points, "codex", bounds, 2), vec![0, 3]);
    }

    #[test]
    fn all_home_activity_range_uses_matching_event_bounds() {
        let points = vec![
            HomeChartPoint {
                source: SourceKind::Claude,
                timestamp_ms: 10,
                value: 1,
            },
            HomeChartPoint {
                source: SourceKind::Codex,
                timestamp_ms: 90,
                value: 1,
            },
        ];

        assert_eq!(
            home_activity_bounds_at(&points, TimelineRange::All, 100),
            (10, 90)
        );
        assert_eq!(
            home_activity_bounds_at(&points, TimelineRange::Month, 100),
            (0, 100)
        );
    }

    #[test]
    fn compact_metric_keeps_chart_caption_short() {
        assert_eq!(compact_metric(184), "184");
        assert_eq!(compact_metric(1_240_000), "1.2M");
        assert_eq!(compact_metric(12_400_000), "12M");
    }

    #[test]
    fn visible_token_loading_keeps_spinner_active() {
        let (_tmp, mut app) = test_app();
        app.home_chart_mode = HomeChartMode::Tokens;
        app.home_token_activity_state = LoadState::Loading;
        assert!(app.has_active_loading());
    }

    #[test]
    fn token_chart_toggle_requires_opt_in() {
        let (_tmp, mut app) = test_app();

        app.toggle_home_chart_mode();
        assert_eq!(app.home_chart_mode, HomeChartMode::Sessions);

        app.config.token_usage = Some(true);
        app.toggle_home_chart_mode();
        assert_eq!(app.home_chart_mode, HomeChartMode::Tokens);
    }

    #[test]
    fn token_activity_scan_requires_opt_in() {
        let (_tmp, mut app) = test_app();
        app.home_token_activity.push(HomeChartPoint {
            source: SourceKind::Claude,
            timestamp_ms: 1,
            value: 1,
        });
        app.home_token_activity_state = LoadState::Loaded;

        app.kickoff_home_token_activity();

        assert!(app.home_token_activity.is_empty());
        assert_eq!(app.home_token_activity_state, LoadState::Idle);
    }

    #[test]
    fn token_usage_query_applies_home_source_and_range() {
        let query = home_token_usage_query(
            SourceChoice::Opencode,
            "memex",
            ProjectGrouping::Repository,
            None,
            TimelineRange::Week,
            10_000,
            PathBuf::from("usage-cache.sqlite3"),
        );

        assert_eq!(query.source, Some(SourceFilter::Opencode));
        assert_eq!(query.project.as_deref(), Some("memex"));
        assert_eq!(query.project_grouping, ProjectGrouping::Repository);
        assert!(query.session_keys.is_none());
        assert_eq!(query.since_ms, TimelineRange::Week.since_ms(10_000));
        // The chart consumes scan_usage_activity, which projects points from the memoized
        // assembly without materializing full event details.
        assert!(!query.include_events);
    }

    #[test]
    fn token_session_filter_uses_accepted_source_qualified_results() {
        let sessions = vec![
            SessionSummary {
                best_record_id: None,
                matched_in: None,
                best_record_source: None,
                machine: LOCAL_MACHINE_ID.to_string(),
                session_id: "shared".into(),
                project: "memex".into(),
                source: SourceKind::Codex,
                last_ts: 1,
                hit_count: 1,
                top_score: 1.0,
                title: String::new(),
                snippet: String::new(),
                source_path: "codex.jsonl".into(),
                source_dir: String::new(),
                label: None,
                conversation_kind: None,
            },
            SessionSummary {
                best_record_id: None,
                matched_in: None,
                best_record_source: None,
                machine: LOCAL_MACHINE_ID.to_string(),
                session_id: "shared".into(),
                project: "memex".into(),
                source: SourceKind::Claude,
                last_ts: 1,
                hit_count: 1,
                top_score: 1.0,
                title: String::new(),
                snippet: String::new(),
                source_path: "claude.jsonl".into(),
                source_dir: String::new(),
                label: None,
                conversation_kind: None,
            },
            SessionSummary {
                best_record_id: None,
                matched_in: None,
                best_record_source: None,
                machine: "mini".into(),
                session_id: "shared".into(),
                project: "memex".into(),
                source: SourceKind::Codex,
                last_ts: 1,
                hit_count: 1,
                top_score: 1.0,
                title: String::new(),
                snippet: String::new(),
                source_path: "remote-codex.jsonl".into(),
                source_dir: String::new(),
                label: None,
                conversation_kind: None,
            },
        ];

        let keys = home_token_session_keys(&sessions);

        assert!(keys.contains(&("local".into(), "codex".into(), "shared".into())));
        assert!(keys.contains(&("local".into(), "claude".into(), "shared".into())));
        assert!(keys.contains(&("mini".into(), "codex".into(), "shared".into())));
        assert_eq!(keys.len(), 3);
    }

    #[test]
    fn invalidating_token_activity_discards_an_in_flight_result() {
        let (_tmp, mut app) = test_app();
        app.next_request_id = 7;
        app.active_home_token_activity_request = 7;
        app.home_token_activity_state = LoadState::Loading;
        app.home_token_activity = vec![HomeChartPoint {
            source: SourceKind::Claude,
            timestamp_ms: 1,
            value: 10,
        }];

        app.invalidate_home_token_activity();
        app.handle_search_update(SearchUpdate::HomeTokenActivity {
            request_id: 7,
            points: vec![HomeChartPoint {
                source: SourceKind::Claude,
                timestamp_ms: 2,
                value: 20,
            }],
            partial: false,
        });

        assert_eq!(app.active_home_token_activity_request, 8);
        assert_eq!(app.home_token_activity_state, LoadState::Idle);
        assert!(app.home_token_activity.is_empty());
    }

    #[test]
    fn source_choice_matches_legacy_codex_label() {
        for label in ["codex", "codex-session", "codex-history"] {
            assert!(source_choice_matches_storage_label(
                SourceChoice::Codex,
                label
            ));
        }
        assert!(!source_choice_matches_storage_label(
            SourceChoice::Claude,
            "codex"
        ));
    }

    #[test]
    fn match_context_spans_bolds_the_hit() {
        let theme = Theme::new();
        let matchers = crate::cli::build_matchers("sqlite").unwrap();
        let spans = match_context_spans("we fixed the sqlite reads today", &matchers, 40, &theme);
        let joined: String = spans.iter().map(|s| s.content.as_ref()).collect();
        assert_eq!(joined, "we fixed the sqlite reads today");
        assert!(
            spans
                .iter()
                .any(|s| s.content == "sqlite" && s.style.add_modifier.contains(Modifier::BOLD))
        );
    }

    #[test]
    fn match_context_spans_windows_long_text() {
        let theme = Theme::new();
        let matchers = crate::cli::build_matchers("needle").unwrap();
        let text = format!("{} needle {}", "x".repeat(100), "y".repeat(100));
        let spans = match_context_spans(&text, &matchers, 30, &theme);
        let joined: String = spans.iter().map(|s| s.content.as_ref()).collect();
        assert!(joined.starts_with('…'));
        assert!(joined.ends_with('…'));
        assert!(joined.contains("needle"));
    }

    #[test]
    fn match_context_spans_fall_back_without_literal_hit() {
        let theme = Theme::new();
        let matchers = crate::cli::build_matchers("zzz").unwrap();
        let spans = match_context_spans("completely unrelated text", &matchers, 12, &theme);
        assert_eq!(spans.len(), 1);
        assert_eq!(spans[0].content, "completely …");
    }

    #[test]
    fn source_dropdown_applies_selection() {
        let (_tmp, mut app) = test_app();
        app.home_sources = vec![SourceChoice::Claude, SourceChoice::Codex];
        app.open_home_dropdown(HomeDropdown::Source);
        assert_eq!(app.home_dropdown_state.selected(), Some(0));
        app.move_home_dropdown_selection(2);
        app.apply_home_dropdown();
        assert_eq!(app.source, SourceChoice::Codex);
        assert_eq!(app.home_dropdown, HomeDropdown::None);
    }

    #[test]
    fn kind_dropdown_applies_selection() {
        let (_tmp, mut app) = test_app();
        // Default filter is primary, which sits at index 1 in all/primary/subagent order.
        app.open_home_dropdown(HomeDropdown::Kind);
        assert_eq!(app.home_dropdown_state.selected(), Some(1));
        app.move_home_dropdown_selection(1);
        app.apply_home_dropdown();
        assert_eq!(
            app.session_kind,
            crate::analytics::SessionKindFilter::Subagent
        );
        assert_eq!(app.home_dropdown, HomeDropdown::None);
    }

    #[test]
    fn kind_dropdown_change_reloads_token_chart() {
        let (_tmp, mut app) = test_app();
        app.config.token_usage = Some(true);
        app.home_chart_mode = HomeChartMode::Tokens;
        app.home_token_activity_state = LoadState::Loaded;
        // Default filter is primary at index 1 in all/interactive/subagent order.
        app.open_home_dropdown(HomeDropdown::Kind);
        app.move_home_dropdown_selection(1);
        app.apply_home_dropdown();
        assert_eq!(
            app.session_kind,
            crate::analytics::SessionKindFilter::Subagent
        );
        // The origin change must kick a token reload, not leave stale totals.
        assert_eq!(app.home_token_activity_state, LoadState::Loading);
    }

    #[test]
    fn kind_dropdown_lists_all_first() {
        let (_tmp, mut app) = test_app();
        app.open_home_dropdown(HomeDropdown::Kind);
        assert_eq!(
            app.home_dropdown_options(),
            vec!["all", "interactive", "subagent", "regular"]
        );
    }

    #[cfg(unix)]
    #[test]
    fn kind_dropdown_k_navigates_instead_of_closing() {
        let (_tmp, mut app) = test_app();
        let devnull = std::fs::OpenOptions::new()
            .write(true)
            .open("/dev/null")
            .expect("devnull");
        // Fixed viewport: `Terminal::new` queries the real terminal size,
        // which fails without a TTY (sandbox, CI). Key handling never draws.
        let mut terminal = Terminal::with_options(
            CrosstermBackend::new(devnull),
            TerminalOptions {
                viewport: Viewport::Fixed(Rect::new(0, 0, 80, 24)),
            },
        )
        .expect("terminal");
        app.open_home_dropdown(HomeDropdown::Kind);
        // Default filter is primary at index 1 in all/primary/subagent order.
        assert_eq!(app.home_dropdown_state.selected(), Some(1));
        // `j` moves down like in every other dropdown.
        let key = KeyEvent::new(KeyCode::Char('j'), KeyModifiers::empty());
        handle_home_key(key, &mut terminal, &mut app).expect("key");
        assert_eq!(app.home_dropdown, HomeDropdown::Kind);
        assert_eq!(app.home_dropdown_state.selected(), Some(2));
        // `k` moves back up and leaves the dropdown open.
        let key = KeyEvent::new(KeyCode::Char('k'), KeyModifiers::empty());
        handle_home_key(key, &mut terminal, &mut app).expect("key");
        assert_eq!(app.home_dropdown, HomeDropdown::Kind);
        assert_eq!(app.home_dropdown_state.selected(), Some(1));
        // `c` toggles the kind dropdown closed.
        let key = KeyEvent::new(KeyCode::Char('c'), KeyModifiers::empty());
        handle_home_key(key, &mut terminal, &mut app).expect("key");
        assert_eq!(app.home_dropdown, HomeDropdown::None);
    }

    #[test]
    fn machine_dropdown_applies_to_search_and_chart_filter() {
        let (_tmp, mut app) = test_app();
        app.home_machines = vec!["local".to_string(), "mini".to_string()];
        app.open_home_dropdown(HomeDropdown::Machine);
        assert_eq!(app.home_dropdown_state.selected(), Some(0));
        app.move_home_dropdown_selection(2);
        app.apply_home_dropdown();
        assert_eq!(app.machine, "mini");
        assert_eq!(app.selected_machines(), vec!["mini"]);
        assert!(app.home_chart_is_filtered());
        assert_eq!(app.home_dropdown, HomeDropdown::None);
    }

    #[test]
    fn project_dropdown_first_entry_clears_filter() {
        let (_tmp, mut app) = test_app();
        app.home_projects = vec!["memex".to_string()];
        app.project = "memex".to_string();
        app.open_home_dropdown(HomeDropdown::Project);
        assert_eq!(app.home_dropdown_state.selected(), Some(1));
        app.move_home_dropdown_selection(-1);
        app.apply_home_dropdown();
        assert!(app.project.is_empty());
    }

    #[test]
    fn range_dropdown_filters_list_and_chart() {
        let (_tmp, mut app) = test_app();
        app.active_search_request = 7;
        app.open_home_dropdown(HomeDropdown::Range);
        assert_eq!(app.home_dropdown_state.selected(), Some(2));

        app.move_home_dropdown_selection(1);
        app.apply_home_dropdown();

        // "All" clears the list's `since` bound and restarts the search.
        assert_eq!(app.home_activity_range, TimelineRange::All);
        assert_eq!(app.search_since(123), None);
        assert_ne!(app.active_search_request, 7);
        assert_eq!(app.home_activity_state, LoadState::Loading);

        // A bounded range syncs the list's `since` bound to the same cutoff.
        app.open_home_dropdown(HomeDropdown::Range);
        app.move_home_dropdown_selection(-2);
        app.apply_home_dropdown();
        assert_eq!(app.home_activity_range, TimelineRange::Week);
        let now = now_ms();
        assert_eq!(app.search_since(now), TimelineRange::Week.since_ms(now));
    }

    #[test]
    fn truncate_end_appends_ellipsis() {
        assert_eq!(truncate_end("hello world", 5), "hell…");
        assert_eq!(truncate_end("hi", 5), "hi");
        assert_eq!(truncate_end("hello", 0), "");
    }

    #[test]
    fn completed_initial_index_reloads_empty_conversation_list() {
        let (_tmp, mut app) = test_app();
        app.next_request_id = 7;
        app.active_search_request = 7;
        app.sessions_state = LoadState::Empty;
        app.index_state = IndexState::Loading;

        app.handle_index_update(IndexUpdate::Done {
            added: 12,
            embedded: 0,
        });

        assert_eq!(app.index_state, IndexState::Complete);
        assert_eq!(app.sessions_state, LoadState::Loading);
        assert!(app.active_search_request > 7);
    }

    #[test]
    fn stale_search_results_do_not_replace_active_request() {
        let (_tmp, mut app) = test_app();
        app.active_search_request = 2;
        app.sessions_state = LoadState::Loading;

        app.handle_search_update(SearchUpdate::Results {
            request_id: 1,
            sessions: Vec::new(),
            failures: Vec::new(),
        });

        assert_eq!(app.sessions_state, LoadState::Loading);
        assert!(app.results.is_empty());
    }

    #[test]
    fn timeline_origin_filters_analytics_and_search_counts() {
        use crate::analytics::{AnalyticsWriter, SessionKindFilter};

        let (_tmp, app) = test_app();
        let mut writer = app.index.writer().unwrap();
        let mut analytics = AnalyticsWriter::open(analytics_path(&app.paths.state)).unwrap();
        for (id, kind) in [(1, "main"), (2, "subagent"), (3, "guardian_review")] {
            let mut event = record("user", "needle");
            event.doc_id = id;
            event.ts = id;
            event.session_id = format!("session-{id}");
            event.source_path = format!("session-{id}.jsonl");
            event.links.conversation_kind = Some(kind.into());
            app.index.add_record(&mut writer, &event).unwrap();
            analytics.record(&event).unwrap();
        }
        writer.commit().unwrap();
        app.index.publish_generation().unwrap();
        analytics.flush().unwrap();
        for query in ["", "needle"] {
            for (kind, expected) in [
                (SessionKindFilter::Regular, 2),
                (SessionKindFilter::All, 3),
                (SessionKindFilter::Primary, 1),
                (SessionKindFilter::Subagent, 1),
            ] {
                let rows = build_project_timeline(
                    &app.paths,
                    None,
                    TimelineRange::All,
                    ProjectDisplayMode::Flat,
                    query,
                    kind,
                )
                .unwrap();
                assert_eq!(rows.len(), 1);
                assert_eq!(
                    rows[0].session_count, expected,
                    "query={query:?} kind={kind:?}"
                );
                assert_eq!(rows[0].session_events.len(), expected);
            }
        }
    }

    #[test]
    fn changing_origin_refreshes_visible_timeline() {
        let (_tmp, mut app) = test_app();
        app.layout_mode = LayoutMode::Timeline;
        app.session_kind = crate::analytics::SessionKindFilter::Primary;
        let previous_request = app.active_timeline_request;
        app.cycle_session_kind();
        assert!(app.active_timeline_request > previous_request);
        assert_eq!(app.timeline_state, LoadState::Loading);
        assert_eq!(
            app.timeline_loaded.as_ref().unwrap().4,
            crate::analytics::SessionKindFilter::All
        );
    }

    #[test]
    fn timeline_result_uses_captured_query_while_search_buffer_is_edited() {
        let (_tmp, mut app) = test_app();
        app.active_timeline_request = 7;
        app.timeline_state = LoadState::Loading;
        app.timeline_loaded = Some((
            SourceChoice::All,
            TimelineRange::All,
            ProjectDisplayMode::NestedWorktrees,
            String::new(),
            app.session_kind,
        ));
        app.query = "draft search".to_string();

        app.handle_search_update(SearchUpdate::Timeline {
            request_id: 7,
            rows: Vec::new(),
            source: SourceChoice::All,
            range: TimelineRange::All,
            grouping: ProjectDisplayMode::NestedWorktrees,
            query: String::new(),
            kind: app.session_kind,
        });

        assert_eq!(app.timeline_state, LoadState::Empty);
        assert_eq!(app.query, "draft search");
    }

    #[test]
    fn timeline_query_filters_by_range_before_collecting_sessions() {
        let (_tmp, app) = test_app();
        let mut writer = app.index.writer().expect("writer");
        let mut old = record("user", "needle");
        old.doc_id = 1;
        old.ts = 10;
        old.session_id = "old".to_string();
        old.source_path = "old.jsonl".to_string();
        app.index.add_record(&mut writer, &old).expect("add old");
        let mut recent = record("user", "needle");
        recent.doc_id = 2;
        recent.ts = 100;
        recent.session_id = "recent".to_string();
        recent.source_path = "recent.jsonl".to_string();
        app.index
            .add_record(&mut writer, &recent)
            .expect("add recent");
        writer.commit().expect("commit");

        let sessions =
            sessions_from_query(&app.index, "needle", None, None, Some(50), RESULT_LIMIT)
                .expect("search");

        assert_eq!(sessions.len(), 1);
        assert_eq!(sessions[0].session_id, "recent");
    }

    #[test]
    fn record_preview_text_pretty_prints_tool_json() {
        let record = record(
            "tool_use",
            r#"{"cmd":"pwd && rg --files","workdir":"/tmp/app","yield_time_ms":1000}"#,
        );

        assert_eq!(
            record_preview_text(&record),
            "{\n  \"cmd\": \"pwd && rg --files\",\n  \"workdir\": \"/tmp/app\",\n  \"yield_time_ms\": 1000\n}"
        );
    }

    #[test]
    fn assistant_preview_renders_markdown_to_styled_lines() {
        let record = record(
            "assistant",
            "# Result\n\nUse **bold text** and `inline_code()`.",
        );
        let mut lines = Vec::new();

        append_record(&mut lines, &record, false);

        let rendered_text = lines
            .iter()
            .filter_map(|line| match line {
                PreviewLine::Styled { spans, .. } => Some(
                    spans
                        .iter()
                        .map(|span| span.content.as_str())
                        .collect::<String>(),
                ),
                _ => None,
            })
            .collect::<Vec<_>>()
            .join("\n");
        assert!(rendered_text.contains("Result"));
        assert!(rendered_text.contains("bold text"));
        assert!(!rendered_text.contains("**"));
        assert!(lines.iter().any(|line| match line {
            PreviewLine::Styled { spans, .. } => spans.iter().any(|span| {
                span.content.contains("bold text")
                    && span.style.add_modifier.contains(Modifier::BOLD)
            }),
            _ => false,
        }));
    }

    #[test]
    fn tool_preview_keeps_markdown_markers_as_plain_text() {
        let record = record("tool_result", "status: **literal marker**");
        let mut lines = Vec::new();

        append_record(&mut lines, &record, false);

        assert!(lines.iter().any(
            |line| matches!(line, PreviewLine::Text(text) if text == "status: **literal marker**")
        ));
        assert!(
            !lines
                .iter()
                .any(|line| matches!(line, PreviewLine::Styled { .. }))
        );
    }

    #[test]
    fn markdown_parsing_is_isolated_per_transcript_message() {
        let mut lines = Vec::new();
        append_record(
            &mut lines,
            &record("assistant", "```rust\nlet unfinished = true;"),
            false,
        );
        append_record(
            &mut lines,
            &record("assistant", "# Independent heading"),
            false,
        );

        assert!(lines.iter().any(|line| match line {
            PreviewLine::Styled { spans, .. } => spans.iter().any(|span| {
                span.content.contains("Independent heading")
                    && span.style.add_modifier.contains(Modifier::BOLD)
            }),
            _ => false,
        }));
    }

    #[test]
    fn preview_scroll_uses_wrapped_markdown_height() {
        let (_tmp, mut app) = test_app();
        app.detail_state = LoadState::Loaded;
        append_markdown(
            &mut app.detail_lines,
            &format!("**wrapped** {}", "transcript prose ".repeat(100)),
        );
        let logical_height = app.detail_lines.len();
        let backend = TestBackend::new(32, 10);
        let mut terminal = Terminal::new(backend).expect("terminal");
        let theme = Theme::new();
        let mut content_area = Rect::default();

        terminal
            .draw(|frame| {
                let area = frame.area();
                content_area = draw_preview_panel(frame, &mut app, &theme, area);
            })
            .expect("draw preview");
        app.preview_area = content_area;

        assert!(app.detail_rendered_height > logical_height);
        assert!(app.detail_rendered_height > content_area.height as usize);
        app.scroll_detail(1);
        assert_eq!(app.detail_scroll, 1);
    }

    #[test]
    fn preview_window_skips_offscreen_logical_lines() {
        let offsets = vec![0, 10, 11, 21];

        assert_eq!(preview_line_window(&offsets, 5, 3), (0..1, 5));
        assert_eq!(preview_line_window(&offsets, 10, 5), (1..3, 0));
        assert_eq!(preview_line_window(&offsets, 20, 5), (2..3, 9));
    }

    #[test]
    fn record_preview_text_preserves_tool_json_key_order() {
        let record = record("tool_use", r#"{"z":1,"a":2,"nested":{"b":3,"a":4}}"#);

        assert_eq!(
            record_preview_text(&record),
            "{\n  \"z\": 1,\n  \"a\": 2,\n  \"nested\": {\n    \"b\": 3,\n    \"a\": 4\n  }\n}"
        );
    }

    #[test]
    fn record_preview_text_ignores_json_punctuation_inside_strings() {
        let record = record(
            "tool_use",
            r#"{"cmd":"printf '{x: [1,2]}'","args":["a,b","c:d"]}"#,
        );

        assert_eq!(
            record_preview_text(&record),
            "{\n  \"cmd\": \"printf '{x: [1,2]}'\",\n  \"args\": [\n    \"a,b\",\n    \"c:d\"\n  ]\n}"
        );
    }

    #[test]
    fn timeline_chart_uses_shared_density_scale() {
        let dense_events = vec![(SourceKind::Claude, 10); 3];
        let sparse_events = vec![(SourceKind::Claude, 50)];
        let dense = timeline_chart_grid(&dense_events, (0, 100), 5, 1, 3);
        let sparse = timeline_chart_grid(&sparse_events, (0, 100), 5, 1, 3);

        assert!(dense[0].iter().any(|(glyph, _)| *glyph == '⣿'));
        assert!(sparse[0].iter().any(|(glyph, _)| *glyph == '⣤'));
        assert!(!sparse[0].iter().any(|(glyph, _)| *glyph == '⣿'));
    }

    #[test]
    fn timeline_chart_grid_tall_uses_two_density_rows() {
        let events = vec![(SourceKind::Claude, 10); 5];
        let grid = timeline_chart_grid(&events, (0, 100), 2, 2, 5);

        assert_eq!(grid.len(), 2);
        assert_eq!(grid[0][0].0, '⣿');
        assert_eq!(grid[1][0].0, '⣿');
    }

    #[test]
    fn timeline_chart_grid_compact_uses_one_density_row() {
        let events = vec![(SourceKind::Claude, 10), (SourceKind::Claude, 50)];
        let grid = timeline_chart_grid(&events, (0, 100), 2, 1, 1);

        assert_eq!(grid.len(), 1);
        assert_eq!(grid[0].len(), 2);
    }

    #[test]
    fn timeline_chart_grid_uses_source_colors() {
        let events = vec![(SourceKind::Claude, 10), (SourceKind::Codex, 90)];
        let grid = timeline_chart_grid(&events, (0, 100), 2, 1, 1);

        assert_eq!(grid[0][0].1, source_color(SourceKind::Claude));
        assert_eq!(grid[0][1].1, source_color(SourceKind::Codex));
    }

    #[test]
    fn timeline_selection_scrolls_and_drills_into_filtered_project() {
        let (_tmp, mut app) = test_app();
        app.layout_mode = LayoutMode::Timeline;
        app.focus = Focus::List;
        app.timeline_displayed = Some((
            SourceChoice::Claude,
            TimelineRange::Week,
            ProjectDisplayMode::Flat,
            "needle".to_string(),
            crate::analytics::SessionKindFilter::All,
        ));
        app.timeline_loaded = Some((
            SourceChoice::All,
            TimelineRange::All,
            ProjectDisplayMode::NestedWorktrees,
            "pending query".to_string(),
            app.session_kind,
        ));
        app.query = "draft query".to_string();
        app.list_area = Rect::new(0, 0, 80, 3); // legend plus two rows
        app.timeline_rows = (0..4)
            .map(|idx| timeline_row(&format!("project-{idx}"), 1))
            .collect();

        app.move_timeline_selection(3);
        assert_eq!(app.timeline_selected, 3);
        assert_eq!(app.timeline_scroll, 2);

        app.open_selected_timeline_project();
        assert_eq!(app.layout_mode, LayoutMode::List);
        assert!(matches!(app.focus, Focus::List));
        assert_eq!(app.project, "project-3");
        assert_eq!(app.query, "needle");
        assert_eq!(app.session_kind, crate::analytics::SessionKindFilter::All);
        assert_eq!(app.source, SourceChoice::Claude);
        assert_eq!(app.project_display, ProjectDisplayMode::Flat);
        assert_eq!(app.timeline_drill_down_range, Some(TimelineRange::Week));
    }

    #[test]
    fn timeline_default_range_is_all_history() {
        assert_eq!(TimelineRange::All.label(), "all history");
        assert_eq!(TimelineRange::All.since_ms(123), None);
    }

    #[test]
    fn timeline_chart_width_reserves_numeric_gutters() {
        assert_eq!(timeline_chart_width(100, 20, 5, 4), 69);
        assert_eq!(timeline_chart_width(40, 20, 5, 4), 9);
    }

    #[test]
    fn timeline_bounds_ignore_zero_timestamps() {
        let rows = vec![
            timeline_row_with_ts("bad", 1, vec![0]),
            timeline_row_with_ts("good", 1, vec![1_700_000_000_000]),
        ];

        let (start, end) = timeline_bounds(&rows, TimelineRange::All);

        assert_eq!(start, 1_700_000_000_000);
        assert_eq!(end, 1_700_000_000_001);
    }

    #[test]
    fn timeline_project_width_ignores_low_count_long_names() {
        let rows = vec![
            timeline_row("mdnb", 925),
            timeline_row("sidequery-backend", 413),
            timeline_row("nico-duckdb-iceberg", 51),
            timeline_row(
                "generated-harness-directory-name-that-should-not-set-width",
                1,
            ),
        ];

        assert_eq!(timeline_project_width(&rows, 120), 20);
    }

    #[test]
    fn timeline_project_width_keeps_significant_long_names() {
        let rows = vec![
            timeline_row("mdnb", 925),
            timeline_row("sidequery-backend", 413),
            timeline_row("important-long-project-name", 300),
        ];

        assert_eq!(timeline_project_width(&rows, 120), 28);
    }

    fn timeline_row(project: &str, session_count: usize) -> ProjectTimelineRow {
        timeline_row_with_ts(project, session_count, Vec::new())
    }

    fn timeline_row_with_ts(
        project: &str,
        session_count: usize,
        session_ts: Vec<u64>,
    ) -> ProjectTimelineRow {
        ProjectTimelineRow {
            project: project.to_string(),
            session_count,
            last_ts: 0,
            session_events: session_ts
                .iter()
                .copied()
                .map(|ts| (SourceKind::Claude, ts))
                .collect(),
            session_ts,
        }
    }

    #[test]
    fn record_preview_text_leaves_non_tool_json_unchanged() {
        let text = r#"{"content":"not a tool call"}"#;
        let record = record("assistant", text);
        let preview = record_preview_text(&record);

        assert!(matches!(preview, Cow::Borrowed(_)));
        assert_eq!(preview, text);
    }

    #[test]
    fn record_preview_text_leaves_invalid_tool_json_unchanged() {
        let text = r#"{"cmd":"unterminated"#;
        let record = record("tool_use", text);

        assert_eq!(record_preview_text(&record), text);
    }

    #[test]
    fn record_preview_text_leaves_large_tool_json_unchanged() {
        let text = format!(r#"{{"payload":"{}"}}"#, "x".repeat(MAX_MESSAGE_CHARS));
        let record = record("tool_result", &text);
        let preview = record_preview_text(&record);

        assert!(matches!(preview, Cow::Borrowed(_)));
        assert_eq!(preview, text);
    }
}
