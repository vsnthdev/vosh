// full screen, fuzzy searchable pull request & WhatsApp reviewer picker modeled
// after `zevl`.
//
// 1. Starts with a centered loader while fetching the logged-in user's open PRs.
// 2. Shows the PR table where `space` / click toggles multiple PRs and `enter`
//    advances to picking WhatsApp group members to `@mention`.
// 3. Loads the tech group's WhatsApp members (pre-selecting default reviewers),
//    lets the user toggle multiple members with `space` / click, and sends on
//    `enter`.
// 4. After sending, returns to the PR list (without quitting) and displays a
//    confirmation notice in the footer until the user exits with `esc`/`ctrl+c`.

use std::cmp::Reverse;
use std::collections::HashSet;
use std::io;
use std::sync::Arc;
use std::sync::mpsc::{self, Receiver, TryRecvError};
use std::thread;
use std::time::Duration;

use anyhow::{Context, Result};
use crossterm::event::{
    self, DisableMouseCapture, EnableMouseCapture, Event, KeyCode, KeyEventKind, KeyModifiers,
    MouseButton, MouseEvent, MouseEventKind,
};
use crossterm::execute;
use nucleo_matcher::pattern::{CaseMatching, Normalization, Pattern};
use nucleo_matcher::{Config, Matcher, Utf32Str};
use ratatui::layout::{Constraint, Flex, Layout, Rect};
use ratatui::style::{Color, Modifier, Style, Stylize};
use ratatui::text::{Line, Span};
use ratatui::widgets::{
    Block, Cell, HighlightSpacing, Paragraph, Row, Scrollbar, ScrollbarOrientation, ScrollbarState,
    Table, TableState,
};
use ratatui::{DefaultTerminal, Frame};
use tui_input::Input;
use tui_input::backend::crossterm::EventHandler;
use unicode_segmentation::UnicodeSegmentation;
use unicode_width::UnicodeWidthStr;

use crate::login::whatsapp::GroupMember;
use crate::pulls::PullRequest;

/// columns the table renders between adjacent columns.
const SPACING: usize = 2;
/// `SPACING` as the literal spaces joined between columns in a rendered row.
const SPACES: &str = "  ";
/// width reserved in front of every row for the selection marker.
const MARKER_WIDTH: usize = 2;
/// width of the `[✓]` / `[ ]` selection checkbox column.
const CHECKBOX_WIDTH: usize = 3;
/// narrowest content window that still reads as a table before the browser
/// gives up on the terminal width.
const MIN_BUDGET: usize = 10;
/// display columns a single pan keypress scrolls the table by.
const PAN_STEP: usize = 8;
/// braille frames the loader and refresh indicators cycle through.
const SPINNER: [char; 10] = ['⠋', '⠙', '⠹', '⠸', '⠼', '⠴', '⠦', '⠧', '⠇', '⠏'];
/// how often the TUI wakes up while loading, refreshing, or sending to animate
/// the spinner and poll background results.
const REFRESH_TICK: Duration = Duration::from_millis(120);

/// blue used for borders, headers, and key hints.
const ACCENT: Color = Color::Rgb(137, 180, 250);
/// mauve used for the account/group scope in titles.
const SCOPE: Color = Color::Rgb(203, 166, 247);
/// green used for counts, checkmarks, and successful notices.
const SUCCESS: Color = Color::Rgb(166, 227, 161);
/// yellow used for filtered counts, spinners, selection counts, and quit keys.
const WARNING: Color = Color::Rgb(249, 226, 175);
/// red used for error notices.
const ERROR: Color = Color::Rgb(243, 139, 168);
/// gray used for hint text and inactive title arrows.
const MUTED: Color = Color::Rgb(147, 153, 178);
/// background of the highlighted table row.
const SELECTION_BG: Color = Color::Rgb(45, 74, 110);
/// foreground of the highlighted table row.
const SELECTION_FG: Color = Color::Rgb(205, 214, 244);
/// blank display columns kept after the last table column so panning can
/// reveal it clear of the scrollbar and the right border.
const TRAILING_PADDING: usize = 2;

type PrKey = (String, String, u64);

fn pr_key(pr: &PullRequest) -> PrKey {
    (pr.owner.clone(), pr.repository.clone(), pr.number)
}

/// initial load result containing the authenticated GitHub user and their open PRs.
pub struct LoadedPullRequests {
    pub login: String,
    pub pull_requests: Vec<PullRequest>,
}

/// resolved WhatsApp group name and member list loaded before the member picker.
pub struct LoadedGroup {
    pub group_name: String,
    pub members: Vec<GroupMember>,
}

/// confirmation returned after sending one or more pull requests to WhatsApp.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SentBatch {
    pub references: Vec<String>,
    pub urls: Vec<String>,
    pub group_name: String,
    pub mentioned_names: Vec<String>,
}

/// final outcome of the `vosh send` TUI session.
#[derive(Debug)]
pub enum BrowseOutcome {
    Done(Vec<SentBatch>),
    Failed(anyhow::Error),
}

/// loads the logged-in user and their open pull requests on startup.
pub type LoadPrsFn = Arc<dyn Fn() -> Result<LoadedPullRequests> + Send + Sync>;

/// re-fetches the logged-in user's open pull requests when pressing `R`.
pub type RefreshPrsFn = Arc<dyn Fn(&str) -> Result<Vec<PullRequest>> + Send + Sync>;

/// connects to WhatsApp and loads the tech group's member list.
pub type LoadMembersFn = Arc<dyn Fn() -> Result<LoadedGroup> + Send + Sync>;

/// sends the selected pull requests to WhatsApp mentioning the selected members.
pub type SendBatchFn =
    Arc<dyn Fn(&[PullRequest], &[GroupMember]) -> Result<SentBatch> + Send + Sync>;

/// runs the full-screen pull request & WhatsApp reviewer picker.
pub fn run_send_picker(
    target_group_label: &str,
    load_prs: LoadPrsFn,
    refresh_prs: RefreshPrsFn,
    load_members: LoadMembersFn,
    send_batch: SendBatchFn,
) -> Result<BrowseOutcome> {
    let mut app = App::new_loading(
        target_group_label,
        load_prs,
        refresh_prs,
        load_members,
        send_batch,
    );
    ratatui::run(|terminal| {
        let _mouse = MouseCaptureGuard::enable()?;
        app.run(terminal)
    })
    .context("failed to run the pull request picker")
}

struct MouseCaptureGuard;

impl MouseCaptureGuard {
    fn enable() -> io::Result<Self> {
        execute!(io::stdout(), EnableMouseCapture)?;
        Ok(Self)
    }
}

impl Drop for MouseCaptureGuard {
    fn drop(&mut self) {
        let _ = execute!(io::stdout(), DisableMouseCapture);
    }
}

/// what the TUI loop should do next after handling an event or background result.
#[derive(Debug)]
enum Action {
    Continue,
    Exit(BrowseOutcome),
}

/// a transient message shown at the start of the PR footer help line.
#[derive(Debug, PartialEq, Eq)]
enum Notice {
    Sent(String),
    Error(String),
}

struct MemberPickerState {
    pending_prs: Vec<PullRequest>,
    input: Input,
    matched: Vec<usize>,
    selected_members: HashSet<usize>,
    table_state: TableState,
    viewport: usize,
    data_area: Rect,
    name_width: usize,
    phone_width: usize,
}

impl MemberPickerState {
    fn new(pending_prs: Vec<PullRequest>, members: &[GroupMember]) -> Self {
        let matched = (0..members.len()).collect::<Vec<_>>();
        let selected_members = members
            .iter()
            .enumerate()
            .filter_map(|(index, member)| member.default_selected.then_some(index))
            .collect();
        let cursor = (!matched.is_empty()).then_some(0);

        let name_width = members
            .iter()
            .map(|member| UnicodeWidthStr::width(member.display_name.as_str()))
            .max()
            .unwrap_or(0)
            .max("NAME".len());
        let phone_width = members
            .iter()
            .map(|member| {
                member
                    .phone
                    .as_deref()
                    .map(UnicodeWidthStr::width)
                    .unwrap_or(1)
            })
            .max()
            .unwrap_or(1)
            .max("PHONE".len());

        Self {
            pending_prs,
            input: Input::default(),
            matched,
            selected_members,
            table_state: TableState::default().with_selected(cursor),
            viewport: 0,
            data_area: Rect::default(),
            name_width,
            phone_width,
        }
    }

    fn highlighted_member_index(&self) -> Option<usize> {
        self.table_state
            .selected()
            .and_then(|position| self.matched.get(position))
            .copied()
    }

    fn toggle_highlighted(&mut self) {
        let Some(index) = self.highlighted_member_index() else {
            return;
        };
        if !self.selected_members.remove(&index) {
            self.selected_members.insert(index);
        }
    }

    fn step(&mut self, delta: isize) {
        if self.matched.is_empty() {
            return;
        }
        let length = self.matched.len() as isize;
        let current = self.table_state.selected().unwrap_or(0) as isize;
        let next = (current + delta).rem_euclid(length);
        self.table_state.select(Some(next as usize));
    }

    fn page(&mut self, delta: isize) {
        if self.matched.is_empty() {
            return;
        }
        let last = (self.matched.len() - 1) as isize;
        let current = self.table_state.selected().unwrap_or(0) as isize;
        let next = (current + delta).clamp(0, last) as usize;
        self.table_state.select(Some(next));
    }

    fn requery(&mut self, members: &[GroupMember], matcher: &mut Matcher) {
        let pattern = Pattern::parse(
            self.input.value(),
            CaseMatching::Smart,
            Normalization::Smart,
        );
        let mut buffer = Vec::new();
        let mut scored: Vec<(usize, u32)> = if pattern.atoms.is_empty() {
            (0..members.len()).map(|index| (index, 0)).collect()
        } else {
            members
                .iter()
                .enumerate()
                .filter_map(|(index, member)| {
                    let label = member.search_label();
                    let haystack = Utf32Str::new(&label, &mut buffer);
                    pattern.score(haystack, matcher).map(|score| (index, score))
                })
                .collect()
        };

        scored.sort_by_key(|(_, score)| Reverse(*score));
        self.matched = scored.into_iter().map(|(index, _)| index).collect();
        self.table_state
            .select((!self.matched.is_empty()).then_some(0));
    }
}

enum Phase {
    LoadingPrs {
        receiver: Receiver<Result<LoadedPullRequests>>,
    },
    BrowsingPrs,
    LoadingMembers {
        pending_prs: Vec<PullRequest>,
        receiver: Receiver<Result<LoadedGroup>>,
    },
    SelectingMembers(Box<MemberPickerState>),
    Sending {
        summary: String,
        receiver: Receiver<Result<SentBatch>>,
    },
}

struct App {
    phase: Phase,
    target_group_label: String,
    login: String,
    scope: String,
    pull_requests: Vec<PullRequest>,
    selected_prs: HashSet<PrKey>,
    input: Input,
    matcher: Matcher,
    /// indices into `pull_requests` matching the current query, best first.
    matched: Vec<usize>,
    state: TableState,
    /// rows the PR table could show during the last draw, used for paging.
    viewport: usize,
    /// screen rectangle occupied by visible PR table data rows (excluding the header).
    table_data_area: Rect,
    /// display columns of the PR table hidden on the left by horizontal panning.
    offset: usize,
    /// the largest `offset` that still reveals content, from the last draw.
    max_offset: usize,
    number_width: usize,
    repository_width: usize,
    author_width: usize,
    title_width: usize,
    updated_width: usize,
    /// cached tech group name & members once loaded on the first send.
    loaded_group: Option<LoadedGroup>,
    /// repeats the pull request fetch when the user presses `R`.
    fetch_prs: RefreshPrsFn,
    /// loads WhatsApp tech group members on demand.
    load_members: LoadMembersFn,
    /// sends selected pull requests + selected member mentions to WhatsApp.
    send_batch: SendBatchFn,
    /// the in-flight PR re-fetch, until its result lands.
    refresh: Option<Receiver<Result<Vec<PullRequest>>>>,
    /// frame counter for centered loaders and the refresh spinner.
    spinner: usize,
    /// transient status shown in the PR footer.
    notice: Option<Notice>,
    /// every batch sent during this CLI session.
    sent_batches: Vec<SentBatch>,
}

impl App {
    fn new_loading(
        target_group_label: &str,
        load_prs: LoadPrsFn,
        refresh_prs: RefreshPrsFn,
        load_members: LoadMembersFn,
        send_batch: SendBatchFn,
    ) -> Self {
        let (sender, receiver) = mpsc::channel();
        thread::spawn(move || {
            let _ = sender.send(load_prs());
        });

        Self {
            phase: Phase::LoadingPrs { receiver },
            target_group_label: target_group_label.to_string(),
            login: String::new(),
            scope: String::new(),
            pull_requests: Vec::new(),
            selected_prs: HashSet::new(),
            input: Input::default(),
            matcher: Matcher::new(Config::DEFAULT),
            matched: Vec::new(),
            state: TableState::default(),
            viewport: 0,
            table_data_area: Rect::default(),
            offset: 0,
            max_offset: 0,
            number_width: 1,
            repository_width: "REPOSITORY".len(),
            author_width: "AUTHOR".len(),
            title_width: "TITLE".len(),
            updated_width: "UPDATED".len(),
            loaded_group: None,
            fetch_prs: refresh_prs,
            load_members,
            send_batch,
            refresh: None,
            spinner: 0,
            notice: None,
            sent_batches: Vec::new(),
        }
    }

    #[cfg(test)]
    fn new_browsing(
        login: &str,
        target_group_label: &str,
        pull_requests: Vec<PullRequest>,
        refresh_prs: RefreshPrsFn,
        load_members: LoadMembersFn,
        send_batch: SendBatchFn,
    ) -> Self {
        let matched = (0..pull_requests.len()).collect::<Vec<_>>();
        let selected = (!matched.is_empty()).then_some(0);

        let mut app = Self {
            phase: Phase::BrowsingPrs,
            target_group_label: target_group_label.to_string(),
            login: login.to_string(),
            scope: format!("@{login}"),
            pull_requests,
            selected_prs: HashSet::new(),
            input: Input::default(),
            matcher: Matcher::new(Config::DEFAULT),
            matched,
            state: TableState::default().with_selected(selected),
            viewport: 0,
            table_data_area: Rect::default(),
            offset: 0,
            max_offset: 0,
            number_width: 0,
            repository_width: 0,
            author_width: 0,
            title_width: 0,
            updated_width: 0,
            loaded_group: None,
            fetch_prs: refresh_prs,
            load_members,
            send_batch,
            refresh: None,
            spinner: 0,
            notice: None,
            sent_batches: Vec::new(),
        };
        app.compute_widths();
        app
    }

    /// sizes the fixed PR columns to their content, never narrower than their
    /// headers.
    fn compute_widths(&mut self) {
        self.number_width = self
            .pull_requests
            .iter()
            .map(|pull_request| pull_request.number.to_string().len())
            .max()
            .unwrap_or(1);
        self.repository_width = self
            .pull_requests
            .iter()
            .map(|pull_request| UnicodeWidthStr::width(pull_request.repository.as_str()))
            .max()
            .unwrap_or(0)
            .max("REPOSITORY".len());
        self.author_width = self
            .pull_requests
            .iter()
            .map(|pull_request| UnicodeWidthStr::width(pull_request.author.as_str()))
            .max()
            .unwrap_or(0)
            .max("AUTHOR".len());
        self.title_width = self
            .pull_requests
            .iter()
            .map(|pull_request| UnicodeWidthStr::width(pull_request.title.as_str()))
            .max()
            .unwrap_or(0)
            .max("TITLE".len());
        self.updated_width = self
            .pull_requests
            .iter()
            .map(|pull_request| UnicodeWidthStr::width(pull_request.updated.as_str()))
            .max()
            .unwrap_or(0)
            .max("UPDATED".len());
    }

    fn needs_animation_tick(&self) -> bool {
        matches!(
            self.phase,
            Phase::LoadingPrs { .. } | Phase::LoadingMembers { .. } | Phase::Sending { .. }
        ) || self.refresh.is_some()
    }

    fn active_group_label(&self) -> &str {
        self.loaded_group
            .as_ref()
            .map(|g| g.group_name.as_str())
            .unwrap_or(&self.target_group_label)
    }

    fn run(&mut self, terminal: &mut DefaultTerminal) -> io::Result<BrowseOutcome> {
        loop {
            if let Action::Exit(outcome) = self.poll_background() {
                return Ok(outcome);
            }

            terminal.draw(|frame| self.draw(frame))?;

            let event = if self.needs_animation_tick() {
                if event::poll(REFRESH_TICK)? {
                    event::read()?
                } else {
                    self.spinner = self.spinner.wrapping_add(1);
                    continue;
                }
            } else {
                event::read()?
            };

            if let Action::Exit(outcome) = self.handle_event(&event) {
                return Ok(outcome);
            }
        }
    }

    fn poll_background(&mut self) -> Action {
        match &self.phase {
            Phase::LoadingPrs { receiver } => match receiver.try_recv() {
                Ok(Ok(loaded)) => {
                    self.login = loaded.login.clone();
                    self.scope = format!("@{}", loaded.login);
                    self.pull_requests = loaded.pull_requests;
                    self.compute_widths();
                    self.requery();
                    self.phase = Phase::BrowsingPrs;
                    Action::Continue
                }
                Ok(Err(error)) => Action::Exit(BrowseOutcome::Failed(error)),
                Err(TryRecvError::Disconnected) => Action::Exit(BrowseOutcome::Failed(
                    anyhow::anyhow!("failed to load your open pull requests"),
                )),
                Err(TryRecvError::Empty) => Action::Continue,
            },
            Phase::BrowsingPrs => {
                self.check_refresh();
                Action::Continue
            }
            Phase::LoadingMembers { receiver, .. } => match receiver.try_recv() {
                Ok(Ok(group)) => {
                    let pending_prs = match std::mem::replace(&mut self.phase, Phase::BrowsingPrs) {
                        Phase::LoadingMembers { pending_prs, .. } => pending_prs,
                        _ => Vec::new(),
                    };
                    let picker = MemberPickerState::new(pending_prs, &group.members);
                    self.loaded_group = Some(group);
                    self.phase = Phase::SelectingMembers(Box::new(picker));
                    Action::Continue
                }
                Ok(Err(error)) => {
                    self.notice = Some(Notice::Error(format!("{error:#}")));
                    self.phase = Phase::BrowsingPrs;
                    Action::Continue
                }
                Err(TryRecvError::Disconnected) => {
                    self.notice = Some(Notice::Error(
                        "failed to load WhatsApp group members".to_string(),
                    ));
                    self.phase = Phase::BrowsingPrs;
                    Action::Continue
                }
                Err(TryRecvError::Empty) => Action::Continue,
            },
            Phase::SelectingMembers(_) => Action::Continue,
            Phase::Sending { receiver, .. } => match receiver.try_recv() {
                Ok(Ok(batch)) => {
                    let notice_text = format_sent_notice(&batch);
                    self.sent_batches.push(batch);
                    self.selected_prs.clear();
                    self.notice = Some(Notice::Sent(notice_text));
                    self.phase = Phase::BrowsingPrs;
                    Action::Continue
                }
                Ok(Err(error)) => {
                    // drop cached group session in case the connection closed so
                    // the next send attempt reconnects cleanly.
                    self.loaded_group = None;
                    self.notice = Some(Notice::Error(format!("send failed: {error:#}")));
                    self.phase = Phase::BrowsingPrs;
                    Action::Continue
                }
                Err(TryRecvError::Disconnected) => {
                    self.loaded_group = None;
                    self.notice = Some(Notice::Error(
                        "send failed: WhatsApp worker exited unexpectedly".to_string(),
                    ));
                    self.phase = Phase::BrowsingPrs;
                    Action::Continue
                }
                Err(TryRecvError::Empty) => Action::Continue,
            },
        }
    }

    fn handle_event(&mut self, event: &Event) -> Action {
        match &self.phase {
            Phase::LoadingPrs { .. } => {
                if is_cancel_key(event) {
                    return Action::Exit(BrowseOutcome::Done(self.sent_batches.clone()));
                }
                Action::Continue
            }
            Phase::LoadingMembers { .. } => {
                if let Event::Key(key) = event
                    && matches!(key.kind, KeyEventKind::Press | KeyEventKind::Repeat)
                {
                    if key.code == KeyCode::Char('c')
                        && key.modifiers.contains(KeyModifiers::CONTROL)
                    {
                        return Action::Exit(BrowseOutcome::Done(self.sent_batches.clone()));
                    }
                    if key.code == KeyCode::Esc {
                        self.phase = Phase::BrowsingPrs;
                    }
                }
                Action::Continue
            }
            Phase::Sending { .. } => {
                if let Event::Key(key) = event
                    && matches!(key.kind, KeyEventKind::Press | KeyEventKind::Repeat)
                    && key.code == KeyCode::Char('c')
                    && key.modifiers.contains(KeyModifiers::CONTROL)
                {
                    return Action::Exit(BrowseOutcome::Done(self.sent_batches.clone()));
                }
                Action::Continue
            }
            Phase::BrowsingPrs => self.handle_browsing_event(event),
            Phase::SelectingMembers(_) => self.handle_member_picker_event(event),
        }
    }

    fn handle_browsing_event(&mut self, event: &Event) -> Action {
        match event {
            Event::Mouse(mouse) => {
                self.handle_pr_mouse(*mouse);
                Action::Continue
            }
            Event::Key(key) => {
                if !matches!(key.kind, KeyEventKind::Press | KeyEventKind::Repeat) {
                    return Action::Continue;
                }

                match key.code {
                    KeyCode::Esc => Action::Exit(BrowseOutcome::Done(self.sent_batches.clone())),
                    KeyCode::Char('c') if key.modifiers.contains(KeyModifiers::CONTROL) => {
                        Action::Exit(BrowseOutcome::Done(self.sent_batches.clone()))
                    }
                    KeyCode::Char(' ') => {
                        self.toggle_selected_pr();
                        Action::Continue
                    }
                    KeyCode::Enter => {
                        self.begin_member_selection();
                        Action::Continue
                    }
                    KeyCode::Down => {
                        self.step(1);
                        Action::Continue
                    }
                    KeyCode::Up => {
                        self.step(-1);
                        Action::Continue
                    }
                    KeyCode::PageDown => {
                        self.page(self.viewport.max(1) as isize);
                        Action::Continue
                    }
                    KeyCode::PageUp => {
                        self.page(-(self.viewport.max(1) as isize));
                        Action::Continue
                    }
                    KeyCode::Left if pans(key.modifiers) => {
                        self.pan(-(PAN_STEP as isize));
                        Action::Continue
                    }
                    KeyCode::Right if pans(key.modifiers) => {
                        self.pan(PAN_STEP as isize);
                        Action::Continue
                    }
                    // macOS terminals often send option+arrow as `alt` + `b`/`f`.
                    KeyCode::Char('b') if pans(key.modifiers) => {
                        self.pan(-(PAN_STEP as isize));
                        Action::Continue
                    }
                    KeyCode::Char('f') if pans(key.modifiers) => {
                        self.pan(PAN_STEP as isize);
                        Action::Continue
                    }
                    KeyCode::Home if pans(key.modifiers) => {
                        self.offset = 0;
                        Action::Continue
                    }
                    KeyCode::End if pans(key.modifiers) => {
                        self.offset = self.max_offset;
                        Action::Continue
                    }
                    // shift+r re-fetches; lowercase r stays a query character.
                    KeyCode::Char('R') => {
                        self.start_refresh();
                        Action::Continue
                    }
                    _ => {
                        // typing edits the query; cursor-only movements do not requery.
                        if let Some(changed) = self.input.handle_event(event)
                            && changed.value
                        {
                            self.requery();
                        }
                        Action::Continue
                    }
                }
            }
            _ => Action::Continue,
        }
    }

    fn handle_pr_mouse(&mut self, mouse: MouseEvent) {
        match mouse.kind {
            MouseEventKind::ScrollUp => self.step(-1),
            MouseEventKind::ScrollDown => self.step(1),
            MouseEventKind::Down(MouseButton::Left) => {
                if self.matched.is_empty() || self.table_data_area.height == 0 {
                    return;
                }
                let area = self.table_data_area;
                let within_x = mouse.column >= area.x && mouse.column < area.x + area.width;
                let within_y = mouse.row >= area.y && mouse.row < area.y + area.height;
                if !within_x || !within_y {
                    return;
                }

                let row_in_viewport = (mouse.row - area.y) as usize;
                let position = self.state.offset() + row_in_viewport;
                if position < self.matched.len() {
                    self.state.select(Some(position));
                    self.toggle_selected_pr();
                }
            }
            _ => {}
        }
    }

    fn handle_member_picker_event(&mut self, event: &Event) -> Action {
        match event {
            Event::Mouse(mouse) => {
                if let Phase::SelectingMembers(picker) = &mut self.phase {
                    match mouse.kind {
                        MouseEventKind::ScrollUp => picker.step(-1),
                        MouseEventKind::ScrollDown => picker.step(1),
                        MouseEventKind::Down(MouseButton::Left) => {
                            let area = picker.data_area;
                            if !picker.matched.is_empty()
                                && area.height > 0
                                && mouse.column >= area.x
                                && mouse.column < area.x + area.width
                                && mouse.row >= area.y
                                && mouse.row < area.y + area.height
                            {
                                let row_in_viewport = (mouse.row - area.y) as usize;
                                let position = picker.table_state.offset() + row_in_viewport;
                                if position < picker.matched.len() {
                                    picker.table_state.select(Some(position));
                                    picker.toggle_highlighted();
                                }
                            }
                        }
                        _ => {}
                    }
                }
                Action::Continue
            }
            Event::Key(key) => {
                if !matches!(key.kind, KeyEventKind::Press | KeyEventKind::Repeat) {
                    return Action::Continue;
                }

                match key.code {
                    KeyCode::Char('c') if key.modifiers.contains(KeyModifiers::CONTROL) => {
                        Action::Exit(BrowseOutcome::Done(self.sent_batches.clone()))
                    }
                    KeyCode::Esc => {
                        self.phase = Phase::BrowsingPrs;
                        Action::Continue
                    }
                    KeyCode::Char(' ') => {
                        if let Phase::SelectingMembers(picker) = &mut self.phase {
                            picker.toggle_highlighted();
                        }
                        Action::Continue
                    }
                    KeyCode::Enter => {
                        self.confirm_member_selection_and_send();
                        Action::Continue
                    }
                    KeyCode::Down => {
                        if let Phase::SelectingMembers(picker) = &mut self.phase {
                            picker.step(1);
                        }
                        Action::Continue
                    }
                    KeyCode::Up => {
                        if let Phase::SelectingMembers(picker) = &mut self.phase {
                            picker.step(-1);
                        }
                        Action::Continue
                    }
                    KeyCode::PageDown => {
                        if let Phase::SelectingMembers(picker) = &mut self.phase {
                            let delta = picker.viewport.max(1) as isize;
                            picker.page(delta);
                        }
                        Action::Continue
                    }
                    KeyCode::PageUp => {
                        if let Phase::SelectingMembers(picker) = &mut self.phase {
                            let delta = -(picker.viewport.max(1) as isize);
                            picker.page(delta);
                        }
                        Action::Continue
                    }
                    _ => {
                        if let Phase::SelectingMembers(picker) = &mut self.phase
                            && let Some(changed) = picker.input.handle_event(event)
                            && changed.value
                            && let Some(group) = &self.loaded_group
                        {
                            picker.requery(&group.members, &mut self.matcher);
                        }
                        Action::Continue
                    }
                }
            }
            _ => Action::Continue,
        }
    }

    /// the index into `pull_requests` of the highlighted row, if any.
    fn selected_index(&self) -> Option<usize> {
        self.state
            .selected()
            .and_then(|position| self.matched.get(position))
            .copied()
    }

    /// toggles checkbox selection on the currently highlighted PR.
    fn toggle_selected_pr(&mut self) {
        let Some(index) = self.selected_index() else {
            return;
        };
        let key = pr_key(&self.pull_requests[index]);
        if !self.selected_prs.remove(&key) {
            self.selected_prs.insert(key);
        }
    }

    /// collects the PRs to send: all checked PRs if any were toggled with
    /// `space`, otherwise the single highlighted PR.
    fn collect_prs_to_send(&self) -> Vec<PullRequest> {
        if !self.selected_prs.is_empty() {
            return self
                .pull_requests
                .iter()
                .filter(|pr| self.selected_prs.contains(&pr_key(pr)))
                .cloned()
                .collect();
        }
        self.selected_index()
            .map(|index| vec![self.pull_requests[index].clone()])
            .unwrap_or_default()
    }

    /// opens the WhatsApp group member picker for the selected PR(s), loading
    /// the group members on a background thread if not yet cached.
    fn begin_member_selection(&mut self) {
        let pending_prs = self.collect_prs_to_send();
        if pending_prs.is_empty() {
            return;
        }

        if let Some(group) = &self.loaded_group {
            let picker = MemberPickerState::new(pending_prs, &group.members);
            self.phase = Phase::SelectingMembers(Box::new(picker));
            return;
        }

        let (sender, receiver) = mpsc::channel();
        let load_members = Arc::clone(&self.load_members);
        thread::spawn(move || {
            let _ = sender.send(load_members());
        });

        self.spinner = 0;
        self.notice = None;
        self.phase = Phase::LoadingMembers {
            pending_prs,
            receiver,
        };
    }

    /// confirms the member selection and sends the queued PR(s) on a background
    /// thread while showing the centered sending loader.
    fn confirm_member_selection_and_send(&mut self) {
        let Some(group) = &self.loaded_group else {
            self.phase = Phase::BrowsingPrs;
            return;
        };

        let Phase::SelectingMembers(picker) =
            std::mem::replace(&mut self.phase, Phase::BrowsingPrs)
        else {
            return;
        };

        let selected_members: Vec<GroupMember> = group
            .members
            .iter()
            .enumerate()
            .filter(|(index, _)| picker.selected_members.contains(index))
            .map(|(_, member)| member.clone())
            .collect();

        let summary = format_sending_summary(&picker.pending_prs, &selected_members);
        let pending_prs = picker.pending_prs;
        let send_batch = Arc::clone(&self.send_batch);
        let (sender, receiver) = mpsc::channel();

        thread::spawn(move || {
            let _ = sender.send(send_batch(&pending_prs, &selected_members));
        });

        self.spinner = 0;
        self.phase = Phase::Sending { summary, receiver };
    }

    /// moves the PR highlight by `delta` rows, wrapping around the ends.
    fn step(&mut self, delta: isize) {
        if self.matched.is_empty() {
            return;
        }

        let length = self.matched.len() as isize;
        let current = self.state.selected().unwrap_or(0) as isize;
        let next = (current + delta).rem_euclid(length);
        self.state.select(Some(next as usize));
    }

    /// moves the PR highlight by `delta` rows without wrapping around, for paging.
    fn page(&mut self, delta: isize) {
        if self.matched.is_empty() {
            return;
        }

        let last = (self.matched.len() - 1) as isize;
        let current = self.state.selected().unwrap_or(0) as isize;
        let next = (current + delta).clamp(0, last) as usize;
        self.state.select(Some(next));
    }

    /// scrolls the whole PR table `delta` display columns sideways.
    fn pan(&mut self, delta: isize) {
        let next = (self.offset as isize + delta).clamp(0, self.max_offset as isize);
        self.offset = next as usize;
    }

    /// re-fetches the open pull requests on a background thread.
    fn start_refresh(&mut self) {
        if self.refresh.is_some() {
            return;
        }

        let (sender, receiver) = mpsc::channel();
        let fetch = Arc::clone(&self.fetch_prs);
        let login = self.login.clone();
        thread::spawn(move || {
            let _ = sender.send(fetch(&login));
        });

        self.refresh = Some(receiver);
        self.spinner = 0;
        self.notice = None;
    }

    /// picks up the result of an in-flight refresh that has landed.
    fn check_refresh(&mut self) {
        let received = self.refresh.as_ref().map(Receiver::try_recv);

        match received {
            Some(Ok(Ok(pull_requests))) => {
                self.refresh = None;
                self.apply_refresh(pull_requests);
            }
            Some(Ok(Err(error))) => {
                self.refresh = None;
                self.notice = Some(Notice::Error(format!("refresh failed: {error}")));
            }
            Some(Err(TryRecvError::Disconnected)) => {
                self.refresh = None;
                self.notice = Some(Notice::Error("refresh failed".to_string()));
            }
            Some(Err(TryRecvError::Empty)) | None => {}
        }
    }

    /// swaps in freshly fetched pull requests, keeping still-open selections
    /// and the highlighted PR intact.
    fn apply_refresh(&mut self, pull_requests: Vec<PullRequest>) {
        let previous = self.highlighted_marker();
        let open_keys: HashSet<PrKey> = pull_requests.iter().map(pr_key).collect();
        self.selected_prs.retain(|key| open_keys.contains(key));

        self.pull_requests = pull_requests;
        self.compute_widths();
        self.requery();

        if let Some((number, repository)) = previous
            && let Some(position) = self.matched.iter().position(|index| {
                let pull_request = &self.pull_requests[*index];
                pull_request.number == number && pull_request.repository == repository
            })
        {
            self.state.select(Some(position));
        }

        self.notice = None;
    }

    fn highlighted_marker(&self) -> Option<(u64, String)> {
        self.selected_index().map(|index| {
            let pull_request = &self.pull_requests[index];
            (pull_request.number, pull_request.repository.clone())
        })
    }

    /// re-ranks the pull requests against the query in the search box.
    fn requery(&mut self) {
        let pattern = Pattern::parse(
            self.input.value(),
            CaseMatching::Smart,
            Normalization::Smart,
        );
        let pull_requests = &self.pull_requests;
        let matcher = &mut self.matcher;
        let mut buffer = Vec::new();

        let mut scored: Vec<(usize, u32)> = if pattern.atoms.is_empty() {
            (0..pull_requests.len()).map(|index| (index, 0)).collect()
        } else {
            pull_requests
                .iter()
                .enumerate()
                .filter_map(|(index, pull_request)| {
                    let label = pull_request.label();
                    let haystack = Utf32Str::new(&label, &mut buffer);
                    pattern.score(haystack, matcher).map(|score| (index, score))
                })
                .collect()
        };

        scored.sort_by_key(|(_, score)| Reverse(*score));

        self.matched = scored.into_iter().map(|(index, _)| index).collect();
        self.state.select((!self.matched.is_empty()).then_some(0));
        self.offset = 0;
    }

    fn draw(&mut self, frame: &mut Frame) {
        match &self.phase {
            Phase::LoadingPrs { .. } => {
                self.draw_centered_loader(
                    frame,
                    "Loading your open pull requests…",
                    "fetching open pull requests from GitHub",
                    "cancel",
                );
            }
            Phase::LoadingMembers { pending_prs, .. } => {
                let heading = format!("Loading {} members…", self.target_group_label);
                let subtitle = format_pr_count_label(pending_prs);
                self.draw_centered_loader(frame, &heading, &subtitle, "back");
            }
            Phase::Sending { summary, .. } => {
                let heading = format!("Sending to {}…", self.active_group_label());
                let subtitle = summary.clone();
                self.draw_centered_loader(frame, &heading, &subtitle, "quit");
            }
            Phase::BrowsingPrs => {
                let [search_area, table_area, help_area] = Layout::vertical([
                    Constraint::Length(3),
                    Constraint::Min(3),
                    Constraint::Length(1),
                ])
                .areas(frame.area());

                self.draw_search(frame, search_area);
                self.draw_table(frame, table_area);
                self.draw_help(frame, help_area);
            }
            Phase::SelectingMembers(_) => {
                self.draw_member_picker(frame);
            }
        }
    }

    fn draw_centered_loader(
        &self,
        frame: &mut Frame,
        headline: &str,
        subtitle: &str,
        esc_label: &str,
    ) {
        let [body_area, help_area] =
            Layout::vertical([Constraint::Fill(1), Constraint::Length(1)]).areas(frame.area());

        let spinner = SPINNER[self.spinner % SPINNER.len()];
        let headline_width = UnicodeWidthStr::width(headline) + 2;
        let subtitle_width = UnicodeWidthStr::width(subtitle);
        let desired_width = (headline_width.max(subtitle_width) + 6).clamp(36, 76) as u16;
        let card_width = desired_width.min(body_area.width);
        let card_height = 5u16.min(body_area.height);

        let [vertical] = Layout::vertical([Constraint::Length(card_height)])
            .flex(Flex::Center)
            .areas(body_area);
        let [card_area] = Layout::horizontal([Constraint::Length(card_width)])
            .flex(Flex::Center)
            .areas(vertical);

        let title = Line::from(Span::styled(
            " vosh ",
            Style::new().fg(ACCENT).add_modifier(Modifier::BOLD),
        ));
        let block = Block::bordered()
            .border_style(Style::new().fg(ACCENT))
            .title(title);
        let inner = block.inner(card_area);
        frame.render_widget(block, card_area);

        if inner.height > 0 && inner.width > 0 {
            let lines = vec![
                Line::from(vec![
                    Span::styled(
                        format!("{spinner} "),
                        Style::new().fg(WARNING).add_modifier(Modifier::BOLD),
                    ),
                    Span::styled(
                        headline.to_string(),
                        Style::new().fg(SELECTION_FG).add_modifier(Modifier::BOLD),
                    ),
                ]),
                Line::from(Span::styled(subtitle.to_string(), Style::new().fg(MUTED))),
            ];

            let text_height = (lines.len() as u16).min(inner.height);
            let [content_area] = Layout::vertical([Constraint::Length(text_height)])
                .flex(Flex::Center)
                .areas(inner);
            frame.render_widget(Paragraph::new(lines).centered(), content_area);
        }

        let help = Line::from(vec![
            Span::raw("  "),
            Span::styled("esc", Style::new().fg(WARNING).add_modifier(Modifier::BOLD)),
            Span::styled(format!(" {esc_label}"), Style::new().fg(MUTED)),
        ]);
        frame.render_widget(Paragraph::new(help), help_area);
    }

    fn draw_search(&mut self, frame: &mut Frame, area: Rect) {
        let mut title_spans = vec![
            Span::styled(
                " vosh ",
                Style::new().fg(ACCENT).add_modifier(Modifier::BOLD),
            ),
            Span::styled("· ", Style::new().fg(MUTED)),
            Span::styled(
                self.scope.clone(),
                Style::new().fg(SCOPE).add_modifier(Modifier::BOLD),
            ),
            Span::styled(" · ", Style::new().fg(MUTED)),
            Span::styled(
                format!("{} open pull requests ", self.pull_requests.len()),
                Style::new().fg(SUCCESS),
            ),
        ];

        if !self.selected_prs.is_empty() {
            title_spans.push(Span::styled("· ", Style::new().fg(MUTED)));
            title_spans.push(Span::styled(
                format!("{} selected ", self.selected_prs.len()),
                Style::new().fg(WARNING).add_modifier(Modifier::BOLD),
            ));
        }

        let block = Block::bordered()
            .border_style(Style::new().fg(ACCENT))
            .title(Line::from(title_spans));
        let inner = block.inner(area);
        frame.render_widget(block, area);

        if inner.width == 0 {
            return;
        }

        let width = inner.width.saturating_sub(1) as usize;
        let scroll = self.input.visual_scroll(width);

        let line = if self.input.value().is_empty() {
            Line::from("type to filter · space toggles selection").fg(MUTED)
        } else {
            Line::from(self.input.value())
        };
        frame.render_widget(Paragraph::new(line).scroll((0, scroll as u16)), inner);

        let cursor = self.input.visual_cursor().max(scroll) - scroll;
        frame.set_cursor_position((inner.x + cursor as u16, inner.y));
    }

    fn draw_table(&mut self, frame: &mut Frame, area: Rect) {
        let block = Block::bordered().border_style(Style::new().fg(ACCENT));
        let inner = block.inner(area);
        self.viewport = inner.height.saturating_sub(1) as usize;

        let scrollbar = self.matched.len() > self.viewport;
        let budget = (inner.width as usize).saturating_sub(MARKER_WIDTH + usize::from(scrollbar));

        if budget < MIN_BUDGET || self.matched.is_empty() {
            self.offset = 0;
            self.max_offset = 0;
            self.table_data_area = Rect::default();
            let (message, color) = if budget < MIN_BUDGET {
                ("too narrow", WARNING)
            } else if self.input.value().is_empty() {
                ("no open pull requests", MUTED)
            } else {
                ("no pull requests match your search", WARNING)
            };
            frame.render_widget(block.title(self.table_title()), area);
            frame.render_widget(
                Paragraph::new(Line::from(message).fg(color)).centered(),
                inner,
            );
            return;
        }

        // row 0 inside `inner` is the header; clickable data rows start at `inner.y + 1`.
        self.table_data_area = Rect {
            x: inner.x,
            y: inner.y.saturating_add(1),
            width: inner.width.saturating_sub(u16::from(scrollbar)),
            height: inner.height.saturating_sub(1),
        };

        self.max_offset = self.fixed_width().saturating_sub(budget);
        self.offset = self.offset.min(self.max_offset);

        let header = Row::new([Cell::from(slice(&self.table_header(), self.offset, budget))])
            .style(Style::new().fg(ACCENT).add_modifier(Modifier::BOLD));

        let rows = self
            .matched
            .iter()
            .map(|index| {
                let checked = self
                    .selected_prs
                    .contains(&pr_key(&self.pull_requests[*index]));
                let row = Row::new([Cell::from(slice(
                    &self.row_line(*index),
                    self.offset,
                    budget,
                ))]);
                if checked {
                    row.style(Style::new().fg(SUCCESS))
                } else {
                    row
                }
            })
            .collect::<Vec<_>>();

        let table = Table::new(rows, [Constraint::Fill(1)])
            .header(header)
            .row_highlight_style(
                Style::new()
                    .bg(SELECTION_BG)
                    .fg(SELECTION_FG)
                    .add_modifier(Modifier::BOLD),
            )
            .highlight_symbol("▶ ")
            .highlight_spacing(HighlightSpacing::Always)
            .block(block.title(self.table_title()));

        frame.render_stateful_widget(table, area, &mut self.state);

        if scrollbar {
            let scrollbar_area = Rect {
                x: inner.x + inner.width - 1,
                y: inner.y,
                width: 1,
                height: inner.height,
            };
            let mut scrollbar_state = ScrollbarState::new(self.matched.len())
                .position(self.state.offset())
                .viewport_content_length(self.viewport);
            frame.render_stateful_widget(
                Scrollbar::new(ScrollbarOrientation::VerticalRight)
                    .thumb_style(Style::new().fg(ACCENT))
                    .track_style(Style::new().fg(MUTED))
                    .begin_symbol(None)
                    .end_symbol(None),
                scrollbar_area,
                &mut scrollbar_state,
            );
        }
    }

    fn draw_help(&self, frame: &mut Frame, area: Rect) {
        let mut spans = vec![Span::raw("  ")];

        // the notice leads so it stays visible on narrow terminals.
        if let Some(notice) = &self.notice {
            let (message, style) = match notice {
                Notice::Sent(message) => (
                    message.clone(),
                    Style::new().fg(SUCCESS).add_modifier(Modifier::BOLD),
                ),
                Notice::Error(message) => (
                    message.clone(),
                    Style::new().fg(ERROR).add_modifier(Modifier::BOLD),
                ),
            };
            spans.push(Span::styled(message, style));
            spans.push(Span::styled(" · ", Style::new().fg(MUTED)));
        }

        let key = Style::new().fg(ACCENT).add_modifier(Modifier::BOLD);
        let hint = Style::new().fg(MUTED);

        spans.extend([
            Span::styled("↑/↓", key),
            Span::styled(" move · ", hint),
            Span::styled("space/click", key),
            Span::styled(" toggle · ", hint),
        ]);
        if self.max_offset > 0 {
            spans.push(Span::styled("shift+←/→", key));
            spans.push(Span::styled(" pan · ", hint));
        }
        spans.extend([
            Span::styled("R", key),
            Span::styled(" refresh · ", hint),
            Span::styled("enter", key),
            Span::styled(" next · ", hint),
            Span::styled("esc", Style::new().fg(WARNING).add_modifier(Modifier::BOLD)),
            Span::styled(" quit", hint),
        ]);
        frame.render_widget(Paragraph::new(Line::from(spans)), area);
    }

    fn draw_member_picker(&mut self, frame: &mut Frame) {
        let Some(group) = &self.loaded_group else {
            return;
        };
        let Phase::SelectingMembers(picker) = &mut self.phase else {
            return;
        };

        let [search_area, table_area, help_area] = Layout::vertical([
            Constraint::Length(3),
            Constraint::Min(3),
            Constraint::Length(1),
        ])
        .areas(frame.area());

        // 1. Search & summary header.
        let pr_label = format_pr_count_label(&picker.pending_prs);
        let search_title = Line::from(vec![
            Span::styled(
                " vosh ",
                Style::new().fg(ACCENT).add_modifier(Modifier::BOLD),
            ),
            Span::styled("· ", Style::new().fg(MUTED)),
            Span::styled(
                group.group_name.clone(),
                Style::new().fg(SCOPE).add_modifier(Modifier::BOLD),
            ),
            Span::styled(" · ", Style::new().fg(MUTED)),
            Span::styled(pr_label, Style::new().fg(MUTED)),
            Span::styled(" · ", Style::new().fg(MUTED)),
            Span::styled(
                format!("{} selected ", picker.selected_members.len()),
                Style::new().fg(SUCCESS).add_modifier(Modifier::BOLD),
            ),
        ]);
        let search_block = Block::bordered()
            .border_style(Style::new().fg(ACCENT))
            .title(search_title);
        let search_inner = search_block.inner(search_area);
        frame.render_widget(search_block, search_area);

        if search_inner.width > 0 {
            let width = search_inner.width.saturating_sub(1) as usize;
            let scroll = picker.input.visual_scroll(width);
            let line = if picker.input.value().is_empty() {
                Line::from("type to filter members · space toggles selection").fg(MUTED)
            } else {
                Line::from(picker.input.value())
            };
            frame.render_widget(
                Paragraph::new(line).scroll((0, scroll as u16)),
                search_inner,
            );
            let cursor = picker.input.visual_cursor().max(scroll) - scroll;
            frame.set_cursor_position((search_inner.x + cursor as u16, search_inner.y));
        }

        // 2. Members multi-select table.
        let filtered = !picker.input.value().is_empty();
        let table_title_label = if filtered {
            format!(
                " {} of {} members ",
                picker.matched.len(),
                group.members.len()
            )
        } else {
            format!(
                " {} members — select users to @mention ",
                group.members.len()
            )
        };
        let table_title = Line::from(Span::styled(
            table_title_label,
            Style::new().fg(if filtered { WARNING } else { SUCCESS }),
        ));
        let table_block = Block::bordered()
            .border_style(Style::new().fg(ACCENT))
            .title(table_title);
        let inner = table_block.inner(table_area);
        picker.viewport = inner.height.saturating_sub(1) as usize;

        let scrollbar = picker.matched.len() > picker.viewport;
        if inner.width < MIN_BUDGET as u16 || picker.matched.is_empty() {
            picker.data_area = Rect::default();
            let (message, color) = if inner.width < MIN_BUDGET as u16 {
                ("too narrow", WARNING)
            } else if picker.input.value().is_empty() {
                ("no members found in this group", MUTED)
            } else {
                ("no members match your search", WARNING)
            };
            frame.render_widget(table_block, table_area);
            frame.render_widget(
                Paragraph::new(Line::from(message).fg(color)).centered(),
                inner,
            );
        } else {
            picker.data_area = Rect {
                x: inner.x,
                y: inner.y.saturating_add(1),
                width: inner.width.saturating_sub(u16::from(scrollbar)),
                height: inner.height.saturating_sub(1),
            };

            let header = Row::new([Cell::from("SEL"), Cell::from("NAME"), Cell::from("PHONE")])
                .style(Style::new().fg(ACCENT).add_modifier(Modifier::BOLD));

            let rows: Vec<Row> = picker
                .matched
                .iter()
                .map(|index| {
                    let member = &group.members[*index];
                    let checked = picker.selected_members.contains(index);
                    let check_cell = if checked {
                        Cell::from(Span::styled(
                            "[✓]",
                            Style::new().fg(SUCCESS).add_modifier(Modifier::BOLD),
                        ))
                    } else {
                        Cell::from(Span::styled("[ ]", Style::new().fg(MUTED)))
                    };
                    let name_cell = if checked {
                        Cell::from(Span::styled(
                            member.display_name.clone(),
                            Style::new().fg(SUCCESS),
                        ))
                    } else {
                        Cell::from(member.display_name.clone())
                    };
                    let phone_cell = Cell::from(Span::styled(
                        member.phone.clone().unwrap_or_else(|| "—".to_string()),
                        Style::new().fg(MUTED),
                    ));
                    Row::new([check_cell, name_cell, phone_cell])
                })
                .collect();

            let widths = [
                Constraint::Length(CHECKBOX_WIDTH as u16),
                Constraint::Length(picker.name_width as u16),
                Constraint::Min(picker.phone_width as u16),
            ];
            let table = Table::new(rows, widths)
                .column_spacing(SPACING as u16)
                .header(header)
                .row_highlight_style(
                    Style::new()
                        .bg(SELECTION_BG)
                        .fg(SELECTION_FG)
                        .add_modifier(Modifier::BOLD),
                )
                .highlight_symbol("▶ ")
                .highlight_spacing(HighlightSpacing::Always)
                .block(table_block);

            frame.render_stateful_widget(table, table_area, &mut picker.table_state);

            if scrollbar {
                let scrollbar_area = Rect {
                    x: inner.x + inner.width - 1,
                    y: inner.y,
                    width: 1,
                    height: inner.height,
                };
                let mut scrollbar_state = ScrollbarState::new(picker.matched.len())
                    .position(picker.table_state.offset())
                    .viewport_content_length(picker.viewport);
                frame.render_stateful_widget(
                    Scrollbar::new(ScrollbarOrientation::VerticalRight)
                        .thumb_style(Style::new().fg(ACCENT))
                        .track_style(Style::new().fg(MUTED))
                        .begin_symbol(None)
                        .end_symbol(None),
                    scrollbar_area,
                    &mut scrollbar_state,
                );
            }
        }

        // 3. Footer hints.
        let key = Style::new().fg(ACCENT).add_modifier(Modifier::BOLD);
        let hint = Style::new().fg(MUTED);
        let help = Line::from(vec![
            Span::raw("  "),
            Span::styled("↑/↓", key),
            Span::styled(" move · ", hint),
            Span::styled("space/click", key),
            Span::styled(" toggle · ", hint),
            Span::styled("enter", key),
            Span::styled(" send · ", hint),
            Span::styled("esc", Style::new().fg(WARNING).add_modifier(Modifier::BOLD)),
            Span::styled(" back · ", hint),
            Span::styled(
                "ctrl+c",
                Style::new().fg(WARNING).add_modifier(Modifier::BOLD),
            ),
            Span::styled(" quit", hint),
        ]);
        frame.render_widget(Paragraph::new(help), help_area);
    }

    /// the PR table block title, with a spinner while refreshing and arrows that
    /// light up while rows can pan.
    fn table_title(&self) -> Line<'static> {
        let filtered = !self.input.value().is_empty();
        let label = if filtered {
            format!(
                " {} of {} pull requests ",
                self.matched.len(),
                self.pull_requests.len()
            )
        } else {
            format!(" {} open pull requests ", self.matched.len())
        };
        let label_style = if filtered {
            Style::new().fg(WARNING)
        } else {
            Style::new().fg(SUCCESS)
        };

        let mut spans = Vec::new();
        if self.refresh.is_some() {
            let frame = SPINNER[self.spinner % SPINNER.len()];
            spans.push(Span::styled(format!("{frame} "), Style::new().fg(WARNING)));
        }
        spans.push(Span::styled(label, label_style));

        if self.max_offset == 0 {
            return Line::from(spans);
        }

        let left = if self.offset > 0 {
            Span::styled("◂", Style::new().fg(ACCENT))
        } else {
            Span::styled("◂", Style::new().fg(MUTED).add_modifier(Modifier::DIM))
        };
        let right = if self.offset < self.max_offset {
            Span::styled("▸", Style::new().fg(ACCENT))
        } else {
            Span::styled("▸", Style::new().fg(MUTED).add_modifier(Modifier::DIM))
        };

        let mut line = vec![left];
        line.extend(spans);
        line.push(right);
        Line::from(line)
    }

    /// the PR header row, aligned with the data columns and pannable with them.
    fn table_header(&self) -> String {
        format!(
            "SEL{SPACES}{:>number$}{SPACES}{}{SPACES}{}{SPACES}{}{SPACES}{}",
            "#",
            pad("REPOSITORY", self.repository_width),
            pad("AUTHOR", self.author_width),
            pad("TITLE", self.title_width),
            pad("UPDATED", "UPDATED".len() + TRAILING_PADDING),
            number = self.number_width,
        )
    }

    /// the full, unpanned PR row for `index`: checkbox + fixed width columns.
    fn row_line(&self, index: usize) -> String {
        let pull_request = &self.pull_requests[index];
        let checkbox = if self.selected_prs.contains(&pr_key(pull_request)) {
            "[✓]"
        } else {
            "[ ]"
        };
        format!(
            "{checkbox}{SPACES}{:>number$}{SPACES}{}{SPACES}{}{SPACES}{}{SPACES}{}",
            pull_request.number,
            pad(&pull_request.repository, self.repository_width),
            pad(&pull_request.author, self.author_width),
            pad(&pull_request.title, self.title_width),
            pad(&pull_request.updated, self.updated_width + TRAILING_PADDING),
            number = self.number_width,
        )
    }

    /// total width of every PR column, including spacing and trailing padding.
    fn fixed_width(&self) -> usize {
        CHECKBOX_WIDTH
            + self.number_width
            + self.repository_width
            + self.author_width
            + self.title_width
            + self.updated_width
            + TRAILING_PADDING
            + SPACING * 5
    }
}

fn is_cancel_key(event: &Event) -> bool {
    matches!(
        event,
        Event::Key(key)
            if matches!(key.kind, KeyEventKind::Press | KeyEventKind::Repeat)
                && (key.code == KeyCode::Esc
                    || (key.code == KeyCode::Char('c')
                        && key.modifiers.contains(KeyModifiers::CONTROL)))
    )
}

fn format_pr_count_label(prs: &[PullRequest]) -> String {
    match prs {
        [single] => single.reference(),
        many => format!("{} pull requests", many.len()),
    }
}

fn format_sending_summary(prs: &[PullRequest], mentions: &[GroupMember]) -> String {
    let pr_part = format_pr_count_label(prs);
    if mentions.is_empty() {
        pr_part
    } else {
        let names: Vec<String> = mentions
            .iter()
            .map(|member| format!("@{}", member.display_name))
            .collect();
        format!("{pr_part} → {}", names.join(", "))
    }
}

fn format_sent_notice(batch: &SentBatch) -> String {
    let target = match batch.references.as_slice() {
        [single] => single.clone(),
        many => format!("{} pull requests", many.len()),
    };
    if batch.mentioned_names.is_empty() {
        format!("sent {target} to {}", batch.group_name)
    } else {
        let mentions: Vec<String> = batch
            .mentioned_names
            .iter()
            .map(|name| format!("@{name}"))
            .collect();
        format!(
            "sent {target} to {} ({})",
            batch.group_name,
            mentions.join(", ")
        )
    }
}

/// whether the key modifiers mark a horizontal pan of the table rather than a
/// query edit: `shift` everywhere, plus the macOS option+arrow aliases.
fn pans(modifiers: KeyModifiers) -> bool {
    modifiers.intersects(KeyModifiers::SHIFT | KeyModifiers::ALT)
}

/// left-aligns `text` inside `width` display columns.
fn pad(text: &str, width: usize) -> String {
    let used = UnicodeWidthStr::width(text);
    let mut padded = text.to_string();
    if used < width {
        padded.push_str(&" ".repeat(width - used));
    }
    padded
}

/// returns the `width` display columns of `text` starting at `offset`, cutting
/// content at both edges the way a spreadsheet viewport does.
fn slice(text: &str, offset: usize, width: usize) -> String {
    if width == 0 {
        return String::new();
    }

    let mut result = String::new();
    let mut skipped = 0;
    let mut used = 0;
    let mut started = false;

    for grapheme in text.graphemes(true) {
        let grapheme_width = UnicodeWidthStr::width(grapheme);
        if !started && skipped + grapheme_width <= offset {
            skipped += grapheme_width;
            continue;
        }
        started = true;
        if used + grapheme_width > width {
            break;
        }
        result.push_str(grapheme);
        used += grapheme_width;
    }

    result
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Mutex;

    use crossterm::event::KeyEvent;
    use ratatui::Terminal;
    use ratatui::backend::TestBackend;

    fn pull_request(number: u64, repository: &str, title: &str) -> PullRequest {
        PullRequest {
            number,
            owner: "introbotai".to_string(),
            repository: repository.to_string(),
            title: title.to_string(),
            author: "vsnthdev".to_string(),
            updated: "2026-11-28 10:42".to_string(),
        }
    }

    fn pull_requests() -> Vec<PullRequest> {
        vec![
            pull_request(
                416,
                "cluster-admin",
                "show india company ranking completion",
            ),
            pull_request(30, "api-exhibitors", "add gstin to form exports"),
            pull_request(14, "zyntra", "forward webhook data"),
        ]
    }

    fn sample_members() -> Vec<GroupMember> {
        vec![
            GroupMember {
                display_name: "Vasanth".to_string(),
                phone: Some("+919381882252".to_string()),
                mention_jid: "919381882252@s.whatsapp.net".to_string(),
                default_selected: true,
            },
            GroupMember {
                display_name: "Mayur".to_string(),
                phone: Some("+919921318237".to_string()),
                mention_jid: "919921318237@s.whatsapp.net".to_string(),
                default_selected: true,
            },
            GroupMember {
                display_name: "Tanisheesh".to_string(),
                phone: Some("+919876543210".to_string()),
                mention_jid: "919876543210@s.whatsapp.net".to_string(),
                default_selected: false,
            },
        ]
    }

    fn idle_refresh() -> RefreshPrsFn {
        Arc::new(|_| Ok(Vec::new()))
    }

    fn sample_load_members() -> LoadMembersFn {
        Arc::new(|| {
            Ok(LoadedGroup {
                group_name: "INT: Introbot Tech Team".to_string(),
                members: sample_members(),
            })
        })
    }

    fn silent_send() -> SendBatchFn {
        Arc::new(|prs, mentions| {
            Ok(SentBatch {
                references: prs.iter().map(PullRequest::reference).collect(),
                urls: prs.iter().map(PullRequest::url).collect(),
                group_name: "INT: Introbot Tech Team".to_string(),
                mentioned_names: mentions.iter().map(|m| m.display_name.clone()).collect(),
            })
        })
    }

    fn browsing_app(pull_requests: &[PullRequest]) -> App {
        App::new_browsing(
            "vsnthdev",
            "INT: Introbot Tech Team",
            pull_requests.to_vec(),
            idle_refresh(),
            sample_load_members(),
            silent_send(),
        )
    }

    fn render(app: &mut App, width: u16, height: u16) -> String {
        let mut terminal = Terminal::new(TestBackend::new(width, height)).expect("terminal");
        terminal.draw(|frame| app.draw(frame)).expect("draw");

        terminal
            .backend()
            .buffer()
            .content()
            .iter()
            .map(|cell| cell.symbol())
            .collect()
    }

    fn press(app: &mut App, code: KeyCode) -> Action {
        app.handle_event(&Event::Key(KeyEvent::new(code, KeyModifiers::NONE)))
    }

    fn wait_until_phase(app: &mut App, predicate: impl Fn(&Phase) -> bool) {
        for _ in 0..400 {
            app.poll_background();
            if predicate(&app.phase) {
                return;
            }
            thread::sleep(Duration::from_millis(5));
        }
        panic!("timed out waiting for expected TUI phase");
    }

    #[test]
    fn renders_centered_loader_while_fetching_pull_requests() {
        let (_tx, rx) = mpsc::channel::<Result<LoadedPullRequests>>();
        let mut app = browsing_app(&[]);
        app.phase = Phase::LoadingPrs { receiver: rx };

        let mut terminal = Terminal::new(TestBackend::new(80, 20)).expect("terminal");
        terminal.draw(|frame| app.draw(frame)).expect("draw");
        let buffer = terminal.backend().buffer();

        let mut found_row = None;
        for y in 0..20 {
            let line: String = (0..80).map(|x| buffer[(x, y)].symbol()).collect::<String>();
            if line.contains("Loading your open pull requests") {
                found_row = Some(y);
                break;
            }
        }
        let row = found_row.expect("centered loader headline should be visible");
        assert!(
            (7..=12).contains(&row),
            "loader should be vertically centered, got row {row}"
        );
    }

    #[test]
    fn transitions_from_loading_to_browsing_when_pull_requests_arrive() {
        let (tx, rx) = mpsc::channel();
        let mut app = browsing_app(&[]);
        app.phase = Phase::LoadingPrs { receiver: rx };

        tx.send(Ok(LoadedPullRequests {
            login: "vsnthdev".to_string(),
            pull_requests: pull_requests(),
        }))
        .unwrap();

        assert!(matches!(app.poll_background(), Action::Continue));
        assert!(matches!(app.phase, Phase::BrowsingPrs));
        assert_eq!(app.scope, "@vsnthdev");
        assert_eq!(app.pull_requests.len(), 3);
        assert_eq!(app.state.selected(), Some(0));
    }

    #[test]
    fn renders_zevl_style_columns_with_checkbox_and_vosh_brand() {
        let pull_requests = pull_requests();
        let mut app = browsing_app(&pull_requests);
        let content = render(&mut app, 120, 12);

        assert!(content.contains("vosh"));
        assert!(content.contains("@vsnthdev"));
        assert!(content.contains("▶"));
        assert!(content.contains("[ ]"));

        let mut position = 0;
        for header in ["SEL", "#", "REPOSITORY", "AUTHOR", "TITLE", "UPDATED"] {
            let found = content[position..]
                .find(header)
                .unwrap_or_else(|| panic!("missing {header} header after {position}: {content}"));
            position += found + header.len();
        }
    }

    #[test]
    fn space_multi_selects_prs_and_members_then_returns_to_prs_after_sending() {
        let recorded = Arc::new(Mutex::new(Vec::<(Vec<String>, Vec<String>)>::new()));
        let send_fn: SendBatchFn = {
            let recorded = Arc::clone(&recorded);
            Arc::new(move |prs, mentions| {
                let urls: Vec<String> = prs.iter().map(PullRequest::url).collect();
                let names: Vec<String> = mentions.iter().map(|m| m.display_name.clone()).collect();
                recorded.lock().unwrap().push((urls.clone(), names.clone()));
                Ok(SentBatch {
                    references: prs.iter().map(PullRequest::reference).collect(),
                    urls,
                    group_name: "INT: Introbot Tech Team".to_string(),
                    mentioned_names: names,
                })
            })
        };

        let mut app = App::new_browsing(
            "vsnthdev",
            "INT: Introbot Tech Team",
            pull_requests(),
            idle_refresh(),
            sample_load_members(),
            send_fn,
        );

        // toggle PR #416 (row 0) and PR #14 (row 2) with Space.
        press(&mut app, KeyCode::Char(' '));
        press(&mut app, KeyCode::Down);
        press(&mut app, KeyCode::Down);
        press(&mut app, KeyCode::Char(' '));
        assert_eq!(app.selected_prs.len(), 2);
        assert!(
            app.input.value().is_empty(),
            "space must not type into query"
        );

        // press Enter -> loads WhatsApp tech group members.
        press(&mut app, KeyCode::Enter);
        wait_until_phase(&mut app, |phase| {
            matches!(phase, Phase::SelectingMembers(_))
        });

        // verify Vasanth & Mayur are pre-selected by default.
        let member_screen = render(&mut app, 120, 14);
        assert!(member_screen.contains("Vasanth"));
        assert!(member_screen.contains("Mayur"));
        assert!(member_screen.contains("2 selected"));

        // toggle Tanisheesh (row 2) as an additional mention using Space.
        press(&mut app, KeyCode::Down);
        press(&mut app, KeyCode::Down);
        press(&mut app, KeyCode::Char(' '));
        let updated_screen = render(&mut app, 120, 14);
        assert!(updated_screen.contains("3 selected"));

        // press Enter -> sends and returns to BrowsingPrs WITHOUT quitting!
        press(&mut app, KeyCode::Enter);
        wait_until_phase(&mut app, |phase| matches!(phase, Phase::BrowsingPrs));

        assert!(
            app.selected_prs.is_empty(),
            "PR selection clears after send"
        );
        assert_eq!(app.sent_batches.len(), 1);
        let log = recorded.lock().unwrap();
        assert_eq!(
            log[0].0,
            vec![
                "https://github.com/introbotai/cluster-admin/pull/416",
                "https://github.com/introbotai/zyntra/pull/14",
            ]
        );
        assert_eq!(log[0].1, vec!["Vasanth", "Mayur", "Tanisheesh"]);

        let after_send_screen = render(&mut app, 120, 12);
        assert!(after_send_screen.contains("sent 2 pull requests to INT: Introbot Tech Team"));

        // second Enter uses cached members immediately without re-loading.
        press(&mut app, KeyCode::Enter);
        assert!(matches!(app.phase, Phase::SelectingMembers(_)));

        // Esc from member picker goes back to PR list; Esc from PR list exits.
        assert!(matches!(press(&mut app, KeyCode::Esc), Action::Continue));
        assert!(matches!(app.phase, Phase::BrowsingPrs));
        assert!(matches!(
            press(&mut app, KeyCode::Esc),
            Action::Exit(BrowseOutcome::Done(batches)) if batches.len() == 1
        ));
    }

    #[test]
    fn clicking_rows_toggles_selection_in_pr_and_member_pickers() {
        let mut app = browsing_app(&pull_requests());
        render(&mut app, 120, 12);

        // left-click second PR row (`api-exhibitors` #30) to toggle it.
        let pr_click = MouseEvent {
            kind: MouseEventKind::Down(MouseButton::Left),
            column: app.table_data_area.x + 4,
            row: app.table_data_area.y + 1,
            modifiers: KeyModifiers::NONE,
        };
        app.handle_event(&Event::Mouse(pr_click));
        assert_eq!(app.selected_prs.len(), 1);
        assert!(app.selected_prs.contains(&(
            "introbotai".to_string(),
            "api-exhibitors".to_string(),
            30
        )));

        // advance to member picker and click row 0 (Vasanth) to untoggle it.
        press(&mut app, KeyCode::Enter);
        wait_until_phase(&mut app, |phase| {
            matches!(phase, Phase::SelectingMembers(_))
        });
        render(&mut app, 120, 14);

        let member_area = match &app.phase {
            Phase::SelectingMembers(picker) => picker.data_area,
            _ => panic!("expected member picker"),
        };
        let member_click = MouseEvent {
            kind: MouseEventKind::Down(MouseButton::Left),
            column: member_area.x + 4,
            row: member_area.y,
            modifiers: KeyModifiers::NONE,
        };
        app.handle_event(&Event::Mouse(member_click));

        let Phase::SelectingMembers(picker) = &app.phase else {
            panic!("expected member picker");
        };
        assert!(!picker.selected_members.contains(&0));
        assert!(picker.selected_members.contains(&1));
    }

    #[test]
    fn escape_cancels_during_loading_and_browsing() {
        let (_tx, rx) = mpsc::channel::<Result<LoadedPullRequests>>();
        let mut loading_app = browsing_app(&[]);
        loading_app.phase = Phase::LoadingPrs { receiver: rx };
        assert!(matches!(
            press(&mut loading_app, KeyCode::Esc),
            Action::Exit(BrowseOutcome::Done(batches)) if batches.is_empty()
        ));

        let mut app = browsing_app(&pull_requests());
        assert!(matches!(
            press(&mut app, KeyCode::Esc),
            Action::Exit(BrowseOutcome::Done(batches)) if batches.is_empty()
        ));
    }
}
