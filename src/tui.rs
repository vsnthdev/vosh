// full screen, fuzzy searchable pull request picker modeled after `zevl`.
//
// starts with a centered loader while fetching the logged-in user's open pull
// requests, then displays the searchable table. pressing `enter` or clicking a
// row sends that pull request's GitHub URL to the configured WhatsApp group
// (showing a centered loader while sending) and exits.

use std::cmp::Reverse;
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

use crate::pulls::PullRequest;

/// columns the table renders between adjacent columns.
const SPACING: usize = 2;
/// `SPACING` as the literal spaces joined between columns in a rendered row.
const SPACES: &str = "  ";
/// width reserved in front of every row for the selection marker.
const MARKER_WIDTH: usize = 2;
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
/// mauve used for the account scope in the search title.
const SCOPE: Color = Color::Rgb(203, 166, 247);
/// green used for pull request counts and successful notices.
const SUCCESS: Color = Color::Rgb(166, 227, 161);
/// yellow used for filtered counts, spinners, and the quit key.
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

/// initial load result containing the authenticated GitHub user and their open PRs.
pub struct LoadedPullRequests {
    pub login: String,
    pub pull_requests: Vec<PullRequest>,
}

/// confirmation returned after sending a selected pull request link to WhatsApp.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SentPullRequest {
    pub url: String,
    pub group_name: String,
}

/// final outcome of the `vosh send` TUI session.
#[derive(Debug)]
pub enum BrowseOutcome {
    Sent(SentPullRequest),
    Cancelled,
    Failed(anyhow::Error),
}

/// loads the logged-in user and their open pull requests on startup.
pub type LoadFn = Arc<dyn Fn() -> Result<LoadedPullRequests> + Send + Sync>;

/// re-fetches the logged-in user's open pull requests when pressing `R`.
pub type RefreshFn = Arc<dyn Fn(&str) -> Result<Vec<PullRequest>> + Send + Sync>;

/// sends the selected pull request link to WhatsApp.
pub type SendFn = Arc<dyn Fn(&PullRequest) -> Result<SentPullRequest> + Send + Sync>;

/// runs the full-screen pull request picker with a centered startup loader and
/// click/enter-to-send WhatsApp delivery.
pub fn run_send_picker(
    target_group_label: &str,
    load: LoadFn,
    refresh: RefreshFn,
    send: SendFn,
) -> Result<BrowseOutcome> {
    let mut app = App::new_loading(target_group_label, load, refresh, send);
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

/// a transient message shown at the end of the help line.
#[derive(Debug, PartialEq, Eq)]
enum Notice {
    /// the last refresh failed.
    Error(String),
}

enum Phase {
    Loading {
        receiver: Receiver<Result<LoadedPullRequests>>,
    },
    Browsing,
    Sending {
        reference: String,
        receiver: Receiver<Result<SentPullRequest>>,
    },
}

struct App {
    phase: Phase,
    target_group_label: String,
    login: String,
    scope: String,
    pull_requests: Vec<PullRequest>,
    input: Input,
    matcher: Matcher,
    /// indices into `pull_requests` matching the current query, best first.
    matched: Vec<usize>,
    state: TableState,
    /// rows the table could show during the last draw, used for paging.
    viewport: usize,
    /// screen rectangle occupied by visible table data rows (excluding the header).
    table_data_area: Rect,
    /// display columns of the table hidden on the left by horizontal panning.
    offset: usize,
    /// the largest `offset` that still reveals content, from the last draw.
    max_offset: usize,
    number_width: usize,
    repository_width: usize,
    author_width: usize,
    title_width: usize,
    updated_width: usize,
    /// repeats the pull request fetch when the user presses `R`.
    fetch: RefreshFn,
    /// sends the selected pull request link to WhatsApp.
    send: SendFn,
    /// the in-flight re-fetch, until its result lands.
    refresh: Option<Receiver<Result<Vec<PullRequest>>>>,
    /// frame counter for the centered loader and refresh spinner.
    spinner: usize,
    /// a transient message about the last refresh, shown in the help line.
    notice: Option<Notice>,
}

impl App {
    fn new_loading(
        target_group_label: &str,
        load: LoadFn,
        refresh: RefreshFn,
        send: SendFn,
    ) -> Self {
        let (sender, receiver) = mpsc::channel();
        thread::spawn(move || {
            let _ = sender.send(load());
        });

        Self {
            phase: Phase::Loading { receiver },
            target_group_label: target_group_label.to_string(),
            login: String::new(),
            scope: String::new(),
            pull_requests: Vec::new(),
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
            fetch: refresh,
            send,
            refresh: None,
            spinner: 0,
            notice: None,
        }
    }

    #[cfg(test)]
    fn new_browsing(
        login: &str,
        target_group_label: &str,
        pull_requests: Vec<PullRequest>,
        refresh: RefreshFn,
        send: SendFn,
    ) -> Self {
        let matched = (0..pull_requests.len()).collect::<Vec<_>>();
        let selected = (!matched.is_empty()).then_some(0);

        let mut app = Self {
            phase: Phase::Browsing,
            target_group_label: target_group_label.to_string(),
            login: login.to_string(),
            scope: format!("@{login}"),
            pull_requests,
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
            fetch: refresh,
            send,
            refresh: None,
            spinner: 0,
            notice: None,
        };
        app.compute_widths();
        app
    }

    /// sizes the fixed columns to their content, never narrower than their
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
        !matches!(self.phase, Phase::Browsing) || self.refresh.is_some()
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
            Phase::Loading { receiver } => match receiver.try_recv() {
                Ok(Ok(loaded)) => {
                    self.login = loaded.login.clone();
                    self.scope = format!("@{}", loaded.login);
                    self.pull_requests = loaded.pull_requests;
                    self.compute_widths();
                    self.requery();
                    self.phase = Phase::Browsing;
                    Action::Continue
                }
                Ok(Err(error)) => Action::Exit(BrowseOutcome::Failed(error)),
                Err(TryRecvError::Disconnected) => Action::Exit(BrowseOutcome::Failed(
                    anyhow::anyhow!("failed to load your open pull requests"),
                )),
                Err(TryRecvError::Empty) => Action::Continue,
            },
            Phase::Browsing => {
                self.check_refresh();
                Action::Continue
            }
            Phase::Sending { receiver, .. } => match receiver.try_recv() {
                Ok(Ok(sent)) => Action::Exit(BrowseOutcome::Sent(sent)),
                Ok(Err(error)) => Action::Exit(BrowseOutcome::Failed(error)),
                Err(TryRecvError::Disconnected) => Action::Exit(BrowseOutcome::Failed(
                    anyhow::anyhow!("failed to send pull request to WhatsApp"),
                )),
                Err(TryRecvError::Empty) => Action::Continue,
            },
        }
    }

    fn handle_event(&mut self, event: &Event) -> Action {
        match &self.phase {
            Phase::Loading { .. } | Phase::Sending { .. } => {
                if let Event::Key(key) = event
                    && matches!(key.kind, KeyEventKind::Press | KeyEventKind::Repeat)
                    && (key.code == KeyCode::Esc
                        || (key.code == KeyCode::Char('c')
                            && key.modifiers.contains(KeyModifiers::CONTROL)))
                {
                    return Action::Exit(BrowseOutcome::Cancelled);
                }
                Action::Continue
            }
            Phase::Browsing => self.handle_browsing_event(event),
        }
    }

    fn handle_browsing_event(&mut self, event: &Event) -> Action {
        match event {
            Event::Mouse(mouse) => {
                self.handle_mouse(*mouse);
                Action::Continue
            }
            Event::Key(key) => {
                if !matches!(key.kind, KeyEventKind::Press | KeyEventKind::Repeat) {
                    return Action::Continue;
                }

                match key.code {
                    KeyCode::Esc => Action::Exit(BrowseOutcome::Cancelled),
                    KeyCode::Char('c') if key.modifiers.contains(KeyModifiers::CONTROL) => {
                        Action::Exit(BrowseOutcome::Cancelled)
                    }
                    KeyCode::Enter => {
                        self.start_send_selected();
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

    fn handle_mouse(&mut self, mouse: MouseEvent) {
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
                    self.start_send_selected();
                }
            }
            _ => {}
        }
    }

    /// the index into `pull_requests` of the highlighted row, if any.
    fn selected_index(&self) -> Option<usize> {
        self.state
            .selected()
            .and_then(|position| self.matched.get(position))
            .copied()
    }

    /// moves the highlight by `delta` rows, wrapping around the ends so the
    /// arrows cycle the list like a loop.
    fn step(&mut self, delta: isize) {
        if self.matched.is_empty() {
            return;
        }

        let length = self.matched.len() as isize;
        let current = self.state.selected().unwrap_or(0) as isize;
        let next = (current + delta).rem_euclid(length);
        self.state.select(Some(next as usize));
    }

    /// moves the highlight by `delta` rows without wrapping around, for paging.
    fn page(&mut self, delta: isize) {
        if self.matched.is_empty() {
            return;
        }

        let last = (self.matched.len() - 1) as isize;
        let current = self.state.selected().unwrap_or(0) as isize;
        let next = (current + delta).clamp(0, last) as usize;
        self.state.select(Some(next));
    }

    /// scrolls the whole table `delta` display columns sideways, clamped to
    /// the widest row on screen.
    fn pan(&mut self, delta: isize) {
        let next = (self.offset as isize + delta).clamp(0, self.max_offset as isize);
        self.offset = next as usize;
    }

    /// starts sending the highlighted pull request link to WhatsApp on a
    /// background thread and switches to the centered sending loader.
    fn start_send_selected(&mut self) {
        let Some(index) = self.selected_index() else {
            return;
        };

        let pull_request = self.pull_requests[index].clone();
        let reference = pull_request.reference();
        let (sender, receiver) = mpsc::channel();
        let send = Arc::clone(&self.send);
        thread::spawn(move || {
            let _ = sender.send(send(&pull_request));
        });

        self.spinner = 0;
        self.phase = Phase::Sending {
            reference,
            receiver,
        };
    }

    /// re-fetches the open pull requests on a background thread so browsing
    /// stays responsive while GitHub is queried.
    fn start_refresh(&mut self) {
        if self.refresh.is_some() {
            return;
        }

        let (sender, receiver) = mpsc::channel();
        let fetch = Arc::clone(&self.fetch);
        let login = self.login.clone();
        thread::spawn(move || {
            // a closed channel just means the browser already exited.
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

    /// swaps in freshly fetched pull requests, keeping the highlighted one
    /// selected when it is still open.
    fn apply_refresh(&mut self, pull_requests: Vec<PullRequest>) {
        let previous = self.highlighted_marker();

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

    /// `(number, repository)` of the highlighted pull request, used to find it
    /// again after a refresh.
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

        // the sort is stable, so equal scores keep the fetched recency order.
        scored.sort_by_key(|(_, score)| Reverse(*score));

        self.matched = scored.into_iter().map(|(index, _)| index).collect();
        self.state.select((!self.matched.is_empty()).then_some(0));
        self.offset = 0;
    }

    fn draw(&mut self, frame: &mut Frame) {
        match &self.phase {
            Phase::Loading { .. } => {
                self.draw_centered_loader(
                    frame,
                    "Loading your open pull requests…",
                    "fetching open pull requests from GitHub",
                );
            }
            Phase::Sending { reference, .. } => {
                let heading = format!("Sending to {}…", self.target_group_label);
                let subtitle = reference.clone();
                self.draw_centered_loader(frame, &heading, &subtitle);
            }
            Phase::Browsing => {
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
        }
    }

    fn draw_centered_loader(&self, frame: &mut Frame, headline: &str, subtitle: &str) {
        let [body_area, help_area] =
            Layout::vertical([Constraint::Fill(1), Constraint::Length(1)]).areas(frame.area());

        let spinner = SPINNER[self.spinner % SPINNER.len()];
        let headline_width = UnicodeWidthStr::width(headline) + 2;
        let subtitle_width = UnicodeWidthStr::width(subtitle);
        let desired_width = (headline_width.max(subtitle_width) + 6).clamp(32, 72) as u16;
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
            Span::styled(" cancel", Style::new().fg(MUTED)),
        ]);
        frame.render_widget(Paragraph::new(help), help_area);
    }

    fn draw_search(&mut self, frame: &mut Frame, area: Rect) {
        let title = Line::from(vec![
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
        ]);
        let block = Block::bordered()
            .border_style(Style::new().fg(ACCENT))
            .title(title);
        let inner = block.inner(area);
        frame.render_widget(block, area);

        if inner.width == 0 {
            return;
        }

        let width = inner.width.saturating_sub(1) as usize;
        let scroll = self.input.visual_scroll(width);

        let line = if self.input.value().is_empty() {
            Line::from("type to filter").fg(MUTED)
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

        // the whole table pans: the viewport slides across the widest row and
        // content is only ever cut at the terminal edges, never ellipsized.
        self.max_offset = self.fixed_width().saturating_sub(budget);
        self.offset = self.offset.min(self.max_offset);

        let header = Row::new([Cell::from(slice(&self.table_header(), self.offset, budget))])
            .style(Style::new().fg(ACCENT).add_modifier(Modifier::BOLD));

        let rows = self
            .matched
            .iter()
            .map(|index| {
                Row::new([Cell::from(slice(
                    &self.row_line(*index),
                    self.offset,
                    budget,
                ))])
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
        if let Some(Notice::Error(message)) = &self.notice {
            spans.push(Span::styled(
                message.clone(),
                Style::new().fg(ERROR).add_modifier(Modifier::BOLD),
            ));
            spans.push(Span::styled(" · ", Style::new().fg(MUTED)));
        }

        let key = Style::new().fg(ACCENT).add_modifier(Modifier::BOLD);
        let hint = Style::new().fg(MUTED);

        spans.extend([
            Span::styled("↑/↓", key),
            Span::styled(" move · ", hint),
            Span::styled("pgup/pgdn", key),
            Span::styled(" jump · ", hint),
        ]);
        if self.max_offset > 0 {
            spans.push(Span::styled("shift+←/→", key));
            spans.push(Span::styled(" pan · ", hint));
        }
        spans.extend([
            Span::styled("R", key),
            Span::styled(" refresh · ", hint),
            Span::styled("enter/click", key),
            Span::styled(" send · ", hint),
            Span::styled("esc", Style::new().fg(WARNING).add_modifier(Modifier::BOLD)),
            Span::styled(" quit", hint),
        ]);
        frame.render_widget(Paragraph::new(Line::from(spans)), area);
    }

    /// the table block title, with a spinner while refreshing and arrows that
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

    /// the header row, aligned with the data columns and pannable with them.
    fn table_header(&self) -> String {
        format!(
            "{:>number$}{SPACES}{}{SPACES}{}{SPACES}{}{SPACES}{}",
            "#",
            pad("REPOSITORY", self.repository_width),
            pad("AUTHOR", self.author_width),
            pad("TITLE", self.title_width),
            pad("UPDATED", "UPDATED".len() + TRAILING_PADDING),
            number = self.number_width,
        )
    }

    /// the full, unpanned row for `index`: fixed width columns joined by
    /// `SPACES`, with the updated date and time last.
    fn row_line(&self, index: usize) -> String {
        let pull_request = &self.pull_requests[index];
        format!(
            "{:>number$}{SPACES}{}{SPACES}{}{SPACES}{}{SPACES}{}",
            pull_request.number,
            pad(&pull_request.repository, self.repository_width),
            pad(&pull_request.author, self.author_width),
            pad(&pull_request.title, self.title_width),
            pad(&pull_request.updated, self.updated_width + TRAILING_PADDING),
            number = self.number_width,
        )
    }

    /// total width of every column, including the spacing between them and
    /// the blank padding after the last column.
    fn fixed_width(&self) -> usize {
        self.number_width
            + self.repository_width
            + self.author_width
            + self.title_width
            + self.updated_width
            + TRAILING_PADDING
            + SPACING * 4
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
///
/// graphemes are never split, so wide characters and emoji stay intact; a
/// grapheme straddling the left edge slides into view whole.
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

    fn idle_refresh() -> RefreshFn {
        Arc::new(|_| Ok(Vec::new()))
    }

    fn silent_send() -> SendFn {
        Arc::new(|pr| {
            Ok(SentPullRequest {
                url: pr.url(),
                group_name: "INT: Introbot Tech Team".to_string(),
            })
        })
    }

    fn browsing_app(pull_requests: &[PullRequest]) -> App {
        App::new_browsing(
            "vsnthdev",
            "INT: Introbot Tech Team",
            pull_requests.to_vec(),
            idle_refresh(),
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

    #[test]
    fn renders_centered_loader_while_fetching_pull_requests() {
        let (_tx, rx) = mpsc::channel::<Result<LoadedPullRequests>>();
        let mut app = browsing_app(&[]);
        app.phase = Phase::Loading { receiver: rx };

        let mut terminal = Terminal::new(TestBackend::new(80, 20)).expect("terminal");
        terminal.draw(|frame| app.draw(frame)).expect("draw");
        let buffer = terminal.backend().buffer();

        // verify the loader text lands vertically near the center of the 20-row screen.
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
        app.phase = Phase::Loading { receiver: rx };

        tx.send(Ok(LoadedPullRequests {
            login: "vsnthdev".to_string(),
            pull_requests: pull_requests(),
        }))
        .unwrap();

        assert!(matches!(app.poll_background(), Action::Continue));
        assert!(matches!(app.phase, Phase::Browsing));
        assert_eq!(app.scope, "@vsnthdev");
        assert_eq!(app.pull_requests.len(), 3);
        assert_eq!(app.state.selected(), Some(0));
    }

    #[test]
    fn renders_zevl_style_columns_and_vosh_brand() {
        let pull_requests = pull_requests();
        let mut app = browsing_app(&pull_requests);
        let content = render(&mut app, 120, 12);

        assert!(content.contains("vosh"));
        assert!(content.contains("@vsnthdev"));
        assert!(content.contains("▶"));
        assert!(content.contains("enter/click send"));

        let mut position = 0;
        for header in ["#", "REPOSITORY", "AUTHOR", "TITLE", "UPDATED"] {
            let found = content[position..]
                .find(header)
                .unwrap_or_else(|| panic!("missing {header} header after {position}: {content}"));
            position += found + header.len();
        }
    }

    #[test]
    fn enter_sends_selected_pull_request_and_exits() {
        let pull_requests = pull_requests();
        let sent_urls = Arc::new(Mutex::new(Vec::new()));
        let send_fn: SendFn = {
            let sent_urls = Arc::clone(&sent_urls);
            Arc::new(move |pr| {
                sent_urls.lock().unwrap().push(pr.url());
                Ok(SentPullRequest {
                    url: pr.url(),
                    group_name: "INT: Introbot Tech Team".to_string(),
                })
            })
        };

        let mut app = App::new_browsing(
            "vsnthdev",
            "INT: Introbot Tech Team",
            pull_requests,
            idle_refresh(),
            send_fn,
        );
        app.input = "webhook".into();
        app.requery();

        assert!(matches!(press(&mut app, KeyCode::Enter), Action::Continue));
        assert!(matches!(app.phase, Phase::Sending { .. }));

        let sending_screen = render(&mut app, 80, 20);
        assert!(sending_screen.contains("Sending to INT: Introbot Tech Team"));
        assert!(sending_screen.contains("introbotai/zyntra#14"));

        let mut outcome = None;
        for _ in 0..400 {
            if let Action::Exit(exit) = app.poll_background() {
                outcome = Some(exit);
                break;
            }
            thread::sleep(Duration::from_millis(5));
        }

        match outcome.expect("send should complete") {
            BrowseOutcome::Sent(sent) => {
                assert_eq!(sent.url, "https://github.com/introbotai/zyntra/pull/14");
                assert_eq!(sent.group_name, "INT: Introbot Tech Team");
            }
            _ => panic!("expected Sent outcome"),
        }
        assert_eq!(
            sent_urls.lock().unwrap().as_slice(),
            ["https://github.com/introbotai/zyntra/pull/14"]
        );
    }

    #[test]
    fn clicking_a_pull_request_row_selects_and_sends_it() {
        let pull_requests = pull_requests();
        let sent_urls = Arc::new(Mutex::new(Vec::new()));
        let send_fn: SendFn = {
            let sent_urls = Arc::clone(&sent_urls);
            Arc::new(move |pr| {
                sent_urls.lock().unwrap().push(pr.url());
                Ok(SentPullRequest {
                    url: pr.url(),
                    group_name: "INT: Introbot Tech Team".to_string(),
                })
            })
        };

        let mut app = App::new_browsing(
            "vsnthdev",
            "INT: Introbot Tech Team",
            pull_requests,
            idle_refresh(),
            send_fn,
        );
        render(&mut app, 120, 12);

        // click the second data row (`api-exhibitors` #30).
        let click = MouseEvent {
            kind: MouseEventKind::Down(MouseButton::Left),
            column: app.table_data_area.x + 4,
            row: app.table_data_area.y + 1,
            modifiers: KeyModifiers::NONE,
        };
        assert!(matches!(
            app.handle_event(&Event::Mouse(click)),
            Action::Continue
        ));
        assert!(matches!(app.phase, Phase::Sending { .. }));

        for _ in 0..400 {
            if let Action::Exit(BrowseOutcome::Sent(sent)) = app.poll_background() {
                assert_eq!(
                    sent.url,
                    "https://github.com/introbotai/api-exhibitors/pull/30"
                );
                assert_eq!(
                    sent_urls.lock().unwrap().as_slice(),
                    ["https://github.com/introbotai/api-exhibitors/pull/30"]
                );
                return;
            }
            thread::sleep(Duration::from_millis(5));
        }
        panic!("mouse click send did not complete");
    }

    #[test]
    fn escape_cancels_during_loading_and_browsing() {
        let (_tx, rx) = mpsc::channel::<Result<LoadedPullRequests>>();
        let mut loading_app = browsing_app(&[]);
        loading_app.phase = Phase::Loading { receiver: rx };
        assert!(matches!(
            press(&mut loading_app, KeyCode::Esc),
            Action::Exit(BrowseOutcome::Cancelled)
        ));

        let mut app = browsing_app(&pull_requests());
        assert!(matches!(
            press(&mut app, KeyCode::Esc),
            Action::Exit(BrowseOutcome::Cancelled)
        ));
    }
}
