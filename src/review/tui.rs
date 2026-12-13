// full-screen Ratatui TUI for `vosh review`.
//
// starts with a centered loader while fetching messages from the WhatsApp tech
// group, then renders 3 togglable lists ("To be reviewed" by default,
// "Approved", and "Changes requested") with live updates, fuzzy search,
// horizontal panning, on-demand older history loading (`R`), and an `enter`
// action menu to:
//   1. Mark as approved (replies "Cleared for merging ✅" in the background)
//   2. Mark as changes requested (replies with the standardized text in the background)
//   3. Reply with message (type an arbitrary follow-up reply sent in the background)
//   4. Open PR in browser

use std::cmp::Reverse;
use std::collections::HashMap;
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
    Block, Cell, Clear, HighlightSpacing, Paragraph, Row, Scrollbar, ScrollbarOrientation,
    ScrollbarState, Table, TableState,
};
use ratatui::{DefaultTerminal, Frame};
use tui_input::Input;
use tui_input::backend::crossterm::EventHandler;
use unicode_segmentation::UnicodeSegmentation;
use unicode_width::UnicodeWidthStr;

use super::{
    APPROVED_REPLY, CHANGES_REQUESTED_REPLY, RefreshOutcome, ReviewData, ReviewPost, ReviewStatus,
};

const SPACING: usize = 2;
const SPACES: &str = "  ";
const MARKER_WIDTH: usize = 2;
const MIN_BUDGET: usize = 10;
const PAN_STEP: usize = 8;
const SPINNER: [char; 10] = ['⠋', '⠙', '⠹', '⠸', '⠼', '⠴', '⠦', '⠧', '⠇', '⠏'];
const REFRESH_TICK: Duration = Duration::from_millis(120);
const TRAILING_PADDING: usize = 2;

const ACCENT: Color = Color::Rgb(137, 180, 250);
const SCOPE: Color = Color::Rgb(203, 166, 247);
const SUCCESS: Color = Color::Rgb(166, 227, 161);
const WARNING: Color = Color::Rgb(249, 226, 175);
const ERROR: Color = Color::Rgb(243, 139, 168);
const MUTED: Color = Color::Rgb(147, 153, 178);
const SELECTION_BG: Color = Color::Rgb(45, 74, 110);
const SELECTION_FG: Color = Color::Rgb(205, 214, 244);

pub type LoadReviewFn = Arc<dyn Fn() -> Result<ReviewData> + Send + Sync>;
pub type RefreshReviewFn = Arc<dyn Fn() -> Result<RefreshOutcome> + Send + Sync>;
pub type ReplyFn = Arc<dyn Fn(&ReviewPost, &str) -> Result<()> + Send + Sync>;
pub type OpenFn = Arc<dyn Fn(&str) -> Result<()>>;

/// identity of a pull request: `(owner, repository slug, number)`.
type PostKey = (String, String, u64);

#[derive(Debug)]
pub enum ReviewOutcome {
    Done(Vec<String>),
    Failed(anyhow::Error),
}

pub fn run_review_tui(
    target_group_label: &str,
    load: LoadReviewFn,
    refresh: RefreshReviewFn,
    live_updates: Receiver<ReviewData>,
    reply: ReplyFn,
    open: OpenFn,
) -> Result<ReviewOutcome> {
    let mut app = App::new_loading(target_group_label, load, refresh, live_updates, reply, open);
    ratatui::run(|terminal| {
        let _mouse = MouseCaptureGuard::enable()?;
        app.run(terminal)
    })
    .context("failed to run the PR review browser")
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

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum PrActionOption {
    MarkApproved,
    MarkChangesRequested,
    ReplyWithMessage,
    OpenInBrowser,
}

impl PrActionOption {
    const ALL: [Self; 4] = [
        Self::MarkApproved,
        Self::MarkChangesRequested,
        Self::ReplyWithMessage,
        Self::OpenInBrowser,
    ];
}

struct ActionMenuState {
    post: ReviewPost,
    selected: usize,
    option_rects: [Rect; 4],
}

impl ActionMenuState {
    fn new(post: ReviewPost) -> Self {
        Self {
            post,
            selected: 0,
            option_rects: [Rect::default(); 4],
        }
    }

    fn step(&mut self, delta: isize) {
        let len = PrActionOption::ALL.len() as isize;
        let next = (self.selected as isize + delta).rem_euclid(len);
        self.selected = next as usize;
    }

    fn chosen(&self) -> PrActionOption {
        PrActionOption::ALL[self.selected]
    }
}

struct ReplyComposerState {
    post: ReviewPost,
    input: Input,
    error: Option<&'static str>,
}

impl ReplyComposerState {
    fn new(post: ReviewPost) -> Self {
        Self {
            post,
            input: Input::default(),
            error: None,
        }
    }
}

enum Action {
    Continue,
    /// Normal quit (`Esc`): waits briefly for any in-flight background replies to finish.
    ExitGraceful(ReviewOutcome),
    /// Immediate quit (`Ctrl+C` or fatal startup error).
    ExitImmediate(ReviewOutcome),
}

#[derive(Debug, PartialEq, Eq)]
enum Notice {
    Info(String),
    Error(String),
}

struct InFlightReply {
    key: PostKey,
    reference: String,
    target_status: Option<ReviewStatus>,
    success_notice: String,
    receiver: Receiver<Result<()>>,
}

enum Phase {
    Loading {
        receiver: Receiver<Result<ReviewData>>,
    },
    Browsing,
}

struct App {
    phase: Phase,
    group_name: String,
    /// latest authoritative posts received from WhatsApp.
    base_posts: Vec<ReviewPost>,
    /// `base_posts` with any in-flight optimistic reply decisions overlaid.
    posts: Vec<ReviewPost>,
    /// optimistic statuses for replies currently being sent in the background,
    /// keyed by pull request identity so merged duplicates stay consistent.
    pending_replies: HashMap<PostKey, ReviewStatus>,
    in_flight_replies: Vec<InFlightReply>,
    active_tab: ReviewStatus,
    tab_rects: [(ReviewStatus, Rect); 3],
    action_menu: Option<ActionMenuState>,
    reply_composer: Option<ReplyComposerState>,
    input: Input,
    matcher: Matcher,
    /// indices into `posts` belonging to `active_tab` and matching `input`.
    matched: Vec<usize>,
    state: TableState,
    viewport: usize,
    table_data_area: Rect,
    offset: usize,
    max_offset: usize,
    number_width: usize,
    repository_width: usize,
    sender_width: usize,
    title_width: usize,
    files_width: usize,
    refresh: RefreshReviewFn,
    live_updates: Receiver<ReviewData>,
    reply: ReplyFn,
    open: OpenFn,
    refresh_in_flight: Option<Receiver<Result<RefreshOutcome>>>,
    spinner: usize,
    notice: Option<Notice>,
    opened: Vec<String>,
}

impl App {
    fn new_loading(
        target_group_label: &str,
        load: LoadReviewFn,
        refresh: RefreshReviewFn,
        live_updates: Receiver<ReviewData>,
        reply: ReplyFn,
        open: OpenFn,
    ) -> Self {
        let (sender, receiver) = mpsc::channel();
        thread::spawn(move || {
            let _ = sender.send(load());
        });

        Self {
            phase: Phase::Loading { receiver },
            group_name: target_group_label.to_string(),
            base_posts: Vec::new(),
            posts: Vec::new(),
            pending_replies: HashMap::new(),
            in_flight_replies: Vec::new(),
            active_tab: ReviewStatus::ToBeReviewed,
            tab_rects: [
                (ReviewStatus::ToBeReviewed, Rect::default()),
                (ReviewStatus::Approved, Rect::default()),
                (ReviewStatus::ChangesRequested, Rect::default()),
            ],
            action_menu: None,
            reply_composer: None,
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
            sender_width: "SENT BY".len(),
            title_width: "TITLE".len(),
            files_width: "FILES".len(),
            refresh,
            live_updates,
            reply,
            open,
            refresh_in_flight: None,
            spinner: 0,
            notice: None,
            opened: Vec::new(),
        }
    }

    #[cfg(test)]
    fn new_browsing(
        group_name: &str,
        posts: Vec<ReviewPost>,
        refresh: RefreshReviewFn,
        live_updates: Receiver<ReviewData>,
        reply: ReplyFn,
        open: OpenFn,
    ) -> Self {
        let mut app = Self {
            phase: Phase::Browsing,
            group_name: group_name.to_string(),
            base_posts: posts.clone(),
            posts,
            pending_replies: HashMap::new(),
            in_flight_replies: Vec::new(),
            active_tab: ReviewStatus::ToBeReviewed,
            tab_rects: [
                (ReviewStatus::ToBeReviewed, Rect::default()),
                (ReviewStatus::Approved, Rect::default()),
                (ReviewStatus::ChangesRequested, Rect::default()),
            ],
            action_menu: None,
            reply_composer: None,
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
            sender_width: "SENT BY".len(),
            title_width: "TITLE".len(),
            files_width: "FILES".len(),
            refresh,
            live_updates,
            reply,
            open,
            refresh_in_flight: None,
            spinner: 0,
            notice: None,
            opened: Vec::new(),
        };
        app.compute_widths();
        app.requery();
        app
    }

    fn count_for_tab(&self, tab: ReviewStatus) -> usize {
        self.posts.iter().filter(|post| post.status == tab).count()
    }

    fn compute_widths(&mut self) {
        self.number_width = self
            .posts
            .iter()
            .map(|post| post.number.to_string().len())
            .max()
            .unwrap_or(1);
        self.repository_width = self
            .posts
            .iter()
            .map(|post| UnicodeWidthStr::width(post.repository.as_str()))
            .max()
            .unwrap_or(0)
            .max("REPOSITORY".len());
        self.sender_width = self
            .posts
            .iter()
            .map(|post| UnicodeWidthStr::width(post.sender.as_str()))
            .max()
            .unwrap_or(0)
            .max("SENT BY".len());
        self.title_width = self
            .posts
            .iter()
            .map(|post| UnicodeWidthStr::width(post.display_title()))
            .max()
            .unwrap_or(0)
            .max("TITLE".len());
        self.files_width = self
            .posts
            .iter()
            .map(|post| {
                post.changed_files
                    .map(|files| files.to_string().len())
                    .unwrap_or(1)
            })
            .max()
            .unwrap_or(1)
            .max("FILES".len());
    }

    fn run(&mut self, terminal: &mut DefaultTerminal) -> io::Result<ReviewOutcome> {
        loop {
            match self.poll_background() {
                Action::Continue => {}
                Action::ExitImmediate(outcome) => return Ok(outcome),
                Action::ExitGraceful(outcome) => {
                    self.flush_in_flight_replies(terminal)?;
                    return Ok(outcome);
                }
            }

            terminal.draw(|frame| self.draw(frame))?;

            let event = if event::poll(REFRESH_TICK)? {
                event::read()?
            } else {
                if matches!(self.phase, Phase::Loading { .. })
                    || self.refresh_in_flight.is_some()
                    || !self.in_flight_replies.is_empty()
                {
                    self.spinner = self.spinner.wrapping_add(1);
                }
                continue;
            };

            match self.handle_event(&event) {
                Action::Continue => {}
                Action::ExitImmediate(outcome) => return Ok(outcome),
                Action::ExitGraceful(outcome) => {
                    self.flush_in_flight_replies(terminal)?;
                    return Ok(outcome);
                }
            }
        }
    }

    /// waits briefly for queued background WhatsApp replies to finish when the
    /// user exits with `Esc`, while still allowing `Ctrl+C` to abort immediately.
    fn flush_in_flight_replies(&mut self, terminal: &mut DefaultTerminal) -> io::Result<()> {
        while !self.in_flight_replies.is_empty() {
            let count = self.in_flight_replies.len();
            let suffix = if count == 1 { "reply" } else { "replies" };
            self.notice = Some(Notice::Info(format!(
                "finishing {count} pending {suffix} before exit…"
            )));
            terminal.draw(|frame| self.draw(frame))?;

            if event::poll(REFRESH_TICK)? {
                let ev = event::read()?;
                if let Event::Key(key) = ev
                    && matches!(key.kind, KeyEventKind::Press | KeyEventKind::Repeat)
                    && key.code == KeyCode::Char('c')
                    && key.modifiers.contains(KeyModifiers::CONTROL)
                {
                    break;
                }
            } else {
                self.spinner = self.spinner.wrapping_add(1);
            }

            self.check_in_flight_replies();
            self.drain_live_updates();
        }
        Ok(())
    }

    fn drain_live_updates(&mut self) {
        let mut latest = None;
        while let Ok(data) = self.live_updates.try_recv() {
            latest = Some(data);
        }
        if let Some(data) = latest {
            self.apply_data(data);
        }
    }

    fn poll_background(&mut self) -> Action {
        match &self.phase {
            Phase::Loading { receiver } => match receiver.try_recv() {
                Ok(Ok(data)) => {
                    self.group_name = data.group_name;
                    self.base_posts = data.posts;
                    self.rebuild_effective_posts();
                    self.phase = Phase::Browsing;
                    Action::Continue
                }
                Ok(Err(error)) => Action::ExitImmediate(ReviewOutcome::Failed(error)),
                Err(TryRecvError::Disconnected) => Action::ExitImmediate(ReviewOutcome::Failed(
                    anyhow::anyhow!("failed to load messages from WhatsApp"),
                )),
                Err(TryRecvError::Empty) => Action::Continue,
            },
            Phase::Browsing => {
                self.drain_live_updates();
                self.check_refresh();
                self.check_in_flight_replies();
                Action::Continue
            }
        }
    }

    fn check_in_flight_replies(&mut self) {
        if self.in_flight_replies.is_empty() {
            return;
        }

        let mut still_running = Vec::with_capacity(self.in_flight_replies.len());
        let mut changed = false;

        for reply in self.in_flight_replies.drain(..) {
            match reply.receiver.try_recv() {
                Ok(Ok(())) => {
                    // keep any optimistic status in `pending_replies` until an
                    // authoritative WhatsApp snapshot arrives with the updated
                    // status, preventing a split-second flicker back to the old tab.
                    self.notice = Some(Notice::Info(reply.success_notice));
                    changed = true;
                }
                Ok(Err(error)) => {
                    if let Some(expected) = reply.target_status
                        && self.pending_replies.get(&reply.key) == Some(&expected)
                    {
                        self.pending_replies.remove(&reply.key);
                    }
                    self.notice = Some(Notice::Error(format!(
                        "reply failed for {}: {error:#}",
                        reply.reference
                    )));
                    changed = true;
                }
                Err(TryRecvError::Disconnected) => {
                    if let Some(expected) = reply.target_status
                        && self.pending_replies.get(&reply.key) == Some(&expected)
                    {
                        self.pending_replies.remove(&reply.key);
                    }
                    self.notice = Some(Notice::Error(format!(
                        "reply failed for {}",
                        reply.reference
                    )));
                    changed = true;
                }
                Err(TryRecvError::Empty) => {
                    still_running.push(reply);
                }
            }
        }

        self.in_flight_replies = still_running;
        if changed {
            self.drain_live_updates();
            self.rebuild_effective_posts();
        }
    }

    fn apply_data(&mut self, data: ReviewData) {
        self.group_name = data.group_name;
        self.base_posts = data.posts;
        // retire optimistic status overrides once the authoritative WhatsApp
        // snapshot reflects the expected status (or the post is no longer present
        // and no reply is still in flight for it).
        self.pending_replies.retain(|key, expected_status| {
            match self.base_posts.iter().find(|post| post.key() == *key) {
                Some(post) => post.status != *expected_status,
                None => self.in_flight_replies.iter().any(|reply| reply.key == *key),
            }
        });
        self.rebuild_effective_posts();
    }

    fn rebuild_effective_posts(&mut self) {
        let previous_key = self.highlighted_key();
        let previous_pos = self.state.selected();

        self.posts = self
            .base_posts
            .iter()
            .cloned()
            .map(|mut post| {
                if let Some(&pending_status) = self.pending_replies.get(&post.key()) {
                    post.status = pending_status;
                    match pending_status {
                        ReviewStatus::Approved => post.has_approved_reply = true,
                        ReviewStatus::ChangesRequested => post.has_changes_requested_reply = true,
                        ReviewStatus::ToBeReviewed => {}
                    }
                }
                post
            })
            .collect();

        self.compute_widths();
        self.requery();

        if let Some(key) = previous_key
            && let Some(position) = self
                .matched
                .iter()
                .position(|index| self.posts[*index].key() == key)
        {
            self.state.select(Some(position));
        } else if let Some(pos) = previous_pos
            && !self.matched.is_empty()
        {
            self.state.select(Some(pos.min(self.matched.len() - 1)));
        }
    }

    fn handle_event(&mut self, event: &Event) -> Action {
        match &self.phase {
            Phase::Loading { .. } => {
                if let Event::Key(key) = event
                    && matches!(key.kind, KeyEventKind::Press | KeyEventKind::Repeat)
                    && (key.code == KeyCode::Esc
                        || (key.code == KeyCode::Char('c')
                            && key.modifiers.contains(KeyModifiers::CONTROL)))
                {
                    return Action::ExitImmediate(ReviewOutcome::Done(self.opened.clone()));
                }
                Action::Continue
            }
            Phase::Browsing => {
                if self.reply_composer.is_some() {
                    self.handle_reply_composer_event(event)
                } else if self.action_menu.is_some() {
                    self.handle_action_menu_event(event)
                } else {
                    self.handle_browsing_event(event)
                }
            }
        }
    }

    fn handle_action_menu_event(&mut self, event: &Event) -> Action {
        match event {
            Event::Mouse(mouse) => {
                match mouse.kind {
                    MouseEventKind::ScrollUp => {
                        if let Some(menu) = &mut self.action_menu {
                            menu.step(-1);
                        }
                    }
                    MouseEventKind::ScrollDown => {
                        if let Some(menu) = &mut self.action_menu {
                            menu.step(1);
                        }
                    }
                    MouseEventKind::Down(MouseButton::Left) => {
                        let clicked = self.action_menu.as_ref().and_then(|menu| {
                            menu.option_rects
                                .iter()
                                .enumerate()
                                .find_map(|(idx, rect)| {
                                    (rect.width > 0
                                        && rect.height > 0
                                        && mouse.column >= rect.x
                                        && mouse.column < rect.x + rect.width
                                        && mouse.row >= rect.y
                                        && mouse.row < rect.y + rect.height)
                                        .then_some(PrActionOption::ALL[idx])
                                })
                        });
                        if let Some(option) = clicked {
                            self.execute_action_menu_option(option);
                        }
                    }
                    _ => {}
                }
                Action::Continue
            }
            Event::Key(key) => {
                if !matches!(key.kind, KeyEventKind::Press | KeyEventKind::Repeat) {
                    return Action::Continue;
                }

                match key.code {
                    KeyCode::Char('c') if key.modifiers.contains(KeyModifiers::CONTROL) => {
                        Action::ExitImmediate(ReviewOutcome::Done(self.opened.clone()))
                    }
                    KeyCode::Esc => {
                        self.action_menu = None;
                        Action::Continue
                    }
                    KeyCode::Up | KeyCode::Char('k') => {
                        if let Some(menu) = &mut self.action_menu {
                            menu.step(-1);
                        }
                        Action::Continue
                    }
                    KeyCode::Down | KeyCode::Char('j') => {
                        if let Some(menu) = &mut self.action_menu {
                            menu.step(1);
                        }
                        Action::Continue
                    }
                    KeyCode::Char('1') => {
                        self.execute_action_menu_option(PrActionOption::MarkApproved);
                        Action::Continue
                    }
                    KeyCode::Char('2') => {
                        self.execute_action_menu_option(PrActionOption::MarkChangesRequested);
                        Action::Continue
                    }
                    KeyCode::Char('3') => {
                        self.execute_action_menu_option(PrActionOption::ReplyWithMessage);
                        Action::Continue
                    }
                    KeyCode::Char('4') => {
                        self.execute_action_menu_option(PrActionOption::OpenInBrowser);
                        Action::Continue
                    }
                    KeyCode::Enter => {
                        if let Some(option) = self.action_menu.as_ref().map(ActionMenuState::chosen)
                        {
                            self.execute_action_menu_option(option);
                        }
                        Action::Continue
                    }
                    _ => Action::Continue,
                }
            }
            _ => Action::Continue,
        }
    }

    fn handle_reply_composer_event(&mut self, event: &Event) -> Action {
        let Event::Key(key) = event else {
            return Action::Continue;
        };
        if !matches!(key.kind, KeyEventKind::Press | KeyEventKind::Repeat) {
            return Action::Continue;
        }

        match key.code {
            KeyCode::Char('c') if key.modifiers.contains(KeyModifiers::CONTROL) => {
                Action::ExitImmediate(ReviewOutcome::Done(self.opened.clone()))
            }
            KeyCode::Esc => {
                if let Some(composer) = self.reply_composer.take() {
                    self.action_menu = Some(ActionMenuState::new(composer.post));
                }
                Action::Continue
            }
            KeyCode::Enter => {
                let text = self
                    .reply_composer
                    .as_ref()
                    .map(|composer| composer.input.value().trim().to_string())
                    .unwrap_or_default();
                if text.is_empty() {
                    if let Some(composer) = &mut self.reply_composer {
                        composer.error = Some("reply message cannot be empty");
                    }
                    return Action::Continue;
                }

                if let Some(composer) = self.reply_composer.take() {
                    let reference = composer.post.reference();
                    let target_status = match text.as_str() {
                        APPROVED_REPLY => Some(ReviewStatus::Approved),
                        CHANGES_REQUESTED_REPLY => Some(ReviewStatus::ChangesRequested),
                        _ => None,
                    };
                    self.start_reply(
                        composer.post,
                        target_status,
                        text,
                        format!("sending reply to {reference}…"),
                        format!("replied to {reference}"),
                    );
                }
                Action::Continue
            }
            _ => {
                if let Some(composer) = &mut self.reply_composer
                    && composer.input.handle_event(event).is_some()
                {
                    composer.error = None;
                }
                Action::Continue
            }
        }
    }

    fn execute_action_menu_option(&mut self, option: PrActionOption) {
        let Some(menu) = self.action_menu.take() else {
            return;
        };
        let post = menu.post;

        match option {
            PrActionOption::MarkApproved => {
                let reference = post.reference();
                self.start_reply(
                    post,
                    Some(ReviewStatus::Approved),
                    APPROVED_REPLY.to_string(),
                    format!("approving {reference}…"),
                    format!("approved {reference}"),
                );
            }
            PrActionOption::MarkChangesRequested => {
                let reference = post.reference();
                self.start_reply(
                    post,
                    Some(ReviewStatus::ChangesRequested),
                    CHANGES_REQUESTED_REPLY.to_string(),
                    format!("requesting changes on {reference}…"),
                    format!("requested changes on {reference}"),
                );
            }
            PrActionOption::ReplyWithMessage => {
                self.reply_composer = Some(ReplyComposerState::new(post));
            }
            PrActionOption::OpenInBrowser => {
                let reference = post.reference();
                match (self.open)(&post.url) {
                    Ok(()) => {
                        self.opened.push(post.url);
                        self.notice = Some(Notice::Info(format!("opened {reference}")));
                    }
                    Err(error) => {
                        self.notice = Some(Notice::Error(format!("failed to open: {error}")));
                    }
                }
            }
        }
    }

    fn start_reply(
        &mut self,
        post: ReviewPost,
        target_status: Option<ReviewStatus>,
        reply_text: String,
        sending_notice: String,
        success_notice: String,
    ) {
        let key = post.key();
        let reference = post.reference();
        let (sender, receiver) = mpsc::channel();
        let reply_fn = Arc::clone(&self.reply);
        thread::spawn(move || {
            let _ = sender.send(reply_fn(&post, &reply_text));
        });

        // apply the new status optimistically right away (for approve / changes
        // requested) and keep browsing without blocking on a fullscreen loader.
        if let Some(status) = target_status {
            self.pending_replies.insert(key.clone(), status);
        }
        self.in_flight_replies.push(InFlightReply {
            key,
            reference,
            target_status,
            success_notice,
            receiver,
        });
        self.notice = Some(Notice::Info(sending_notice));
        self.rebuild_effective_posts();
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
                    KeyCode::Esc => Action::ExitGraceful(ReviewOutcome::Done(self.opened.clone())),
                    KeyCode::Char('c') if key.modifiers.contains(KeyModifiers::CONTROL) => {
                        Action::ExitImmediate(ReviewOutcome::Done(self.opened.clone()))
                    }
                    KeyCode::Tab => {
                        self.switch_tab(self.active_tab.next());
                        Action::Continue
                    }
                    KeyCode::BackTab => {
                        self.switch_tab(self.active_tab.prev());
                        Action::Continue
                    }
                    KeyCode::Enter => {
                        self.open_action_menu_for_selected();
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
                    // shift+r refreshes WhatsApp messages + GitHub PR statuses and titles.
                    KeyCode::Char('R') => {
                        self.start_refresh();
                        Action::Continue
                    }
                    _ => {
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
                for &(tab, rect) in &self.tab_rects {
                    if rect.width > 0
                        && rect.height > 0
                        && mouse.column >= rect.x
                        && mouse.column < rect.x + rect.width
                        && mouse.row >= rect.y
                        && mouse.row < rect.y + rect.height
                    {
                        self.switch_tab(tab);
                        return;
                    }
                }

                let area = self.table_data_area;
                if !self.matched.is_empty()
                    && area.height > 0
                    && mouse.column >= area.x
                    && mouse.column < area.x + area.width
                    && mouse.row >= area.y
                    && mouse.row < area.y + area.height
                {
                    let row_in_viewport = (mouse.row - area.y) as usize;
                    let position = self.state.offset() + row_in_viewport;
                    if position < self.matched.len() {
                        self.state.select(Some(position));
                    }
                }
            }
            _ => {}
        }
    }

    fn open_action_menu_for_selected(&mut self) {
        let Some(index) = self.selected_index() else {
            return;
        };
        let post = self.posts[index].clone();
        self.action_menu = Some(ActionMenuState::new(post));
    }

    fn switch_tab(&mut self, tab: ReviewStatus) {
        if self.active_tab == tab {
            return;
        }
        self.active_tab = tab;
        self.requery();
    }

    fn selected_index(&self) -> Option<usize> {
        self.state
            .selected()
            .and_then(|position| self.matched.get(position))
            .copied()
    }

    fn highlighted_key(&self) -> Option<PostKey> {
        self.selected_index().map(|index| self.posts[index].key())
    }

    fn step(&mut self, delta: isize) {
        if self.matched.is_empty() {
            return;
        }
        let length = self.matched.len() as isize;
        let current = self.state.selected().unwrap_or(0) as isize;
        let next = (current + delta).rem_euclid(length);
        self.state.select(Some(next as usize));
    }

    fn page(&mut self, delta: isize) {
        if self.matched.is_empty() {
            return;
        }
        let last = (self.matched.len() - 1) as isize;
        let current = self.state.selected().unwrap_or(0) as isize;
        let next = (current + delta).clamp(0, last) as usize;
        self.state.select(Some(next));
    }

    fn pan(&mut self, delta: isize) {
        let next = (self.offset as isize + delta).clamp(0, self.max_offset as isize);
        self.offset = next as usize;
    }

    fn start_refresh(&mut self) {
        if self.refresh_in_flight.is_some() {
            return;
        }
        let (sender, receiver) = mpsc::channel();
        let refresh = Arc::clone(&self.refresh);
        thread::spawn(move || {
            let _ = sender.send(refresh());
        });

        self.refresh_in_flight = Some(receiver);
        self.spinner = 0;
        self.notice = Some(Notice::Info("refreshing PRs and messages…".to_string()));
    }

    fn check_refresh(&mut self) {
        let received = self.refresh_in_flight.as_ref().map(Receiver::try_recv);
        match received {
            Some(Ok(Ok(outcome))) => {
                self.refresh_in_flight = None;
                self.apply_data(outcome.data);
                let message = if outcome.added_messages == 0 {
                    "refreshed".to_string()
                } else {
                    let noun = if outcome.added_messages == 1 {
                        "message"
                    } else {
                        "messages"
                    };
                    format!("refreshed (+{} {noun})", outcome.added_messages)
                };
                self.notice = Some(Notice::Info(message));
            }
            Some(Ok(Err(error))) => {
                self.refresh_in_flight = None;
                self.notice = Some(Notice::Error(format!("refresh failed: {error:#}")));
            }
            Some(Err(TryRecvError::Disconnected)) => {
                self.refresh_in_flight = None;
                self.notice = Some(Notice::Error("refresh failed".to_string()));
            }
            Some(Err(TryRecvError::Empty)) | None => {}
        }
    }

    fn requery(&mut self) {
        let pattern = Pattern::parse(
            self.input.value(),
            CaseMatching::Smart,
            Normalization::Smart,
        );
        let posts = &self.posts;
        let active_tab = self.active_tab;
        let matcher = &mut self.matcher;
        let mut buffer = Vec::new();

        let mut scored: Vec<(usize, u32)> = if pattern.atoms.is_empty() {
            posts
                .iter()
                .enumerate()
                .filter(|(_, post)| post.status == active_tab)
                .map(|(index, _)| (index, 0))
                .collect()
        } else {
            posts
                .iter()
                .enumerate()
                .filter(|(_, post)| post.status == active_tab)
                .filter_map(|(index, post)| {
                    let label = post.search_label();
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
            Phase::Loading { .. } => {
                let heading = format!("Fetching messages from {}…", self.group_name);
                self.draw_centered_loader(
                    frame,
                    &heading,
                    "syncing PR review requests and replies from WhatsApp",
                    "cancel",
                );
            }
            Phase::Browsing => {
                let [search_area, tabs_area, table_area, help_area] = Layout::vertical([
                    Constraint::Length(3),
                    Constraint::Length(3),
                    Constraint::Min(3),
                    Constraint::Length(1),
                ])
                .areas(frame.area());

                self.draw_search(frame, search_area);
                self.draw_tabs(frame, tabs_area);
                self.draw_table(frame, table_area);
                self.draw_help(frame, help_area);

                if self.reply_composer.is_some() {
                    self.draw_reply_composer(frame);
                } else if self.action_menu.is_some() {
                    self.draw_action_menu(frame);
                }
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
        let desired_width = (headline_width.max(subtitle_width) + 6).clamp(38, 78) as u16;
        let card_width = desired_width.min(body_area.width);
        let card_height = 5u16.min(body_area.height);

        let [vertical] = Layout::vertical([Constraint::Length(card_height)])
            .flex(Flex::Center)
            .areas(body_area);
        let [card_area] = Layout::horizontal([Constraint::Length(card_width)])
            .flex(Flex::Center)
            .areas(vertical);

        let title = Line::from(Span::styled(
            " vosh review ",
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

    fn draw_action_menu(&mut self, frame: &mut Frame) {
        let Some(menu) = &mut self.action_menu else {
            return;
        };

        let area = frame.area();
        let modal_width = 70u16.min(area.width.saturating_sub(2)).max(24);
        let modal_height = 11u16.min(area.height.saturating_sub(2)).max(8);

        let [vertical] = Layout::vertical([Constraint::Length(modal_height)])
            .flex(Flex::Center)
            .areas(area);
        let [modal_area] = Layout::horizontal([Constraint::Length(modal_width)])
            .flex(Flex::Center)
            .areas(vertical);

        frame.render_widget(Clear, modal_area);

        let title = Line::from(vec![
            Span::styled(
                format!(" {} ", menu.post.reference()),
                Style::new().fg(ACCENT).add_modifier(Modifier::BOLD),
            ),
            Span::styled("· Choose action ", Style::new().fg(MUTED)),
        ]);
        let block = Block::bordered()
            .border_style(Style::new().fg(ACCENT).add_modifier(Modifier::BOLD))
            .title(title);
        let inner = block.inner(modal_area);
        frame.render_widget(block, modal_area);

        if inner.height < 6 || inner.width < 12 {
            return;
        }

        let [
            meta_area,
            spacer_area,
            opt0,
            opt1,
            opt2,
            opt3,
            _,
            footer_area,
        ] = Layout::vertical([
            Constraint::Length(1),
            Constraint::Length(1),
            Constraint::Length(1),
            Constraint::Length(1),
            Constraint::Length(1),
            Constraint::Length(1),
            Constraint::Min(0),
            Constraint::Length(1),
        ])
        .areas(inner);
        let _ = spacer_area;

        let meta = Line::from(vec![
            Span::raw(" "),
            Span::styled("sent by ", Style::new().fg(MUTED)),
            Span::styled(
                menu.post.sender.clone(),
                Style::new().fg(SCOPE).add_modifier(Modifier::BOLD),
            ),
            Span::styled(" · ", Style::new().fg(MUTED)),
            Span::styled(
                menu.post.status_text(),
                Style::new().fg(tab_color(menu.post.status)),
            ),
        ]);
        frame.render_widget(Paragraph::new(meta), meta_area);

        let option_specs = [
            (
                opt0,
                "1",
                "✓",
                "Mark as approved",
                "replies \"Cleared for merging ✅\"",
                SUCCESS,
            ),
            (
                opt1,
                "2",
                "✗",
                "Mark as changes requested",
                "replies \"Requested additional changes...\"",
                ERROR,
            ),
            (
                opt2,
                "3",
                "✎",
                "Reply with message",
                "type a custom WhatsApp reply",
                WARNING,
            ),
            (
                opt3,
                "4",
                "↗",
                "Open PR in browser",
                "opens GitHub pull request link",
                ACCENT,
            ),
        ];

        for (index, (rect, num, icon, label, hint, color)) in option_specs.into_iter().enumerate() {
            menu.option_rects[index] = rect;
            let active = menu.selected == index;
            let base_style = if active {
                Style::new()
                    .bg(SELECTION_BG)
                    .fg(SELECTION_FG)
                    .add_modifier(Modifier::BOLD)
            } else {
                Style::new()
            };
            let marker = if active { " ▶ " } else { "   " };
            let line = Line::from(vec![
                Span::styled(marker, base_style.fg(ACCENT)),
                Span::styled(format!("{num}. "), base_style.fg(MUTED)),
                Span::styled(format!("{icon} "), base_style.fg(color)),
                Span::styled(label, base_style),
                Span::styled(format!("  {hint}"), base_style.fg(MUTED)),
            ])
            .style(base_style);
            frame.render_widget(Paragraph::new(line).style(base_style), rect);
        }

        let key = Style::new().fg(ACCENT).add_modifier(Modifier::BOLD);
        let hint = Style::new().fg(MUTED);
        let footer = Line::from(vec![
            Span::raw(" "),
            Span::styled("↑/↓", key),
            Span::styled(" or ", hint),
            Span::styled("1-4", key),
            Span::styled(" select · ", hint),
            Span::styled("enter", key),
            Span::styled(" confirm · ", hint),
            Span::styled("esc", Style::new().fg(WARNING).add_modifier(Modifier::BOLD)),
            Span::styled(" back", hint),
        ]);
        frame.render_widget(Paragraph::new(footer), footer_area);
    }

    fn draw_reply_composer(&mut self, frame: &mut Frame) {
        let Some(composer) = &self.reply_composer else {
            return;
        };

        let area = frame.area();
        let modal_width = 72u16.min(area.width.saturating_sub(2)).max(26);
        let modal_height = 9u16.min(area.height.saturating_sub(2)).max(7);

        let [vertical] = Layout::vertical([Constraint::Length(modal_height)])
            .flex(Flex::Center)
            .areas(area);
        let [modal_area] = Layout::horizontal([Constraint::Length(modal_width)])
            .flex(Flex::Center)
            .areas(vertical);

        frame.render_widget(Clear, modal_area);

        let title = Line::from(vec![
            Span::styled(
                format!(" {} ", composer.post.reference()),
                Style::new().fg(ACCENT).add_modifier(Modifier::BOLD),
            ),
            Span::styled("· Reply on WhatsApp ", Style::new().fg(MUTED)),
        ]);
        let block = Block::bordered()
            .border_style(Style::new().fg(ACCENT).add_modifier(Modifier::BOLD))
            .title(title);
        let inner = block.inner(modal_area);
        frame.render_widget(block, modal_area);

        if inner.height < 5 || inner.width < 12 {
            return;
        }

        let [meta_area, input_area, status_area, footer_area] = Layout::vertical([
            Constraint::Length(1),
            Constraint::Length(3),
            Constraint::Min(1),
            Constraint::Length(1),
        ])
        .areas(inner);

        let meta = Line::from(vec![
            Span::raw(" "),
            Span::styled("replying to ", Style::new().fg(MUTED)),
            Span::styled(
                composer.post.sender.clone(),
                Style::new().fg(SCOPE).add_modifier(Modifier::BOLD),
            ),
            Span::styled(" · ", Style::new().fg(MUTED)),
            Span::styled(
                composer.post.display_title().to_string(),
                Style::new().fg(MUTED),
            ),
        ]);
        frame.render_widget(Paragraph::new(meta), meta_area);

        let input_border = if composer.error.is_some() {
            ERROR
        } else {
            WARNING
        };
        let input_block = Block::bordered().border_style(Style::new().fg(input_border));
        let input_inner = input_block.inner(input_area);
        frame.render_widget(input_block, input_area);

        if input_inner.width > 0 {
            let width = input_inner.width.saturating_sub(1) as usize;
            let scroll = composer.input.visual_scroll(width);
            let line = if composer.input.value().is_empty() {
                Line::from("Type your reply message…").fg(MUTED)
            } else {
                Line::from(composer.input.value())
            };
            frame.render_widget(Paragraph::new(line).scroll((0, scroll as u16)), input_inner);

            let cursor = composer.input.visual_cursor().max(scroll) - scroll;
            frame.set_cursor_position((input_inner.x + cursor as u16, input_inner.y));
        }

        if let Some(error) = composer.error {
            let line = Line::from(vec![
                Span::raw(" "),
                Span::styled(error, Style::new().fg(ERROR).add_modifier(Modifier::BOLD)),
            ]);
            frame.render_widget(Paragraph::new(line), status_area);
        }

        let key = Style::new().fg(ACCENT).add_modifier(Modifier::BOLD);
        let hint = Style::new().fg(MUTED);
        let footer = Line::from(vec![
            Span::raw(" "),
            Span::styled("enter", key),
            Span::styled(" send reply · ", hint),
            Span::styled("esc", Style::new().fg(WARNING).add_modifier(Modifier::BOLD)),
            Span::styled(" back · ", hint),
            Span::styled(
                "ctrl+c",
                Style::new().fg(WARNING).add_modifier(Modifier::BOLD),
            ),
            Span::styled(" quit", hint),
        ]);
        frame.render_widget(Paragraph::new(footer), footer_area);
    }

    fn draw_search(&mut self, frame: &mut Frame, area: Rect) {
        let title = Line::from(vec![
            Span::styled(
                " vosh review ",
                Style::new().fg(ACCENT).add_modifier(Modifier::BOLD),
            ),
            Span::styled("· ", Style::new().fg(MUTED)),
            Span::styled(
                self.group_name.clone(),
                Style::new().fg(SCOPE).add_modifier(Modifier::BOLD),
            ),
            Span::styled(" · ", Style::new().fg(MUTED)),
            Span::styled(
                format!("{} PR posts ", self.posts.len()),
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
            Line::from("type to filter · tab switches list").fg(MUTED)
        } else {
            Line::from(self.input.value())
        };
        frame.render_widget(Paragraph::new(line).scroll((0, scroll as u16)), inner);

        // hide the search cursor while any modal overlay is open.
        if self.action_menu.is_none() && self.reply_composer.is_none() {
            let cursor = self.input.visual_cursor().max(scroll) - scroll;
            frame.set_cursor_position((inner.x + cursor as u16, inner.y));
        }
    }

    fn draw_tabs(&mut self, frame: &mut Frame, area: Rect) {
        let [tab0, tab1, tab2] = Layout::horizontal([
            Constraint::Ratio(1, 3),
            Constraint::Ratio(1, 3),
            Constraint::Ratio(1, 3),
        ])
        .areas(area);

        let rects = [tab0, tab1, tab2];
        for (slot, (tab, rect)) in ReviewStatus::ALL.into_iter().zip(rects).enumerate() {
            self.tab_rects[slot] = (tab, rect);
            let active = self.active_tab == tab;
            let count = self.count_for_tab(tab);
            let accent = tab_color(tab);

            let border_style = if active {
                Style::new().fg(accent).add_modifier(Modifier::BOLD)
            } else {
                Style::new().fg(MUTED)
            };

            let label_style = if active {
                Style::new().fg(accent).add_modifier(Modifier::BOLD)
            } else {
                Style::new().fg(MUTED)
            };

            let prefix = if active { "● " } else { "○ " };
            let text = Line::from(vec![
                Span::styled(prefix, label_style),
                Span::styled(format!("{} ({count})", tab.label()), label_style),
            ]);

            let block = Block::bordered().border_style(border_style);
            frame.render_widget(Paragraph::new(text).centered().block(block), rect);
        }
    }

    fn draw_table(&mut self, frame: &mut Frame, area: Rect) {
        let block = Block::bordered().border_style(Style::new().fg(tab_color(self.active_tab)));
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
            } else if !self.input.value().is_empty() {
                ("no pull requests match your search in this list", WARNING)
            } else if self.posts.is_empty() {
                (
                    "no open PR review messages found — press R to refresh",
                    MUTED,
                )
            } else {
                match self.active_tab {
                    ReviewStatus::ToBeReviewed => ("all posted PRs have been reviewed", SUCCESS),
                    ReviewStatus::Approved => ("no approved PRs yet", MUTED),
                    ReviewStatus::ChangesRequested => ("no PRs with changes requested", MUTED),
                }
            };
            frame.render_widget(block.title(self.table_title()), area);
            frame.render_widget(
                Paragraph::new(Line::from(message).fg(color)).centered(),
                inner,
            );
            return;
        }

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
                let row_style = Style::new().fg(match self.posts[*index].status {
                    ReviewStatus::ToBeReviewed => SELECTION_FG,
                    ReviewStatus::Approved => SUCCESS,
                    ReviewStatus::ChangesRequested => ERROR,
                });
                Row::new([Cell::from(slice(
                    &self.row_line(*index),
                    self.offset,
                    budget,
                ))])
                .style(row_style)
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

        if let Some(notice) = &self.notice {
            let (message, style) = match notice {
                Notice::Info(message) => (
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
            Span::styled("tab", key),
            Span::styled(" switch list · ", hint),
            Span::styled("↑/↓", key),
            Span::styled(" move · ", hint),
        ]);
        if self.max_offset > 0 {
            spans.push(Span::styled("shift+←/→", key));
            spans.push(Span::styled(" pan · ", hint));
        }
        spans.extend([
            Span::styled("R", key),
            Span::styled(" refresh · ", hint),
            Span::styled("enter", key),
            Span::styled(" actions · ", hint),
            Span::styled("esc", Style::new().fg(WARNING).add_modifier(Modifier::BOLD)),
            Span::styled(" quit", hint),
        ]);
        frame.render_widget(Paragraph::new(Line::from(spans)), area);
    }

    fn table_title(&self) -> Line<'static> {
        let total_in_tab = self.count_for_tab(self.active_tab);
        let filtered = !self.input.value().is_empty();
        let label = if filtered {
            format!(
                " {}: {} of {} ",
                self.active_tab.label(),
                self.matched.len(),
                total_in_tab
            )
        } else {
            format!(" {}: {} ", self.active_tab.label(), self.matched.len())
        };
        let label_style = Style::new().fg(if filtered {
            WARNING
        } else {
            tab_color(self.active_tab)
        });

        let mut spans = Vec::new();
        if self.refresh_in_flight.is_some() || !self.in_flight_replies.is_empty() {
            let frame = SPINNER[self.spinner % SPINNER.len()];
            spans.push(Span::styled(format!(" {frame}"), Style::new().fg(WARNING)));
        }
        spans.push(Span::styled(label, label_style));
        if !self.in_flight_replies.is_empty() {
            let count = self.in_flight_replies.len();
            let noun = if count == 1 { "reply" } else { "replies" };
            spans.push(Span::styled(
                format!("· sending {count} {noun} "),
                Style::new().fg(WARNING),
            ));
        }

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

    fn table_header(&self) -> String {
        format!(
            "{}{SPACES}{:>number$}{SPACES}{}{SPACES}{}{SPACES}{:>files$}{}",
            pad("REPOSITORY", self.repository_width),
            "#",
            pad("SENT BY", self.sender_width),
            pad("TITLE", self.title_width),
            "FILES",
            " ".repeat(TRAILING_PADDING),
            number = self.number_width,
            files = self.files_width,
        )
    }

    fn row_line(&self, index: usize) -> String {
        let post = &self.posts[index];
        let files = post
            .changed_files
            .map(|files| files.to_string())
            .unwrap_or_else(|| "—".to_string());
        format!(
            "{}{SPACES}{:>number$}{SPACES}{}{SPACES}{}{SPACES}{:>files$}{}",
            pad(&post.repository, self.repository_width),
            post.number,
            pad(&post.sender, self.sender_width),
            pad(post.display_title(), self.title_width),
            files,
            " ".repeat(TRAILING_PADDING),
            number = self.number_width,
            files = self.files_width,
        )
    }

    fn fixed_width(&self) -> usize {
        self.repository_width
            + self.number_width
            + self.sender_width
            + self.title_width
            + self.files_width
            + TRAILING_PADDING
            + SPACING * 4
    }
}

fn tab_color(tab: ReviewStatus) -> Color {
    match tab {
        ReviewStatus::ToBeReviewed => WARNING,
        ReviewStatus::Approved => SUCCESS,
        ReviewStatus::ChangesRequested => ERROR,
    }
}

fn pans(modifiers: KeyModifiers) -> bool {
    modifiers.intersects(KeyModifiers::SHIFT | KeyModifiers::ALT)
}

fn pad(text: &str, width: usize) -> String {
    let used = UnicodeWidthStr::width(text);
    let mut padded = text.to_string();
    if used < width {
        padded.push_str(&" ".repeat(width - used));
    }
    padded
}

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

    use crate::login::whatsapp::ReplyTarget;
    use crossterm::event::KeyEvent;
    use ratatui::Terminal;
    use ratatui::backend::TestBackend;

    fn sample_post(
        id: &str,
        number: u64,
        repo: &str,
        sender: &str,
        title: &str,
        status: ReviewStatus,
    ) -> ReviewPost {
        let url = format!("https://github.com/introbotai/{repo}/pull/{number}");
        let raw_text = format!("*REQUEST FOR PR REVIEW*\n\n*{repo}*\n\n{url}");
        let sender_jid = Some("919381882252@s.whatsapp.net".to_string());
        ReviewPost {
            message_id: id.to_string(),
            raw_text: raw_text.clone(),
            sender_jid: sender_jid.clone(),
            from_me: false,
            targets: vec![ReplyTarget {
                message_id: id.to_string(),
                sender_jid,
                from_me: false,
                text: raw_text,
            }],
            changed_files: Some((number % 40 + 1) as u32),
            owner: "introbotai".to_string(),
            repository: repo.to_string(),
            url_repository: repo.to_string(),
            number,
            url,
            title: Some(title.to_string()),
            sender: sender.to_string(),
            timestamp_secs: 1_764_327_600,
            status,
            has_approved_reply: status == ReviewStatus::Approved,
            has_changes_requested_reply: status == ReviewStatus::ChangesRequested,
            decision_by: (status != ReviewStatus::ToBeReviewed).then(|| "Vasanth".to_string()),
        }
    }

    fn sample_posts() -> Vec<ReviewPost> {
        vec![
            sample_post(
                "m1",
                416,
                "cluster-admin",
                "Tanisheesh",
                "Show India company ranking completion",
                ReviewStatus::ToBeReviewed,
            ),
            sample_post(
                "m2",
                11,
                "surveys-page",
                "Vallabh",
                "Added adaptive fullscreen views",
                ReviewStatus::Approved,
            ),
            sample_post(
                "m3",
                14,
                "zyntra",
                "Vegito",
                "Forward webhook data",
                ReviewStatus::ChangesRequested,
            ),
        ]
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

    fn idle_refresh() -> RefreshReviewFn {
        Arc::new(|| {
            Ok(RefreshOutcome {
                data: ReviewData {
                    group_name: "INT: Introbot Tech Team".to_string(),
                    posts: Vec::new(),
                },
                added_messages: 0,
            })
        })
    }

    fn wait_for_replies(app: &mut App) {
        for _ in 0..400 {
            app.poll_background();
            if app.in_flight_replies.is_empty() {
                return;
            }
            thread::sleep(Duration::from_millis(5));
        }
        panic!("timed out waiting for background replies to complete");
    }

    #[test]
    fn defaults_to_to_be_reviewed_and_toggles_across_all_three_lists() {
        let (_tx, rx) = mpsc::channel();
        let mut app = App::new_browsing(
            "INT: Introbot Tech Team",
            sample_posts(),
            idle_refresh(),
            rx,
            Arc::new(|_, _| Ok(())),
            Arc::new(|_| Ok(())),
        );

        assert_eq!(app.active_tab, ReviewStatus::ToBeReviewed);
        assert_eq!(app.matched, vec![0]);
        let screen = render(&mut app, 140, 14);
        assert!(screen.contains("vosh review"));
        assert!(screen.contains("To be reviewed (1)"));
        assert!(screen.contains("Approved (1)"));
        assert!(screen.contains("Changes requested (1)"));
        assert!(screen.contains("cluster-admin"));
        assert!(screen.contains("416"));
        assert!(screen.contains("Tanisheesh"));
        assert!(screen.contains("Show India company ranking completion"));
        assert!(
            screen.contains("17"),
            "changed-files column shows the PR file count: {screen}"
        );
        assert!(!screen.contains("https://github.com/"));
        assert!(!screen.contains("STATUS"));
        assert!(!screen.contains("POSTED"));
        assert!(!screen.contains("surveys-page"));
        assert!(!screen.contains("zyntra"));

        let mut pos = 0;
        for header in ["REPOSITORY", "#", "SENT BY", "TITLE", "FILES"] {
            let found = screen[pos..]
                .find(header)
                .unwrap_or_else(|| panic!("missing {header} header after {pos}: {screen}"));
            pos += found + header.len();
        }

        press(&mut app, KeyCode::Tab);
        assert_eq!(app.active_tab, ReviewStatus::Approved);
        assert_eq!(app.matched, vec![1]);
        let approved_screen = render(&mut app, 140, 14);
        assert!(approved_screen.contains("surveys-page"));
        assert!(approved_screen.contains("11"));
        assert!(approved_screen.contains("Vallabh"));
        assert!(approved_screen.contains("Added adaptive fullscreen views"));
        assert!(!approved_screen.contains("cluster-admin"));

        press(&mut app, KeyCode::Tab);
        assert_eq!(app.active_tab, ReviewStatus::ChangesRequested);
        assert_eq!(app.matched, vec![2]);
        let changes_screen = render(&mut app, 140, 14);
        assert!(changes_screen.contains("zyntra"));
        assert!(changes_screen.contains("14"));
        assert!(changes_screen.contains("Vegito"));
        assert!(changes_screen.contains("Forward webhook data"));

        let (_, first_tab_rect) = app.tab_rects[0];
        let click = MouseEvent {
            kind: MouseEventKind::Down(MouseButton::Left),
            column: first_tab_rect.x + 2,
            row: first_tab_rect.y + 1,
            modifiers: KeyModifiers::NONE,
        };
        app.handle_event(&Event::Mouse(click));
        assert_eq!(app.active_tab, ReviewStatus::ToBeReviewed);
        assert_eq!(app.matched, vec![0]);
    }

    #[test]
    fn approve_and_changes_requested_run_in_background_without_blocking_other_prs() {
        let (tx, rx) = mpsc::channel();
        let (gate_tx, gate_rx) = mpsc::channel::<()>();
        let gate_rx = Arc::new(Mutex::new(gate_rx));
        let replies = Arc::new(Mutex::new(Vec::<(String, String)>::new()));
        let opened = Arc::new(Mutex::new(Vec::<String>::new()));

        let reply_fn: ReplyFn = {
            let replies = Arc::clone(&replies);
            let gate_rx = Arc::clone(&gate_rx);
            Arc::new(move |post, text| {
                // block the first reply until the test verifies we stayed interactive.
                if post.message_id == "m1" {
                    let _ = gate_rx.lock().unwrap().recv();
                }
                replies
                    .lock()
                    .unwrap()
                    .push((post.message_id.clone(), text.to_string()));
                Ok(())
            })
        };
        let open_fn: OpenFn = {
            let opened = Arc::clone(&opened);
            Arc::new(move |url: &str| {
                opened.lock().unwrap().push(url.to_string());
                Ok(())
            })
        };

        let mut posts = sample_posts();
        posts.insert(
            1,
            sample_post(
                "m1b",
                417,
                "cluster-admin",
                "Mayur",
                "Second pending PR",
                ReviewStatus::ToBeReviewed,
            ),
        );

        let mut app = App::new_browsing(
            "INT: Introbot Tech Team",
            posts.clone(),
            idle_refresh(),
            rx,
            reply_fn,
            open_fn,
        );

        // Enter opens the 4-option action popup on m1 (#416).
        press(&mut app, KeyCode::Enter);
        assert!(app.action_menu.is_some());
        let modal = render(&mut app, 120, 20);
        assert!(modal.contains("Mark as approved"));
        assert!(modal.contains("Mark as changes requested"));
        assert!(modal.contains("Reply with message"));
        assert!(modal.contains("Open PR in browser"));

        // Option 4: Open PR in browser.
        press(&mut app, KeyCode::Char('4'));
        assert!(app.action_menu.is_none());
        assert_eq!(
            opened.lock().unwrap().as_slice(),
            ["https://github.com/introbotai/cluster-admin/pull/416"]
        );

        // Option 1 on m1: runs in background -> stays in Phase::Browsing (no fullscreen loader!).
        press(&mut app, KeyCode::Enter);
        press(&mut app, KeyCode::Enter);
        assert!(matches!(app.phase, Phase::Browsing));
        assert_eq!(app.in_flight_replies.len(), 1);
        // m1 optimistically moved out of ToBeReviewed -> m1b (#417) is now immediately selectable!
        assert_eq!(app.count_for_tab(ReviewStatus::ToBeReviewed), 1);
        assert_eq!(app.count_for_tab(ReviewStatus::Approved), 2);
        let in_flight_screen = render(&mut app, 140, 14);
        assert!(in_flight_screen.contains("sending 1 reply"));
        assert!(in_flight_screen.contains("Second pending PR"));

        // Immediately request changes on m1b while m1 is STILL sending in background!
        press(&mut app, KeyCode::Enter);
        press(&mut app, KeyCode::Down);
        press(&mut app, KeyCode::Enter);
        assert!(matches!(app.phase, Phase::Browsing));
        assert_eq!(app.count_for_tab(ReviewStatus::ToBeReviewed), 0);
        assert_eq!(app.count_for_tab(ReviewStatus::ChangesRequested), 2);

        // Release m1's reply and push authoritative WhatsApp snapshot.
        gate_tx.send(()).unwrap();
        let mut updated = posts;
        updated[0].status = ReviewStatus::Approved;
        updated[0].has_approved_reply = true;
        updated[1].status = ReviewStatus::ChangesRequested;
        updated[1].has_changes_requested_reply = true;
        tx.send(ReviewData {
            group_name: "INT: Introbot Tech Team".to_string(),
            posts: updated,
        })
        .unwrap();

        wait_for_replies(&mut app);
        assert!(app.pending_replies.is_empty());
        assert_eq!(app.count_for_tab(ReviewStatus::ToBeReviewed), 0);
        assert_eq!(app.count_for_tab(ReviewStatus::Approved), 2);
        assert_eq!(app.count_for_tab(ReviewStatus::ChangesRequested), 2);

        let sent = replies.lock().unwrap();
        assert_eq!(sent.len(), 2);
        assert!(sent.contains(&("m1".to_string(), APPROVED_REPLY.to_string())));
        assert!(sent.contains(&("m1b".to_string(), CHANGES_REQUESTED_REPLY.to_string())));
    }

    #[test]
    fn failed_background_reply_reverts_optimistic_status_and_shows_error() {
        let (_tx, rx) = mpsc::channel();
        let mut app = App::new_browsing(
            "INT: Introbot Tech Team",
            sample_posts(),
            idle_refresh(),
            rx,
            Arc::new(|_, _| anyhow::bail!("network timeout")),
            Arc::new(|_| Ok(())),
        );

        press(&mut app, KeyCode::Enter);
        press(&mut app, KeyCode::Char('1'));
        assert_eq!(
            app.count_for_tab(ReviewStatus::ToBeReviewed),
            0,
            "optimistically removed while sending"
        );

        wait_for_replies(&mut app);
        assert_eq!(
            app.count_for_tab(ReviewStatus::ToBeReviewed),
            1,
            "reverted back to ToBeReviewed after send error"
        );
        let Some(Notice::Error(message)) = &app.notice else {
            panic!("expected error notice, got {:?}", app.notice);
        };
        assert!(message.contains("network timeout"));
    }

    #[test]
    fn escape_closes_action_menu_without_exiting_tui() {
        let (_tx, rx) = mpsc::channel();
        let mut app = App::new_browsing(
            "INT: Introbot Tech Team",
            sample_posts(),
            idle_refresh(),
            rx,
            Arc::new(|_, _| Ok(())),
            Arc::new(|_| Ok(())),
        );

        press(&mut app, KeyCode::Enter);
        assert!(app.action_menu.is_some());

        assert!(matches!(press(&mut app, KeyCode::Esc), Action::Continue));
        assert!(app.action_menu.is_none());

        // a second Esc from Browsing exits the TUI gracefully.
        assert!(matches!(
            press(&mut app, KeyCode::Esc),
            Action::ExitGraceful(ReviewOutcome::Done(_))
        ));
    }

    #[test]
    fn custom_reply_composer_validates_sends_in_background_and_supports_esc_back() {
        let (_tx, rx) = mpsc::channel();
        let replies = Arc::new(Mutex::new(Vec::<(String, String)>::new()));
        let reply_fn: ReplyFn = {
            let replies = Arc::clone(&replies);
            Arc::new(move |post, text| {
                replies
                    .lock()
                    .unwrap()
                    .push((post.message_id.clone(), text.to_string()));
                Ok(())
            })
        };

        let mut app = App::new_browsing(
            "INT: Introbot Tech Team",
            sample_posts(),
            idle_refresh(),
            rx,
            reply_fn,
            Arc::new(|_| Ok(())),
        );

        // Open action menu -> pick option 3 ("Reply with message").
        press(&mut app, KeyCode::Enter);
        press(&mut app, KeyCode::Char('3'));
        assert!(app.action_menu.is_none());
        assert!(app.reply_composer.is_some());

        let composer_screen = render(&mut app, 120, 20);
        assert!(composer_screen.contains("Reply on WhatsApp"));
        assert!(composer_screen.contains("Type your reply message"));

        // Esc goes back to the action menu without sending anything.
        press(&mut app, KeyCode::Esc);
        assert!(app.reply_composer.is_none());
        assert!(app.action_menu.is_some());
        assert!(replies.lock().unwrap().is_empty());

        // Re-open custom reply composer via option 3.
        press(&mut app, KeyCode::Char('3'));
        assert!(app.reply_composer.is_some());

        // Pressing Enter with empty input displays validation error and does not send.
        press(&mut app, KeyCode::Enter);
        let error_screen = render(&mut app, 120, 20);
        assert!(error_screen.contains("reply message cannot be empty"));
        assert!(app.reply_composer.is_some());
        assert!(app.in_flight_replies.is_empty());

        // Type a custom follow-up question and press Enter.
        for ch in "Can you add a screenshot of the mobile view?".chars() {
            press(&mut app, KeyCode::Char(ch));
        }
        press(&mut app, KeyCode::Enter);

        // Composer closes immediately, PR stays in ToBeReviewed, and reply runs in background.
        assert!(app.reply_composer.is_none());
        assert!(matches!(app.phase, Phase::Browsing));
        assert_eq!(app.count_for_tab(ReviewStatus::ToBeReviewed), 1);

        wait_for_replies(&mut app);
        assert_eq!(
            replies.lock().unwrap().as_slice(),
            [(
                "m1".to_string(),
                "Can you add a screenshot of the mobile view?".to_string()
            )]
        );
        assert_eq!(
            app.notice,
            Some(Notice::Info(
                "replied to introbotai/cluster-admin#416".to_string()
            ))
        );
    }

    #[test]
    fn approved_pr_does_not_flicker_back_before_authoritative_snapshot_arrives() {
        let (tx, rx) = mpsc::channel();
        let mut app = App::new_browsing(
            "INT: Introbot Tech Team",
            sample_posts(),
            idle_refresh(),
            rx,
            Arc::new(|_, _| Ok(())),
            Arc::new(|_| Ok(())),
        );

        // Approve m1; reply finishes immediately before any live snapshot lands.
        press(&mut app, KeyCode::Enter);
        press(&mut app, KeyCode::Char('1'));
        wait_for_replies(&mut app);

        assert_eq!(
            app.count_for_tab(ReviewStatus::ToBeReviewed),
            0,
            "m1 must not flicker back into ToBeReviewed when reply finishes ahead of snapshot"
        );
        assert_eq!(app.count_for_tab(ReviewStatus::Approved), 2);

        // Even if a stale pre-reply snapshot arrives next, m1 must still not flicker back.
        tx.send(ReviewData {
            group_name: "INT: Introbot Tech Team".to_string(),
            posts: sample_posts(),
        })
        .unwrap();
        app.poll_background();
        assert_eq!(app.count_for_tab(ReviewStatus::ToBeReviewed), 0);
        assert_eq!(app.count_for_tab(ReviewStatus::Approved), 2);
        assert!(app.pending_replies.contains_key(&(
            "introbotai".to_string(),
            "cluster-admin".to_string(),
            416
        )));

        // Once the authoritative snapshot carrying Approved arrives, pending override retires.
        let mut updated = sample_posts();
        updated[0].status = ReviewStatus::Approved;
        updated[0].has_approved_reply = true;
        tx.send(ReviewData {
            group_name: "INT: Introbot Tech Team".to_string(),
            posts: updated,
        })
        .unwrap();
        app.poll_background();
        assert_eq!(app.count_for_tab(ReviewStatus::ToBeReviewed), 0);
        assert_eq!(app.count_for_tab(ReviewStatus::Approved), 2);
        assert!(app.pending_replies.is_empty());
    }

    #[test]
    fn shift_r_refreshes_pr_titles_statuses_and_messages() {
        let (_tx, rx) = mpsc::channel();
        let refreshed_posts = vec![sample_post(
            "m1",
            416,
            "cluster-admin",
            "Tanisheesh",
            "Renamed PR title on GitHub",
            ReviewStatus::ToBeReviewed,
        )];

        let refresh_fn: RefreshReviewFn = {
            let refreshed_posts = refreshed_posts.clone();
            Arc::new(move || {
                Ok(RefreshOutcome {
                    data: ReviewData {
                        group_name: "INT: Introbot Tech Team".to_string(),
                        posts: refreshed_posts.clone(),
                    },
                    added_messages: 2,
                })
            })
        };

        let mut app = App::new_browsing(
            "INT: Introbot Tech Team",
            sample_posts(),
            refresh_fn,
            rx,
            Arc::new(|_, _| Ok(())),
            Arc::new(|_| Ok(())),
        );

        assert_eq!(app.posts.len(), 3);
        press(&mut app, KeyCode::Char('R'));
        assert!(app.refresh_in_flight.is_some());

        for _ in 0..400 {
            app.poll_background();
            if app.refresh_in_flight.is_none() {
                break;
            }
            thread::sleep(Duration::from_millis(5));
        }

        assert!(app.refresh_in_flight.is_none());
        assert_eq!(app.posts.len(), 1, "merged/closed PRs removed on refresh");
        assert_eq!(
            app.posts[0].title.as_deref(),
            Some("Renamed PR title on GitHub")
        );
        assert_eq!(
            app.notice,
            Some(Notice::Info("refreshed (+2 messages)".to_string()))
        );
    }
}
