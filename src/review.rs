// `vosh review` — fetches PR review requests posted in the WhatsApp tech group,
// hydrates their GitHub PR titles, classifies them by exact reply status
// ("To be reviewed", "Approved", and "Changes requested"), and renders them in
// a 3-tab Ratatui TUI.

use std::collections::{HashMap, HashSet};
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, mpsc};
use std::thread;

use anyhow::{Context, Result};
use serde::{Deserialize, Serialize};

use crate::github;
use crate::login::github as github_auth;
use crate::login::whatsapp::{
    self, ReplyRequest, ReplyTarget, ReviewSession, ReviewSnapshot, SenderDirectory,
    StoredGroupMessage, TARGET_TECH_GROUP,
};
use crate::pulls::{self, PullRequestLookup, PullRequestState, PullRequestSummary};

mod tui;

const REVIEW_HEADER_TEXT: &str = "REQUEST FOR PR REVIEW";
const PR_CACHE_FILE: &str = "pr_titles.json";
pub const APPROVED_REPLY: &str = "Cleared for merging ✅";
pub const CHANGES_REQUESTED_REPLY: &str =
    "Requested additional changes, please check the PR for exact changes requested.";

type PrKey = (String, String, u64);

#[derive(Debug, Default, Serialize, Deserialize)]
struct DiskPrCache {
    #[serde(default)]
    titles: HashMap<String, String>,
    #[serde(default)]
    states: HashMap<String, PullRequestState>,
    /// number of changed files per PR, when GitHub reported one.
    #[serde(default)]
    changed_files: HashMap<String, u32>,
    /// PRs whose repository/pull request no longer resolves on GitHub (renamed,
    /// transferred, deleted, or inaccessible), hidden from every list.
    #[serde(default)]
    unavailable: HashSet<String>,
    /// PR keys already checked against GitHub during this CLI session.
    #[serde(skip)]
    session_checked: HashSet<String>,
    #[serde(skip)]
    path: Option<PathBuf>,
    #[serde(skip)]
    dirty: bool,
}

impl DiskPrCache {
    fn load(path: PathBuf) -> Self {
        let mut cache: Self = fs::read_to_string(&path)
            .ok()
            .and_then(|raw| serde_json::from_str(&raw).ok())
            .unwrap_or_default();
        cache.path = Some(path);
        cache.session_checked.clear();
        cache.dirty = false;
        cache
    }

    fn cache_key(key: &PrKey) -> String {
        format!("{}/{}#{}", key.0, key.1, key.2)
    }

    fn title(&self, key: &PrKey) -> Option<&str> {
        self.titles.get(&Self::cache_key(key)).map(String::as_str)
    }

    fn changed_files(&self, key: &PrKey) -> Option<u32> {
        self.changed_files.get(&Self::cache_key(key)).copied()
    }

    fn is_closed_or_merged(&self, key: &PrKey) -> bool {
        matches!(
            self.states.get(&Self::cache_key(key)),
            Some(PullRequestState::Merged | PullRequestState::Closed)
        )
    }

    fn is_unavailable(&self, key: &PrKey) -> bool {
        self.unavailable.contains(&Self::cache_key(key))
    }

    fn record_unavailable(&mut self, key: &PrKey) {
        let k = Self::cache_key(key);
        self.session_checked.insert(k.clone());
        if self.unavailable.insert(k) {
            self.dirty = true;
        }
    }

    /// Merged PRs are immutable on GitHub and skipped forever once persisted;
    /// non-merged PRs are verified live once per `vosh review` session so newly
    /// merged or closed PRs disappear immediately while avoiding redundant API calls.
    fn needs_fetch(&self, key: &PrKey) -> bool {
        let k = Self::cache_key(key);
        if self.states.get(&k) == Some(&PullRequestState::Merged) {
            return false;
        }
        !self.session_checked.contains(&k)
    }

    fn clear_session_checked(&mut self) {
        self.session_checked.clear();
    }

    fn record(&mut self, key: &PrKey, summary: PullRequestSummary) {
        let k = Self::cache_key(key);
        self.session_checked.insert(k.clone());
        if self.unavailable.remove(&k) {
            self.dirty = true;
        }
        if let Some(title) = summary.title
            && self.titles.get(&k).map(String::as_str) != Some(title.as_str())
        {
            self.titles.insert(k.clone(), title);
            self.dirty = true;
        }
        if self.states.get(&k) != Some(&summary.state) {
            self.states.insert(k.clone(), summary.state);
            self.dirty = true;
        }
        if let Some(files) = summary.changed_files
            && self.changed_files.get(&k) != Some(&files)
        {
            self.changed_files.insert(k, files);
            self.dirty = true;
        }
    }

    fn save_if_dirty(&mut self) {
        if !self.dirty {
            return;
        }
        let Some(path) = self.path.as_ref() else {
            return;
        };
        if let Some(parent) = path.parent() {
            let _ = fs::create_dir_all(parent);
        }
        if let Ok(payload) = serde_json::to_string_pretty(self)
            && fs::write(path, payload).is_ok()
        {
            #[cfg(unix)]
            {
                use std::os::unix::fs::PermissionsExt;
                let _ = fs::set_permissions(path, fs::Permissions::from_mode(0o600));
            }
            self.dirty = false;
        }
    }
}

fn pr_cache_path(db_path: &Path) -> PathBuf {
    db_path.with_file_name(PR_CACHE_FILE)
}

type PrCache = Arc<Mutex<DiskPrCache>>;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ReviewStatus {
    ToBeReviewed,
    Approved,
    ChangesRequested,
}

impl ReviewStatus {
    pub const ALL: [Self; 3] = [Self::ToBeReviewed, Self::Approved, Self::ChangesRequested];

    pub fn label(self) -> &'static str {
        match self {
            Self::ToBeReviewed => "To be reviewed",
            Self::Approved => "Approved",
            Self::ChangesRequested => "Changes requested",
        }
    }

    pub fn next(self) -> Self {
        match self {
            Self::ToBeReviewed => Self::Approved,
            Self::Approved => Self::ChangesRequested,
            Self::ChangesRequested => Self::ToBeReviewed,
        }
    }

    pub fn prev(self) -> Self {
        match self {
            Self::ToBeReviewed => Self::ChangesRequested,
            Self::Approved => Self::ToBeReviewed,
            Self::ChangesRequested => Self::Approved,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ReviewPost {
    /// representative (newest) WhatsApp message for this pull request.
    pub message_id: String,
    pub raw_text: String,
    pub sender_jid: Option<String>,
    pub from_me: bool,
    /// every WhatsApp review-request message posted for this pull request;
    /// replies and decisions are applied to each of them.
    pub targets: Vec<ReplyTarget>,
    /// number of files changed by the pull request, when GitHub reported one.
    pub changed_files: Option<u32>,
    pub owner: String,
    pub repository: String,
    /// canonical GitHub repo slug parsed from the PR URL (used for GitHub API lookups).
    pub url_repository: String,
    pub number: u64,
    pub url: String,
    pub title: Option<String>,
    pub sender: String,
    pub timestamp_secs: i64,
    pub status: ReviewStatus,
    pub has_approved_reply: bool,
    pub has_changes_requested_reply: bool,
    pub decision_by: Option<String>,
}

impl ReviewPost {
    pub fn key(&self) -> PrKey {
        (self.owner.clone(), self.url_repository.clone(), self.number)
    }

    pub fn reference(&self) -> String {
        format!("{}/{}#{}", self.owner, self.repository, self.number)
    }

    pub fn display_title(&self) -> &str {
        self.title.as_deref().unwrap_or("—")
    }

    pub fn search_label(&self) -> String {
        format!(
            "{} {} {} {} {}",
            self.repository,
            self.number,
            self.sender,
            self.display_title(),
            self.url
        )
    }

    pub fn status_text(&self) -> String {
        match self.status {
            ReviewStatus::ToBeReviewed => "Not cleared yet".to_string(),
            ReviewStatus::Approved => match &self.decision_by {
                Some(by) => format!("{APPROVED_REPLY} ({by})"),
                None => APPROVED_REPLY.to_string(),
            },
            ReviewStatus::ChangesRequested => match &self.decision_by {
                Some(by) => format!("Changes requested ({by})"),
                None => "Changes requested".to_string(),
            },
        }
    }
}

pub struct ReviewData {
    pub group_name: String,
    pub posts: Vec<ReviewPost>,
}

pub struct RefreshOutcome {
    pub data: ReviewData,
    pub added_messages: usize,
}

pub fn run() -> Result<()> {
    let target_group_label = whatsapp::decode_group_name(TARGET_TECH_GROUP);
    let session_holder: Arc<Mutex<Option<ReviewSession>>> = Arc::new(Mutex::new(None));
    let pr_cache: PrCache = Arc::new(Mutex::new(
        whatsapp::db_path()
            .map(|db| DiskPrCache::load(pr_cache_path(&db)))
            .unwrap_or_default(),
    ));
    let (live_tx, live_rx) = mpsc::channel::<ReviewData>();

    let load: tui::LoadReviewFn = {
        let session_holder = Arc::clone(&session_holder);
        let pr_cache = Arc::clone(&pr_cache);
        Arc::new(move || {
            let mut session = whatsapp::open_review_session(TARGET_TECH_GROUP)?;
            let initial = build_review_data(&session.initial, &pr_cache);

            // forward live/history snapshots from the WhatsApp worker to the TUI,
            // hydrating titles and filtering out merged/closed PRs via the cache.
            let (dummy_tx, updates_rx) = mpsc::channel();
            drop(dummy_tx);
            let worker_rx = std::mem::replace(&mut session.updates_rx, updates_rx);
            let forward_tx = live_tx.clone();
            let forward_cache = Arc::clone(&pr_cache);
            thread::spawn(move || {
                while let Ok(snapshot) = worker_rx.recv() {
                    let data = build_review_data(&snapshot, &forward_cache);
                    if forward_tx.send(data).is_err() {
                        break;
                    }
                }
            });

            *session_holder
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner()) = Some(session);
            Ok(initial)
        })
    };

    let refresh: tui::RefreshReviewFn = {
        let session_holder = Arc::clone(&session_holder);
        let pr_cache = Arc::clone(&pr_cache);
        Arc::new(move || {
            let (snapshot, added_messages) = {
                let guard = session_holder
                    .lock()
                    .unwrap_or_else(|poisoned| poisoned.into_inner());
                let session = guard
                    .as_ref()
                    .context("WhatsApp session is not connected")?;
                session.refresh()?
            };

            // re-check live GitHub PR state and title for all non-merged PRs.
            pr_cache
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner())
                .clear_session_checked();
            let data = build_review_data(&snapshot, &pr_cache);

            Ok(RefreshOutcome {
                data,
                added_messages,
            })
        })
    };

    let reply: tui::ReplyFn = {
        let session_holder = Arc::clone(&session_holder);
        Arc::new(move |post, reply_text| {
            let guard = session_holder
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            let session = guard
                .as_ref()
                .context("WhatsApp session is not connected")?;
            session.reply_to_message(build_reply_request(post, reply_text))
        })
    };

    let open: tui::OpenFn =
        Arc::new(|url| open::that(url).context("failed to open the pull request in your browser"));

    let outcome = tui::run_review_tui(&target_group_label, load, refresh, live_rx, reply, open);

    // drop the live WhatsApp session so SQLite, contacts, and group messages flush cleanly.
    drop(
        session_holder
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .take(),
    );

    match outcome? {
        tui::ReviewOutcome::Done(opened) => {
            match opened.as_slice() {
                [] => {}
                [url] => cliclack::log::success(format!("opened {url}"))?,
                urls => cliclack::log::success(format!("opened {} pull requests", urls.len()))?,
            }
            Ok(())
        }
        tui::ReviewOutcome::Failed(error) => Err(error),
    }
}

fn build_review_data(snapshot: &ReviewSnapshot, pr_cache: &PrCache) -> ReviewData {
    let mut posts = collect_review_posts(&snapshot.messages, &snapshot.senders);
    hydrate_and_filter_open_prs(&mut posts, pr_cache);
    ReviewData {
        group_name: snapshot.group_name.clone(),
        posts,
    }
}

fn hydrate_and_filter_open_prs(posts: &mut Vec<ReviewPost>, pr_cache: &PrCache) {
    hydrate_and_filter_open_prs_using(posts, pr_cache, fetch_summaries_with_github_token);
}

fn hydrate_and_filter_open_prs_using<F>(posts: &mut Vec<ReviewPost>, pr_cache: &PrCache, fetch: F)
where
    F: FnOnce(&[PrKey]) -> Result<PullRequestLookup>,
{
    let to_fetch: Vec<PrKey> = {
        let cache = pr_cache
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        let mut seen = HashSet::new();
        posts
            .iter()
            .map(ReviewPost::key)
            .filter(|key| cache.needs_fetch(key) && seen.insert(key.clone()))
            .collect()
    };

    if !to_fetch.is_empty()
        && let Ok(lookup) = fetch(&to_fetch)
        && (!lookup.summaries.is_empty() || !lookup.unresolved.is_empty())
    {
        let mut cache = pr_cache
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        for (key, summary) in lookup.summaries {
            cache.record(&key, summary);
        }
        for key in lookup.unresolved {
            cache.record_unavailable(&key);
        }
        cache.save_if_dirty();
    }

    let cache = pr_cache
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner());
    posts.retain(|post| {
        !cache.is_closed_or_merged(&post.key()) && !cache.is_unavailable(&post.key())
    });
    for post in posts.iter_mut() {
        if let Some(title) = cache.title(&post.key()) {
            post.title = Some(title.to_string());
        }
        post.changed_files = cache.changed_files(&post.key());
    }
}

fn fetch_summaries_with_github_token(prs: &[PrKey]) -> Result<PullRequestLookup> {
    let Some(token) = github_auth::access_token()? else {
        return Ok(PullRequestLookup::default());
    };

    match pulls::fetch_pull_request_summaries(&token, prs) {
        Ok(lookup) => Ok(lookup),
        Err(error) if github::is_unauthorized(&error) => {
            let Some(fresh_token) = github_auth::refresh_access_token(&token)? else {
                return Ok(PullRequestLookup::default());
            };
            pulls::fetch_pull_request_summaries(&fresh_token, prs)
        }
        Err(error) => Err(error),
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct ParsedReviewRequest {
    owner: String,
    repository: String,
    url_repository: String,
    number: u64,
    url: String,
}

/// longest bold label still treated as a repository display name.
const MAX_REPO_LABEL_CHARS: usize = 48;
/// how many non-empty lines a bold repository may sit above its PR link.
const MAX_REPO_LABEL_DISTANCE: usize = 3;
/// bare links are only trusted in short request-style messages; long status
/// updates often contain a PR link somewhere in their body.
const MAX_BARE_REVIEW_CHARS: usize = 500;
const MAX_BARE_REVIEW_LINES: usize = 8;

fn parse_pr_review_messages(text: &str, from_me: bool) -> Vec<ParsedReviewRequest> {
    // a decision message (sometimes a list of PR links followed by the approval
    // text) is a reply, not a new review request.
    if text.contains(APPROVED_REPLY) || text.contains(CHANGES_REQUESTED_REPLY) {
        return Vec::new();
    }

    let lines: Vec<&str> = text
        .lines()
        .map(str::trim)
        .filter(|line| !line.is_empty())
        .collect();

    if lines.is_empty() {
        return Vec::new();
    }

    let prs = extract_github_pr_urls(text);
    if prs.is_empty() {
        return Vec::new();
    }

    let has_header = lines.iter().any(|line| is_review_header(line));
    let url_line = lines
        .iter()
        .position(|line| extract_github_pr_url(line).is_some());
    let bold_repo = if has_header {
        url_line.and_then(|url_line| {
            lines
                .iter()
                .enumerate()
                .take(url_line)
                .find_map(|(line_index, line)| {
                    let distance = url_line.saturating_sub(line_index);
                    (distance <= MAX_REPO_LABEL_DISTANCE)
                        .then(|| repository_label(line, &prs[0].1, true))
                        .flatten()
                })
        })
    } else {
        // without the heading, the bold repository must lead the message; a
        // section title above it means this is not a review request template.
        lines
            .first()
            .and_then(|line| repository_label(line, &prs[0].1, false))
    };

    // our own messages need the explicit template so casual notes such as
    // "can we close this PR: <link>" are not listed as review requests.
    if from_me && !has_header && bold_repo.is_none() {
        return Vec::new();
    }

    // teammates often skip the header and repository entirely and just drop the
    // PR link, usually with an @mention or a one-line summary. Accept those
    // direct links while still ignoring unrelated chatter that merely mentions
    // a pull request URL in passing.
    if !has_header && bold_repo.is_none() && !looks_like_bare_review_request(&lines, text) {
        return Vec::new();
    }

    let repository = bold_repo.map(str::to_string);
    prs.into_iter()
        .map(|(owner, url_repository, number)| {
            let url = format!("https://github.com/{owner}/{url_repository}/pull/{number}");
            ParsedReviewRequest {
                owner,
                repository: repository.clone().unwrap_or_else(|| url_repository.clone()),
                url_repository,
                number,
                url,
            }
        })
        .collect()
}

/// true when a line is the "Request for PR review" heading, regardless of
/// casing, bold markers, or whether the sender used WhatsApp formatting.
fn is_review_header(line: &str) -> bool {
    line.trim()
        .trim_matches('*')
        .trim()
        .eq_ignore_ascii_case(REVIEW_HEADER_TEXT)
}

/// strips WhatsApp bold spans so a heading such as `⏳ *Pending review*` does
/// not count as review-request wording.
fn without_bold(line: &str) -> String {
    let mut plain = String::new();
    let mut in_bold = false;
    for ch in line.chars() {
        if ch == '*' {
            in_bold = !in_bold;
        } else if !in_bold {
            plain.push(ch);
        }
    }
    plain
}

/// the display repository from a standalone bold line such as `*cluster-admin*`.
/// Only short repo slugs and (for proper review templates) all-caps display
/// names qualify; section headings, titles, and sentences are ignored.
fn repository_label<'a>(
    line: &'a str,
    url_repository: &str,
    allow_display_name: bool,
) -> Option<&'a str> {
    let trimmed = line.trim();
    let inner = trimmed.strip_prefix('*')?.strip_suffix('*')?.trim();
    if inner.is_empty()
        || inner.contains('*')
        || is_review_header(inner)
        || extract_github_pr_url(inner).is_some()
    {
        return None;
    }

    if inner.eq_ignore_ascii_case(url_repository) {
        return Some(inner);
    }

    if inner.chars().count() > MAX_REPO_LABEL_CHARS
        || !inner
            .chars()
            .all(|ch| ch.is_alphanumeric() || matches!(ch, ' ' | '-' | '_' | '.'))
    {
        return None;
    }

    if inner.chars().any(char::is_whitespace) {
        // `*ACTIVITY TRACKER*` style display names only accompany the explicit
        // heading; a headerless bold section title is not a repository.
        let all_caps = !inner.chars().any(char::is_lowercase);
        return (allow_display_name && all_caps).then_some(inner);
    }

    // headerless labels must look like GitHub repo slugs (lowercase).
    (!inner.chars().any(char::is_uppercase)).then_some(inner)
}

/// review requests without the heading or a bold repository: a short message
/// with a leading PR link, an @mention, or plain wording asking for a PR review.
fn looks_like_bare_review_request(lines: &[&str], text: &str) -> bool {
    if text.chars().count() > MAX_BARE_REVIEW_CHARS || lines.len() > MAX_BARE_REVIEW_LINES {
        return false;
    }

    let starts_with_link = lines
        .first()
        .is_some_and(|line| extract_github_pr_url(line).is_some());
    let asks_for_review = lines
        .iter()
        .take(3)
        .map(|line| without_bold(line))
        .any(|line| asks_for_review(&line));
    starts_with_link || has_mention(text) || asks_for_review
}

fn has_mention(text: &str) -> bool {
    text.match_indices('@').any(|(index, _)| {
        text[index + 1..]
            .chars()
            .next()
            .is_some_and(|ch| ch.is_ascii_digit())
    })
}

fn asks_for_review(text: &str) -> bool {
    text.split(|ch: char| !ch.is_alphanumeric())
        .any(|word| word.eq_ignore_ascii_case("pr") || word.eq_ignore_ascii_case("review"))
}

fn extract_github_pr_urls(text: &str) -> Vec<(String, String, u64)> {
    let mut prs = Vec::new();
    for token in text.split_whitespace() {
        if let Some(parsed) = extract_github_pr_url(token)
            && !prs.contains(&parsed)
        {
            prs.push(parsed);
        }
    }
    prs
}

fn extract_github_pr_url(line: &str) -> Option<(String, String, u64)> {
    for token in line.split_whitespace() {
        let cleaned = token.trim_matches(|c: char| matches!(c, '<' | '>' | '(' | ')' | ',' | '.'));
        let rest = cleaned
            .strip_prefix("https://github.com/")
            .or_else(|| cleaned.strip_prefix("http://github.com/"))?;
        let parts: Vec<&str> = rest.trim_end_matches('/').split('/').collect();
        if parts.len() >= 4 && parts[2] == "pull" {
            let owner = parts[0].trim();
            let repo = parts[1].trim();
            let number_part = parts[3].split(['?', '#']).next().unwrap_or(parts[3]);
            if !owner.is_empty()
                && !repo.is_empty()
                && let Ok(number) = number_part.parse::<u64>()
            {
                return Some((owner.to_string(), repo.to_string(), number));
            }
        }
    }
    None
}

#[derive(Clone, Copy)]
enum DecisionKind {
    Approved,
    ChangesRequested,
}

fn classify_reply(text: &str) -> Option<DecisionKind> {
    match text.trim() {
        APPROVED_REPLY => Some(DecisionKind::Approved),
        CHANGES_REQUESTED_REPLY => Some(DecisionKind::ChangesRequested),
        _ => None,
    }
}

pub fn collect_review_posts(
    messages: &[StoredGroupMessage],
    senders: &SenderDirectory,
) -> Vec<ReviewPost> {
    let mut ordered: Vec<&StoredGroupMessage> = messages.iter().collect();
    ordered.sort_by(|a, b| {
        a.timestamp_secs
            .cmp(&b.timestamp_secs)
            .then_with(|| a.id.cmp(&b.id))
    });

    let mut posts: Vec<ReviewPost> = Vec::new();
    let mut index_by_key: HashMap<PrKey, usize> = HashMap::new();
    let mut keys_by_message_id: HashMap<String, Vec<PrKey>> = HashMap::new();

    for msg in &ordered {
        let parsed_requests = parse_pr_review_messages(&msg.text, msg.from_me);
        if parsed_requests.is_empty() {
            continue;
        }

        let target = ReplyTarget {
            message_id: msg.id.clone(),
            sender_jid: msg.sender_jid.clone(),
            from_me: msg.from_me,
            text: msg.text.clone(),
        };

        for parsed in parsed_requests {
            let key = (
                parsed.owner.clone(),
                parsed.url_repository.clone(),
                parsed.number,
            );
            let keys = keys_by_message_id.entry(msg.id.clone()).or_default();
            if !keys.contains(&key) {
                keys.push(key.clone());
            }

            if let Some(&idx) = index_by_key.get(&key) {
                // duplicate review request for a PR already posted in the group:
                // keep a single TUI row but remember every message to reply to.
                let post = &mut posts[idx];
                post.targets.push(target.clone());
                if msg.timestamp_secs >= post.timestamp_secs {
                    post.message_id = msg.id.clone();
                    post.raw_text = msg.text.clone();
                    post.sender_jid = msg.sender_jid.clone();
                    post.from_me = msg.from_me;
                    post.sender = senders.resolve(msg);
                    post.timestamp_secs = msg.timestamp_secs;
                    post.repository = parsed.repository;
                    post.url = parsed.url;
                }
            } else {
                let idx = posts.len();
                index_by_key.insert(key, idx);
                posts.push(ReviewPost {
                    message_id: msg.id.clone(),
                    raw_text: msg.text.clone(),
                    sender_jid: msg.sender_jid.clone(),
                    from_me: msg.from_me,
                    targets: vec![target.clone()],
                    changed_files: None,
                    owner: parsed.owner,
                    repository: parsed.repository,
                    url_repository: parsed.url_repository,
                    number: parsed.number,
                    url: parsed.url,
                    title: None,
                    sender: senders.resolve(msg),
                    timestamp_secs: msg.timestamp_secs,
                    status: ReviewStatus::ToBeReviewed,
                    has_approved_reply: false,
                    has_changes_requested_reply: false,
                    decision_by: None,
                });
            }
        }
    }

    for msg in &ordered {
        let Some(decision) = classify_reply(&msg.text) else {
            continue;
        };

        let mut target_indexes = Vec::new();
        if let Some(keys) = msg
            .reply_to_id
            .as_deref()
            .and_then(|id| keys_by_message_id.get(id))
        {
            for key in keys {
                if let Some(idx) = index_by_key.get(key) {
                    target_indexes.push(*idx);
                }
            }
        }

        if target_indexes.is_empty()
            && let Some(quoted) = msg.quoted_text.as_deref()
        {
            for parsed in parse_pr_review_messages(quoted, false) {
                let key = (parsed.owner, parsed.url_repository, parsed.number);
                if let Some(idx) = index_by_key.get(&key) {
                    target_indexes.push(*idx);
                } else if let Some((idx, _)) = posts.iter().enumerate().rev().find(|(_, post)| {
                    post.url == parsed.url && post.timestamp_secs <= msg.timestamp_secs
                }) {
                    target_indexes.push(idx);
                }
            }
        }

        target_indexes.sort_unstable();
        target_indexes.dedup();

        for idx in target_indexes {
            let post = &mut posts[idx];
            match decision {
                DecisionKind::Approved => {
                    post.has_approved_reply = true;
                    post.status = ReviewStatus::Approved;
                    post.decision_by = Some(senders.resolve(msg));
                }
                DecisionKind::ChangesRequested => {
                    post.has_changes_requested_reply = true;
                    post.status = ReviewStatus::ChangesRequested;
                    post.decision_by = Some(senders.resolve(msg));
                }
            }
        }
    }

    // newest PR review posts first.
    posts.sort_by(|a, b| {
        b.timestamp_secs
            .cmp(&a.timestamp_secs)
            .then_with(|| b.message_id.cmp(&a.message_id))
    });
    posts
}

/// builds a reply request that quotes every WhatsApp message for a pull request.
fn build_reply_request(post: &ReviewPost, reply_text: &str) -> ReplyRequest {
    ReplyRequest {
        targets: post.targets.clone(),
        reply_text: reply_text.to_string(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn msg(
        id: &str,
        sender: &str,
        ts: i64,
        text: &str,
        reply_to: Option<&str>,
    ) -> StoredGroupMessage {
        StoredGroupMessage {
            id: id.to_string(),
            chat_jid: "1203630001@g.us".to_string(),
            sender_jid: Some(format!("{sender}@s.whatsapp.net")),
            sender_alt_jid: None,
            push_name: Some(sender.to_string()),
            from_me: false,
            timestamp_secs: ts,
            text: text.to_string(),
            reply_to_id: reply_to.map(str::to_string),
            quoted_text: None,
        }
    }

    fn own_msg(id: &str, sender: &str, ts: i64, text: &str) -> StoredGroupMessage {
        let mut message = msg(id, sender, ts, text, None);
        message.from_me = true;
        message
    }

    fn parse_one(text: &str) -> Option<ParsedReviewRequest> {
        parse_pr_review_messages(text, false).into_iter().next()
    }

    #[test]
    fn parses_review_requests_without_mentions_and_without_header() {
        // the mention line is optional: the exact same message without any
        // @phone-number line must still appear in `vosh review`.
        let without_mentions = "*REQUEST FOR PR REVIEW*\n\n*surveys-page*\n\nhttps://github.com/introbotai/surveys-page/pull/11";
        let parsed = parse_one(without_mentions).expect("mentions are optional");
        assert_eq!(parsed.repository, "surveys-page");
        assert_eq!(parsed.number, 11);

        // teammates sometimes skip the header entirely and post the bold repo
        // plus the PR link, still followed by the optional mention line.
        let headerless = "*cluster-admin*\n\nhttps://github.com/introbotai/cluster-admin/pull/416\n\n@919381882252";
        let parsed = parse_one(headerless).expect("header is optional with a repo");
        assert_eq!(parsed.owner, "introbotai");
        assert_eq!(parsed.repository, "cluster-admin");
        assert_eq!(parsed.number, 416);

        // the header may appear after an introductory line.
        let header_later = "please review this\n\n*REQUEST FOR PR REVIEW*\n\n*zyntra*\n\nhttps://github.com/introbotai/zyntra/pull/14";
        let parsed = parse_one(header_later).expect("header can appear anywhere");
        assert_eq!(parsed.repository, "zyntra");
        assert_eq!(parsed.number, 14);

        // a casual PR link with no header, mention, or review wording is not a
        // review request.
        assert!(parse_one("check https://github.com/introbotai/zyntra/pull/14").is_none());
        // and neither is the approval reply text.
        assert!(parse_one(APPROVED_REPLY).is_none());
    }

    #[test]
    fn parses_pr_review_messages_with_or_without_mentions_and_title() {
        let with_mentions = "*REQUEST FOR PR REVIEW*\n\n*surveys-page*\n\nhttps://github.com/introbotai/surveys-page/pull/11\n\n@919381882252 @919921318237";
        let parsed = parse_one(with_mentions).expect("should parse with mentions");
        assert_eq!(parsed.owner, "introbotai");
        assert_eq!(parsed.repository, "surveys-page");
        assert_eq!(parsed.number, 11);
        assert_eq!(
            parsed.url,
            "https://github.com/introbotai/surveys-page/pull/11"
        );

        let without_mentions =
            "*REQUEST FOR PR REVIEW*\n\n*vosh*\n\nhttps://github.com/vsnthdev/vosh/pull/42";
        let parsed = parse_one(without_mentions).expect("should parse without mentions");
        assert_eq!(parsed.repository, "vosh");
        assert_eq!(parsed.number, 42);

        let with_title = "*REQUEST FOR PR REVIEW*\n\n*surveys-page*\n\nAdded adaptive views\n\nhttps://github.com/introbotai/surveys-page/pull/12 ";
        let parsed = parse_one(with_title).expect("should parse with title");
        assert_eq!(parsed.number, 12);

        let unrelated = "Hey check out https://github.com/introbotai/surveys-page/pull/11";
        assert!(parse_one(unrelated).is_none());
    }

    #[test]
    fn recognizes_every_header_spelling_without_using_it_as_the_repository() {
        // real messages use all of these spellings, with and without WhatsApp
        // bold markers; none of them may leak into the repository column.
        let messages = [
            "*REQUEST FOR PR REVIEW*\n\n*cluster-admin*\n\nhttps://github.com/introbotai/cluster-admin/pull/416",
            "*Request for PR Review*\n\n*cluster-admin*\n\nhttps://github.com/introbotai/cluster-admin/pull/416",
            "*Request for PR review*\n\n*cluster-admin*\n\nhttps://github.com/introbotai/cluster-admin/pull/416",
            "Request for PR review\n\ncluster-admin\n\nhttps://github.com/introbotai/cluster-admin/pull/416",
            "REQUEST FOR PR REVIEW\n\nhttps://github.com/introbotai/cluster-admin/pull/416",
        ];

        for text in messages {
            let parsed = parse_one(text).unwrap_or_else(|| panic!("should parse {text:?}"));
            assert_eq!(
                parsed.repository, "cluster-admin",
                "the header must never be the repository: {text:?}"
            );
            assert_eq!(parsed.number, 416);
        }
    }

    #[test]
    fn rejects_long_status_updates_and_section_headings_with_pr_links() {
        // a project status update can contain a PR link without being a review
        // request; its bold title must not become the repository either.
        let update = "*CLOUDINARY → CLOUDFLARE R2 MIGRATION: UPDATE*

✅ *Completed*
1. Cloudflare R2 setup is live: media.introbot.ai (public media), badges.introbot.ai and a private bucket for broadcast datasets
2. All 13,726 Cloudinary files are copied to R2 (0 failed, ~5.2 GB saved by compression)
3. All new uploads now go to R2 (blitz, tars, plastivision, socialai, cluster-admin, scan, exhibitor-portal, whatsapp widget)
4. Database: 12,524 rows / 18,876 Cloudinary links across 17 live columns now point to media.introbot.ai (logos, banners, email and broadcast templates, forms, badges, registration uploads). Revert files are kept
5. Hardcoded Cloudinary links replaced in exhibitor-portal, api-exhibitors, blitz, cluster-admin and api-gbb, all deployed
6. Final DB scan: Cloudinary links now remain only in history tables (sent emails, audit logs), and those keep working while the Cloudinary account is on the free plan

⏳ *Pending review*
broadcast-plan-page: Added target audience and dataset upload to broadcast plans
https://github.com/introbotai/broadcast-plan-page/pull/3

🔐 *Need access (MFA)*
The new puchka and tars images (R2 changes) are built and ready to deploy:
• puchka:f790962
• tars:d897640
To push them to the DigitalOcean registry (introbot-containers), I need registry write access, which needs MFA approval on the DO account. Please share a write token or approve the MFA so I can push and roll them out.

📅 *Next*
Watch Cloudinary usage for 14 days, then move it to the free plan (not closing the account, so old emails keep showing images).";
        assert!(
            parse_pr_review_messages(update, false).is_empty(),
            "a long status update must not become a review request"
        );

        // a short section heading directly above a PR link is still not a repo.
        let short_status = "⏳ *Pending review*

broadcast-plan-page: Added target audience and dataset upload to broadcast plans

https://github.com/introbotai/broadcast-plan-page/pull/3";
        assert!(parse_pr_review_messages(short_status, false).is_empty());

        let all_caps_heading = "*PENDING REVIEW*

broadcast-plan-page: Added target audience and dataset upload to broadcast plans

https://github.com/introbotai/broadcast-plan-page/pull/3";
        assert!(parse_pr_review_messages(all_caps_heading, false).is_empty());

        // a bold title on its own is not a repository either.
        let title_only =
            "*Added adaptive views*\n\nhttps://github.com/introbotai/surveys-page/pull/12";
        assert!(parse_pr_review_messages(title_only, false).is_empty());

        // a status title followed by a valid repo name is still not the
        // headerless review template (where the repo leads the message).
        let titled_status = "*MIGRATION UPDATE*

*cluster-admin*

https://github.com/introbotai/cluster-admin/pull/480";
        assert!(parse_pr_review_messages(titled_status, false).is_empty());
    }

    #[test]
    fn accepts_bare_pr_links_from_teammates_and_every_link_in_one_message() {
        // most review requests in the group are just a link plus an @mention.
        let bare_link = "https://github.com/introbotai/api-deployments/pull/114\n\n@133947178631336 api-deployments: reduce XLSX download turn around time by 10x";
        let parsed = parse_one(bare_link).expect("a bare link with a mention is a review request");
        assert_eq!(parsed.repository, "api-deployments");
        assert_eq!(parsed.number, 114);

        // teammates also bundle several PR links into one message.
        let bundled = "https://github.com/introbotai/api-deployments/pull/111\n\nhttps://github.com/introbotai/cluster-admin/pull/423\n\nCluster-admin: Add registration list download XLSX option\n\n@133947178631336";
        let parsed = parse_pr_review_messages(bundled, false);
        assert_eq!(
            parsed
                .iter()
                .map(|request| request.number)
                .collect::<Vec<_>>(),
            [111, 423],
            "every PR in a bundled request must get its own row"
        );

        // links hidden behind ordinary prose still count when they read as a PR
        // review request.
        let prose = "GBB api PR - https://github.com/introbotai/api-gbb/pull/49/changes\nGBB frontend code - https://github.com/introbotai/gbb-rica";
        let parsed = parse_one(prose).expect("PR wording counts as a review request");
        assert_eq!(parsed.number, 49);

        // our own bare "can we close this PR" notes are not review requests,
        // but review requests we send with the template are.
        let own_note = "@108525384667310 Can we close this PR as well: https://github.com/introbotai/gbb-5th-his/pull/24";
        assert!(parse_pr_review_messages(own_note, true).is_empty());
        let own_template =
            "*REQUEST FOR PR REVIEW*\n\n*vosh*\n\nhttps://github.com/vsnthdev/vosh/pull/42";
        assert_eq!(parse_pr_review_messages(own_template, true).len(), 1);

        // decision messages that list PR links are replies, not requests.
        let decision = "https://github.com/introbotai/api-exhibitors/pull/4\n\nCleared for merging ✅\n@113666611478614";
        assert!(parse_pr_review_messages(decision, false).is_empty());
    }

    #[test]
    fn collects_every_review_request_even_when_teammates_use_different_formats() {
        let messages = vec![
            msg(
                "m1",
                "Adarsh",
                100,
                "Request for PR review\n\ncluster-admin\n\nAdded Badges configuration tab\n\nhttps://github.com/introbotai/cluster-admin/pull/434",
                None,
            ),
            msg(
                "m2",
                "Tanish",
                200,
                "https://github.com/introbotai/api-deployments/pull/114\n\n@133947178631336 api-deployments: reduce XLSX download turn around time by 10x",
                None,
            ),
            msg(
                "m3",
                "Adarsh",
                300,
                "*Request for PR Review*\n\n*api-deployments*\n\nCreateQrScan routes\n\nhttps://github.com/introbotai/api-deployments/pull/103\n\n@133947178631336",
                None,
            ),
            msg(
                "m4",
                "Tanish",
                400,
                "*REQUEST FOR PR REVIEW*\n\n*api-exhibitors*\n\nAdded power supply custom CSV export\n\nhttps://github.com/introbotai/api-exhibitors/pull/34",
                None,
            ),
            // a later bare link for the same PR keeps one row with both targets.
            msg(
                "m5",
                "Vasanth",
                500,
                "https://github.com/introbotai/cluster-admin/pull/434",
                None,
            ),
            // a decision list must not reappear as a "to be reviewed" request.
            msg(
                "m6",
                "Mayur",
                600,
                "https://github.com/introbotai/api-exhibitors/pull/4\n\nCleared for merging ✅",
                None,
            ),
            // our own close request is not a review request either.
            own_msg(
                "m7",
                "Vasanth",
                700,
                "@108525384667310 Can we close this PR as well: https://github.com/introbotai/gbb-5th-his/pull/24",
            ),
        ];

        let posts = collect_review_posts(&messages, &SenderDirectory::default());
        assert_eq!(
            posts.iter().map(|post| post.number).collect::<Vec<_>>(),
            [434, 34, 103, 114],
            "every distinct PR review request should have its own row"
        );

        let cluster_admin = posts
            .iter()
            .find(|post| post.number == 434)
            .expect("plain-header request present");
        assert_eq!(
            cluster_admin.repository, "cluster-admin",
            "the header line must not be used as the repository"
        );
        assert_eq!(cluster_admin.targets.len(), 2);
        assert!(
            posts
                .iter()
                .all(|post| post.status == ReviewStatus::ToBeReviewed)
        );
    }

    #[test]
    fn classifies_to_be_reviewed_approved_and_changes_requested_replies() {
        let pr1_text = "*REQUEST FOR PR REVIEW*\n\n*cluster-admin*\n\nhttps://github.com/introbotai/cluster-admin/pull/416\n\n@919381882252";
        let pr2_text = "*REQUEST FOR PR REVIEW*\n\n*surveys-page*\n\nhttps://github.com/introbotai/surveys-page/pull/11\n\n@919921318237";
        let pr3_text = "*REQUEST FOR PR REVIEW*\n\n*zyntra*\n\nhttps://github.com/introbotai/zyntra/pull/14\n\n@919381882252";
        let pr4_text = "*REQUEST FOR PR REVIEW*\n\n*api-exhibitors*\n\nhttps://github.com/introbotai/api-exhibitors/pull/30\n\n@919381882252";

        let messages = vec![
            msg("m1", "Tanisheesh", 100, pr1_text, None),
            msg("m2", "Vallabh", 200, pr2_text, None),
            msg("m3", "Vegito", 300, pr3_text, None),
            msg("m4", "Vasanth", 400, pr4_text, None),
            msg("r0", "Mayur", 150, "looks good almost", Some("m1")),
            msg("r1", "Vasanth", 250, APPROVED_REPLY, Some("m2")),
            msg("r2", "Mayur", 350, CHANGES_REQUESTED_REPLY, Some("m3")),
            msg("r3", "Mayur", 420, CHANGES_REQUESTED_REPLY, Some("m4")),
            msg("r4", "Vasanth", 450, APPROVED_REPLY, Some("m4")),
        ];

        let posts = collect_review_posts(&messages, &SenderDirectory::default());
        assert_eq!(posts.len(), 4);

        assert_eq!(posts[0].message_id, "m4");
        assert_eq!(posts[0].status, ReviewStatus::Approved);
        assert!(posts[0].has_approved_reply);
        assert!(posts[0].has_changes_requested_reply);
        assert_eq!(posts[0].decision_by.as_deref(), Some("Vasanth"));

        assert_eq!(posts[1].message_id, "m3");
        assert_eq!(posts[1].status, ReviewStatus::ChangesRequested);
        assert!(!posts[1].has_approved_reply);
        assert!(posts[1].has_changes_requested_reply);
        assert_eq!(posts[1].decision_by.as_deref(), Some("Mayur"));

        assert_eq!(posts[2].message_id, "m2");
        assert_eq!(posts[2].status, ReviewStatus::Approved);
        assert!(posts[2].has_approved_reply);
        assert!(!posts[2].has_changes_requested_reply);

        assert_eq!(posts[3].message_id, "m1");
        assert_eq!(posts[3].sender, "Tanisheesh");
        assert_eq!(posts[3].status, ReviewStatus::ToBeReviewed);
        assert!(!posts[3].has_approved_reply);
        assert!(!posts[3].has_changes_requested_reply);
    }

    #[test]
    fn deduplicates_repeated_pr_messages_and_replies_to_every_target() {
        let pr_416 = "*REQUEST FOR PR REVIEW*\n\n*cluster-admin*\n\nhttps://github.com/introbotai/cluster-admin/pull/416\n\n@919381882252";
        let pr_11 = "*REQUEST FOR PR REVIEW*\n\n*surveys-page*\n\nhttps://github.com/introbotai/surveys-page/pull/11";

        let messages = vec![
            msg("d1", "Tanish", 100, pr_416, None),
            msg("m2", "Tanish", 200, pr_11, None),
            msg("d2", "Tanish", 300, pr_416, None),
        ];

        let posts = collect_review_posts(&messages, &SenderDirectory::default());
        assert_eq!(
            posts.len(),
            2,
            "duplicate PR messages collapse into one row"
        );

        let post_416 = posts
            .iter()
            .find(|post| post.number == 416)
            .expect("cluster-admin PR present");
        assert_eq!(
            post_416.message_id, "d2",
            "the newest duplicate represents the row"
        );
        assert_eq!(post_416.targets.len(), 2);
        assert_eq!(post_416.targets[0].message_id, "d1");
        assert_eq!(post_416.targets[1].message_id, "d2");

        let request = build_reply_request(post_416, APPROVED_REPLY);
        assert_eq!(request.reply_text, APPROVED_REPLY);
        assert_eq!(
            request
                .targets
                .iter()
                .map(|target| target.message_id.as_str())
                .collect::<Vec<_>>(),
            ["d1", "d2"],
            "a decision is sent to every duplicate WhatsApp message"
        );
    }

    #[test]
    fn reply_to_any_duplicate_message_classifies_the_single_merged_row() {
        let pr_416 = "*REQUEST FOR PR REVIEW*\n\n*cluster-admin*\n\nhttps://github.com/introbotai/cluster-admin/pull/416\n\n@919381882252";

        let messages = vec![
            msg("d1", "Tanish", 100, pr_416, None),
            msg("d2", "Tanish", 200, pr_416, None),
            msg("r1", "Vasanth", 300, APPROVED_REPLY, Some("d1")),
        ];

        let posts = collect_review_posts(&messages, &SenderDirectory::default());
        assert_eq!(posts.len(), 1);
        assert_eq!(posts[0].status, ReviewStatus::Approved);
        assert!(posts[0].has_approved_reply);
    }

    #[test]
    fn excludes_merged_and_closed_prs_and_caches_merged_state_on_disk() {
        let dir = std::env::temp_dir().join(format!("vosh-pr-cache-{}", rand::random::<u64>()));
        fs::create_dir_all(&dir).unwrap();
        let cache_path = dir.join(PR_CACHE_FILE);

        let messages = vec![
            msg(
                "m1",
                "Tanisheesh",
                100,
                "*REQUEST FOR PR REVIEW*\n\n*surveys-page*\n\nhttps://github.com/introbotai/surveys-page/pull/11",
                None,
            ),
            msg(
                "m2",
                "Vallabh",
                200,
                "*REQUEST FOR PR REVIEW*\n\n*cluster-admin*\n\nhttps://github.com/introbotai/cluster-admin/pull/416",
                None,
            ),
            msg(
                "m3",
                "Vegito",
                300,
                "*REQUEST FOR PR REVIEW*\n\n*zyntra*\n\nhttps://github.com/introbotai/zyntra/pull/14",
                None,
            ),
            // Even an approved PR in WhatsApp must be excluded once merged on GitHub.
            msg("r1", "Vasanth", 250, APPROVED_REPLY, Some("m2")),
        ];

        // First CLI run: #11 is OPEN, #416 is MERGED, #14 is CLOSED.
        let cache1 = Arc::new(Mutex::new(DiskPrCache::load(cache_path.clone())));
        let mut posts1 = collect_review_posts(&messages, &SenderDirectory::default());
        hydrate_and_filter_open_prs_using(&mut posts1, &cache1, |missing| {
            assert_eq!(missing.len(), 3);
            Ok(PullRequestLookup {
                summaries: HashMap::from([
                    (
                        ("introbotai".to_string(), "surveys-page".to_string(), 11),
                        PullRequestSummary {
                            title: Some("Added adaptive fullscreen views".to_string()),
                            state: PullRequestState::Open,
                            changed_files: Some(12),
                        },
                    ),
                    (
                        ("introbotai".to_string(), "cluster-admin".to_string(), 416),
                        PullRequestSummary {
                            title: Some("Show India company ranking completion".to_string()),
                            state: PullRequestState::Merged,
                            changed_files: Some(3),
                        },
                    ),
                    (
                        ("introbotai".to_string(), "zyntra".to_string(), 14),
                        PullRequestSummary {
                            title: Some("Forward webhook data".to_string()),
                            state: PullRequestState::Closed,
                            changed_files: Some(1),
                        },
                    ),
                ]),
                unresolved: HashSet::new(),
            })
        });

        // Only the OPEN PR (#11) remains; merged (#416) and closed (#14) are excluded.
        assert_eq!(posts1.len(), 1);
        assert_eq!(posts1[0].number, 11);
        assert_eq!(
            posts1[0].title.as_deref(),
            Some("Added adaptive fullscreen views")
        );
        assert_eq!(posts1[0].changed_files, Some(12));

        // Within the same session, re-hydrating does not re-fetch already-checked PRs.
        let mut posts1_again = collect_review_posts(&messages, &SenderDirectory::default());
        hydrate_and_filter_open_prs_using(&mut posts1_again, &cache1, |_| {
            panic!("should not re-fetch PRs already checked in this session")
        });
        assert_eq!(posts1_again.len(), 1);
        assert_eq!(posts1_again[0].number, 11);

        // Clearing `session_checked` (Shift+R refresh) re-fetches non-merged PRs
        // to pick up edited titles or newly merged/closed statuses while still
        // skipping already-persisted MERGED PRs.
        cache1.lock().unwrap().clear_session_checked();
        let mut posts1_refreshed = collect_review_posts(&messages, &SenderDirectory::default());
        let mut refresh_keys = Vec::new();
        hydrate_and_filter_open_prs_using(&mut posts1_refreshed, &cache1, |missing| {
            refresh_keys = missing.to_vec();
            Ok(PullRequestLookup {
                summaries: HashMap::from([
                    (
                        ("introbotai".to_string(), "surveys-page".to_string(), 11),
                        PullRequestSummary {
                            title: Some("Updated PR title".to_string()),
                            state: PullRequestState::Open,
                            changed_files: Some(5),
                        },
                    ),
                    (
                        ("introbotai".to_string(), "zyntra".to_string(), 14),
                        PullRequestSummary {
                            title: Some("Forward webhook data".to_string()),
                            state: PullRequestState::Closed,
                            changed_files: Some(1),
                        },
                    ),
                ]),
                unresolved: HashSet::new(),
            })
        });
        assert!(!refresh_keys.contains(&(
            "introbotai".to_string(),
            "cluster-admin".to_string(),
            416
        )));
        assert_eq!(posts1_refreshed.len(), 1);
        assert_eq!(
            posts1_refreshed[0].title.as_deref(),
            Some("Updated PR title")
        );
        assert_eq!(posts1_refreshed[0].changed_files, Some(5));

        // Second CLI run from disk: MERGED #416 is skipped permanently, while OPEN #11
        // and CLOSED #14 are re-checked (e.g. #11 has since been merged!).
        let cache2 = Arc::new(Mutex::new(DiskPrCache::load(cache_path.clone())));
        let mut posts2 = collect_review_posts(&messages, &SenderDirectory::default());
        let mut fetched_keys = Vec::new();
        hydrate_and_filter_open_prs_using(&mut posts2, &cache2, |missing| {
            fetched_keys = missing.to_vec();
            Ok(PullRequestLookup {
                summaries: HashMap::from([
                    (
                        ("introbotai".to_string(), "surveys-page".to_string(), 11),
                        PullRequestSummary {
                            title: Some("Added adaptive fullscreen views".to_string()),
                            state: PullRequestState::Merged,
                            changed_files: Some(12),
                        },
                    ),
                    (
                        ("introbotai".to_string(), "zyntra".to_string(), 14),
                        PullRequestSummary {
                            title: Some("Forward webhook data".to_string()),
                            state: PullRequestState::Closed,
                            changed_files: Some(1),
                        },
                    ),
                ]),
                unresolved: HashSet::new(),
            })
        });

        assert!(
            !fetched_keys.contains(&("introbotai".to_string(), "cluster-admin".to_string(), 416)),
            "persisted MERGED PRs should never be re-fetched"
        );
        assert!(fetched_keys.contains(&("introbotai".to_string(), "surveys-page".to_string(), 11)));
        assert!(
            posts2.is_empty(),
            "all PRs are now merged or closed and should be hidden"
        );

        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn hides_prs_whose_repository_or_pull_request_no_longer_resolves() {
        let dir = std::env::temp_dir().join(format!("vosh-pr-gone-{}", rand::random::<u64>()));
        fs::create_dir_all(&dir).unwrap();
        let cache_path = dir.join(PR_CACHE_FILE);

        let messages = vec![
            msg(
                "m1",
                "Tanish",
                100,
                "*REQUEST FOR PR REVIEW*\n\n*ACTIVITY TRACKER*\n\nhttps://github.com/introbotai/activity-tracker/pull/1",
                None,
            ),
            msg(
                "m2",
                "Tanish",
                200,
                "*REQUEST FOR PR REVIEW*\n\n*cluster-admin*\n\nhttps://github.com/introbotai/cluster-admin/pull/416",
                None,
            ),
        ];

        let old_key = ("introbotai".to_string(), "activity-tracker".to_string(), 1);
        let open_key = ("introbotai".to_string(), "cluster-admin".to_string(), 416);

        let cache = Arc::new(Mutex::new(DiskPrCache::load(cache_path.clone())));
        let mut posts = collect_review_posts(&messages, &SenderDirectory::default());
        hydrate_and_filter_open_prs_using(&mut posts, &cache, |missing| {
            assert_eq!(missing.len(), 2);
            Ok(PullRequestLookup {
                summaries: HashMap::from([(
                    open_key.clone(),
                    PullRequestSummary {
                        title: Some("Show India company ranking completion".to_string()),
                        state: PullRequestState::Open,
                        changed_files: Some(3),
                    },
                )]),
                // the repository was renamed: GraphQL returns null for the old slug.
                unresolved: HashSet::from([old_key.clone()]),
            })
        });

        assert_eq!(posts.len(), 1, "the renamed-repo PR must be hidden");
        assert_eq!(posts[0].number, 416);
        assert!(cache.lock().unwrap().is_unavailable(&old_key));

        // the unresolved PR is remembered as checked, so live WhatsApp updates do
        // not trigger a GitHub lookup for it again in this session.
        assert!(!cache.lock().unwrap().needs_fetch(&old_key));

        // Shift+R clears the session check and allows a retry; once GitHub resolves
        // it again, the PR becomes visible and the stale unavailable mark is dropped.
        cache.lock().unwrap().clear_session_checked();
        let mut refreshed = collect_review_posts(&messages, &SenderDirectory::default());
        hydrate_and_filter_open_prs_using(&mut refreshed, &cache, |missing| {
            assert!(missing.contains(&old_key));
            Ok(PullRequestLookup {
                summaries: HashMap::from([(
                    old_key.clone(),
                    PullRequestSummary {
                        title: Some("Activity Tracker".to_string()),
                        state: PullRequestState::Open,
                        changed_files: Some(1),
                    },
                )]),
                unresolved: HashSet::new(),
            })
        });
        assert_eq!(refreshed.len(), 2);
        assert!(!cache.lock().unwrap().is_unavailable(&old_key));

        let _ = fs::remove_dir_all(&dir);
    }
}
