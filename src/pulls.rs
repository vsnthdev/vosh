// searches open pull requests authored by the authenticated GitHub user and
// fetches pull request titles and states via the GitHub API.

use std::collections::{HashMap, HashSet};
use std::thread;

use anyhow::{Context, Result};
use chrono::{DateTime, Local};
use serde::{Deserialize, Serialize};

use crate::github;

const SEARCH_URL: &str = "https://api.github.com/search/issues";
const GRAPHQL_URL: &str = "https://api.github.com/graphql";
const PER_PAGE: usize = 100;
// github's search api only returns the first 1000 results for a query.
const MAX_RESULTS: usize = 1000;
const METADATA_BATCH_SIZE: usize = 40;

type PrKey = (String, String, u64);

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum PullRequestState {
    Open,
    Closed,
    Merged,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PullRequestSummary {
    pub title: Option<String>,
    pub state: PullRequestState,
    /// number of files changed by the pull request.
    pub changed_files: Option<u32>,
}

/// result of a batched GitHub lookup: summaries for resolvable PRs plus keys
/// whose repository or pull request no longer exists (for example after a
/// repository rename), which should not be shown in `vosh review`.
#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub struct PullRequestLookup {
    pub summaries: HashMap<PrKey, PullRequestSummary>,
    pub unresolved: HashSet<PrKey>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PullRequest {
    pub number: u64,
    pub owner: String,
    pub repository: String,
    pub title: String,
    pub author: String,
    /// when the pull request was last updated, as local `YYYY-MM-DD HH:MM`.
    pub updated: String,
}

impl PullRequest {
    /// renders the searchable label: `{number} {repository} - {title} - {author}`.
    pub fn label(&self) -> String {
        format!(
            "{} {} - {} - {}",
            self.number, self.repository, self.title, self.author
        )
    }

    /// short display reference such as `owner/repository#42`.
    pub fn reference(&self) -> String {
        format!("{}/{}#{}", self.owner, self.repository, self.number)
    }

    /// the canonical web url that opens the pull request in a browser.
    pub fn url(&self) -> String {
        format!(
            "https://github.com/{}/{}/pull/{}",
            self.owner, self.repository, self.number
        )
    }
}

/// builds the GitHub search query for open pull requests authored by `login`.
fn author_query(login: &str) -> String {
    format!("author:{login} is:pr is:open")
}

/// fetches all open pull requests authored by `login` across every repository
/// the token can access, ordered by most recently updated first.
pub fn open_pull_requests_for_author(token: &str, login: &str) -> Result<Vec<PullRequest>> {
    let agent = github::agent();
    let query = author_query(login);
    let mut pull_requests = Vec::new();
    let mut page = 1;

    loop {
        let response: SearchResponse = agent
            .get(SEARCH_URL)
            .query("q", &query)
            // order the results by the most recently updated pull requests.
            .query("sort", "updated")
            .query("order", "desc")
            .query("per_page", PER_PAGE.to_string())
            .query("page", page.to_string())
            .header("Authorization", format!("Bearer {token}"))
            .header("Accept", "application/vnd.github+json")
            .header("User-Agent", github::USER_AGENT)
            .call()
            .context("failed to search for your open pull requests")?
            .body_mut()
            .read_json()
            .context("GitHub returned an unexpected pull request search response")?;

        let count = response.items.len();
        pull_requests.extend(response.items.into_iter().map(PullRequest::from));

        if count < PER_PAGE || pull_requests.len() >= MAX_RESULTS {
            break;
        }

        page += 1;
    }

    Ok(pull_requests)
}

/// fetches GitHub pull request titles and states (`OPEN`, `CLOSED`, `MERGED`)
/// for a batch of `(owner, repository, number)` tuples via the GitHub GraphQL
/// API in parallel batches. PRs whose repository/pull request no longer
/// resolves are reported in `unresolved` instead of failing the whole batch.
pub fn fetch_pull_request_summaries(token: &str, prs: &[PrKey]) -> Result<PullRequestLookup> {
    fetch_pull_request_summaries_from(GRAPHQL_URL, token, prs)
}

fn fetch_pull_request_summaries_from(
    graphql_url: &str,
    token: &str,
    prs: &[PrKey],
) -> Result<PullRequestLookup> {
    if prs.is_empty() {
        return Ok(PullRequestLookup::default());
    }

    let chunks: Vec<&[PrKey]> = prs.chunks(METADATA_BATCH_SIZE).collect();
    if chunks.len() == 1 {
        let agent = github::agent();
        return fetch_summaries_chunk(&agent, graphql_url, token, chunks[0]);
    }

    // execute multiple GraphQL batches in parallel so large uncached lists
    // complete in a single round-trip window.
    let chunk_results: Vec<Result<PullRequestLookup>> = thread::scope(|scope| {
        let handles: Vec<_> = chunks
            .into_iter()
            .map(|chunk| {
                scope.spawn(move || {
                    let agent = github::agent();
                    fetch_summaries_chunk(&agent, graphql_url, token, chunk)
                })
            })
            .collect();

        handles
            .into_iter()
            .map(|handle| {
                handle.join().unwrap_or_else(|_| {
                    Err(anyhow::anyhow!("GitHub pull request fetch worker panicked"))
                })
            })
            .collect()
    });

    let mut lookup = PullRequestLookup {
        summaries: HashMap::with_capacity(prs.len()),
        unresolved: HashSet::new(),
    };
    let mut first_error = None;
    for result in chunk_results {
        match result {
            Ok(batch) => {
                lookup.summaries.extend(batch.summaries);
                lookup.unresolved.extend(batch.unresolved);
            }
            Err(error) => {
                // propagate 401 immediately so the caller can refresh and retry.
                if github::is_unauthorized(&error) {
                    return Err(error);
                }
                if first_error.is_none() {
                    first_error = Some(error);
                }
            }
        }
    }

    if lookup.summaries.is_empty()
        && lookup.unresolved.is_empty()
        && let Some(error) = first_error
    {
        return Err(error);
    }

    Ok(lookup)
}

fn fetch_summaries_chunk(
    agent: &ureq::Agent,
    graphql_url: &str,
    token: &str,
    chunk: &[PrKey],
) -> Result<PullRequestLookup> {
    let query = build_summaries_graphql_query(chunk)?;
    let response: GraphQlSummariesResponse = agent
        .post(graphql_url)
        .header("Authorization", format!("Bearer {token}"))
        .header("Accept", "application/vnd.github+json")
        .header("User-Agent", github::USER_AGENT)
        .send_json(GraphQlRequest { query: &query })
        .context("failed to fetch pull request details from GitHub")?
        .body_mut()
        .read_json()
        .context("GitHub returned an unexpected GraphQL pull request response")?;

    let mut lookup = PullRequestLookup {
        summaries: HashMap::with_capacity(chunk.len()),
        unresolved: HashSet::new(),
    };
    parse_summaries_graphql_response(chunk, response, &mut lookup);
    Ok(lookup)
}

fn build_summaries_graphql_query(prs: &[(String, String, u64)]) -> Result<String> {
    let mut query = String::from("query {\n");
    for (index, (owner, repo, number)) in prs.iter().enumerate() {
        let owner_lit = serde_json::to_string(owner).context("failed to encode owner")?;
        let repo_lit = serde_json::to_string(repo).context("failed to encode repository")?;
        query.push_str(&format!(
            "  p{index}: repository(owner: {owner_lit}, name: {repo_lit}) {{ pullRequest(number: {number}) {{ title state changedFiles }} }}\n"
        ));
    }
    query.push('}');
    Ok(query)
}

fn parse_summaries_graphql_response(
    chunk: &[(String, String, u64)],
    response: GraphQlSummariesResponse,
    lookup: &mut PullRequestLookup,
) {
    let Some(data) = response.data else {
        // a fatal GraphQL failure is not evidence that the PR disappeared.
        return;
    };

    for (index, key) in chunk.iter().enumerate() {
        let alias = format!("p{index}");
        match data.get(&alias) {
            // repository(owner, name) returned null: the repository was renamed,
            // transferred, deleted, or is no longer accessible with this token.
            Some(None) => {
                lookup.unresolved.insert(key.clone());
            }
            Some(Some(repo)) => match &repo.pull_request {
                None => {
                    // repository resolved but the PR itself no longer exists.
                    lookup.unresolved.insert(key.clone());
                }
                Some(pr) => {
                    let trimmed = pr.title.trim();
                    let title = (!trimmed.is_empty()).then(|| trimmed.to_string());
                    lookup.summaries.insert(
                        key.clone(),
                        PullRequestSummary {
                            title,
                            state: pr.state,
                            changed_files: pr.changed_files,
                        },
                    );
                }
            },
            None => {}
        }
    }
}

#[derive(Serialize)]
struct GraphQlRequest<'a> {
    query: &'a str,
}

#[derive(Deserialize)]
struct GraphQlSummariesResponse {
    #[serde(default)]
    data: Option<HashMap<String, Option<GraphQlRepo>>>,
}

#[derive(Deserialize)]
struct GraphQlRepo {
    #[serde(rename = "pullRequest")]
    pull_request: Option<GraphQlPullRequest>,
}

#[derive(Deserialize)]
struct GraphQlPullRequest {
    title: String,
    state: PullRequestState,
    #[serde(rename = "changedFiles", default)]
    changed_files: Option<u32>,
}

impl From<SearchItem> for PullRequest {
    fn from(item: SearchItem) -> Self {
        // `repository_url` looks like `https://api.github.com/repos/{owner}/{repo}`.
        let mut parts = item.repository_url.rsplit('/');
        let repository = parts.next().unwrap_or_default().to_string();
        let owner = parts.next().unwrap_or_default().to_string();

        let author = item
            .user
            .map(|user| user.login)
            .unwrap_or_else(|| "ghost".to_string());

        Self {
            number: item.number,
            owner,
            repository,
            title: item.title,
            author,
            updated: format_updated(&item.updated_at),
        }
    }
}

/// renders GitHub's RFC 3339 `updated_at` as local `YYYY-MM-DD HH:MM`.
fn format_updated(updated_at: &str) -> String {
    DateTime::parse_from_rfc3339(updated_at)
        .map(|timestamp| {
            timestamp
                .with_timezone(&Local)
                .format("%Y-%m-%d %H:%M")
                .to_string()
        })
        .unwrap_or_else(|_| updated_at.to_string())
}

#[derive(Deserialize)]
struct SearchResponse {
    items: Vec<SearchItem>,
}

#[derive(Deserialize)]
struct SearchItem {
    number: u64,
    title: String,
    repository_url: String,
    updated_at: String,
    user: Option<SearchUser>,
}

#[derive(Deserialize)]
struct SearchUser {
    login: String,
}

#[cfg(test)]
mod tests {
    use super::*;

    fn pull_request() -> PullRequest {
        PullRequest {
            number: 42,
            owner: "vsnthdev".to_string(),
            repository: "mantu".to_string(),
            title: "Fix the thing".to_string(),
            author: "vsnthdev".to_string(),
            updated: "2026-11-19 10:42".to_string(),
        }
    }

    #[test]
    fn author_query_filters_open_prs_by_author() {
        assert_eq!(author_query("vsnthdev"), "author:vsnthdev is:pr is:open");
    }

    #[test]
    fn label_matches_display_format() {
        assert_eq!(
            pull_request().label(),
            "42 mantu - Fix the thing - vsnthdev"
        );
    }

    #[test]
    fn reference_and_url_point_at_the_pull_request() {
        assert_eq!(pull_request().reference(), "vsnthdev/mantu#42");
        assert_eq!(
            pull_request().url(),
            "https://github.com/vsnthdev/mantu/pull/42"
        );
    }

    #[test]
    fn search_item_splits_owner_and_repository() {
        let item = SearchItem {
            number: 7,
            title: "Fix the thing".to_string(),
            repository_url: "https://api.github.com/repos/introbotai/cluster-admin".to_string(),
            updated_at: "2026-11-19T10:42:00Z".to_string(),
            user: Some(SearchUser {
                login: "vsnthdev".to_string(),
            }),
        };

        let pull_request = PullRequest::from(item);
        assert_eq!(pull_request.owner, "introbotai");
        assert_eq!(pull_request.repository, "cluster-admin");
    }

    #[test]
    fn updated_timestamp_is_rendered_as_date_and_time() {
        let item = SearchItem {
            number: 7,
            title: "Fix the thing".to_string(),
            repository_url: "https://api.github.com/repos/introbotai/cluster-admin".to_string(),
            updated_at: "2026-11-19T10:42:00Z".to_string(),
            user: None,
        };

        let pull_request = PullRequest::from(item);
        assert_eq!(pull_request.updated.len(), 16, "YYYY-MM-DD HH:MM");
        assert!(pull_request.updated.contains(':'));
        assert!(!pull_request.updated.contains('T'));
    }

    #[test]
    fn unparseable_timestamps_are_kept_as_is() {
        assert_eq!(format_updated("not a timestamp"), "not a timestamp");
    }

    #[test]
    fn builds_and_parses_batched_graphql_pr_summaries_with_partial_nulls() {
        let chunk = vec![
            ("introbotai".to_string(), "surveys-page".to_string(), 11),
            ("introbotai".to_string(), "missing-repo".to_string(), 99),
            ("introbotai".to_string(), "cluster-admin".to_string(), 416),
            ("introbotai".to_string(), "zyntra".to_string(), 14),
            ("introbotai".to_string(), "archived".to_string(), 7),
        ];

        let query = build_summaries_graphql_query(&chunk).unwrap();
        assert!(query.contains("p0: repository(owner: \"introbotai\", name: \"surveys-page\")"));
        assert!(query.contains("pullRequest(number: 11) { title state changedFiles }"));
        assert!(query.contains("p2: repository(owner: \"introbotai\", name: \"cluster-admin\")"));

        let json = r#"{
            "data": {
                "p0": { "pullRequest": { "title": "Added adaptive fullscreen views", "state": "OPEN", "changedFiles": 12 } },
                "p1": null,
                "p2": { "pullRequest": { "title": "Show India company ranking completion", "state": "MERGED", "changedFiles": 3 } },
                "p3": { "pullRequest": { "title": "Forward webhook data", "state": "CLOSED", "changedFiles": 1 } },
                "p4": { "pullRequest": null }
            }
        }"#;
        let response: GraphQlSummariesResponse = serde_json::from_str(json).unwrap();
        let mut lookup = PullRequestLookup::default();
        parse_summaries_graphql_response(&chunk, response, &mut lookup);

        assert_eq!(
            lookup.summaries.get(&chunk[0]),
            Some(&PullRequestSummary {
                title: Some("Added adaptive fullscreen views".to_string()),
                state: PullRequestState::Open,
                changed_files: Some(12),
            })
        );
        assert!(!lookup.summaries.contains_key(&chunk[1]));
        assert_eq!(
            lookup.summaries.get(&chunk[2]),
            Some(&PullRequestSummary {
                title: Some("Show India company ranking completion".to_string()),
                state: PullRequestState::Merged,
                changed_files: Some(3),
            })
        );
        assert_eq!(
            lookup.summaries.get(&chunk[3]),
            Some(&PullRequestSummary {
                title: Some("Forward webhook data".to_string()),
                state: PullRequestState::Closed,
                changed_files: Some(1),
            })
        );
        // a null repository and a null pull request are both reported as gone.
        assert!(lookup.unresolved.contains(&chunk[1]));
        assert!(lookup.unresolved.contains(&chunk[4]));
        assert_eq!(lookup.unresolved.len(), 2);
    }

    #[test]
    fn fetches_multiple_graphql_batches_in_parallel_over_http() {
        use std::io::{Read, Write};
        use std::net::TcpListener;

        let listener = TcpListener::bind("127.0.0.1:0").expect("bind test graphql server");
        let addr = listener.local_addr().unwrap();

        // 45 PRs -> splits into 2 parallel batches (40 + 5).
        let prs: Vec<(String, String, u64)> = (1..=45)
            .map(|n| ("introbotai".to_string(), "repo".to_string(), n))
            .collect();

        let server = thread::spawn(move || {
            let mut handlers = Vec::new();
            for _ in 0..2 {
                let (mut stream, _) = listener.accept().expect("accept batch");
                handlers.push(thread::spawn(move || {
                    let mut buf = [0u8; 8192];
                    let mut req = Vec::new();
                    loop {
                        let n = stream.read(&mut buf).unwrap_or(0);
                        if n == 0 {
                            break;
                        }
                        req.extend_from_slice(&buf[..n]);
                        let text = String::from_utf8_lossy(&req);
                        if let Some(end) = text.find("\r\n\r\n") {
                            let content_len = text[..end]
                                .lines()
                                .find_map(|l| {
                                    let (k, v) = l.split_once(':')?;
                                    k.eq_ignore_ascii_case("content-length")
                                        .then(|| v.trim().parse::<usize>().ok())?
                                })
                                .unwrap_or(0);
                            if req.len() >= end + 4 + content_len {
                                break;
                            }
                        }
                    }

                    let text = String::from_utf8_lossy(&req);
                    let body_part = text.split_once("\r\n\r\n").map(|(_, b)| b).unwrap_or("");
                    let is_second_batch = body_part.contains("number: 45");
                    let count = if is_second_batch { 5 } else { 40 };
                    let start = if is_second_batch { 41 } else { 1 };
                    let entries: Vec<String> = (0..count)
                        .map(|i| {
                            let number = start + i;
                            let state = if number == 45 { "MERGED" } else { "OPEN" };
                            format!(
                                "\"p{i}\": {{\"pullRequest\": {{\"title\": \"PR #{number}\", \"state\": \"{state}\", \"changedFiles\": {number}}}}}"
                            )
                        })
                        .collect();
                    let json = format!("{{\"data\": {{{}}}}}", entries.join(","));
                    let resp = format!(
                        "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{json}",
                        json.len()
                    );
                    let _ = stream.write_all(resp.as_bytes());
                }));
            }
            for h in handlers {
                h.join().unwrap();
            }
        });

        let url = format!("http://{addr}/graphql");
        let lookup = fetch_pull_request_summaries_from(&url, "gho_test", &prs).unwrap();
        server.join().unwrap();

        assert!(lookup.unresolved.is_empty());
        assert_eq!(lookup.summaries.len(), 45);
        assert_eq!(
            lookup.summaries.get(&prs[0]),
            Some(&PullRequestSummary {
                title: Some("PR #1".to_string()),
                state: PullRequestState::Open,
                changed_files: Some(1),
            })
        );
        assert_eq!(
            lookup.summaries.get(&prs[44]),
            Some(&PullRequestSummary {
                title: Some("PR #45".to_string()),
                state: PullRequestState::Merged,
                changed_files: Some(45),
            })
        );
    }
}
