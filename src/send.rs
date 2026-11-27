// fetches the logged-in GitHub user's open pull requests inside a full-screen
// TUI, lets the user pick one or more PRs and WhatsApp tech-group members to
// @mention, sends formatted review messages, and returns to the PR list.

use std::sync::{Arc, Mutex};

use anyhow::{Context, Result, bail};

use crate::github;
use crate::login::github as github_auth;
use crate::login::whatsapp::{self, GroupSession};
use crate::pulls::{self, PullRequest};
use crate::tui::{self, BrowseOutcome, LoadedGroup, LoadedPullRequests, SentBatch};

const TARGET_WHATSAPP_GROUP: &str = "INT:%20Introbot%20Tech%20Team";
const GITHUB_SESSION_EXPIRED_MESSAGE: &str =
    "your GitHub session expired, run `vosh login github` again";

pub fn run() -> Result<()> {
    let target_group_label = whatsapp::decode_group_name(TARGET_WHATSAPP_GROUP);
    let whatsapp_session: Arc<Mutex<Option<GroupSession>>> = Arc::new(Mutex::new(None));

    let load_prs: tui::LoadPrsFn = Arc::new(load_user_pull_requests);
    let refresh_prs: tui::RefreshPrsFn = Arc::new(|login| {
        run_with_github_token(None, |token| {
            pulls::open_pull_requests_for_author(token, login)
        })
    });

    let load_members: tui::LoadMembersFn = {
        let whatsapp_session = Arc::clone(&whatsapp_session);
        Arc::new(move || {
            let session = whatsapp::open_group_session(TARGET_WHATSAPP_GROUP)?;
            let loaded = LoadedGroup {
                group_name: session.group_name.clone(),
                members: session.members.clone(),
            };
            *whatsapp_session
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner()) = Some(session);
            Ok(loaded)
        })
    };

    let send_batch: tui::SendBatchFn = {
        let whatsapp_session = Arc::clone(&whatsapp_session);
        Arc::new(move |pull_requests, mentions| {
            let base_texts: Vec<String> = pull_requests.iter().map(format_review_message).collect();
            let references: Vec<String> =
                pull_requests.iter().map(PullRequest::reference).collect();
            let urls: Vec<String> = pull_requests.iter().map(PullRequest::url).collect();

            let mut guard = whatsapp_session
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            if guard.is_none() {
                *guard = Some(whatsapp::open_group_session(TARGET_WHATSAPP_GROUP)?);
            }

            let result = guard
                .as_ref()
                .expect("WhatsApp session just initialized")
                .send_batch(base_texts, mentions.to_vec());

            match result {
                Ok(sent) => Ok(SentBatch {
                    references,
                    urls,
                    group_name: sent.group_name,
                    mentioned_names: sent.mentioned_names,
                }),
                Err(error) => {
                    // drop the failed session so a subsequent send reconnects cleanly.
                    guard.take();
                    Err(error)
                }
            }
        })
    };

    let outcome = tui::run_send_picker(
        &target_group_label,
        load_prs,
        refresh_prs,
        load_members,
        send_batch,
    );

    // drop the live WhatsApp session explicitly so SQLite & contacts flush
    // cleanly before printing the summary and exiting.
    drop(
        whatsapp_session
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .take(),
    );

    match outcome? {
        BrowseOutcome::Done(batches) => {
            let total_urls: Vec<String> = batches.iter().flat_map(|b| b.urls.clone()).collect();
            let group_name = batches
                .last()
                .map(|b| b.group_name.as_str())
                .unwrap_or(&target_group_label);

            match total_urls.as_slice() {
                [] => cliclack::log::info("quit without sending a pull request")?,
                [url] => cliclack::log::success(format!("sent {url} to {group_name}"))?,
                urls => cliclack::log::success(format!(
                    "sent {} pull requests to {group_name}",
                    urls.len()
                ))?,
            }
            Ok(())
        }
        BrowseOutcome::Failed(error) => Err(error),
    }
}

fn format_review_message(pull_request: &PullRequest) -> String {
    format!(
        "*REQUEST FOR PR REVIEW*\n\n*{}*\n\n{}",
        pull_request.repository,
        pull_request.url()
    )
}

fn load_user_pull_requests() -> Result<LoadedPullRequests> {
    let Some(session) = github_auth::session()? else {
        bail!("you're not authenticated with GitHub, run `vosh login github` first");
    };

    let pull_requests = run_with_github_token(Some(&session.token), |token| {
        pulls::open_pull_requests_for_author(token, &session.login)
    })?;

    Ok(LoadedPullRequests {
        login: session.login,
        pull_requests,
    })
}

fn run_with_github_token<T, F>(initial_token: Option<&str>, request: F) -> Result<T>
where
    F: FnMut(&str) -> Result<T>,
{
    run_with_github_token_using(
        initial_token,
        github_auth::access_token,
        github_auth::refresh_access_token,
        request,
    )
}

fn run_with_github_token_using<T, FAccess, FRefresh, FRequest>(
    initial_token: Option<&str>,
    get_access_token: FAccess,
    refresh_access_token: FRefresh,
    mut request: FRequest,
) -> Result<T>
where
    FAccess: FnOnce() -> Result<Option<String>>,
    FRefresh: FnOnce(&str) -> Result<Option<String>>,
    FRequest: FnMut(&str) -> Result<T>,
{
    let token = match initial_token {
        Some(token) => token.to_string(),
        None => get_access_token()?.context(GITHUB_SESSION_EXPIRED_MESSAGE)?,
    };

    match request(&token) {
        Ok(value) => Ok(value),
        Err(error) if github::is_unauthorized(&error) => {
            let fresh_token =
                refresh_access_token(&token)?.context(GITHUB_SESSION_EXPIRED_MESSAGE)?;
            request(&fresh_token)
        }
        Err(error) => Err(error),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn formats_whatsapp_review_message_with_exact_five_line_template() {
        let pr = PullRequest {
            number: 11,
            owner: "introbotai".to_string(),
            repository: "surveys-page".to_string(),
            title: "Added adaptive fullscreen views".to_string(),
            author: "vsnthdev".to_string(),
            updated: "2026-11-28 10:42".to_string(),
        };

        let message = format_review_message(&pr);
        assert_eq!(
            message,
            "*REQUEST FOR PR REVIEW*\n\n*surveys-page*\n\nhttps://github.com/introbotai/surveys-page/pull/11"
        );
        assert_eq!(message.lines().collect::<Vec<_>>().len(), 5);
    }

    #[test]
    fn retries_once_after_refreshing_on_401() {
        let mut seen = Vec::new();
        let value = run_with_github_token_using(
            Some("gho_expired"),
            || panic!("should not call get_access_token when initial_token is given"),
            |rejected| {
                assert_eq!(rejected, "gho_expired");
                Ok(Some("gho_fresh".to_string()))
            },
            |token| {
                seen.push(token.to_string());
                if token == "gho_expired" {
                    Err(ureq::Error::StatusCode(401)).context("api request failed")
                } else {
                    Ok(42)
                }
            },
        )
        .unwrap();

        assert_eq!(value, 42);
        assert_eq!(seen, vec!["gho_expired", "gho_fresh"]);
    }

    #[test]
    fn does_not_refresh_on_non_401_errors() {
        let error = run_with_github_token_using(
            None,
            || Ok(Some("gho_valid".to_string())),
            |_| panic!("should not refresh on 500 error"),
            |_| Err::<(), _>(ureq::Error::StatusCode(500)).context("server error"),
        )
        .unwrap_err();

        assert!(error.to_string().contains("server error"));
    }

    #[test]
    fn reports_expired_session_when_refresh_returns_none() {
        let error = run_with_github_token_using(
            Some("gho_expired"),
            || Ok(None),
            |_| Ok(None),
            |_| Err::<(), _>(ureq::Error::StatusCode(401)).context("unauthorized"),
        )
        .unwrap_err();

        assert_eq!(error.to_string(), GITHUB_SESSION_EXPIRED_MESSAGE);
    }
}
