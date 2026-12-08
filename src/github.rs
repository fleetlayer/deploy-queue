//! Reads each queued PR and its head commit's CI from GitHub: commit statuses (many CI services report each job as
//! one) and, when the settings ask, check runs (GitHub Actions jobs).
//!
//! Every read is conditional: it sends the ETag of the last answer for that URL (`If-None-Match`), and GitHub answers
//! 304 when nothing changed. A 304 doesn't count against the token's hourly allowance, so a queue of idle PRs costs
//! almost nothing to keep reading.

use std::collections::{BTreeMap, HashMap};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use serde::de::DeserializeOwned;
use serde::Deserialize;

use crate::config::Config;
use crate::github_app::AppAuth;
use crate::pipeline::PrState;
use crate::time::parse_utc;

#[derive(Clone)]
pub struct GitHub {
    client: reqwest::Client,
    auth: Arc<Auth>,
    /// `owner/name`
    repo: String,
    api: String,
    /// The last answer for each URL, with its ETag: what a 304 stands for.
    answers: Arc<Mutex<HashMap<String, Answer>>>,
}

struct Answer {
    etag: String,
    body: String,
}

/// How the reads sign in.
pub enum Auth {
    /// A token: a person's, or a fine-grained token on their account. Reads count against their hourly allowance.
    Token(String),
    /// A GitHub App's installation: reads count against the app's own allowance.
    App(Box<AppAuth>),
}

/// More URLs than this and the remembered answers start over: head commits change, so old URLs are never asked again.
const MAX_ANSWERS: usize = 1000;

/// Whether a PR is still open, and if not, how it ended.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PrEnd {
    Open,
    /// When it merged, if GitHub says.
    Merged {
        at: Option<i64>,
    },
    Closed,
}

#[derive(Deserialize)]
struct Pull {
    head: Head,
    base: Base,
    merged: bool,
    merged_at: Option<String>,
    state: String,
}

#[derive(Deserialize)]
struct Head {
    sha: String,
}

#[derive(Deserialize)]
struct Base {
    #[serde(rename = "ref")]
    name: String,
}

#[derive(Deserialize)]
struct Combined {
    state: String,
    statuses: Vec<Status>,
}

#[derive(Debug, Deserialize)]
pub struct Status {
    pub context: String,
    pub state: String,
}

#[derive(Deserialize)]
struct CheckRuns {
    check_runs: Vec<CheckRun>,
}

#[derive(Debug, Deserialize)]
pub struct CheckRun {
    pub name: String,
    pub status: String,
    pub conclusion: Option<String>,
}

impl GitHub {
    pub fn new(auth: Auth, repo: String) -> Self {
        Self::with_api(auth, repo, "https://api.github.com".into())
    }

    /// For tests: a fake API.
    pub fn with_api(auth: Auth, repo: String, api: String) -> Self {
        let client = reqwest::Client::builder()
            .user_agent("fleetlayer-deploy-queue")
            .timeout(Duration::from_secs(15))
            .build()
            .expect("building the GitHub HTTP client");
        Self { client, auth: Arc::new(auth), repo, api, answers: Arc::default() }
    }

    pub fn repo(&self) -> &str {
        &self.repo
    }

    pub async fn pr(&self, config: &Config, number: i64) -> Result<PrState, String> {
        let pull: Pull = self.get(&format!("pulls/{number}")).await?;
        let combined: Combined = self.get(&format!("commits/{}/status?per_page=100", pull.head.sha)).await?;
        let mut jobs = job_states(config, &combined.statuses);
        let mut ci_state = combined.state;
        if config.ci.check_runs {
            let runs: CheckRuns = self.get(&format!("commits/{}/check-runs?per_page=100", pull.head.sha)).await?;
            let from_runs = check_run_states(config, &runs.check_runs);
            ci_state = combine(&ci_state, combined.statuses.is_empty(), &from_runs);
            jobs.extend(from_runs);
        }
        Ok(PrState {
            head_sha: pull.head.sha,
            base: pull.base.name,
            merged: pull.merged,
            closed: pull.state == "closed",
            ci_state,
            jobs,
        })
    }

    /// How a PR ended, without its CI jobs: one request.
    pub async fn pr_end(&self, number: i64) -> Result<PrEnd, String> {
        let pull: Pull = self.get(&format!("pulls/{number}")).await?;
        Ok(if pull.merged {
            PrEnd::Merged { at: pull.merged_at.as_deref().and_then(parse_utc) }
        } else if pull.state == "closed" {
            PrEnd::Closed
        } else {
            PrEnd::Open
        })
    }

    async fn get<T: DeserializeOwned>(&self, path: &str) -> Result<T, String> {
        let url = format!("{}/repos/{}/{path}", self.api, self.repo);
        let token = match &*self.auth {
            Auth::Token(token) => token.clone(),
            Auth::App(app) => app.token(&self.client, &self.api, &self.repo).await?,
        };
        let known = self.answers.lock().expect("lock").get(&url).map(|a| a.etag.clone());
        let mut request = self
            .client
            .get(&url)
            .bearer_auth(&token)
            .header("Accept", "application/vnd.github+json")
            .header("X-GitHub-Api-Version", "2022-11-28");
        if let Some(etag) = &known {
            request = request.header("If-None-Match", etag);
        }
        let response = request.send().await.map_err(|e| format!("GET {url}: {e}"))?;
        let status = response.status();
        if status == reqwest::StatusCode::NOT_MODIFIED {
            // Unchanged since the answer we kept. If that answer has gone meanwhile, the next read asks in full.
            let answers = self.answers.lock().expect("lock");
            let answer = answers.get(&url).ok_or_else(|| format!("GET {url}: 304 for an answer no longer kept"))?;
            return serde_json::from_str(&answer.body).map_err(|e| format!("GET {url}: {e}"));
        }
        if !status.is_success() {
            let body = response.text().await.unwrap_or_default();
            return Err(format!("GET {url}: HTTP {status}: {}", body.chars().take(200).collect::<String>()));
        }
        let etag = response.headers().get("etag").and_then(|v| v.to_str().ok()).map(str::to_owned);
        let body = response.text().await.map_err(|e| format!("GET {url}: {e}"))?;
        let parsed = serde_json::from_str(&body).map_err(|e| format!("GET {url}: {e}"))?;
        let mut answers = self.answers.lock().expect("lock");
        match etag {
            Some(etag) => {
                if answers.len() >= MAX_ANSWERS && !answers.contains_key(&url) {
                    answers.clear();
                }
                answers.insert(url, Answer { etag, body });
            }
            None => {
                answers.remove(&url);
            }
        }
        Ok(parsed)
    }
}

/// `ci/example: build_deploy/approve_deploy_staging` → `approve_deploy_staging`, for contexts that start with one
/// of the settings' prefixes (all of them when there are none). Ignored jobs are left out.
pub fn job_states(config: &Config, statuses: &[Status]) -> BTreeMap<String, String> {
    statuses
        .iter()
        .filter_map(|s| {
            let job = if config.ci.status_prefixes.is_empty() {
                s.context.as_str()
            } else {
                config.ci.status_prefixes.iter().find_map(|p| s.context.strip_prefix(p.as_str()))?
            };
            let job = job.rsplit('/').next().unwrap_or(job);
            config.reads_job(job).then(|| (job.to_string(), s.state.clone()))
        })
        .collect()
}

/// Check runs as job states: queued or running is `pending`; a finished run is `success` (also neutral and skipped)
/// or `failure`.
pub fn check_run_states(config: &Config, runs: &[CheckRun]) -> BTreeMap<String, String> {
    runs.iter()
        .filter(|r| config.reads_job(&r.name))
        .map(|r| {
            let state = match (r.status.as_str(), r.conclusion.as_deref()) {
                ("completed", Some("success" | "neutral" | "skipped")) => "success",
                ("completed", Some("cancelled" | "stale")) => "error",
                ("completed", _) => "failure",
                _ => "pending",
            };
            (r.name.clone(), state.to_string())
        })
        .collect()
}

/// The commit's CI overall, from its combined status and its check runs.
fn combine(status_state: &str, no_statuses: bool, runs: &BTreeMap<String, String>) -> String {
    let mut states: Vec<&str> = runs.values().map(String::as_str).collect();
    if !no_statuses {
        states.push(status_state);
    }
    if states.iter().any(|s| matches!(*s, "failure" | "error")) {
        "failure".into()
    } else if states.contains(&"pending") {
        "pending".into()
    } else if states.is_empty() {
        status_state.into()
    } else {
        "success".into()
    }
}

#[cfg(test)]
mod tests {
    use std::path::Path;

    use super::*;

    fn config() -> Config {
        Config::parse(include_str!("../examples/deploy-queue.yaml"), Path::new("/tmp")).unwrap()
    }

    #[test]
    fn reads_job_names_from_statuses() {
        let statuses: Vec<Status> = serde_json::from_str(
            r#"[{"context": "ci/example: promote_staging", "state": "pending"},
                {"context": "ci/example: build/approve_deploy_us", "state": "success"},
                {"context": "ci/example: build/migrate_us", "state": "success"},
                {"context": "CodeRabbit", "state": "success"}]"#,
        )
        .unwrap();
        let jobs = job_states(&config(), &statuses);
        assert_eq!(jobs.len(), 2, "{jobs:?}");
        assert_eq!(jobs["promote_staging"], "pending");
        assert_eq!(jobs["migrate_us"], "success");
    }

    #[test]
    fn reads_check_runs() {
        let runs: Vec<CheckRun> = serde_json::from_str(
            r#"[{"name": "test", "status": "completed", "conclusion": "success"},
                {"name": "deploy", "status": "in_progress", "conclusion": null},
                {"name": "lint", "status": "completed", "conclusion": "failure"}]"#,
        )
        .unwrap();
        let jobs = check_run_states(&config(), &runs);
        assert_eq!(jobs["test"], "success");
        assert_eq!(jobs["deploy"], "pending");
        assert_eq!(jobs["lint"], "failure");
        assert_eq!(combine("pending", true, &jobs), "failure");
        assert_eq!(combine("success", false, &BTreeMap::new()), "success");
    }

    /// A fake API with one PR. It answers 304 to a request that carries the current ETag, and counts the full answers.
    async fn fake_api(etag: Arc<Mutex<String>>, full: Arc<std::sync::atomic::AtomicUsize>) -> String {
        use axum::http::{HeaderMap, StatusCode};
        use axum::routing::get;
        let pull = move |headers: HeaderMap| {
            let (etag, full) = (etag.clone(), full.clone());
            async move {
                let current = etag.lock().unwrap().clone();
                if headers.get("if-none-match").and_then(|v| v.to_str().ok()) == Some(current.as_str()) {
                    return (StatusCode::NOT_MODIFIED, [("etag", current)], String::new());
                }
                full.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                let merged = current != "\"open\"";
                let body = serde_json::json!({
                    "head": {"sha": "abc"}, "base": {"ref": "main"}, "merged": merged, "merged_at": null,
                    "state": if merged { "closed" } else { "open" }
                });
                (StatusCode::OK, [("etag", current)], body.to_string())
            }
        };
        let app = axum::Router::new().route("/repos/example-org/web-app/pulls/7", get(pull));
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        format!("http://{addr}")
    }

    #[tokio::test]
    async fn an_unchanged_read_is_answered_from_the_kept_answer() {
        let etag = Arc::new(Mutex::new("\"open\"".to_string()));
        let full = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let api = fake_api(etag.clone(), full.clone()).await;
        let github = GitHub::with_api(Auth::Token("token".into()), "example-org/web-app".into(), api);

        assert_eq!(github.pr_end(7).await, Ok(PrEnd::Open));
        // Twice more, unchanged: GitHub answers 304 (which costs nothing), and the kept answer is read again
        assert_eq!(github.pr_end(7).await, Ok(PrEnd::Open));
        assert_eq!(github.pr_end(7).await, Ok(PrEnd::Open));
        assert_eq!(full.load(std::sync::atomic::Ordering::SeqCst), 1);

        // The PR merges: the ETag changes, so the read is answered in full and the new answer is kept
        *etag.lock().unwrap() = "\"merged\"".to_string();
        assert_eq!(github.pr_end(7).await, Ok(PrEnd::Merged { at: None }));
        assert_eq!(github.pr_end(7).await, Ok(PrEnd::Merged { at: None }));
        assert_eq!(full.load(std::sync::atomic::Ordering::SeqCst), 2);
    }
    #[tokio::test]
    async fn an_app_reads_with_its_installation_token_and_keeps_it_until_near_expiry() {
        use axum::http::{HeaderMap, StatusCode};
        use axum::routing::{get, post};
        use std::sync::atomic::{AtomicUsize, Ordering::SeqCst};
        let minted = Arc::new(AtomicUsize::new(0));
        let lookups = Arc::new(AtomicUsize::new(0));
        let bearer = |h: &HeaderMap| h.get("authorization").and_then(|v| v.to_str().ok()).unwrap_or("").to_string();
        let installation = {
            let lookups = lookups.clone();
            move |h: HeaderMap| {
                let lookups = lookups.clone();
                async move {
                    lookups.fetch_add(1, SeqCst);
                    // Signed with the app's JWT: three dot-separated parts
                    assert_eq!(bearer(&h).trim_start_matches("Bearer ").split('.').count(), 3);
                    (StatusCode::OK, r#"{"id": 42}"#)
                }
            }
        };
        let access_tokens = {
            let minted = minted.clone();
            move || {
                let minted = minted.clone();
                async move {
                    minted.fetch_add(1, SeqCst);
                    let body = serde_json::json!({"token": "ghs_installation", "expires_at": "2999-01-01T00:00:00Z"});
                    (StatusCode::CREATED, body.to_string())
                }
            }
        };
        let pull = move |h: HeaderMap| async move {
            if bearer(&h) != "Bearer ghs_installation" {
                return (StatusCode::UNAUTHORIZED, String::new());
            }
            let body = serde_json::json!({"head": {"sha": "abc"}, "base": {"ref": "main"}, "merged": false,
                "merged_at": null, "state": "open"});
            (StatusCode::OK, body.to_string())
        };
        let app = axum::Router::new()
            .route("/repos/example-org/web-app/installation", get(installation))
            .route("/app/installations/42/access_tokens", post(access_tokens))
            .route("/repos/example-org/web-app/pulls/7", get(pull));
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });

        let auth = AppAuth::new("123".into(), &crate::github_app::test_key(), None).unwrap();
        let github =
            GitHub::with_api(Auth::App(Box::new(auth)), "example-org/web-app".into(), format!("http://{addr}"));
        for _ in 0..3 {
            assert_eq!(github.pr_end(7).await, Ok(PrEnd::Open));
        }
        assert_eq!(minted.load(SeqCst), 1, "one installation token for every read until it nears expiry");
        assert_eq!(lookups.load(SeqCst), 1);
    }
}
