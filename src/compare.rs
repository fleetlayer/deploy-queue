//! Runs beside another deploy queue server (an older version, or the one being replaced) and reports where this
//! version's reading of GitHub would show something different: the holder's phase, and each entry's CI. It only reads:
//! the other server's `/api/queue`, and GitHub. Run it for a day of real deploys before switching over.

use std::collections::VecDeque;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use axum::extract::State;
use axum::http::StatusCode;
use axum::routing::get;
use axum::{Json, Router};

use serde::Deserialize;
use serde_json::{json, Value};

use crate::config::Config;
use crate::github::GitHub;
use crate::pipeline::{self, Report};
use crate::time::now;

/// What the comparison has seen so far, served as JSON at `/`.
#[derive(Default)]
struct Findings {
    started_at: i64,
    rounds: u64,
    /// Reads where both agreed on everything they checked.
    same: u64,
    last_round_at: Option<i64>,
    /// The latest differences, newest last (at most 200).
    differences: VecDeque<(i64, String)>,
}

type Shared = Arc<Mutex<Findings>>;

/// Healthy while it compares: a round finished in the last 5 minutes (or it started less than 5 minutes ago). A
/// comparison that can't read the other server or GitHub fails it.
async fn up(State(f): State<Shared>) -> (StatusCode, &'static str) {
    let f = f.lock().expect("findings lock");
    let last = f.last_round_at.unwrap_or(f.started_at);
    if now() - last < 300 {
        (StatusCode::OK, "ok")
    } else {
        (StatusCode::SERVICE_UNAVAILABLE, "no comparison has finished for 5 minutes")
    }
}

async fn findings(State(f): State<Shared>) -> Json<Value> {
    let f = f.lock().expect("findings lock");
    Json(json!({
        "started_at": f.started_at,
        "rounds": f.rounds,
        "same": f.same,
        "last_round_at": f.last_round_at,
        "differences": f.differences.iter().map(|(at, d)| json!({"at": at, "difference": d})).collect::<Vec<_>>(),
    }))
}

#[derive(Debug, Deserialize)]
struct Queue {
    staging: Option<Entry>,
    #[serde(default)]
    waiting: Vec<Entry>,
}

#[derive(Debug, Deserialize)]
struct Entry {
    pr_number: i64,
    phase: String,
    ci_state: Option<String>,
    qa_result: Option<String>,
    qa_sha: Option<String>,
}

/// One difference between the other server and this version, or None when they agree.
pub fn holder_difference(config: &Config, other: &Value, pr: &pipeline::PrState) -> Option<String> {
    let entry: Entry = serde_json::from_value(other.clone()).ok()?;
    let progress = pipeline::progress(config, pr);
    if progress.shipped {
        // The other server releases it on its next read; nothing to compare
        return None;
    }
    let report = match (entry.qa_result.as_deref(), entry.qa_sha.as_deref()) {
        (Some("passed"), Some(sha)) if sha == pr.head_sha => Some(Report::Passed),
        (Some("failed"), Some(sha)) if sha == pr.head_sha => Some(Report::Failed),
        (Some("failed"), _) if !progress.deploying() => Some(Report::Failed),
        _ => None,
    };
    let (mine, _) = pipeline::holder_phase(config, &progress, report);
    // The earlier server's name for a failed report
    let theirs = if entry.phase == "qa_failed" { pipeline::REPORT_FAILED } else { entry.phase.as_str() };
    (mine != theirs).then(|| format!("PR #{}: the other server shows {theirs}, this version {mine}", entry.pr_number))
}

pub async fn run(config: &Config, github: &GitHub, other: &str) -> Result<(), Box<dyn std::error::Error>> {
    let shared: Shared = Arc::new(Mutex::new(Findings { started_at: now(), ..Default::default() }));
    let app = Router::new().route("/", get(findings)).route("/up", get(up)).with_state(shared.clone());
    let listener = tokio::net::TcpListener::bind(&config.server.listen).await?;
    tokio::spawn(async move {
        if let Err(e) = axum::serve(listener, app).await {
            tracing::error!(error = %e, "serving the findings failed");
        }
    });
    let client = reqwest::Client::builder().timeout(Duration::from_secs(20)).build().expect("HTTP client");
    let url = format!("{}/api/queue", other.trim_end_matches('/'));
    let mut tick = tokio::time::interval(Duration::from_secs(config.timing.poll_secs));
    loop {
        tick.tick().await;
        let queue: Value = match client.get(&url).send().await {
            Ok(r) => match r.json().await {
                Ok(q) => q,
                Err(e) => {
                    tracing::warn!(error = %e, "reading the other server's queue failed");
                    continue;
                }
            },
            Err(e) => {
                tracing::warn!(error = %e, "reading the other server's queue failed");
                continue;
            }
        };
        let Ok(parsed) = serde_json::from_value::<Queue>(queue.clone()) else {
            tracing::warn!("the other server's queue isn't in the shape this version reads");
            continue;
        };
        let mut checked = 0;
        let mut differences = vec![];
        if let Some(holder) = &parsed.staging {
            match github.pr(config, holder.pr_number).await {
                Ok(pr) => {
                    checked += 1;
                    differences.extend(holder_difference(config, &queue["staging"], &pr));
                }
                Err(e) => tracing::warn!(pr = holder.pr_number, error = %e, "reading the PR from GitHub failed"),
            }
        }
        for entry in &parsed.waiting {
            match github.pr(config, entry.pr_number).await {
                Ok(pr) => {
                    checked += 1;
                    if entry.ci_state.as_deref() != Some(pr.ci_state.as_str()) {
                        differences.push(format!(
                            "PR #{}: the other server shows CI {}, this version {}",
                            entry.pr_number,
                            entry.ci_state.as_deref().unwrap_or("unknown"),
                            pr.ci_state
                        ));
                    }
                }
                Err(e) => tracing::warn!(pr = entry.pr_number, error = %e, "reading the PR from GitHub failed"),
            }
        }
        let mut f = shared.lock().expect("findings lock");
        f.rounds += 1;
        f.last_round_at = Some(now());
        if differences.is_empty() {
            f.same += 1;
            tracing::info!(checked, "the same");
        }
        for d in differences {
            // A difference can be a moment's timing (the two read GitHub seconds apart): one that stays is real
            tracing::warn!(difference = %d, "differs");
            f.differences.push_back((now(), d));
            if f.differences.len() > 200 {
                f.differences.pop_front();
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn pr(jobs: &[(&str, &str)]) -> pipeline::PrState {
        pipeline::PrState {
            head_sha: "abc".into(),
            ci_state: "success".into(),
            jobs: jobs.iter().map(|(j, s)| (j.to_string(), s.to_string())).collect(),
            ..Default::default()
        }
    }

    #[test]
    fn compares_the_holders_phase() {
        let config = crate::config::install_example();
        let live =
            [("build_release_staging", "success"), ("migrate_staging", "success"), ("promote_staging", "success")];
        let theirs = json!({"pr_number": 7, "phase": "staging_qa", "ci_state": "success"});
        assert_eq!(holder_difference(&config, &theirs, &pr(&live)), None);
        let passed =
            json!({"pr_number": 7, "phase": "awaiting_production_approval", "qa_result": "passed", "qa_sha": "abc"});
        assert_eq!(holder_difference(&config, &passed, &pr(&live)), None);
        let failed = json!({"pr_number": 7, "phase": "qa_failed", "qa_result": "failed", "qa_sha": "abc"});
        assert_eq!(holder_difference(&config, &failed, &pr(&live)), None);
        let stale = json!({"pr_number": 7, "phase": "deploying_staging"});
        assert_eq!(
            holder_difference(&config, &stale, &pr(&live)).as_deref(),
            Some("PR #7: the other server shows deploying_staging, this version staging_qa")
        );
    }
}
