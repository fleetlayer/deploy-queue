//! Where the holder's branch is in its pipeline, worked out from its head commit's CI jobs and the settings' steps.

use std::collections::{BTreeMap, BTreeSet};

use crate::config::{Config, StepKind};

/// The phase of an entry in Waiting.
pub const WAITING: &str = "waiting";
pub const ON_HOLD: &str = "on_hold";
/// A deploy job failed: `failed_job` names it.
pub const DEPLOY_FAILED: &str = "deploy_failed";
/// The report step (staging QA) failed. The branch keeps the environment while the fix goes in: a migration may
/// already have run there.
pub const REPORT_FAILED: &str = "report_failed";

/// What GitHub says about a PR right now.
#[derive(Debug, Clone, Default)]
pub struct PrState {
    pub head_sha: String,
    /// The branch it merges into (`main`).
    pub base: String,
    pub merged: bool,
    pub closed: bool,
    /// The head commit's combined CI: `pending`, `success`, `failure` or `error`.
    pub ci_state: String,
    /// Job name → its state on the head commit (`pending`, `success`, `failure`, `error`), already filtered by the
    /// settings' `ci`.
    pub jobs: BTreeMap<String, String>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DeployState {
    NotStarted,
    InProgress,
    Live,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Progress {
    /// The PR merged, or the shipped job succeeded.
    pub shipped: bool,
    /// A failed deploy job, and the step it belongs to.
    pub failed: Option<(String, usize)>,
    /// Each step's deploy state (NotStarted for steps that aren't deploys).
    pub deploys: Vec<DeployState>,
}

impl Progress {
    /// A deploy of the head commit has started, so a QA result for an earlier commit no longer applies.
    pub fn deploying(&self) -> bool {
        self.failed.is_some() || self.shipped || self.deploys.iter().any(|d| *d != DeployState::NotStarted)
    }
}

pub fn progress(config: &Config, pr: &PrState) -> Progress {
    let ok = |state: &str| state == "success";
    let deploys: Vec<DeployState> = config
        .steps
        .iter()
        .map(|step| {
            if step.kind != StepKind::Deploy {
                return DeployState::NotStarted;
            }
            let mut jobs = pr.jobs.iter().filter(|(job, _)| step.jobs.iter().any(|g| g.matches(job))).peekable();
            if jobs.peek().is_none() {
                return DeployState::NotStarted;
            }
            let all_done = jobs.all(|(_, state)| ok(state));
            let live = step.live.iter().all(|g| pr.jobs.iter().any(|(job, state)| g.matches(job) && ok(state)));
            if all_done && live {
                DeployState::Live
            } else {
                DeployState::InProgress
            }
        })
        .collect();
    let failed = pr
        .jobs
        .iter()
        .find(|(job, state)| {
            matches!(state.as_str(), "failure" | "error") && config.failure_jobs.iter().any(|g| g.matches(job))
        })
        .map(|(job, _)| {
            // The deploy step the job belongs to, else the first deploy step that isn't live
            let step = config
                .steps
                .iter()
                .position(|s| s.kind == StepKind::Deploy && s.jobs.iter().any(|g| g.matches(job)))
                .or_else(|| {
                    config
                        .steps
                        .iter()
                        .enumerate()
                        .position(|(i, s)| s.kind == StepKind::Deploy && deploys[i] != DeployState::Live)
                })
                .unwrap_or(config.steps.len().saturating_sub(1));
            (job.clone(), step)
        });
    let shipped =
        pr.merged || config.shipped_job.as_ref().is_some_and(|g| pr.jobs.iter().any(|(j, s)| g.matches(j) && ok(s)));
    Progress { shipped, failed, deploys }
}

/// The report (QA) result that still applies.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Report {
    Passed,
    Failed,
}

/// The holder's phase: a step's id, `deploy_failed` (with the job), or `report_failed`.
pub fn holder_phase(config: &Config, progress: &Progress, report: Option<Report>) -> (String, Option<String>) {
    if let Some((job, _)) = &progress.failed {
        return (DEPLOY_FAILED.into(), Some(job.clone()));
    }
    let later_deploy_started = |i: usize| progress.deploys[i + 1..].iter().any(|d| *d != DeployState::NotStarted);
    let report_index = config.report_step().map(|(i, _)| i);
    for (i, step) in config.steps.iter().enumerate() {
        match step.kind {
            StepKind::Approval => {
                if later_deploy_started(i) {
                    continue;
                }
                // A failed report before its fix deploys still shows as failed
                if report == Some(Report::Failed) && report_index.is_some_and(|r| r > i) {
                    return (REPORT_FAILED.into(), None);
                }
                return (step.id.clone(), None);
            }
            StepKind::Deploy => match progress.deploys[i] {
                DeployState::Live => continue,
                _ if later_deploy_started(i) => continue,
                DeployState::InProgress => return (step.id.clone(), None),
                DeployState::NotStarted => {
                    if report == Some(Report::Failed) && report_index.is_some_and(|r| r > i) {
                        return (REPORT_FAILED.into(), None);
                    }
                    return (step.id.clone(), None);
                }
            },
            StepKind::Report => match report {
                Some(Report::Passed) => continue,
                _ if later_deploy_started(i) => continue,
                Some(Report::Failed) => return (REPORT_FAILED.into(), None),
                None => return (step.id.clone(), None),
            },
            StepKind::Merge => return (step.id.clone(), None),
        }
    }
    (config.steps.last().map(|s| s.id.clone()).unwrap_or_default(), None)
}

/// The phase in words.
pub fn phase_label(config: &Config, phase: &str, failed_job: Option<&str>) -> String {
    match phase {
        WAITING => "Waiting".into(),
        ON_HOLD => "On hold".into(),
        DEPLOY_FAILED => match failed_job {
            Some(job) => format!("Deploy failed: {job}"),
            None => "Deploy failed".into(),
        },
        REPORT_FAILED => config.report_step().map(|(_, s)| s.failed_phase.clone()).unwrap_or_else(|| "Failed".into()),
        id => match config.step(id) {
            Some((_, step)) => match (&step.approval_in, step.kind) {
                (Some(tool), StepKind::Approval) => format!("{} in {tool}", step.phase),
                _ => step.phase.clone(),
            },
            None => id.replace('_', " "),
        },
    }
}

/// A class for the phase's colour on the page: its step's kind, or the special phase.
pub fn phase_class(config: &Config, phase: &str) -> &'static str {
    match phase {
        WAITING => "waiting",
        ON_HOLD => "on_hold",
        DEPLOY_FAILED | REPORT_FAILED => "failed",
        id => match config.step(id).map(|(_, s)| s.kind) {
            Some(StepKind::Approval) => "approval",
            Some(StepKind::Deploy) => "deploy",
            Some(StepKind::Report) => "report",
            Some(StepKind::Merge) => "merge",
            None => "waiting",
        },
    }
}

/// The step the holder is on for the page's track, and whether it waits, runs or failed.
pub fn track_position(config: &Config, phase: &str, failed_job: Option<&str>) -> Option<(usize, &'static str)> {
    match phase {
        WAITING | ON_HOLD => None,
        DEPLOY_FAILED => {
            let step = failed_job
                .and_then(|job| {
                    config
                        .steps
                        .iter()
                        .position(|s| s.kind == StepKind::Deploy && s.jobs.iter().any(|g| g.matches(job)))
                })
                .or_else(|| config.steps.iter().position(|s| s.kind == StepKind::Deploy))?;
            Some((step, "fail"))
        }
        REPORT_FAILED => config.report_step().map(|(i, _)| (i, "fail")),
        id => {
            let (i, step) = config.step(id)?;
            Some((i, if step.kind == StepKind::Approval { "wait" } else { "run" }))
        }
    }
}

/// The environments a phase is deploying to right now.
pub fn deploying_environments<'a>(config: &'a Config, phase: &str) -> Vec<&'a str> {
    match config.step(phase) {
        Some((_, step)) if step.kind == StepKind::Deploy => step.environments.iter().map(String::as_str).collect(),
        _ => vec![],
    }
}

/// The environments whose approval the holder waits on in this phase (an approval step's, and a failed report's
/// earlier deploy: its fix goes out there again).
pub fn approving_environments<'a>(config: &'a Config, phase: &str) -> Vec<&'a str> {
    if phase == REPORT_FAILED {
        let Some((r, _)) = config.report_step() else { return vec![] };
        return config.steps[..r]
            .iter()
            .rev()
            .find(|s| s.kind == StepKind::Deploy)
            .map(|s| s.environments.iter().map(String::as_str).collect())
            .unwrap_or_default();
    }
    match config.step(phase) {
        Some((_, step)) if step.kind == StepKind::Approval => step.environments.iter().map(String::as_str).collect(),
        _ => vec![],
    }
}

/// Of the environments an agent started approving, those whose deploy isn't live (or failed) yet.
pub fn still_deploying(config: &Config, progress: &Progress, environments: &[String]) -> Vec<String> {
    if progress.failed.is_some() || progress.shipped {
        return vec![];
    }
    environments
        .iter()
        .filter(|env| {
            config
                .steps
                .iter()
                .enumerate()
                .filter(|(_, s)| s.kind == StepKind::Deploy && s.environments.contains(env))
                .all(|(i, _)| progress.deploys[i] != DeployState::Live)
        })
        .cloned()
        .collect()
}

/// Every environment id the settings know, for checking what an agent sends.
pub fn known_environments(config: &Config) -> BTreeSet<&str> {
    config.environments.iter().map(|e| e.id.as_str()).collect()
}

#[cfg(test)]
mod tests {
    use std::path::Path;

    use super::*;

    fn config() -> Config {
        Config::parse(include_str!("../examples/deploy-queue.yaml"), Path::new("/tmp")).unwrap()
    }

    fn pr(jobs: &[(&str, &str)]) -> PrState {
        PrState {
            head_sha: "abc".into(),
            ci_state: "success".into(),
            jobs: jobs.iter().map(|(j, s)| (j.to_string(), s.to_string())).collect(),
            ..Default::default()
        }
    }

    fn phase(c: &Config, jobs: &[(&str, &str)], report: Option<Report>) -> String {
        holder_phase(c, &progress(c, &pr(jobs)), report).0
    }

    const STAGING_LIVE: [(&str, &str); 3] =
        [("build_release_staging", "success"), ("migrate_staging", "success"), ("promote_staging", "success")];

    #[test]
    fn follows_the_pipeline() {
        let c = config();
        assert_eq!(phase(&c, &[], None), "awaiting_staging_approval");
        assert_eq!(
            phase(&c, &[("build_release_staging", "success"), ("migrate_staging", "pending")], None),
            "deploying_staging"
        );
        assert_eq!(phase(&c, &STAGING_LIVE, None), "staging_qa");
        let mut web_pending = STAGING_LIVE.to_vec();
        web_pending.push(("promote_web_staging", "pending"));
        assert_eq!(phase(&c, &web_pending, None), "deploying_staging");
        assert_eq!(phase(&c, &STAGING_LIVE, Some(Report::Passed)), "awaiting_production_approval");
        assert_eq!(phase(&c, &STAGING_LIVE, Some(Report::Failed)), REPORT_FAILED);

        let mut production = STAGING_LIVE.to_vec();
        production.push(("build_release_us", "pending"));
        // Production started: the QA result doesn't hold it back
        assert_eq!(phase(&c, &production, None), "deploying_production");
        production.extend([
            ("build_release_us", "success"),
            ("migrate_us", "success"),
            ("promote_us", "success"),
            ("build_release_eu", "success"),
            ("migrate_eu", "success"),
            ("promote_eu", "success"),
        ]);
        assert_eq!(phase(&c, &production, Some(Report::Passed)), "merging");
        production.push(("merge_branch", "success"));
        assert!(progress(&c, &pr(&production)).shipped);
    }

    #[test]
    fn a_failed_report_shows_until_its_fix_deploys() {
        let c = config();
        assert_eq!(phase(&c, &[], Some(Report::Failed)), REPORT_FAILED);
        assert_eq!(phase(&c, &[("build_release_staging", "pending")], Some(Report::Failed)), "deploying_staging");
    }

    #[test]
    fn a_failed_deploy_job_fails_its_step() {
        let c = config();
        let p = progress(&c, &pr(&[("build_release_staging", "success"), ("migrate_staging", "failure")]));
        assert_eq!(p.failed, Some(("migrate_staging".into(), 1)));
        assert_eq!(holder_phase(&c, &p, None), (DEPLOY_FAILED.into(), Some("migrate_staging".into())));
        assert_eq!(track_position(&c, DEPLOY_FAILED, Some("migrate_us")), Some((4, "fail")));
        assert_eq!(
            progress(&c, &pr(&[("smoke_test_staging", "error")])).failed.map(|f| f.0),
            Some("smoke_test_staging".into())
        );
        // A failed test job isn't a deploy failure
        assert_eq!(progress(&c, &pr(&[("rspec", "failure")])).failed, None);
    }

    #[test]
    fn labels_and_environments() {
        let c = config();
        assert_eq!(
            phase_label(&c, "awaiting_production_approval", None),
            "Waiting for US and EU approval in the deploy tool"
        );
        assert_eq!(phase_label(&c, REPORT_FAILED, None), "QA failed: fixing");
        assert_eq!(phase_label(&c, DEPLOY_FAILED, Some("migrate_us")), "Deploy failed: migrate_us");
        assert_eq!(deploying_environments(&c, "deploying_production"), ["us", "eu"]);
        assert_eq!(approving_environments(&c, "awaiting_production_approval"), ["us", "eu"]);
        assert_eq!(approving_environments(&c, REPORT_FAILED), ["staging"]);
        let p = progress(&c, &pr(&STAGING_LIVE));
        assert_eq!(still_deploying(&c, &p, &["staging".into(), "us".into()]), ["us"]);
    }
}
