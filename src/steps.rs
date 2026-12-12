//! Each entry's session hears every step of its deploy: that it joined, its turn, each phase while it holds the
//! environment (an approval it waits for, a deploy, the report, a failed deploy, the merge), being put on hold, and
//! how it left (shipped, backed off, left, removed, expired). With these, a session in the queue needs no CI watcher
//! of its own for its deploy.
//!
//! A [`Tracker`] compares each entry's step with the one it last saw, after every change to the queue and every few
//! seconds (a turn can come from time alone, when the entry ahead goes away). Each new step is a [`Notice`], sent to
//! every sink: the entry's session through Fleetlayer when the queue runs as a plugin (`fleet.rs`), and the webhook
//! in the settings (`webhook.rs`), whose receiver routes it by the PR.

use std::collections::HashMap;
use std::time::Duration;

use serde::Serialize;
use tokio::sync::mpsc;

use crate::config::{Config, StepKind};
use crate::pipeline;
use crate::queue::{self, Entry, Outcome, Section, Snapshot};
use crate::state::AppState;
use crate::time::now;

/// One step of one entry, in words.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct Notice {
    /// Unique per step change: the entry, its step and when it changed. A receiver drops a repeat by it.
    pub id: String,
    pub entry: i64,
    pub pr: i64,
    pub pr_url: String,
    /// The step, stable for programs: `joined`, `turn`, `on_hold`, a step's id from the settings, `deploy_failed`,
    /// `report_failed`, or how it left (`shipped`, `backed_off`, `left`, `removed`, `expired`).
    pub step: String,
    /// The section the entry is in now.
    pub section: String,
    pub summary: String,
    /// The session that joined through Fleetlayer's tool, when it did; otherwise only the agent's name.
    #[serde(skip)]
    pub owner: Option<String>,
    pub agent: String,
}

/// Free text a person or CI chose (a note, a job's name), as it goes into another session's message: one line, no
/// control characters, at most 200 characters.
fn quoted(text: &str) -> String {
    let line: String = text.chars().map(|c| if c.is_control() { ' ' } else { c }).collect();
    let line = line.split_whitespace().collect::<Vec<_>>().join(" ");
    match line.char_indices().nth(200) {
        Some((i, _)) => format!("{}…", &line[..i]),
        None => line,
    }
}

/// The settings' report command for one PR.
fn report_command(config: &Config, pr: i64) -> String {
    config.report_command.replace("{cli}", &config.cli).replace("{pr}", &pr.to_string())
}

/// An entry's step: a key that changes when the step does, and the notice's words.
pub fn step(entry: &Entry, turn: bool, config: &Config) -> (String, String) {
    let pr = entry.pr_number;
    let holds = &config.holds;
    match entry.section {
        Section::Waiting if turn => (
            "turn".into(),
            format!(
                "It's PR #{pr}'s turn: {holds} is free and it's first in line. Rebase, wait for green CI, then take \
                 {holds} (`{} take {pr}`).",
                config.cli
            ),
        ),
        Section::Waiting => ("joined".into(), format!("PR #{pr} is in line for {holds}.")),
        Section::OnHold => (
            "on_hold".into(),
            format!("PR #{pr} is on hold: it keeps its entry but doesn't take {holds} until someone puts it back."),
        ),
        Section::Staging => {
            let label = quoted(&pipeline::phase_label(config, &entry.phase, entry.failed_job.as_deref()));
            let text = match (entry.phase.as_str(), config.step(&entry.phase).map(|(_, s)| s)) {
                (pipeline::DEPLOY_FAILED, _) => format!("PR #{pr}'s deploy failed ({label}). It still holds {holds}."),
                (_, Some(s)) if s.kind == StepKind::Report => format!(
                    "PR #{pr} is live on {holds}: its {} is yours to run, then report it ({}).",
                    s.label,
                    report_command(config, pr)
                ),
                (_, Some(s)) if s.kind == StepKind::Approval => format!("PR #{pr} holds {holds}: {label}."),
                _ => format!("PR #{pr}, on {holds}: {label}."),
            };
            // A deploy that fails again at another job is a new step
            (format!("{}:{}", entry.phase, entry.failed_job.as_deref().unwrap_or("")), text)
        }
        Section::Done => {
            let outcome = entry.outcome.map_or("done", Outcome::as_str);
            let note = entry
                .outcome_note
                .as_deref()
                .map(quoted)
                .filter(|n| !n.is_empty())
                .map(|n| format!(" ({n})"))
                .unwrap_or_default();
            let text = match entry.outcome {
                Some(Outcome::Shipped) => format!("PR #{pr} shipped: it's merged, and {holds} is free."),
                Some(Outcome::BackedOff) => format!("PR #{pr} gave {holds} back without shipping{note}."),
                Some(Outcome::Left) => format!("PR #{pr} left the queue{note}."),
                Some(Outcome::Removed) => format!("PR #{pr} was taken out of the queue{note}."),
                Some(Outcome::Expired) => format!(
                    "PR #{pr}'s entry expired: no client was connected for {}. Join again to get back in line.",
                    crate::time::human_duration(config.timing.stale_after_secs)
                ),
                None => format!("PR #{pr} is out of the queue{note}."),
            };
            (outcome.into(), text)
        }
    }
}

/// The step each entry was last seen at.
#[derive(Default)]
pub struct Tracker {
    last: HashMap<i64, String>,
    primed: bool,
}

impl Tracker {
    /// The notices for every entry whose step changed since the last call. The first call only learns where each
    /// entry is, so a restart doesn't repeat every step. An entry first seen in Done (it joined and left between two
    /// calls) is told how it left; one that's been gone from the snapshot is forgotten.
    pub fn changes(&mut self, snapshot: &Snapshot, turn: Option<i64>, config: &Config, at: i64) -> Vec<Notice> {
        let entries = snapshot.staging.iter().chain(&snapshot.waiting).chain(&snapshot.on_hold).chain(&snapshot.done);
        let mut seen = HashMap::new();
        let mut out = vec![];
        for entry in entries {
            let (key, summary) = step(entry, turn == Some(entry.id), config);
            let changed = self.last.get(&entry.id) != Some(&key);
            // An old Done entry, never seen active, needs no word
            let fresh = self.last.contains_key(&entry.id)
                || entry.section != Section::Done
                || entry.finished_at.is_some_and(|f| at - f < 600);
            if self.primed && changed && fresh {
                out.push(Notice {
                    id: format!("{}-{}-{at}", entry.id, key.trim_end_matches(':')),
                    entry: entry.id,
                    pr: entry.pr_number,
                    pr_url: entry.pr_url.clone(),
                    step: key.split(':').next().unwrap_or_default().to_string(),
                    section: entry.section.as_str().to_string(),
                    summary,
                    owner: entry.owner.clone(),
                    agent: entry.agent.clone(),
                });
            }
            seen.insert(entry.id, key);
        }
        self.last = seen;
        self.primed = true;
        out
    }
}

/// Watches the queue and sends each new step to every sink, until the process stops.
pub fn spawn(state: AppState, sinks: Vec<mpsc::UnboundedSender<Notice>>) {
    if sinks.is_empty() {
        return;
    }
    tokio::spawn(async move {
        let mut tracker = Tracker::default();
        let mut changes = state.subscribe();
        let mut tick = tokio::time::interval(Duration::from_secs(5));
        loop {
            let at = now();
            let read = {
                let db = state.db();
                queue::snapshot(&db).and_then(|s| {
                    let turn =
                        if s.staging.is_none() && s.paused.is_none() { queue::next_in_line(&db, at)? } else { None };
                    Ok((s, turn.map(|e| e.id)))
                })
            };
            match read {
                Ok((snapshot, turn)) => {
                    for notice in tracker.changes(&snapshot, turn, state.config(), at) {
                        tracing::info!(pr = notice.pr, step = %notice.step, "step notice");
                        for sink in &sinks {
                            let _ = sink.send(notice.clone());
                        }
                    }
                }
                Err(e) => tracing::error!(error = %e, "reading the queue for step notices failed"),
            }
            tokio::select! {
                _ = changes.changed() => {}
                _ = tick.tick() => {}
            }
        }
    });
}

#[cfg(test)]
mod tests {
    use super::*;

    fn entry(id: i64, section: Section, phase: &str) -> Entry {
        Entry {
            id,
            pr_number: 1000 + id,
            pr_url: format!("https://github.com/example-org/web-app/pull/{}", 1000 + id),
            pr_title: "A change".into(),
            branch: "a-change".into(),
            sha: "abc".into(),
            summary: String::new(),
            person: "Sam".into(),
            agent: "web-1".into(),
            host: String::new(),
            resume: String::new(),
            section,
            position: id,
            status: String::new(),
            status_at: 0,
            phase: phase.into(),
            phase_label: String::new(),
            phase_at: 0,
            ci_state: None,
            failed_job: None,
            qa_result: None,
            qa_sha: None,
            held_from: None,
            held_phase: None,
            joined_at: 0,
            took_at: None,
            finished_at: None,
            outcome: None,
            outcome_note: None,
            last_seen_at: 0,
            expires: true,
            deploy_racks: vec![],
            deploy_at: None,
            owner: Some("web-1@laptop".into()),
        }
    }

    fn snapshot(entries: Vec<Entry>) -> Snapshot {
        let mut s = Snapshot {
            staging: None,
            waiting: vec![],
            on_hold: vec![],
            done: vec![],
            terraform: crate::claims::Snapshot { held: vec![], waiting: vec![] },
            paused: None,
            resumed_at: None,
        };
        for e in entries {
            match e.section {
                Section::Staging => s.staging = Some(e),
                Section::Waiting => s.waiting.push(e),
                Section::OnHold => s.on_hold.push(e),
                Section::Done => s.done.push(e),
            }
        }
        s
    }

    fn steps(t: &mut Tracker, entries: Vec<Entry>, turn: Option<i64>, at: i64) -> Vec<(i64, String, String)> {
        let config = crate::config::install_example();
        t.changes(&snapshot(entries), turn, &config, at).into_iter().map(|n| (n.pr, n.step, n.summary)).collect()
    }

    /// One entry through the whole pipeline: every step is told once, in words, and nothing twice.
    #[test]
    fn every_step_of_a_deploy_is_told_once() {
        let mut t = Tracker::default();
        assert!(
            steps(&mut t, vec![entry(1, Section::Waiting, "waiting")], None, 100).is_empty(),
            "the first look only learns"
        );
        let joined = steps(
            &mut t,
            vec![entry(1, Section::Waiting, "waiting"), entry(2, Section::Waiting, "waiting")],
            None,
            101,
        );
        assert_eq!(joined, [(1002, "joined".into(), "PR #1002 is in line for staging.".into())]);
        let turn = steps(&mut t, vec![entry(2, Section::Waiting, "waiting")], Some(2), 102);
        assert_eq!(turn.len(), 1);
        assert_eq!(turn[0].1, "turn");
        assert!(turn[0].2.starts_with("It's PR #1002's turn: staging is free"), "{}", turn[0].2);
        assert!(steps(&mut t, vec![entry(2, Section::Waiting, "waiting")], Some(2), 103).is_empty(), "nothing twice");

        let phases = [
            ("awaiting_staging_approval", "PR #1002 holds staging: Waiting for staging approval."),
            ("deploying_staging", "PR #1002, on staging: Deploying to staging."),
            ("staging_qa", "PR #1002 is live on staging: its Staging QA is yours to run, then report it"),
            (
                "awaiting_production_approval",
                "PR #1002 holds staging: Waiting for US and EU approval in the deploy tool.",
            ),
            ("deploying_production", "PR #1002, on staging: Deploying to US and EU."),
            ("merging", "PR #1002, on staging: Live in US and EU: merging."),
        ];
        for (i, (phase, words)) in phases.iter().enumerate() {
            let s = steps(&mut t, vec![entry(2, Section::Staging, phase)], None, 110 + i as i64);
            assert_eq!(s.len(), 1, "{phase}");
            assert_eq!(s[0].1, *phase);
            assert!(s[0].2.starts_with(words), "{phase}: {}", s[0].2);
        }
        let mut failed = entry(2, Section::Staging, pipeline::DEPLOY_FAILED);
        failed.failed_job = Some("migrate_us".into());
        let s = steps(&mut t, vec![failed.clone()], None, 120);
        assert_eq!(s[0].2, "PR #1002's deploy failed (Deploy failed: migrate_us). It still holds staging.");
        failed.failed_job = Some("migrate_eu".into());
        assert_eq!(steps(&mut t, vec![failed], None, 121).len(), 1, "failing at another job is news");

        let mut shipped = entry(2, Section::Done, "merging");
        shipped.outcome = Some(Outcome::Shipped);
        shipped.finished_at = Some(130);
        let s = steps(&mut t, vec![shipped.clone()], None, 130);
        assert_eq!(s, [(1002, "shipped".into(), "PR #1002 shipped: it's merged, and staging is free.".into())]);
        assert!(steps(&mut t, vec![shipped], None, 131).is_empty());
    }

    /// Leaving and expiring are told, with the person's note; an old Done entry seen first after a restart isn't.
    #[test]
    fn how_an_entry_left_is_told_and_old_history_isnt() {
        let mut t = Tracker::default();
        let mut old = entry(1, Section::Done, "waiting");
        old.outcome = Some(Outcome::Shipped);
        old.finished_at = Some(0);
        steps(&mut t, vec![], None, 10_000);
        assert!(steps(&mut t, vec![old], None, 10_001).is_empty(), "history isn't news");

        let mut left = entry(2, Section::Done, "waiting");
        left.outcome = Some(Outcome::Left);
        left.outcome_note = Some("the PR was closed".into());
        left.finished_at = Some(10_002);
        let s = steps(&mut t, vec![left], None, 10_003);
        assert_eq!(s[0].2, "PR #1002 left the queue (the PR was closed).");

        let mut expired = entry(3, Section::Done, "waiting");
        expired.outcome = Some(Outcome::Expired);
        expired.finished_at = Some(10_004);
        let s = steps(&mut t, vec![expired], None, 10_005);
        assert_eq!(s[0].1, "expired");
        assert!(s[0].2.contains("Join again"), "{}", s[0].2);

        let s = steps(&mut t, vec![entry(4, Section::OnHold, "on_hold")], None, 10_006);
        assert_eq!(s[0].1, "on_hold");
    }

    /// A note or a job's name someone chose reaches another session as one short line.
    /// The report notice names the client's own command, from the settings, never a subcommand the server guesses.
    #[test]
    fn the_report_notice_names_the_settings_command() {
        let example = include_str!("../examples/deploy-queue.yaml");
        let qa = entry(2, Section::Staging, "staging_qa");
        let default = crate::config::Config::parse(example, std::path::Path::new("/tmp")).unwrap();
        assert!(step(&qa, false, &default).1.ends_with("report it (`bin/deploy-queue qa 1002 passed|failed`)."));
        let set =
            format!("{example}\nreport_command: \"`{{cli}} qa-passed {{pr}}`, or `{{cli}} qa-failed {{pr}} WHY`\"\n");
        let config = crate::config::Config::parse(&set, std::path::Path::new("/tmp")).unwrap();
        assert_eq!(
            step(&qa, false, &config).1,
            "PR #1002 is live on staging: its Staging QA is yours to run, then report it \
             (`bin/deploy-queue qa-passed 1002`, or `bin/deploy-queue qa-failed 1002 WHY`)."
        );
    }

    #[test]
    fn free_text_is_one_short_line() {
        assert_eq!(quoted("the PR\nwas\u{1b}[31m closed"), "the PR was [31m closed");
        let long = quoted(&"x".repeat(500));
        assert_eq!(long.chars().count(), 201);
        assert!(long.ends_with('…'));
        let mut left = entry(1, Section::Done, "waiting");
        left.outcome = Some(Outcome::Left);
        left.outcome_note = Some("a\nb".into());
        assert_eq!(step(&left, false, &crate::config::install_example()).1, "PR #1001 left the queue (a b).");
    }

    #[test]
    fn a_notice_carries_its_session_and_a_unique_id() {
        let mut t = Tracker::default();
        let config = crate::config::install_example();
        t.changes(&snapshot(vec![]), None, &config, 1);
        let n = t.changes(&snapshot(vec![entry(5, Section::Waiting, "waiting")]), Some(5), &config, 2);
        assert_eq!(n[0].owner.as_deref(), Some("web-1@laptop"));
        assert_eq!(n[0].id, "5-turn-2");
        assert_eq!(n[0].section, "waiting");
        let json = serde_json::to_value(&n[0]).unwrap();
        assert!(json.get("owner").is_none(), "who the session is never goes out in a webhook");
    }
}
