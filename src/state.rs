use std::sync::atomic::{AtomicI64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, OnceLock};

use rusqlite::Connection;
use tokio::sync::{mpsc, watch};

use crate::claims;
use crate::config::{Config, StepKind};
use crate::github::{GitHub, PrEnd};
use crate::pipeline::{self, PrState};
use crate::queue::{self, Entry, Event, Outcome, Section};
use crate::slack::{self, escape, Slack};
use crate::time::now;

/// Shared by every request. The queue's version goes up on every change, which wakes the long-polls.
#[derive(Clone)]
pub struct AppState(Arc<Inner>);

struct Inner {
    db: Mutex<Connection>,
    version: watch::Sender<u64>,
    config: Arc<Config>,
    slack: Option<Slack>,
    /// Announcements also go here when it runs as a Fleetlayer plugin (published as events).
    announce: OnceLock<mpsc::UnboundedSender<String>>,
    /// When a GitHub sync last read every PR it tried (0: never).
    github_ok_at: AtomicI64,
    started_at: i64,
}

impl AppState {
    pub fn new(conn: Connection, config: Arc<Config>, slack: Option<Slack>, now: i64) -> queue::Result<Self> {
        queue::migrate(&conn)?;
        queue::refresh_seen(&conn, now)?;
        claims::refresh_seen(&conn, now)?;
        let (version, _) = watch::channel(1);
        Ok(Self(Arc::new(Inner {
            db: Mutex::new(conn),
            version,
            config,
            slack,
            announce: OnceLock::new(),
            github_ok_at: AtomicI64::new(0),
            started_at: now,
        })))
    }

    /// Never hold this across an await.
    pub fn db(&self) -> MutexGuard<'_, Connection> {
        self.0.db.lock().expect("database mutex poisoned")
    }

    pub fn config(&self) -> &Config {
        &self.0.config
    }

    pub fn version(&self) -> u64 {
        *self.0.version.borrow()
    }

    pub fn subscribe(&self) -> watch::Receiver<u64> {
        self.0.version.subscribe()
    }

    /// Call after every change to the queue.
    pub fn changed(&self) {
        self.0.version.send_modify(|v| *v += 1);
    }

    pub fn notify(&self, text: String) {
        if let Some(tx) = self.0.announce.get() {
            let _ = tx.send(text.clone());
        }
        if let Some(slack) = &self.0.slack {
            slack.post(text);
        }
    }

    /// Announcements also reach `tx` (as Slack-formatted text).
    pub fn announce_to(&self, tx: mpsc::UnboundedSender<String>) {
        let _ = self.0.announce.set(tx);
    }

    /// When the server started.
    pub fn started_at(&self) -> i64 {
        self.0.started_at
    }

    /// When a GitHub sync last read every PR it tried; 0 before the first.
    pub fn github_ok_at(&self) -> i64 {
        self.0.github_ok_at.load(Ordering::Relaxed)
    }

    /// Expires entries and Terraform claims whose clients are gone, and prunes old Done ones. The server runs it every
    /// few seconds.
    pub fn reap(&self, now: i64) -> queue::Result<Vec<Entry>> {
        let (expired, claims, next) = {
            let mut db = self.db();
            let timing = self.config().timing;
            let expired = queue::expire_stale(&mut db, now, timing.stale_after_secs, timing.waiting_stale_after_secs)?;
            let claims = claims::expire_stale(&mut db, now, self.config().timing.stale_after_secs)?;
            queue::prune(&db, now)?;
            claims::prune(&db, now)?;
            let next = queue::next_in_line(&db, now)?;
            (expired, claims, next)
        };
        if !claims.expired.is_empty() {
            self.changed();
        }
        for claim in &claims.expired {
            tracing::info!(claim = claim.id, components = %claim.components_label(), "claim expired");
            if let Some(component) = &claim.applying {
                self.notify(format!(
                    "{}: {} lost its claim on {} in the middle of applying `{component}`: no client for {}. \
                     Check the apply's state before anyone applies it again.",
                    escape(&self.config().claims.label),
                    escape(&claim.owner()),
                    escape(&claim.components_label()),
                    crate::time::human_duration(self.config().timing.stale_after_secs)
                ));
            }
        }
        for claim in &claims.granted {
            tracing::info!(claim = claim.id, components = %claim.components_label(), "claim granted");
        }
        if expired.is_empty() {
            return Ok(vec![]);
        }
        self.changed();
        for (section, entry) in &expired {
            tracing::info!(pr = entry.pr_number, section = section.as_str(), "entry expired");
            if *section == Section::Staging {
                self.notify(format!(
                    "{} lost {}: {}'s agent {} had no client connected for {}. {}",
                    slack::pr_link(entry),
                    self.config().holds,
                    slack::escape(&entry.person),
                    slack::escape(&entry.agent),
                    crate::time::human_duration(self.config().timing.stale_after_secs),
                    slack::next_line(next.as_ref())
                ));
            }
        }
        Ok(expired.into_iter().map(|(_, entry)| entry).collect())
    }

    /// Reads every active entry's PR from GitHub and applies what it shows. The server runs it every 5 minutes when it
    /// has a GitHub token: a waiting entry only shows its CI. A PR GitHub can't read keeps its entry as it is.
    pub async fn sync_github(&self, github: &GitHub) {
        self.sync_prs(github, None).await
    }

    /// Like `sync_github`, for the entries whose phases move the queue on: the one that holds the environment and the
    /// next in line. The server runs it at every poll (`timing.poll`), so those two cost a few reads each time and
    /// the rest of a long queue costs none.
    pub async fn sync_front(&self, github: &GitHub) {
        match self.front_prs() {
            Ok(front) if front.is_empty() => {}
            Ok(front) => self.sync_prs(github, Some(&front)).await,
            Err(e) => tracing::error!(error = %e, "listing the front entries for the GitHub sync failed"),
        }
    }

    /// Like `sync_github`, for only the active entries whose PR is in `only` (a webhook said something changed).
    pub async fn sync_prs(&self, github: &GitHub, only: Option<&[i64]>) {
        let active = match self.active_prs() {
            Ok(active) => active,
            Err(e) => return tracing::error!(error = %e, "listing entries for the GitHub sync failed"),
        };
        let active: Vec<(i64, i64)> =
            active.into_iter().filter(|(_, pr)| only.is_none_or(|only| only.contains(pr))).collect();
        let mut observed = Vec::with_capacity(active.len());
        let mut all_read = true;
        // Outside the database lock: each read takes a moment
        for (id, pr_number) in active {
            match github.pr(self.config(), pr_number).await {
                Ok(pr) => observed.push((id, pr)),
                Err(e) => {
                    all_read = false;
                    tracing::warn!(pr = pr_number, error = %e, "reading the PR from GitHub failed")
                }
            }
        }
        if all_read && only.is_none() {
            self.0.github_ok_at.store(now(), Ordering::Relaxed);
        }
        if let Err(e) = self.apply_github(&observed, now()) {
            tracing::error!(error = %e, "applying the GitHub sync failed");
        }
    }

    /// Reads each expired entry's PR from GitHub, in case its agent went on without the queue and shipped it. The
    /// server runs it every 5 minutes when it has a GitHub token.
    pub async fn sync_expired(&self, github: &GitHub) {
        let expired = match self.expired_prs() {
            Ok(expired) => expired,
            Err(e) => return tracing::error!(error = %e, "listing expired entries for the GitHub sync failed"),
        };
        let mut observed = Vec::with_capacity(expired.len());
        for (id, pr_number) in expired {
            match github.pr_end(pr_number).await {
                Ok(end) => observed.push((id, end)),
                Err(e) => tracing::warn!(pr = pr_number, error = %e, "reading the PR from GitHub failed"),
            }
        }
        self.apply_expired(&observed, now());
    }

    pub fn expired_prs(&self) -> queue::Result<Vec<(i64, i64)>> {
        queue::expired_prs(&self.db())
    }

    /// Applies how each expired entry's PR ended, and returns the entries that changed. Slack hears nothing: staging
    /// was freed when the entry expired.
    pub fn apply_expired(&self, observed: &[(i64, PrEnd)], now: i64) -> Vec<Entry> {
        let mut changed = Vec::new();
        {
            let db = self.db();
            for (id, end) in observed {
                match queue::observe_expired(&db, *id, *end, now) {
                    Ok(Some(entry)) => {
                        tracing::info!(
                            pr = entry.pr_number,
                            outcome = entry.outcome.map(Outcome::as_str),
                            "an expired entry's PR merged"
                        );
                        changed.push(entry);
                    }
                    Ok(None) => {}
                    Err(e) => {
                        tracing::error!(entry = id, error = %e, "applying how an expired entry's PR ended failed")
                    }
                }
            }
        }
        if !changed.is_empty() {
            self.changed();
        }
        changed
    }

    /// The PR numbers of the entry that holds the environment and of the first one waiting.
    pub fn front_prs(&self) -> queue::Result<Vec<i64>> {
        let db = self.db();
        let next = queue::next_in_line(&db, now())?;
        Ok(queue::staging(&db)?.iter().chain(next.iter()).map(|e| e.pr_number).collect())
    }

    /// (entry id, PR number) for every entry in Staging, Waiting or On hold.
    pub fn active_prs(&self) -> queue::Result<Vec<(i64, i64)>> {
        let db = self.db();
        let snapshot = queue::snapshot(&db)?;
        Ok(snapshot
            .staging
            .iter()
            .chain(&snapshot.waiting)
            .chain(&snapshot.on_hold)
            .map(|e| (e.id, e.pr_number))
            .collect())
    }

    /// Applies what GitHub shows for each entry's PR, and posts the events that people hear about.
    pub fn apply_github(&self, observed: &[(i64, PrState)], now: i64) -> queue::Result<Vec<Event>> {
        let (changed, events, next) = {
            let mut db = self.db();
            let mut changed = false;
            let mut events = Vec::new();
            for (id, pr) in observed {
                match queue::observe(&mut db, *id, pr, now) {
                    Ok(observed) => {
                        changed |= observed.changed;
                        events.extend(observed.event);
                    }
                    Err(e) => tracing::error!(entry = id, error = %e, "applying GitHub's view of the PR failed"),
                }
            }
            (changed, events, queue::next_in_line(&db, now)?)
        };
        if changed {
            self.changed();
        }
        for event in &events {
            self.announce(event, next.as_ref());
        }
        Ok(events)
    }

    fn announce(&self, event: &Event, next: Option<&Entry>) {
        let config = self.config();
        let text = match event {
            Event::Phase(entry) => {
                tracing::info!(pr = entry.pr_number, phase = %entry.phase, "phase changed");
                let pr = slack::pr_link(entry);
                match (entry.phase.as_str(), config.step(&entry.phase).map(|(_, s)| s)) {
                    (pipeline::DEPLOY_FAILED, _) => format!(
                        "{pr}: the deploy failed at `{}`. It still holds {}.",
                        escape(entry.failed_job.as_deref().unwrap_or("a deploy job")),
                        config.holds
                    ),
                    (_, Some(step)) if step.kind == StepKind::Report => {
                        format!("{pr} is live on {}, and its {} is running.", config.holds, escape(&step.label))
                    }
                    // Deploys after the first: the first one's start is the approval people just gave
                    (_, Some(step))
                        if step.kind == StepKind::Deploy
                            && config.steps.iter().position(|s| s.kind == StepKind::Deploy)
                                != config.step(&step.id).map(|(i, _)| i) =>
                    {
                        format!("{pr} is deploying to {}.", escape(&config.environments_label(&step.environments)))
                    }
                    _ => return,
                }
            }
            Event::Finished(section, entry) => {
                tracing::info!(
                    pr = entry.pr_number,
                    section = section.as_str(),
                    outcome = entry.outcome.map(Outcome::as_str),
                    "left the queue with its PR"
                );
                if *section != Section::Staging {
                    return;
                }
                let what = match entry.outcome {
                    Some(Outcome::Shipped) => format!("shipped: CI merged it, so {} is free", config.holds),
                    _ => format!("released {}: the PR was closed", config.holds),
                };
                format!("{} {what}. {}", slack::pr_link(entry), slack::next_line(next))
            }
        };
        self.notify(text);
    }
}
