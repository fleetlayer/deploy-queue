//! The queue's rules. Every change runs in one SQLite transaction, so two agents can't both take staging.

use std::collections::BTreeSet;
use std::fmt;
use std::str::FromStr;

use rusqlite::types::{FromSql, FromSqlError, FromSqlResult, ToSql, ToSqlOutput, ValueRef};
use rusqlite::{params, Connection, OptionalExtension, Row};
use serde::{Deserialize, Serialize};

use crate::claims;
use crate::config::current;
use crate::github::PrEnd;
use crate::pause::{self, Pause};
use crate::pipeline::{self, PrState, Report};
use crate::time::human_duration;

/// Done entries older than this are deleted.
const KEEP_DONE_SECS: i64 = 30 * 24 * 60 * 60;
/// How many Done entries the page and the API list.
pub const DONE_LIMIT: i64 = 20;
/// Recorded changes older than this are deleted.
const KEEP_CHANGES_SECS: i64 = 365 * 24 * 60 * 60;
/// How many recorded changes the API lists.
pub const CHANGES_LIMIT: i64 = 200;

const SCHEMA_V1: &str = "
CREATE TABLE entries (
  id INTEGER PRIMARY KEY,
  pr_number INTEGER NOT NULL,
  pr_url TEXT NOT NULL,
  pr_title TEXT NOT NULL,
  branch TEXT NOT NULL,
  sha TEXT NOT NULL,
  summary TEXT NOT NULL,
  person TEXT NOT NULL,
  agent TEXT NOT NULL,
  host TEXT NOT NULL,
  resume TEXT NOT NULL,
  section TEXT NOT NULL CHECK (section IN ('waiting', 'staging', 'done')),
  position INTEGER NOT NULL DEFAULT 0,
  status TEXT NOT NULL,
  status_at INTEGER NOT NULL,
  joined_at INTEGER NOT NULL,
  took_at INTEGER,
  finished_at INTEGER,
  outcome TEXT,
  outcome_note TEXT,
  last_seen_at INTEGER NOT NULL
);
-- A PR is in the queue at most once, and one entry holds staging.
CREATE UNIQUE INDEX entries_one_active_per_pr ON entries (pr_number) WHERE section != 'done';
CREATE UNIQUE INDEX entries_one_staging ON entries (section) WHERE section = 'staging';
CREATE INDEX entries_finished_at ON entries (finished_at) WHERE section = 'done';
PRAGMA user_version = 1;
";

/// Where each entry is in the deploy pipeline, kept current from GitHub.
const SCHEMA_V2: &str = "
BEGIN;
ALTER TABLE entries ADD COLUMN phase TEXT NOT NULL DEFAULT 'waiting';
ALTER TABLE entries ADD COLUMN phase_at INTEGER NOT NULL DEFAULT 0;
ALTER TABLE entries ADD COLUMN ci_state TEXT;
ALTER TABLE entries ADD COLUMN failed_job TEXT;
ALTER TABLE entries ADD COLUMN qa_result TEXT;
ALTER TABLE entries ADD COLUMN qa_sha TEXT;
UPDATE entries SET phase_at = status_at;
UPDATE entries SET phase = 'awaiting_staging_approval' WHERE section = 'staging';
PRAGMA user_version = 2;
COMMIT;
";

/// Adds the On hold section, and where each entry on hold came from. SQLite can't change a CHECK constraint, so the
/// table is rebuilt.
const SCHEMA_V3: &str = "
BEGIN;
CREATE TABLE entries_v3 (
  id INTEGER PRIMARY KEY,
  pr_number INTEGER NOT NULL,
  pr_url TEXT NOT NULL,
  pr_title TEXT NOT NULL,
  branch TEXT NOT NULL,
  sha TEXT NOT NULL,
  summary TEXT NOT NULL,
  person TEXT NOT NULL,
  agent TEXT NOT NULL,
  host TEXT NOT NULL,
  resume TEXT NOT NULL,
  section TEXT NOT NULL CHECK (section IN ('waiting', 'staging', 'on_hold', 'done')),
  position INTEGER NOT NULL DEFAULT 0,
  status TEXT NOT NULL,
  status_at INTEGER NOT NULL,
  joined_at INTEGER NOT NULL,
  took_at INTEGER,
  finished_at INTEGER,
  outcome TEXT,
  outcome_note TEXT,
  last_seen_at INTEGER NOT NULL,
  phase TEXT NOT NULL DEFAULT 'waiting',
  phase_at INTEGER NOT NULL DEFAULT 0,
  ci_state TEXT,
  failed_job TEXT,
  qa_result TEXT,
  qa_sha TEXT,
  held_from TEXT,
  held_phase TEXT
);
INSERT INTO entries_v3 (id, pr_number, pr_url, pr_title, branch, sha, summary, person, agent, host, resume, section,
  position, status, status_at, joined_at, took_at, finished_at, outcome, outcome_note, last_seen_at, phase, phase_at,
  ci_state, failed_job, qa_result, qa_sha)
SELECT id, pr_number, pr_url, pr_title, branch, sha, summary, person, agent, host, resume, section,
  position, status, status_at, joined_at, took_at, finished_at, outcome, outcome_note, last_seen_at, phase, phase_at,
  ci_state, failed_job, qa_result, qa_sha FROM entries;
DROP TABLE entries;
ALTER TABLE entries_v3 RENAME TO entries;
CREATE UNIQUE INDEX entries_one_active_per_pr ON entries (pr_number) WHERE section != 'done';
CREATE UNIQUE INDEX entries_one_staging ON entries (section) WHERE section = 'staging';
CREATE INDEX entries_finished_at ON entries (finished_at) WHERE section = 'done';
PRAGMA user_version = 3;
COMMIT;
";

/// One entry per PR: drops the Done entries that a later entry for the same PR replaced.
const SCHEMA_V4: &str = "
BEGIN;
DELETE FROM entries WHERE section = 'done'
  AND id < (SELECT MAX(id) FROM entries AS later WHERE later.pr_number = entries.pr_number);
PRAGMA user_version = 4;
COMMIT;
";

/// Each request that changed the queue, and the address it came from. It outlives the entries it names, and the pod's
/// logs, which are gone after a couple of restarts.
const SCHEMA_V5: &str = "
BEGIN;
CREATE TABLE changes (
  id INTEGER PRIMARY KEY,
  at INTEGER NOT NULL,
  action TEXT NOT NULL,
  entry_id INTEGER NOT NULL,
  pr_number INTEGER NOT NULL,
  actor TEXT,
  ip TEXT NOT NULL
);
CREATE INDEX changes_pr_number ON changes (pr_number);
CREATE INDEX changes_at ON changes (at);
PRAGMA user_version = 5;
COMMIT;
";

/// When the GitHub poller saw an expired entry's PR closed without merging, so it stops checking it.
const SCHEMA_V6: &str = "
BEGIN;
ALTER TABLE entries ADD COLUMN pr_closed_at INTEGER;
PRAGMA user_version = 6;
COMMIT;
";

/// Terraform claims (`claims.rs`), and the racks a holder's agent has started approving a deploy to.
const SCHEMA_V7: &str = "
BEGIN;
CREATE TABLE claims (
  id INTEGER PRIMARY KEY,
  components TEXT NOT NULL,
  purpose TEXT NOT NULL,
  person TEXT NOT NULL,
  agent TEXT NOT NULL,
  host TEXT NOT NULL,
  resume TEXT NOT NULL,
  state TEXT NOT NULL CHECK (state IN ('waiting', 'held', 'done')),
  status TEXT NOT NULL,
  status_at INTEGER NOT NULL,
  applying TEXT,
  applying_at INTEGER,
  joined_at INTEGER NOT NULL,
  held_at INTEGER,
  finished_at INTEGER,
  outcome TEXT,
  outcome_note TEXT,
  last_seen_at INTEGER NOT NULL
);
CREATE INDEX claims_state ON claims (state);
ALTER TABLE entries ADD COLUMN deploy_racks TEXT;
ALTER TABLE entries ADD COLUMN deploy_at INTEGER;
PRAGMA user_version = 7;
COMMIT;
";

/// The queue's pause (`pause.rs`): one row, paused while `paused_at` is set.
const SCHEMA_V8: &str = "
BEGIN;
CREATE TABLE pause (
  id INTEGER PRIMARY KEY CHECK (id = 1),
  paused_at INTEGER,
  paused_by TEXT,
  note TEXT,
  resumed_at INTEGER
);
INSERT INTO pause (id) VALUES (1);
PRAGMA user_version = 8;
COMMIT;
";

/// Phases are a step's id from the settings now, and the failed report has a name that isn't about QA. Tokens for
/// clients that change the queue over HTTP: only their SHA-256 is kept.
const SCHEMA_V9: &str = "
BEGIN;
UPDATE entries SET phase = 'report_failed' WHERE phase = 'qa_failed';
UPDATE entries SET held_phase = 'report_failed' WHERE held_phase = 'qa_failed';
CREATE TABLE tokens (
  id INTEGER PRIMARY KEY,
  name TEXT NOT NULL UNIQUE,
  sha256 TEXT NOT NULL UNIQUE,
  created_at INTEGER NOT NULL,
  last_used_at INTEGER
);
PRAGMA user_version = 9;
COMMIT;
";

/// The session that joined, as Fleetlayer's control plane named it (`<tab>@<node>`), for entries that joined through
/// the shared tool. Only that session may act for the entry there, and its leases keep the entry alive.
const SCHEMA_V10: &str = "
BEGIN;
ALTER TABLE entries ADD COLUMN owner TEXT;
PRAGMA user_version = 10;
COMMIT;
";

/// The client that made a claim (a token's client, a signed-in person, a session), when the server knows one: only it
/// may change the claim.
const SCHEMA_V11: &str = "
BEGIN;
ALTER TABLE claims ADD COLUMN client TEXT;
PRAGMA user_version = 11;
COMMIT;
";

/// The pull request a claim applies a change for (sc-12577): the staging holder's own claim applies through its
/// deploying mark, and the holder's deploy waits for it.
const SCHEMA_V12: &str = "
BEGIN;
ALTER TABLE claims ADD COLUMN pr INTEGER;
PRAGMA user_version = 12;
COMMIT;
";

pub const LATEST_VERSION: i64 = 12;

pub fn migrate(conn: &Connection) -> rusqlite::Result<()> {
    conn.busy_timeout(std::time::Duration::from_secs(5))?;
    // Returns the new mode as a row, so it can't go through execute()
    conn.query_row("PRAGMA journal_mode = WAL", [], |_| Ok(()))?;
    let version: i64 = conn.query_row("PRAGMA user_version", [], |r| r.get(0))?;
    if version < 1 {
        conn.execute_batch(SCHEMA_V1)?;
    }
    if version < 2 {
        conn.execute_batch(SCHEMA_V2)?;
    }
    if version < 3 {
        conn.execute_batch(SCHEMA_V3)?;
    }
    if version < 4 {
        conn.execute_batch(SCHEMA_V4)?;
    }
    if version < 5 {
        conn.execute_batch(SCHEMA_V5)?;
    }
    if version < 6 {
        conn.execute_batch(SCHEMA_V6)?;
    }
    if version < 7 {
        conn.execute_batch(SCHEMA_V7)?;
    }
    if version < 8 {
        conn.execute_batch(SCHEMA_V8)?;
    }
    if version < 9 {
        conn.execute_batch(SCHEMA_V9)?;
    }
    if version < 10 {
        conn.execute_batch(SCHEMA_V10)?;
    }
    if version < 11 {
        conn.execute_batch(SCHEMA_V11)?;
    }
    if version < 12 {
        conn.execute_batch(SCHEMA_V12)?;
    }
    Ok(())
}

/// Stores an enum as text: each variant's snake_case name, as serde writes it.
macro_rules! text_enum {
    ($name:ident { $($variant:ident => $text:literal),+ $(,)? }) => {
        impl $name {
            pub fn as_str(self) -> &'static str {
                match self {
                    $($name::$variant => $text),+
                }
            }
        }

        impl FromSql for $name {
            fn column_result(value: ValueRef<'_>) -> FromSqlResult<Self> {
                match value.as_str()? {
                    $($text => Ok($name::$variant),)+
                    other => Err(FromSqlError::Other(
                        format!(concat!("unknown ", stringify!($name), " {:?}"), other).into(),
                    )),
                }
            }
        }

        impl ToSql for $name {
            fn to_sql(&self) -> rusqlite::Result<ToSqlOutput<'_>> {
                Ok(self.as_str().into())
            }
        }
    };
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum Section {
    Waiting,
    Staging,
    /// Out of the line until its owner resumes it: the owner is away, or the branch isn't ready. Needs no client.
    OnHold,
    Done,
}

text_enum!(Section { Waiting => "waiting", Staging => "staging", OnHold => "on_hold", Done => "done" });

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Outcome {
    Shipped,
    BackedOff,
    Left,
    Removed,
    Expired,
}

text_enum!(Outcome {
    Shipped => "shipped",
    BackedOff => "backed_off",
    Left => "left",
    Removed => "removed",
    Expired => "expired",
});

impl Outcome {
    pub fn label(self) -> &'static str {
        match self {
            Outcome::Shipped => "Shipped",
            Outcome::BackedOff => "Backed off",
            Outcome::Left => "Left the queue",
            Outcome::Removed => "Removed",
            Outcome::Expired => "Expired",
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum QaResult {
    Passed,
    Failed,
}

text_enum!(QaResult { Passed => "passed", Failed => "failed" });

#[derive(Debug, Clone, Serialize)]
pub struct Entry {
    pub id: i64,
    pub pr_number: i64,
    pub pr_url: String,
    pub pr_title: String,
    pub branch: String,
    pub sha: String,
    /// What the branch does and what its staging QA covers.
    pub summary: String,
    /// The person whose agent this is.
    pub person: String,
    /// The agent session's name, e.g. `web-34 [978d46]`.
    pub agent: String,
    pub host: String,
    /// The command that resumes the agent's session, if it has one.
    pub resume: String,
    pub section: Section,
    pub position: i64,
    /// A note the agent keeps current: "rebasing", "QA: checking the editor", ... Empty when there's nothing to add.
    pub status: String,
    pub status_at: i64,
    /// A step's id from the settings, or `waiting`, `on_hold`, `deploy_failed` or `report_failed` (`pipeline`).
    pub phase: String,
    /// The phase in words, with the failed job's name for a failed deploy.
    pub phase_label: String,
    pub phase_at: i64,
    /// The head commit's combined CI status on GitHub: `pending`, `success`, `failure` or `error`.
    pub ci_state: Option<String>,
    /// The deploy job that failed, in the `deploy_failed` phase.
    pub failed_job: Option<String>,
    /// The staging QA result the agent reported, for the commit `qa_sha`.
    pub qa_result: Option<QaResult>,
    pub qa_sha: Option<String>,
    /// For an entry on hold: the section and phase it was in, so it can be put back.
    pub held_from: Option<Section>,
    pub held_phase: Option<String>,
    pub joined_at: i64,
    pub took_at: Option<i64>,
    pub finished_at: Option<i64>,
    pub outcome: Option<Outcome>,
    pub outcome_note: Option<String>,
    /// The last time a client for this entry was connected.
    pub last_seen_at: i64,
    /// Whether the entry moves to Done as expired once its client has been gone `STALE_AFTER_SECS`. A holder whose
    /// report step (QA) passed doesn't: it only waits for its later deploys and CI's merge, and a person can put it on
    /// hold.
    pub expires: bool,
    /// The racks its agent has started approving a deploy to (`start_deploy`), until the deploy is live there.
    pub deploy_racks: Vec<String>,
    pub deploy_at: Option<i64>,
    /// The session that joined through Fleetlayer's shared tool (`<tab>@<node>`), when it did.
    pub owner: Option<String>,
}

fn expires(section: Section, qa_result: Option<QaResult>) -> bool {
    match section {
        Section::Waiting => true,
        Section::Staging => qa_result != Some(QaResult::Passed),
        Section::OnHold | Section::Done => false,
    }
}

impl Entry {
    pub fn pr(&self) -> String {
        format!("PR #{}", self.pr_number)
    }
}

const COLUMNS: &str = "id, pr_number, pr_url, pr_title, branch, sha, summary, person, agent, host, resume, section, \
                       position, status, status_at, joined_at, took_at, finished_at, outcome, outcome_note, last_seen_at, \
                       phase, phase_at, ci_state, failed_job, qa_result, qa_sha, held_from, held_phase, deploy_racks, \
                       deploy_at, owner";

fn entry_from_row(r: &Row<'_>) -> rusqlite::Result<Entry> {
    let phase: String = r.get(21)?;
    let failed_job: Option<String> = r.get(24)?;
    let phase_label = pipeline::phase_label(&current(), &phase, failed_job.as_deref());
    let section: Section = r.get(11)?;
    let qa_result: Option<QaResult> = r.get(25)?;
    Ok(Entry {
        id: r.get(0)?,
        pr_number: r.get(1)?,
        pr_url: r.get(2)?,
        pr_title: r.get(3)?,
        branch: r.get(4)?,
        sha: r.get(5)?,
        summary: r.get(6)?,
        person: r.get(7)?,
        agent: r.get(8)?,
        host: r.get(9)?,
        resume: r.get(10)?,
        section,
        position: r.get(12)?,
        status: r.get(13)?,
        status_at: r.get(14)?,
        phase,
        phase_label,
        phase_at: r.get(22)?,
        ci_state: r.get(23)?,
        failed_job,
        qa_result,
        qa_sha: r.get(26)?,
        held_from: r.get(27)?,
        held_phase: r.get(28)?,
        joined_at: r.get(15)?,
        took_at: r.get(16)?,
        finished_at: r.get(17)?,
        outcome: r.get(18)?,
        outcome_note: r.get(19)?,
        last_seen_at: r.get(20)?,
        expires: expires(section, qa_result),
        deploy_racks: r
            .get::<_, Option<String>>(29)?
            .map(|racks| racks.split(',').filter(|r| !r.is_empty()).map(str::to_owned).collect())
            .unwrap_or_default(),
        deploy_at: r.get(30)?,
        owner: r.get(31)?,
    })
}

#[derive(Debug)]
pub enum QueueError {
    NotFound(String),
    /// The request breaks a queue rule (someone else holds staging, the entry isn't on top, ...).
    Conflict(String),
    Invalid(String),
    Db(rusqlite::Error),
}

impl fmt::Display for QueueError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            QueueError::NotFound(m) | QueueError::Conflict(m) | QueueError::Invalid(m) => f.write_str(m),
            QueueError::Db(e) => write!(f, "database error: {e}"),
        }
    }
}

impl std::error::Error for QueueError {}

impl From<rusqlite::Error> for QueueError {
    fn from(e: rusqlite::Error) -> Self {
        QueueError::Db(e)
    }
}

pub type Result<T> = std::result::Result<T, QueueError>;

fn entries<P: rusqlite::Params>(conn: &Connection, tail: &str, params: P) -> Result<Vec<Entry>> {
    let mut stmt = conn.prepare(&format!("SELECT {COLUMNS} FROM entries {tail}"))?;
    let rows = stmt.query_map(params, entry_from_row)?;
    Ok(rows.collect::<rusqlite::Result<Vec<_>>>()?)
}

pub fn get(conn: &Connection, id: i64) -> Result<Entry> {
    conn.query_row(&format!("SELECT {COLUMNS} FROM entries WHERE id = ?1"), [id], entry_from_row)
        .optional()?
        .ok_or_else(|| QueueError::NotFound(format!("No entry {id}")))
}

/// The entry for a PR that's in Waiting, Staging or On hold.
pub fn active_for_pr(conn: &Connection, pr_number: i64) -> Result<Option<Entry>> {
    Ok(entries(conn, "WHERE pr_number = ?1 AND section != 'done'", [pr_number])?.into_iter().next())
}

/// The PR's active entry, or else its most recent one.
pub fn latest_for_pr(conn: &Connection, pr_number: i64) -> Result<Option<Entry>> {
    Ok(entries(conn, "WHERE pr_number = ?1 ORDER BY section = 'done', id DESC LIMIT 1", [pr_number])?
        .into_iter()
        .next())
}

pub fn staging(conn: &Connection) -> Result<Option<Entry>> {
    Ok(entries(conn, "WHERE section = 'staging'", [])?.into_iter().next())
}

pub fn waiting(conn: &Connection) -> Result<Vec<Entry>> {
    entries(conn, "WHERE section = 'waiting' ORDER BY position, id", [])
}

/// In the order they were put on hold.
pub fn on_hold(conn: &Connection) -> Result<Vec<Entry>> {
    entries(conn, "WHERE section = 'on_hold' ORDER BY phase_at, id", [])
}

pub fn done(conn: &Connection, limit: i64) -> Result<Vec<Entry>> {
    entries(conn, "WHERE section = 'done' ORDER BY finished_at DESC, id DESC LIMIT ?1", [limit])
}

#[derive(Debug, Serialize)]
pub struct Snapshot {
    pub staging: Option<Entry>,
    pub waiting: Vec<Entry>,
    pub on_hold: Vec<Entry>,
    pub done: Vec<Entry>,
    pub terraform: claims::Snapshot,
    /// Set while the whole queue is paused
    pub paused: Option<Pause>,
    /// When the queue last ran again after a pause
    pub resumed_at: Option<i64>,
}

pub fn snapshot(conn: &Connection) -> Result<Snapshot> {
    Ok(Snapshot {
        staging: staging(conn)?,
        waiting: waiting(conn)?,
        on_hold: on_hold(conn)?,
        done: done(conn, DONE_LIMIT)?,
        terraform: claims::snapshot(conn)?,
        paused: pause::get(conn)?,
        resumed_at: pause::resumed_at(conn)?,
    })
}

/// Whether a Waiting entry's client has been gone `timing.stale_after` (a laptop that went to sleep, say). An away
/// entry keeps its place, and the turn passes to the entries behind it until its client reconnects.
pub fn away(entry: &Entry, now: i64) -> bool {
    now - entry.last_seen_at >= crate::config::current().timing.stale_after_secs
}

/// The entry whose turn comes next: the first in Waiting that isn't away.
pub fn next_in_line(conn: &Connection, now: i64) -> Result<Option<Entry>> {
    Ok(waiting(conn)?.into_iter().find(|e| !away(e, now)))
}

/// An entry's turn: Staging is empty and it's the first entry in Waiting that isn't away.
pub fn is_turn(conn: &Connection, entry: &Entry, now: i64) -> Result<bool> {
    if entry.section != Section::Waiting || staging(conn)?.is_some() {
        return Ok(false);
    }
    Ok(next_in_line(conn, now)?.map(|e| e.id) == Some(entry.id))
}

#[derive(Debug, Deserialize)]
pub struct NewEntry {
    pub pr_number: i64,
    pub pr_url: String,
    pub pr_title: String,
    pub branch: String,
    pub sha: String,
    pub summary: String,
    pub person: String,
    pub agent: String,
    pub host: String,
    #[serde(default)]
    pub resume: String,
    /// Set by the server for a join through the shared tool, never taken from a request's body.
    #[serde(skip)]
    pub owner: Option<String>,
}

impl NewEntry {
    fn validate(&self) -> Result<()> {
        if self.pr_number <= 0 {
            return Err(QueueError::Invalid("pr_number must be a PR number".into()));
        }
        let required = [
            ("pr_url", &self.pr_url),
            ("pr_title", &self.pr_title),
            ("branch", &self.branch),
            ("sha", &self.sha),
            ("summary", &self.summary),
            ("person", &self.person),
            ("agent", &self.agent),
            ("host", &self.host),
        ];
        for (name, value) in required {
            if value.trim().is_empty() {
                return Err(QueueError::Invalid(format!("{name} is required")));
            }
        }
        for (name, value, max) in [
            ("pr_title", &self.pr_title, 300),
            ("summary", &self.summary, 2000),
            ("branch", &self.branch, 255),
            ("person", &self.person, 100),
            ("agent", &self.agent, 100),
            ("host", &self.host, 100),
            ("resume", &self.resume, 500),
        ] {
            capped(name, value, max)?;
        }
        let sha = self.sha.trim();
        if !(7..=64).contains(&sha.len()) || !sha.bytes().all(|b| b.is_ascii_hexdigit()) {
            return Err(QueueError::Invalid("sha is a commit's hex digits".into()));
        }
        // The link on the page and in announcements: the project's own PR, never another address
        let config = current();
        let url = self.pr_url.trim();
        match &config.github {
            Some(g) if url != format!("https://github.com/{}/pull/{}", g.repo, self.pr_number) => {
                return Err(QueueError::Invalid(format!(
                    "pr_url is https://github.com/{}/pull/{}",
                    g.repo, self.pr_number
                )));
            }
            None if !url.starts_with("https://") || url.contains(['<', '>', '|', '"', ' ']) => {
                return Err(QueueError::Invalid("pr_url is the PR's https:// address".into()));
            }
            _ => {}
        }
        // People copy the resume command into a terminal: only what the settings call a resume command
        let resume = self.resume.trim();
        if !resume.is_empty() && !config.resume_pattern.is_match(resume) {
            return Err(QueueError::Invalid(format!(
                "resume doesn't look like a command that resumes a session ({})",
                config.resume_pattern.as_str()
            )));
        }
        Ok(())
    }
}

/// Refuses text longer than `max` characters.
pub fn capped(name: &str, value: &str, max: usize) -> Result<()> {
    if value.chars().count() > max {
        return Err(QueueError::Invalid(format!("{name} is longer than {max} characters")));
    }
    Ok(())
}

/// A note (a status, why it backed off, why it's on hold): at most 1000 characters.
fn note_ok(note: Option<&str>) -> Result<()> {
    note.map_or(Ok(()), |n| capped("note", n, 1000))
}

/// Adds an entry at the end of Waiting. It replaces the PR's Done entry, from when it expired, left or shipped before.
pub fn join(conn: &mut Connection, new: &NewEntry, now: i64) -> Result<Entry> {
    new.validate()?;
    let tx = conn.transaction()?;
    if let Some(existing) = active_for_pr(&tx, new.pr_number)? {
        return Err(QueueError::Conflict(format!(
            "{} is already in {} (entry {})",
            existing.pr(),
            existing.section.as_str(),
            existing.id
        )));
    }
    let position: i64 =
        tx.query_row("SELECT COALESCE(MAX(position), -1) + 1 FROM entries WHERE section = 'waiting'", [], |r| {
            r.get(0)
        })?;
    tx.execute(
        "INSERT INTO entries (pr_number, pr_url, pr_title, branch, sha, summary, person, agent, host, resume, section, \
         position, status, status_at, phase, phase_at, joined_at, last_seen_at, owner) \
         VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, 'waiting', ?11, '', ?12, 'waiting', ?12, ?12, ?12, ?13)",
        params![
            new.pr_number,
            new.pr_url.trim(),
            new.pr_title.trim(),
            new.branch.trim(),
            new.sha.trim(),
            new.summary.trim(),
            new.person.trim(),
            new.agent.trim(),
            new.host.trim(),
            new.resume.trim(),
            position,
            now,
            new.owner
        ],
    )?;
    let entry = get(&tx, tx.last_insert_rowid())?;
    tx.execute("DELETE FROM entries WHERE pr_number = ?1 AND section = 'done'", [new.pr_number])?;
    tx.commit()?;
    Ok(entry)
}

/// Moves a Waiting entry to Staging, when Staging is empty and nothing ahead of it is still connected. Taking shows
/// its client is there, so an entry that was away takes from its own place.
pub fn take(conn: &mut Connection, id: i64, now: i64) -> Result<Entry> {
    let tx = conn.transaction()?;
    if let Some(pause) = pause::get(&tx)? {
        return Err(pause.conflict(&format!("take {}", held())));
    }
    let entry = get(&tx, id)?;
    match entry.section {
        Section::Waiting => {}
        Section::Staging => return Err(QueueError::Conflict(format!("{} already holds {}", entry.pr(), held()))),
        Section::OnHold => return Err(QueueError::Conflict(format!("{} is on hold: resume it first", entry.pr()))),
        Section::Done => return Err(done_conflict(&entry)),
    }
    if let Some(holder) = staging(&tx)? {
        return Err(QueueError::Conflict(format!("{} holds {}", holder.pr(), held())));
    }
    let top = waiting(&tx)?.into_iter().find(|e| e.id == id || !away(e, now));
    if let Some(top) = top.filter(|t| t.id != id) {
        return Err(QueueError::Conflict(format!("{} is ahead of {} in Waiting", top.pr(), entry.pr())));
    }
    tx.execute(
        "UPDATE entries SET section = 'staging', position = 0, took_at = ?1, status = '', status_at = ?1, \
         phase = ?3, phase_at = ?1, last_seen_at = ?1 WHERE id = ?2",
        params![now, id, first_step()],
    )?;
    let entry = get(&tx, id)?;
    tx.commit()?;
    Ok(entry)
}

/// Updates an active entry's status text, and its SHA after a push.
pub fn set_status(conn: &Connection, id: i64, status: &str, sha: Option<&str>, now: i64) -> Result<Entry> {
    capped("status", status, 500)?;
    if let Some(sha) = sha.map(str::trim).filter(|s| !s.is_empty()) {
        if !(7..=64).contains(&sha.len()) || !sha.bytes().all(|b| b.is_ascii_hexdigit()) {
            return Err(QueueError::Invalid("sha is a commit's hex digits".into()));
        }
    }
    let entry = active(conn, id)?;
    let status = status.trim();
    if status.is_empty() {
        return Err(QueueError::Invalid("status is required".into()));
    }
    let sha = sha.map(str::trim).filter(|s| !s.is_empty()).unwrap_or(&entry.sha);
    conn.execute(
        "UPDATE entries SET status = ?1, sha = ?2, status_at = ?3, last_seen_at = ?3 WHERE id = ?4",
        params![status, sha, now, id],
    )?;
    get(conn, id)
}

/// The holder reports its staging QA for commit `sha` (the entry's SHA when not given). A failure says what failed.
pub fn record_qa(
    conn: &Connection,
    id: i64,
    result: QaResult,
    note: Option<&str>,
    sha: Option<&str>,
    now: i64,
) -> Result<Entry> {
    note_ok(note)?;
    let entry = get(conn, id)?;
    if entry.section != Section::Staging {
        return Err(not_holder(&entry));
    }
    let note = note.map(str::trim).filter(|n| !n.is_empty());
    if result == QaResult::Failed && note.is_none() {
        return Err(QueueError::Invalid("say what failed (note)".into()));
    }
    let sha = sha.map(str::trim).filter(|s| !s.is_empty()).unwrap_or(&entry.sha);
    // Until CI is read again: the step after the report, or the failed report
    let config = current();
    let phase = match (result, config.report_step()) {
        (QaResult::Passed, Some((i, step))) => config.steps.get(i + 1).unwrap_or(step).id.clone(),
        (QaResult::Passed, None) => entry.phase.clone(),
        (QaResult::Failed, _) => pipeline::REPORT_FAILED.to_string(),
    };
    conn.execute(
        "UPDATE entries SET qa_result = ?1, qa_sha = ?2, sha = ?2, phase = ?3, phase_at = ?4, failed_job = NULL, \
         status = ?5, status_at = ?4, last_seen_at = ?4 WHERE id = ?6",
        params![result, sha, phase, now, note.unwrap_or(""), id],
    )?;
    get(conn, id)
}

/// How long a holder's started approval counts as a deploy to its racks when no deploy job has started there: the
/// approval may never have happened.
const DEPLOY_START_SECS: i64 = 60 * 60;

/// The environments the entry's deploy runs on now, or that its agent has started approving: a claim's apply on one of
/// them waits for these.
pub fn deploying_racks(entry: &Entry, now: i64) -> Vec<String> {
    let config = current();
    let mut racks: BTreeSet<&str> = pipeline::deploying_environments(&config, &entry.phase).into_iter().collect();
    if entry.deploy_at.is_some_and(|at| now - at < DEPLOY_START_SECS) {
        racks.extend(entry.deploy_racks.iter().map(String::as_str));
    }
    config.in_deploy_order(&racks).into_iter().map(str::to_owned).collect()
}

/// The holder's agent is about to show its person the approval for a deploy to `racks`. It waits while a Terraform
/// apply runs on one of those racks' rack or resources; otherwise the racks count as deploying (Terraform applies on
/// them wait) until the deploy is live there, or an hour has passed without one starting.
pub fn start_deploy(conn: &mut Connection, id: i64, racks: &[String], now: i64) -> Result<Entry> {
    let tx = conn.transaction()?;
    let entry = get(&tx, id)?;
    if entry.section != Section::Staging {
        return Err(not_holder(&entry));
    }
    if let Some(pause) = pause::get(&tx)? {
        return Err(pause.conflict("approve the deploy"));
    }
    let config = current();
    let known = pipeline::known_environments(&config);
    let all = config.environments.iter().map(|e| e.id.as_str()).collect::<Vec<_>>().join(", ");
    let mut wanted = BTreeSet::new();
    for rack in racks {
        let rack = rack.trim();
        let Some(rack) = known.get(rack) else {
            return Err(QueueError::Invalid(format!("{rack:?} isn't an environment the queue deploys to: {all}")));
        };
        wanted.insert(*rack);
    }
    if wanted.is_empty() {
        return Err(QueueError::Invalid(format!("racks is required: one or more of {all}")));
    }
    for claim in claims::applying(&tx)? {
        let Some(component) = claim.applying.as_deref() else { continue };
        if config.component_environment(component).is_some_and(|region| wanted.contains(region)) {
            let since = claim.applying_at.map(|at| human_duration(now - at)).unwrap_or_default();
            return Err(QueueError::Conflict(format!(
                "{} is applying {component} ({}, for {since}): approve the deploy once it finishes",
                config.claims.label,
                claim.owner()
            )));
        }
    }
    // A claim for this pull request on one of those racks applies first (its Lambda image tags, say): the deploy needs
    // it, and once the racks count as deploying it would be the only apply let through (sc-12577).
    for claim in claims::for_pr(&tx, entry.pr_number)? {
        let regions: BTreeSet<&str> = claim.components.iter().filter_map(|c| config.component_environment(c)).collect();
        if regions.iter().any(|r| wanted.contains(r)) {
            return Err(QueueError::Conflict(format!(
                "Claim {} ({}: {}) is for {} and covers {}: apply it and release the claim, then approve the deploy",
                claim.id,
                claim.owner(),
                claim.purpose,
                entry.pr(),
                claim.components_label()
            )));
        }
    }
    // Racks it started approving within the hour still count
    let still = deploying_racks(&entry, now);
    wanted.extend(still.iter().map(String::as_str).filter(|rack| entry.deploy_racks.iter().any(|r| r == rack)));
    let racks = config.in_deploy_order(&wanted);
    tx.execute(
        "UPDATE entries SET deploy_racks = ?1, deploy_at = ?2, last_seen_at = ?2 WHERE id = ?3",
        params![racks.join(","), now, id],
    )?;
    let entry = get(&tx, id)?;
    tx.commit()?;
    Ok(entry)
}

/// The holder's agent started approving a deploy by mistake (`deploy --cancel`): its environments no longer count as
/// deploying, so Terraform applies on them can go ahead. A deploy CI is running still counts, by its phase.
pub fn cancel_deploy(conn: &mut Connection, id: i64, now: i64) -> Result<Entry> {
    let entry = get(conn, id)?;
    if entry.section != Section::Staging {
        return Err(not_holder(&entry));
    }
    conn.execute(
        "UPDATE entries SET deploy_racks = NULL, deploy_at = NULL, last_seen_at = ?1 WHERE id = ?2",
        params![now, id],
    )?;
    get(conn, id)
}

/// Drops the environments where the holder's deploy is live (or failed) from those its agent started approving.
fn clear_live_racks(conn: &Connection, entry: &Entry, progress: &pipeline::Progress) -> Result<bool> {
    if entry.deploy_racks.is_empty() {
        return Ok(false);
    }
    let still = pipeline::still_deploying(&current(), progress, &entry.deploy_racks);
    if still.len() == entry.deploy_racks.len() {
        return Ok(false);
    }
    let racks = (!still.is_empty()).then(|| still.join(","));
    conn.execute("UPDATE entries SET deploy_racks = ?1 WHERE id = ?2", params![racks, entry.id])?;
    Ok(true)
}

/// The holder gives staging back: shipped, or backed off (with why).
pub fn release(conn: &Connection, id: i64, outcome: Outcome, note: Option<&str>, now: i64) -> Result<Entry> {
    note_ok(note)?;
    let entry = get(conn, id)?;
    if entry.section != Section::Staging {
        return Err(not_holder(&entry));
    }
    let note = note.map(str::trim).filter(|n| !n.is_empty());
    match outcome {
        Outcome::Shipped => {}
        Outcome::BackedOff if note.is_none() => {
            return Err(QueueError::Invalid("say why the branch backed off (note)".into()));
        }
        Outcome::BackedOff => {}
        other => {
            return Err(QueueError::Invalid(format!("release takes shipped or backed_off, not {}", other.as_str())))
        }
    }
    finish(conn, id, outcome, note, now)?;
    get(conn, id)
}

/// A Waiting or On hold entry leaves because its branch isn't ready.
pub fn leave(conn: &Connection, id: i64, note: Option<&str>, now: i64) -> Result<Entry> {
    note_ok(note)?;
    let entry = get(conn, id)?;
    match entry.section {
        Section::Waiting | Section::OnHold => {}
        Section::Staging => {
            return Err(QueueError::Conflict(format!("{} holds {}: release it instead", entry.pr(), held())));
        }
        Section::Done => return Err(done_conflict(&entry)),
    }
    finish(conn, id, Outcome::Left, note.map(str::trim).filter(|n| !n.is_empty()), now)?;
    get(conn, id)
}

/// A person (or an agent they asked) takes an entry out of Staging or Waiting until its owner resumes it: the owner
/// is away while it holds staging, or while it's their turn. It keeps nobody waiting and needs no client.
pub fn hold(conn: &Connection, id: i64, actor: &str, note: Option<&str>, now: i64) -> Result<Entry> {
    note_ok(note)?;
    capped("actor", actor, 200)?;
    let entry = get(conn, id)?;
    match entry.section {
        Section::Staging | Section::Waiting => {}
        Section::OnHold => return Err(QueueError::Conflict(format!("{} is already on hold", entry.pr()))),
        Section::Done => return Err(done_conflict(&entry)),
    }
    let actor = required_actor(actor)?;
    let note = match note.map(str::trim).filter(|n| !n.is_empty()) {
        Some(note) => format!("Put on hold by {actor}: {note}"),
        None => format!("Put on hold by {actor}"),
    };
    conn.execute(
        "UPDATE entries SET section = 'on_hold', position = 0, held_from = section, held_phase = phase, \
         phase = 'on_hold', phase_at = ?1, status = ?2, status_at = ?1, deploy_racks = NULL, deploy_at = NULL \
         WHERE id = ?3",
        params![now, note, id],
    )?;
    get(conn, id)
}

/// Puts an entry on hold back. One that held staging gets it back when nobody has taken staging since, with its
/// deploy's phase and QA result. Otherwise it goes to the top of Waiting: it was put on hold while it held staging or
/// while it was its turn. Either way its client has `STALE_AFTER_SECS` to connect again.
pub fn resume(conn: &mut Connection, id: i64, now: i64) -> Result<Entry> {
    let tx = conn.transaction()?;
    let entry = get(&tx, id)?;
    match entry.section {
        Section::OnHold => {}
        Section::Done => return Err(done_conflict(&entry)),
        Section::Waiting | Section::Staging => {
            return Err(QueueError::Conflict(format!("{} isn't on hold", entry.pr())));
        }
    }
    let staging_untouched = staging(&tx)?.is_none()
        && tx.query_row(
            "SELECT NOT EXISTS (SELECT 1 FROM entries WHERE id != ?1 AND took_at >= ?2)",
            params![id, entry.phase_at],
            |r| r.get::<_, bool>(0),
        )?;
    if entry.held_from == Some(Section::Staging) && staging_untouched {
        tx.execute(
            "UPDATE entries SET section = 'staging', position = 0, phase = COALESCE(held_phase, ?3), \
             phase_at = ?1, held_from = NULL, held_phase = NULL, status = '', status_at = ?1, last_seen_at = ?1 WHERE id = ?2",
            params![now, id, first_step()],
        )?;
    } else {
        // Its QA and deploy results were for a staging that another branch has replaced since
        tx.execute(
            "UPDATE entries SET section = 'waiting', \
             position = (SELECT COALESCE(MIN(position), 1) - 1 FROM entries WHERE section = 'waiting'), \
             phase = 'waiting', phase_at = ?1, held_from = NULL, held_phase = NULL, failed_job = NULL, qa_result = NULL, \
             qa_sha = NULL, status = '', status_at = ?1, last_seen_at = ?1 WHERE id = ?2",
            params![now, id],
        )?;
    }
    let entry = get(&tx, id)?;
    tx.commit()?;
    Ok(entry)
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Move {
    Top,
    Up,
    Down,
    Bottom,
    /// Zero-based index in Waiting.
    Position(usize),
}

impl FromStr for Move {
    type Err = QueueError;

    /// `top`, `up`, `down`, `bottom`, or a position counted from 1.
    fn from_str(s: &str) -> Result<Self> {
        match s.trim() {
            "top" => Ok(Move::Top),
            "up" => Ok(Move::Up),
            "down" => Ok(Move::Down),
            "bottom" => Ok(Move::Bottom),
            other => match other.parse::<usize>() {
                Ok(n) if n >= 1 => Ok(Move::Position(n - 1)),
                _ => Err(QueueError::Invalid(format!(
                    "move to top, up, down, bottom or a position from 1, not {other:?}"
                ))),
            },
        }
    }
}

/// Reorders Waiting. Anyone can do this: a person, or an agent they asked.
pub fn move_entry(conn: &mut Connection, id: i64, to: Move, actor: &str) -> Result<Vec<Entry>> {
    required_actor(actor)?;
    let tx = conn.transaction()?;
    let entry = get(&tx, id)?;
    if entry.section != Section::Waiting {
        return Err(QueueError::Conflict(format!("{} isn't in Waiting", entry.pr())));
    }
    let mut ids: Vec<i64> = waiting(&tx)?.iter().map(|e| e.id).collect();
    let from = ids
        .iter()
        .position(|&other| other == id)
        .ok_or_else(|| QueueError::NotFound(format!("{} is missing from Waiting", entry.pr())))?;
    let last = ids.len() - 1;
    let target = match to {
        Move::Top => 0,
        Move::Up => from.saturating_sub(1),
        Move::Down => (from + 1).min(last),
        Move::Bottom => last,
        Move::Position(p) => p.min(last),
    };
    let moved = ids.remove(from);
    ids.insert(target, moved);
    for (position, entry_id) in ids.iter().enumerate() {
        tx.execute("UPDATE entries SET position = ?1 WHERE id = ?2", params![position as i64, entry_id])?;
    }
    let result = waiting(&tx)?;
    tx.commit()?;
    Ok(result)
}

/// Records that a client for the entry is connected. Doesn't count as a change to the queue.
pub fn touch(conn: &Connection, id: i64, now: i64) -> Result<()> {
    conn.execute("UPDATE entries SET last_seen_at = ?1 WHERE id = ?2 AND section != 'done'", params![now, id])?;
    Ok(())
}

/// After a restart every client has been cut off, so give them all a fresh `STALE_AFTER_SECS` to reconnect.
pub fn refresh_seen(conn: &Connection, now: i64) -> Result<()> {
    conn.execute("UPDATE entries SET last_seen_at = ?1 WHERE section != 'done'", [now])?;
    Ok(())
}

/// Moves every entry that expires (`Entry::expires`) to Done once it has had no client for long enough: `stale_after`
/// seconds for the holder, `waiting_stale_after` for a Waiting entry, which only loses its turn before that (`away`).
/// Returns each with the section it was in. Nothing expires while the queue is paused, or soon after it runs again
/// (`pause::keeps_place`).
pub fn expire_stale(
    conn: &mut Connection,
    now: i64,
    stale_after: i64,
    waiting_stale_after: i64,
) -> Result<Vec<(Section, Entry)>> {
    let tx = conn.transaction()?;
    let paused = pause::get(&tx)?.is_some();
    let resumed_at = pause::resumed_at(&tx)?;
    let stale =
        entries(&tx, "WHERE section IN ('staging', 'waiting') AND last_seen_at < ?1 ORDER BY id", [now - stale_after])?;
    let mut expired = Vec::with_capacity(stale.len());
    let stale = stale.into_iter().filter(|e| !pause::keeps_place(paused, resumed_at, e.last_seen_at, now));
    let stale = stale.filter(|e| e.section != Section::Waiting || now - e.last_seen_at > waiting_stale_after);
    for entry in stale.filter(|e| e.expires) {
        let note = format!("No client connected for {}", human_duration(now - entry.last_seen_at));
        finish(&tx, entry.id, Outcome::Expired, Some(&note), now)?;
        expired.push((entry.section, get(&tx, entry.id)?));
    }
    tx.commit()?;
    Ok(expired)
}

/// (entry id, PR number) for each expired entry whose PR may still merge: its agent can go on without the queue.
pub fn expired_prs(conn: &Connection) -> Result<Vec<(i64, i64)>> {
    let mut stmt = conn.prepare(
        "SELECT id, pr_number FROM entries WHERE section = 'done' AND outcome = 'expired' AND pr_closed_at IS NULL \
         ORDER BY id",
    )?;
    let rows = stmt.query_map([], |r| Ok((r.get(0)?, r.get(1)?)))?;
    Ok(rows.collect::<rusqlite::Result<_>>()?)
}

/// Brings an expired entry up to date with its PR, for an agent that went on without the queue. When the PR merges,
/// an entry that held staging shipped and one that didn't left, as they would have without expiring. A PR closed
/// without merging stays expired and isn't checked again. Returns the entry when it changed.
pub fn observe_expired(conn: &Connection, id: i64, end: PrEnd, now: i64) -> Result<Option<Entry>> {
    // Gone when its PR joined again since
    let Some(entry) = entries(conn, "WHERE id = ?1 AND section = 'done' AND outcome = 'expired'", [id])?.pop() else {
        return Ok(None);
    };
    let merged_at = match end {
        PrEnd::Open => return Ok(None),
        PrEnd::Closed => {
            conn.execute("UPDATE entries SET pr_closed_at = ?1 WHERE id = ?2", params![now, id])?;
            return Ok(None);
        }
        PrEnd::Merged { at } => at.unwrap_or(now),
    };
    let (outcome, note) = match entry.took_at {
        Some(_) => (Outcome::Shipped, "CI merged it after its client went away"),
        None => (Outcome::Left, "The PR was merged after its client went away"),
    };
    conn.execute(
        "UPDATE entries SET outcome = ?1, outcome_note = ?2, finished_at = ?3, status = ?4, status_at = ?5 WHERE id = ?6",
        params![outcome, note, merged_at, outcome.label(), now, id],
    )?;
    Ok(Some(get(conn, id)?))
}

pub fn prune(conn: &Connection, now: i64) -> Result<usize> {
    conn.execute("DELETE FROM changes WHERE at < ?1", [now - KEEP_CHANGES_SECS])?;
    Ok(conn.execute("DELETE FROM entries WHERE section = 'done' AND finished_at < ?1", [now - KEEP_DONE_SECS])?)
}

/// One request that changed the queue.
#[derive(Debug, Clone, Serialize)]
pub struct Change {
    pub id: i64,
    pub at: i64,
    pub action: String,
    pub entry_id: i64,
    pub pr_number: i64,
    /// The name sent with the request, when it has one. Anyone can send any name: `ip` shows where it really came from.
    pub actor: Option<String>,
    pub ip: String,
}

pub fn record_change(
    conn: &Connection,
    now: i64,
    action: &str,
    entry: &Entry,
    actor: Option<&str>,
    ip: &str,
) -> Result<()> {
    conn.execute(
        "INSERT INTO changes (at, action, entry_id, pr_number, actor, ip) VALUES (?1, ?2, ?3, ?4, ?5, ?6)",
        params![now, action, entry.id, entry.pr_number, actor, ip],
    )?;
    Ok(())
}

/// The latest changes, newest first: every PR's, or one PR's.
pub fn changes(conn: &Connection, pr_number: Option<i64>, limit: i64) -> Result<Vec<Change>> {
    let mut statement = conn.prepare(
        "SELECT id, at, action, entry_id, pr_number, actor, ip FROM changes \
         WHERE ?1 IS NULL OR pr_number = ?1 ORDER BY id DESC LIMIT ?2",
    )?;
    let rows = statement.query_map(params![pr_number, limit], |row| {
        Ok(Change {
            id: row.get(0)?,
            at: row.get(1)?,
            action: row.get(2)?,
            entry_id: row.get(3)?,
            pr_number: row.get(4)?,
            actor: row.get(5)?,
            ip: row.get(6)?,
        })
    })?;
    Ok(rows.collect::<rusqlite::Result<_>>()?)
}

/// Something the GitHub poller changed that people hear about.
#[derive(Debug)]
pub enum Event {
    /// The staging holder moved to a new phase.
    Phase(Entry),
    /// The entry left the queue on its own (its PR merged or closed), from the section it was in.
    Finished(Section, Entry),
}

#[derive(Debug, Default)]
pub struct Observed {
    /// Something on the page changed.
    pub changed: bool,
    pub event: Option<Event>,
}

/// Brings an active entry up to date with its PR on GitHub. A holder whose PR CI merged has shipped, and releases
/// staging; a waiting or on-hold PR that was merged or closed leaves.
pub fn observe(conn: &mut Connection, id: i64, pr: &PrState, now: i64) -> Result<Observed> {
    let tx = conn.transaction()?;
    let entry = get(&tx, id)?;
    let observed = match entry.section {
        // It left while GitHub was being read
        Section::Done => Observed::default(),
        Section::Waiting | Section::OnHold => observe_waiting(&tx, &entry, pr, now)?,
        Section::Staging => observe_holder(&tx, &entry, pr, now)?,
    };
    tx.commit()?;
    Ok(observed)
}

fn observe_waiting(conn: &Connection, entry: &Entry, pr: &PrState, now: i64) -> Result<Observed> {
    if pr.merged || pr.closed {
        let note = if pr.merged { "The PR was merged" } else { "The PR was closed" };
        return finish_observed(conn, entry, Outcome::Left, note, now);
    }
    Ok(Observed { changed: update_head(conn, entry, pr)?, event: None })
}

fn observe_holder(conn: &Connection, entry: &Entry, pr: &PrState, now: i64) -> Result<Observed> {
    let config = current();
    let progress = pipeline::progress(&config, pr);
    if progress.shipped {
        let note =
            if pr.base.is_empty() { "CI merged it".to_string() } else { format!("CI merged it into {}", pr.base) };
        return finish_observed(conn, entry, Outcome::Shipped, &note, now);
    }
    if pr.closed {
        return finish_observed(conn, entry, Outcome::BackedOff, "The PR was closed", now);
    }
    let mut changed = update_head(conn, entry, pr)?;
    changed |= clear_live_racks(conn, entry, &progress)?;
    let qa = match entry.qa_result {
        Some(result) if entry.qa_sha.as_deref() == Some(pr.head_sha.as_str()) => Some(result),
        // The fix is pushed but not deployed yet
        Some(QaResult::Failed) if !progress.deploying() => Some(QaResult::Failed),
        _ => None,
    };
    if entry.qa_result.is_some() && qa.is_none() {
        conn.execute("UPDATE entries SET qa_result = NULL, qa_sha = NULL WHERE id = ?1", [entry.id])?;
        changed = true;
    }
    let report = qa.map(|q| match q {
        QaResult::Passed => Report::Passed,
        QaResult::Failed => Report::Failed,
    });
    let (phase, failed_job) = pipeline::holder_phase(&config, &progress, report);
    if phase == entry.phase && failed_job == entry.failed_job {
        return Ok(Observed { changed, event: None });
    }
    conn.execute(
        "UPDATE entries SET phase = ?1, phase_at = ?2, failed_job = ?3 WHERE id = ?4",
        params![phase, now, failed_job, entry.id],
    )?;
    Ok(Observed { changed: true, event: Some(Event::Phase(get(conn, entry.id)?)) })
}

/// The phase a branch starts with when it takes the environment.
fn first_step() -> String {
    current().steps.first().map(|s| s.id.clone()).unwrap_or_default()
}

/// Keeps the entry's SHA and CI state current. Returns whether either changed.
fn update_head(conn: &Connection, entry: &Entry, pr: &PrState) -> Result<bool> {
    if entry.sha == pr.head_sha && entry.ci_state.as_deref() == Some(pr.ci_state.as_str()) {
        return Ok(false);
    }
    conn.execute(
        "UPDATE entries SET sha = ?1, ci_state = ?2 WHERE id = ?3",
        params![pr.head_sha, pr.ci_state, entry.id],
    )?;
    Ok(true)
}

fn finish_observed(conn: &Connection, entry: &Entry, outcome: Outcome, note: &str, now: i64) -> Result<Observed> {
    finish(conn, entry.id, outcome, Some(note), now)?;
    Ok(Observed { changed: true, event: Some(Event::Finished(entry.section, get(conn, entry.id)?)) })
}

fn finish(conn: &Connection, id: i64, outcome: Outcome, note: Option<&str>, now: i64) -> Result<()> {
    conn.execute(
        "UPDATE entries SET section = 'done', position = 0, outcome = ?1, outcome_note = ?2, finished_at = ?3, \
         status = ?4, status_at = ?3 WHERE id = ?5",
        params![outcome, note, now, outcome.label(), id],
    )?;
    Ok(())
}

fn active(conn: &Connection, id: i64) -> Result<Entry> {
    let entry = get(conn, id)?;
    if entry.section == Section::Done {
        return Err(done_conflict(&entry));
    }
    Ok(entry)
}

fn not_holder(entry: &Entry) -> QueueError {
    let held = held();
    match entry.section {
        Section::OnHold => QueueError::Conflict(format!(
            "{} doesn't hold {held}: it's on hold ({}). When the branch is ready, resume it and wait for its turn",
            entry.pr(),
            entry.status
        )),
        _ => QueueError::Conflict(format!("{} doesn't hold {held}", entry.pr())),
    }
}

/// The environment one branch holds, as messages name it ("staging").
pub fn held() -> String {
    current().holds.clone()
}

fn done_conflict(entry: &Entry) -> QueueError {
    let outcome = entry.outcome.map(Outcome::label).unwrap_or("Done");
    QueueError::Conflict(format!("{} has left the queue ({outcome})", entry.pr()))
}

fn required_actor(actor: &str) -> Result<&str> {
    let actor = actor.trim();
    if actor.is_empty() {
        return Err(QueueError::Invalid("actor is required: who is doing this".into()));
    }
    Ok(actor)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn version_9_names_a_failed_report_generically() {
        crate::config::install_example();
        let conn = Connection::open_in_memory().unwrap();
        for schema in [SCHEMA_V1, SCHEMA_V2, SCHEMA_V3, SCHEMA_V4, SCHEMA_V5, SCHEMA_V6, SCHEMA_V7, SCHEMA_V8] {
            conn.execute_batch(schema).unwrap();
        }
        conn.execute(
            "INSERT INTO entries (pr_number, pr_url, pr_title, branch, sha, summary, person, agent, host, resume, \
             section, status, status_at, joined_at, last_seen_at, phase, held_phase) \
             VALUES (5, 'u', 't', 'b', 's', 'x', 'Alex', 'a', 'h', '', 'on_hold', '', 0, 0, 0, 'on_hold', 'qa_failed')",
            [],
        )
        .unwrap();
        migrate(&conn).unwrap();
        let held = on_hold(&conn).unwrap();
        assert_eq!(held[0].held_phase.as_deref(), Some(pipeline::REPORT_FAILED));
        let tokens: i64 = conn.query_row("SELECT COUNT(*) FROM tokens", [], |r| r.get(0)).unwrap();
        assert_eq!(tokens, 0);
    }

    #[test]
    fn keeps_recorded_changes_for_a_year() {
        let conn = Connection::open_in_memory().unwrap();
        migrate(&conn).unwrap();
        let now = 2 * KEEP_CHANGES_SECS;
        for (entry_id, at) in [(1, now - KEEP_CHANGES_SECS - 1), (2, now - KEEP_CHANGES_SECS)] {
            conn.execute(
                "INSERT INTO changes (at, action, entry_id, pr_number, ip) VALUES (?1, 'hold', ?2, 7, '100.64.0.1')",
                params![at, entry_id],
            )
            .unwrap();
        }
        prune(&conn, now).unwrap();
        let kept: Vec<i64> = changes(&conn, Some(7), CHANGES_LIMIT).unwrap().iter().map(|c| c.entry_id).collect();
        assert_eq!(kept, vec![2]);
    }

    #[test]
    fn migrates_a_v1_database() {
        crate::config::install_example();
        let conn = Connection::open_in_memory().unwrap();
        conn.execute_batch(SCHEMA_V1).unwrap();
        for (pr, section) in [(1, "staging"), (2, "waiting")] {
            conn.execute(
                "INSERT INTO entries (pr_number, pr_url, pr_title, branch, sha, summary, person, agent, host, resume, \
                 section, status, status_at, joined_at, last_seen_at) \
                 VALUES (?1, 'u', 't', 'b', 's', 'x', 'Alex', 'a', 'h', '', ?2, 'deploying staging', 100, 50, 100)",
                params![pr, section],
            )
            .unwrap();
        }
        migrate(&conn).unwrap();
        let holder = staging(&conn).unwrap().unwrap();
        assert_eq!(
            (holder.phase.as_str(), holder.phase_at, holder.status.as_str()),
            ("awaiting_staging_approval", 100, "deploying staging")
        );
        assert_eq!(waiting(&conn).unwrap()[0].phase, pipeline::WAITING);
        let version: i64 = conn.query_row("PRAGMA user_version", [], |r| r.get(0)).unwrap();
        assert_eq!(version, LATEST_VERSION);
        // Running it again changes nothing
        migrate(&conn).unwrap();
        assert_eq!(staging(&conn).unwrap().unwrap().id, holder.id);

        // Version 3 has On hold, and keeps one holder and one active entry per PR
        hold(&conn, holder.id, "Alex", None, 200).unwrap();
        assert_eq!(on_hold(&conn).unwrap()[0].status, "Put on hold by Alex");
        let duplicate = conn.execute(
            "INSERT INTO entries (pr_number, pr_url, pr_title, branch, sha, summary, person, agent, host, resume, \
             section, status, status_at, joined_at, last_seen_at) \
             VALUES (1, 'u', 't', 'b', 's', 'x', 'Alex', 'a', 'h', '', 'waiting', '', 0, 0, 0)",
            [],
        );
        assert!(duplicate.is_err());
    }

    #[test]
    fn version_4_keeps_one_entry_per_pr() {
        let conn = Connection::open_in_memory().unwrap();
        for schema in [SCHEMA_V1, SCHEMA_V2, SCHEMA_V3] {
            conn.execute_batch(schema).unwrap();
        }
        // PR 1 expired, then came back and shipped; PR 2 left and is waiting again; PR 3 expired and never came back
        for (pr, section, outcome) in [
            (1, "done", Some("expired")),
            (2, "done", Some("left")),
            (3, "done", Some("expired")),
            (1, "done", Some("shipped")),
            (2, "waiting", None),
        ] {
            conn.execute(
                "INSERT INTO entries (pr_number, pr_url, pr_title, branch, sha, summary, person, agent, host, resume, \
                 section, outcome, status, status_at, joined_at, last_seen_at, finished_at) \
                 VALUES (?1, 'u', 't', 'b', 's', 'x', 'Alex', 'a', 'h', '', ?2, ?3, '', 0, 0, 0, 0)",
                params![pr, section, outcome],
            )
            .unwrap();
        }
        migrate(&conn).unwrap();
        let kept: Vec<(i64, Section, Option<Outcome>)> = entries(&conn, "ORDER BY id", [])
            .unwrap()
            .into_iter()
            .map(|e| (e.pr_number, e.section, e.outcome))
            .collect();
        assert_eq!(
            kept,
            vec![
                (3, Section::Done, Some(Outcome::Expired)),
                (1, Section::Done, Some(Outcome::Shipped)),
                (2, Section::Waiting, None)
            ]
        );
    }
}
