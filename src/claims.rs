//! Claims on shared components (Terraform modules, say: `racks/us`, `dns`). A session claims the components it works
//! on, from its first plan until its change is applied, so two sessions don't plan and apply over each other. Claims
//! on different components never conflict. A claim waits, first come first served, while an earlier claim holds or
//! waits for any of its components.
//!
//! Claims and deploys: an apply on a component that belongs to an environment (the settings' `claims.components`)
//! doesn't start while that environment deploys (`start_apply`), and the queue's approval step waits while one runs
//! (`queue::start_deploy`). Neither stops CI or the deploy tool: they only hold back agents that go through the queue.

use std::collections::BTreeSet;

use rusqlite::types::{FromSql, FromSqlError, FromSqlResult, ToSql, ToSqlOutput, ValueRef};
use rusqlite::{params, Connection, OptionalExtension, Row};
use serde::{Deserialize, Serialize};

use crate::config::current;
use crate::queue::{self, QueueError, Result};
use crate::time::human_duration;

/// Done claims older than this are deleted.
const KEEP_DONE_SECS: i64 = 30 * 24 * 60 * 60;
/// How many Done claims the API lists.
pub const DONE_LIMIT: i64 = 10;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum ClaimState {
    /// An earlier claim holds or waits for one of its components.
    Waiting,
    Held,
    Done,
}

text_enum!(ClaimState { Waiting => "waiting", Held => "held", Done => "done" });

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum ClaimOutcome {
    Released,
    Expired,
}

text_enum!(ClaimOutcome { Released => "released", Expired => "expired" });

#[derive(Debug, Clone, Serialize)]
pub struct Claim {
    pub id: i64,
    /// Sorted: `cloudflare`, `racks/us`, ...
    pub components: Vec<String>,
    /// What the session is changing.
    pub purpose: String,
    pub person: String,
    pub agent: String,
    pub host: String,
    pub resume: String,
    pub state: ClaimState,
    /// A note the session keeps current ("planning", "waiting for Alex's approval of the plan").
    pub status: String,
    pub status_at: i64,
    /// The component an apply is running on, and since when.
    pub applying: Option<String>,
    pub applying_at: Option<i64>,
    pub joined_at: i64,
    pub held_at: Option<i64>,
    pub finished_at: Option<i64>,
    pub outcome: Option<ClaimOutcome>,
    pub outcome_note: Option<String>,
    /// The last time a client for this claim was connected.
    pub last_seen_at: i64,
    /// The pull request whose change it applies, when its session said: the staging holder's own claim applies
    /// through that holder's deploying mark, and the holder's deploy waits for it (sc-12577).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub pr: Option<i64>,
    /// Who made it, when the server knew (`token laptop`, `person sam`, `session web-1@laptop`): only that client may
    /// change it, and a signed-in person may release it for them.
    pub client: Option<String>,
}

impl Claim {
    pub fn components_label(&self) -> String {
        self.components.join(", ")
    }

    /// "Sam's web-12"
    pub fn owner(&self) -> String {
        format!("{}'s {}", self.person, self.agent)
    }
}

const COLUMNS: &str = "id, components, purpose, person, agent, host, resume, state, status, status_at, applying, \
                       applying_at, joined_at, held_at, finished_at, outcome, outcome_note, last_seen_at, client, pr";

fn claim_from_row(r: &Row<'_>) -> rusqlite::Result<Claim> {
    let components: String = r.get(1)?;
    Ok(Claim {
        id: r.get(0)?,
        components: components.split(' ').map(str::to_owned).collect(),
        purpose: r.get(2)?,
        person: r.get(3)?,
        agent: r.get(4)?,
        host: r.get(5)?,
        resume: r.get(6)?,
        state: r.get(7)?,
        status: r.get(8)?,
        status_at: r.get(9)?,
        applying: r.get(10)?,
        applying_at: r.get(11)?,
        joined_at: r.get(12)?,
        held_at: r.get(13)?,
        finished_at: r.get(14)?,
        outcome: r.get(15)?,
        outcome_note: r.get(16)?,
        last_seen_at: r.get(17)?,
        client: r.get(18)?,
        pr: r.get(19)?,
    })
}

fn claims<P: rusqlite::Params>(conn: &Connection, tail: &str, params: P) -> Result<Vec<Claim>> {
    let mut stmt = conn.prepare(&format!("SELECT {COLUMNS} FROM claims {tail}"))?;
    let rows = stmt.query_map(params, claim_from_row)?;
    Ok(rows.collect::<rusqlite::Result<Vec<_>>>()?)
}

pub fn get(conn: &Connection, id: i64) -> Result<Claim> {
    conn.query_row(&format!("SELECT {COLUMNS} FROM claims WHERE id = ?1"), [id], claim_from_row)
        .optional()?
        .ok_or_else(|| QueueError::NotFound(format!("No claim {id}")))
}

/// In the order they were granted.
pub fn held(conn: &Connection) -> Result<Vec<Claim>> {
    claims(conn, "WHERE state = 'held' ORDER BY held_at, id", [])
}

/// In line, oldest first.
pub fn waiting(conn: &Connection) -> Result<Vec<Claim>> {
    claims(conn, "WHERE state = 'waiting' ORDER BY id", [])
}

pub fn done(conn: &Connection, limit: i64) -> Result<Vec<Claim>> {
    claims(conn, "WHERE state = 'done' ORDER BY finished_at DESC, id DESC LIMIT ?1", [limit])
}

/// The claims not done yet that apply a change for pull request `pr`.
pub fn for_pr(conn: &Connection, pr: i64) -> Result<Vec<Claim>> {
    claims(conn, "WHERE state != 'done' AND pr = ?1 ORDER BY id", [pr])
}

/// Held claims with an apply running.
pub fn applying(conn: &Connection) -> Result<Vec<Claim>> {
    claims(conn, "WHERE state = 'held' AND applying IS NOT NULL ORDER BY applying_at, id", [])
}

#[derive(Debug, Serialize)]
pub struct Snapshot {
    pub held: Vec<Claim>,
    pub waiting: Vec<Claim>,
}

pub fn snapshot(conn: &Connection) -> Result<Snapshot> {
    Ok(Snapshot { held: held(conn)?, waiting: waiting(conn)? })
}

/// The environment an apply on this component conflicts with, from the settings.
pub fn region(component: &str) -> Option<String> {
    current().component_environment(component).map(str::to_owned)
}

/// "Staging", "US", "US and EU"
pub fn racks_label<S: AsRef<str>>(racks: &[S]) -> String {
    current().environments_label(racks)
}

#[derive(Debug, Deserialize)]
pub struct NewClaim {
    /// Components as the project names them: `racks/us`, `resources/eu`, `dns`.
    pub components: Vec<String>,
    pub purpose: String,
    pub person: String,
    pub agent: String,
    pub host: String,
    #[serde(default)]
    pub resume: String,
    /// The pull request whose change it applies (`--pr 1554`).
    #[serde(default)]
    pub pr: Option<i64>,
    /// Set by the server from the request's authentication, never from its body.
    #[serde(skip)]
    pub client: Option<String>,
}

fn valid_component(component: &str) -> bool {
    let mut parts = component.splitn(2, '/');
    let module = parts.next().unwrap_or("");
    let name_ok = |s: &str, extra: &[u8]| {
        !s.is_empty()
            && s.len() <= 48
            && s.bytes().all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == b'_' || extra.contains(&c))
    };
    name_ok(module, b"-") && parts.next().is_none_or(|name| name_ok(name, b"-"))
}

impl NewClaim {
    /// The components, checked, without duplicates and sorted.
    fn components(&self) -> Result<Vec<String>> {
        let mut components = BTreeSet::new();
        for component in &self.components {
            let component = component.trim().trim_end_matches('/');
            if !valid_component(component) {
                return Err(QueueError::Invalid(format!(
                    "{component:?} isn't a component: lower case letters, digits, _ and -, with one / at most (racks/us, dns)"
                )));
            }
            components.insert(component.to_string());
        }
        if components.is_empty() {
            return Err(QueueError::Invalid("components is required: what the session plans and applies".into()));
        }
        for (name, value) in
            [("purpose", &self.purpose), ("person", &self.person), ("agent", &self.agent), ("host", &self.host)]
        {
            if value.trim().is_empty() {
                return Err(QueueError::Invalid(format!("{name} is required")));
            }
        }
        for (name, value, max) in [
            ("purpose", &self.purpose, 500),
            ("person", &self.person, 100),
            ("agent", &self.agent, 100),
            ("host", &self.host, 100),
        ] {
            queue::capped(name, value, max)?;
        }
        let resume = self.resume.trim();
        if !resume.is_empty() && !current().resume_pattern.is_match(resume) {
            return Err(QueueError::Invalid("resume doesn't look like a command that resumes a session".into()));
        }
        if components.len() > 20 {
            return Err(QueueError::Invalid("at most 20 components in one claim".into()));
        }
        Ok(components.into_iter().collect())
    }
}

/// Puts in a claim. It holds its components straight away when nothing earlier holds or waits for one of them, and
/// otherwise waits.
pub fn request(conn: &mut Connection, new: &NewClaim, now: i64) -> Result<Claim> {
    let components = new.components()?;
    if new.pr.is_some_and(|n| n <= 0) {
        return Err(QueueError::Invalid("pr is a pull request's number".into()));
    }
    let tx = conn.transaction()?;
    tx.execute(
        "INSERT INTO claims (components, purpose, person, agent, host, resume, state, status, status_at, joined_at, \
         last_seen_at, client, pr) VALUES (?1, ?2, ?3, ?4, ?5, ?6, 'waiting', '', ?7, ?7, ?7, ?8, ?9)",
        params![
            components.join(" "),
            new.purpose.trim(),
            new.person.trim(),
            new.agent.trim(),
            new.host.trim(),
            new.resume.trim(),
            now,
            new.client,
            new.pr
        ],
    )?;
    let id = tx.last_insert_rowid();
    grant(&tx, now)?;
    let claim = get(&tx, id)?;
    tx.commit()?;
    Ok(claim)
}

/// Grants each waiting claim, oldest first, whose components nothing held or earlier in line has. Returns the claims
/// granted.
fn grant(conn: &Connection, now: i64) -> Result<Vec<Claim>> {
    let mut taken: BTreeSet<String> = held(conn)?.into_iter().flat_map(|c| c.components).collect();
    let mut granted = Vec::new();
    for claim in waiting(conn)? {
        let blocked = claim.components.iter().any(|c| taken.contains(c));
        // A claim in line keeps its components from later claims, so nothing overtakes it
        taken.extend(claim.components.iter().cloned());
        if blocked {
            continue;
        }
        conn.execute(
            "UPDATE claims SET state = 'held', held_at = ?1, status_at = ?1 WHERE id = ?2",
            params![now, claim.id],
        )?;
        granted.push(get(conn, claim.id)?);
    }
    Ok(granted)
}

/// What a waiting claim waits for: the held or earlier claims that have one of its components.
pub fn blockers(conn: &Connection, claim: &Claim) -> Result<Vec<Claim>> {
    let mut ahead = held(conn)?;
    ahead.extend(waiting(conn)?.into_iter().filter(|other| other.id < claim.id));
    Ok(ahead.into_iter().filter(|other| other.components.iter().any(|c| claim.components.contains(c))).collect())
}

fn active(conn: &Connection, id: i64) -> Result<Claim> {
    let claim = get(conn, id)?;
    if claim.state == ClaimState::Done {
        let outcome = claim.outcome.map(ClaimOutcome::as_str).unwrap_or("done");
        return Err(QueueError::Conflict(format!("Claim {id} has ended ({outcome})")));
    }
    Ok(claim)
}

/// Updates the claim's note.
pub fn set_status(conn: &Connection, id: i64, status: &str, now: i64) -> Result<Claim> {
    queue::capped("status", status, 500)?;
    active(conn, id)?;
    conn.execute(
        "UPDATE claims SET status = ?1, status_at = ?2, last_seen_at = ?2 WHERE id = ?3",
        params![status.trim(), now, id],
    )?;
    get(conn, id)
}

/// An apply starts on one of the claim's components. One on a region's rack or resources waits while that region
/// deploys: the holder's deploy is running there, or its agent has started approving it.
pub fn start_apply(conn: &mut Connection, id: i64, component: &str, now: i64) -> Result<Claim> {
    let tx = conn.transaction()?;
    let claim = active(&tx, id)?;
    let component = component.trim().trim_end_matches('/');
    if claim.state != ClaimState::Held {
        return Err(QueueError::Conflict(format!(
            "Claim {id} is still waiting for {}: apply once it holds them",
            claim.components_label()
        )));
    }
    if !claim.components.iter().any(|c| c == component) {
        return Err(QueueError::Invalid(format!(
            "Claim {id} doesn't cover {component} (it has {})",
            claim.components_label()
        )));
    }
    if let Some(running) = &claim.applying {
        return Err(QueueError::Conflict(format!("Claim {id} is already applying {running}")));
    }
    if let (Some(region), Some(holder)) = (region(component), queue::staging(&tx)?) {
        let racks = queue::deploying_racks(&holder, now);
        // The holder's own change (its Lambda image tags) applies through the mark its agent set while approving: the
        // deploy needs it. Never while CI rolls the deploy out there (sc-12585).
        let rolling = crate::pipeline::deploying_environments(&current(), &holder.phase).contains(&region.as_str());
        if racks.contains(&region) && (rolling || claim.pr != Some(holder.pr_number)) {
            return Err(QueueError::Conflict(format!(
                "{} is deploying to {}: apply {component} once that deploy is live",
                holder.pr(),
                racks_label(&racks)
            )));
        }
    }
    tx.execute(
        "UPDATE claims SET applying = ?1, applying_at = ?2, last_seen_at = ?2 WHERE id = ?3",
        params![component, now, id],
    )?;
    let claim = get(&tx, id)?;
    tx.commit()?;
    Ok(claim)
}

/// The apply ended. Returns the claim as it was during the apply, with its component and start time.
pub fn finish_apply(conn: &Connection, id: i64, now: i64) -> Result<Claim> {
    let claim = active(conn, id)?;
    if claim.applying.is_none() {
        return Err(QueueError::Conflict(format!("Claim {id} isn't applying anything")));
    }
    conn.execute(
        "UPDATE claims SET applying = NULL, applying_at = NULL, last_seen_at = ?1 WHERE id = ?2",
        params![now, id],
    )?;
    Ok(claim)
}

/// Ends a claim, held or waiting: its session is done, or a person releases it for an owner who is away. Returns it
/// and the claims it let in.
pub fn release(conn: &mut Connection, id: i64, actor: Option<&str>, now: i64) -> Result<(Claim, Vec<Claim>)> {
    if let Some(actor) = actor {
        queue::capped("actor", actor, 200)?;
    }
    let tx = conn.transaction()?;
    active(&tx, id)?;
    let note = actor.map(str::trim).filter(|a| !a.is_empty()).map(|a| format!("Released by {a}"));
    finish(&tx, id, ClaimOutcome::Released, note.as_deref(), now)?;
    let granted = grant(&tx, now)?;
    let claim = get(&tx, id)?;
    tx.commit()?;
    Ok((claim, granted))
}

fn finish(conn: &Connection, id: i64, outcome: ClaimOutcome, note: Option<&str>, now: i64) -> Result<()> {
    conn.execute(
        "UPDATE claims SET state = 'done', outcome = ?1, outcome_note = ?2, finished_at = ?3, applying = NULL, \
         applying_at = NULL WHERE id = ?4",
        params![outcome, note, now, id],
    )?;
    Ok(())
}

/// Records that a client for the claim is connected.
pub fn touch(conn: &Connection, id: i64, now: i64) -> Result<()> {
    conn.execute("UPDATE claims SET last_seen_at = ?1 WHERE id = ?2 AND state != 'done'", params![now, id])?;
    Ok(())
}

/// After a restart every client has been cut off: give them all a fresh window to reconnect.
pub fn refresh_seen(conn: &Connection, now: i64) -> Result<()> {
    conn.execute("UPDATE claims SET last_seen_at = ?1 WHERE state != 'done'", [now])?;
    Ok(())
}

/// What `expire_stale` did.
#[derive(Debug, Default)]
pub struct Expired {
    /// Each expired claim as it was just before, so a running apply shows.
    pub expired: Vec<Claim>,
    pub granted: Vec<Claim>,
}

/// Ends every claim with no client for `stale_after` seconds, and lets in the claims that waited for them.
pub fn expire_stale(conn: &mut Connection, now: i64, stale_after: i64) -> Result<Expired> {
    let tx = conn.transaction()?;
    let stale = claims(&tx, "WHERE state != 'done' AND last_seen_at < ?1 ORDER BY id", [now - stale_after])?;
    if stale.is_empty() {
        return Ok(Expired::default());
    }
    for claim in &stale {
        let note = format!("No client connected for {}", human_duration(now - claim.last_seen_at));
        finish(&tx, claim.id, ClaimOutcome::Expired, Some(&note), now)?;
    }
    let granted = grant(&tx, now)?;
    tx.commit()?;
    Ok(Expired { expired: stale, granted })
}

pub fn prune(conn: &Connection, now: i64) -> Result<usize> {
    Ok(conn.execute("DELETE FROM claims WHERE state = 'done' AND finished_at < ?1", [now - KEEP_DONE_SECS])?)
}

/// Records a request that changed a claim, in the queue's `changes` table: its action starts with `terraform_`,
/// `entry_id` is the claim's id and `pr_number` is 0.
pub fn record_change(
    conn: &Connection,
    now: i64,
    action: &str,
    claim: &Claim,
    actor: Option<&str>,
    ip: &str,
) -> Result<()> {
    conn.execute(
        "INSERT INTO changes (at, action, entry_id, pr_number, actor, ip) VALUES (?1, ?2, ?3, 0, ?4, ?5)",
        params![now, format!("terraform_{action}"), claim.id, actor, ip],
    )?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn knows_a_component() {
        for ok in ["racks/us", "resources/production-shared", "cloudflare", "pdf_seal/staging", "iam/prod"] {
            assert!(valid_component(ok), "{ok}");
        }
        for bad in ["", "Racks/us", "racks/", "racks/us/x", "../racks", "racks us"] {
            assert!(!valid_component(bad), "{bad}");
        }
    }

    #[test]
    fn names_regions() {
        crate::config::install_example();
        assert_eq!(region("racks/us").as_deref(), Some("us"));
        assert_eq!(region("resources/staging").as_deref(), Some("staging"));
        assert_eq!(region("resources/production-shared"), None);
        assert_eq!(region("cloudflare"), None);
        assert_eq!(racks_label(&["us", "eu"]), "US and EU");
        assert_eq!(racks_label(&["staging", "us", "eu"]), "Staging, US and EU");
    }
}
