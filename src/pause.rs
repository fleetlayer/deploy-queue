//! Pausing the whole queue, e.g. overnight. While it's paused nothing expires, nobody takes staging or starts a deploy
//! approval, and every client's long-poll returns at once (a client can keep polling to stay connected). When it runs
//! again, entries whose clients haven't reconnected keep their places for the settings' `timing.resume_grace`, while
//! their person goes back to each session.

use rusqlite::{params, Connection, OptionalExtension};
use serde::Serialize;

use crate::queue::{QueueError, Result};

/// After the queue runs again, an entry whose client hasn't reconnected since keeps its place this long.
pub fn resume_grace_secs() -> i64 {
    crate::config::current().timing.resume_grace_secs
}

#[derive(Debug, Clone, Serialize, PartialEq, Eq)]
pub struct Pause {
    pub at: i64,
    pub by: String,
    /// Why, and when it runs again ("back tomorrow"). Can be empty.
    pub note: String,
}

impl Pause {
    /// "paused by Alex (back tomorrow)", after "The deploy queue is"
    pub fn describe(&self) -> String {
        if self.note.is_empty() {
            format!("paused by {}", self.by)
        } else {
            format!("paused by {} ({})", self.by, self.note)
        }
    }

    /// The 409 for something the pause stops.
    pub fn conflict(&self, what: &str) -> QueueError {
        QueueError::Conflict(format!("The deploy queue is {}: {what} once it runs again", self.describe()))
    }
}

/// The queue's pause, when it's paused.
pub fn get(conn: &Connection) -> Result<Option<Pause>> {
    Ok(conn
        .query_row("SELECT paused_at, paused_by, note FROM pause WHERE id = 1 AND paused_at IS NOT NULL", [], |r| {
            Ok(Pause { at: r.get(0)?, by: r.get(1)?, note: r.get(2)? })
        })
        .optional()?)
}

/// When the queue last ran again after a pause.
pub fn resumed_at(conn: &Connection) -> Result<Option<i64>> {
    Ok(conn.query_row("SELECT resumed_at FROM pause WHERE id = 1", [], |r| r.get(0))?)
}

/// Pauses the queue. Returns the pause, and whether this call paused it (false: it already was).
pub fn pause(conn: &Connection, actor: &str, note: &str, now: i64) -> Result<(Pause, bool)> {
    let actor = actor.trim();
    if actor.is_empty() {
        return Err(QueueError::Invalid("actor is required: who is pausing the queue".into()));
    }
    crate::queue::capped("note", note, 1000)?;
    crate::queue::capped("actor", actor, 200)?;
    if let Some(pause) = get(conn)? {
        return Ok((pause, false));
    }
    conn.execute(
        "UPDATE pause SET paused_at = ?1, paused_by = ?2, note = ?3 WHERE id = 1",
        params![now, actor, note.trim()],
    )?;
    Ok((get(conn)?.expect("just paused"), true))
}

/// Runs the queue again. Every active entry's client counts as seen now, and keeps its place for
/// `resume_grace_secs` until it reconnects. Returns the pause that ended, or None when it wasn't paused.
pub fn unpause(conn: &mut Connection, now: i64) -> Result<Option<Pause>> {
    let tx = conn.transaction()?;
    let Some(pause) = get(&tx)? else { return Ok(None) };
    tx.execute(
        "UPDATE pause SET paused_at = NULL, paused_by = NULL, note = NULL, resumed_at = ?1 WHERE id = 1",
        [now],
    )?;
    tx.execute("UPDATE entries SET last_seen_at = ?1 WHERE section != 'done'", [now])?;
    tx.commit()?;
    Ok(Some(pause))
}

/// Whether an entry last seen at `last_seen_at` keeps its place without a client: the queue is paused, or it ran again
/// less than `resume_grace_secs` ago and the entry's client hasn't reconnected since.
pub fn keeps_place(paused: bool, resumed_at: Option<i64>, last_seen_at: i64, now: i64) -> bool {
    paused || resumed_at.is_some_and(|at| last_seen_at <= at && now - at < resume_grace_secs())
}

pub fn record_change(conn: &Connection, now: i64, action: &str, actor: &str, ip: &str) -> Result<()> {
    conn.execute(
        "INSERT INTO changes (at, action, entry_id, pr_number, actor, ip) VALUES (?1, ?2, 0, 0, ?3, ?4)",
        params![now, action, actor, ip],
    )?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn keeps_place_while_paused_and_for_an_hour_after_until_it_reconnects() {
        crate::config::install_example();
        let grace = resume_grace_secs();
        assert!(keeps_place(true, None, 0, 10_000));
        assert!(!keeps_place(false, None, 0, 10_000));
        // Resumed at 1000: not reconnected since
        assert!(keeps_place(false, Some(1000), 1000, 1000 + grace - 1));
        assert!(!keeps_place(false, Some(1000), 1000, 1000 + grace));
        // Reconnected after the resume: expires as usual
        assert!(!keeps_place(false, Some(1000), 1001, 1100));
    }
}
