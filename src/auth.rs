//! Who may change the queue over HTTP. With `server.auth: tokens`, each client (an agent's machine, a CI job, a
//! person's CLI) has its own token, made with `deploy-queue token add <name>`. Only its SHA-256 is kept, so a copy of
//! the database gives nobody a token. Reads stay open to whoever can reach the server.

use rand::RngCore;
use rusqlite::{params, Connection, OptionalExtension};
use serde::Serialize;
use sha2::{Digest, Sha256};

use crate::queue::{QueueError, Result};

/// Tokens start with this, so a leaked one is easy to recognise (and to search for).
pub const PREFIX: &str = "dq_";

#[derive(Debug, Clone, Serialize)]
pub struct Token {
    pub name: String,
    pub created_at: i64,
    pub last_used_at: Option<i64>,
}

fn hash(token: &str) -> String {
    Sha256::digest(token.as_bytes()).iter().map(|b| format!("{b:02x}")).collect()
}

fn valid_name(name: &str) -> bool {
    !name.is_empty()
        && name.len() <= 64
        && name.chars().all(|c| c.is_ascii_alphanumeric() || matches!(c, '-' | '_' | '.' | '@'))
}

/// Makes a token for a client and returns it. It's shown once: only its hash is kept.
pub fn add(conn: &Connection, name: &str, now: i64) -> Result<String> {
    if !valid_name(name) {
        return Err(QueueError::Invalid(format!(
            "{name:?} isn't a token name: letters, digits, -, _, . and @, at most 64"
        )));
    }
    let mut bytes = [0u8; 32];
    rand::rng().fill_bytes(&mut bytes);
    let token = format!("{PREFIX}{}", bytes.iter().map(|b| format!("{b:02x}")).collect::<String>());
    conn.execute("INSERT INTO tokens (name, sha256, created_at) VALUES (?1, ?2, ?3)", params![name, hash(&token), now])
        .map_err(|e| match e {
            rusqlite::Error::SqliteFailure(f, _) if f.code == rusqlite::ErrorCode::ConstraintViolation => {
                QueueError::Conflict(format!("there's already a token named {name}: remove it first"))
            }
            e => e.into(),
        })?;
    Ok(token)
}

pub fn list(conn: &Connection) -> Result<Vec<Token>> {
    let mut stmt = conn.prepare("SELECT name, created_at, last_used_at FROM tokens ORDER BY name")?;
    let rows = stmt.query_map([], |r| Ok(Token { name: r.get(0)?, created_at: r.get(1)?, last_used_at: r.get(2)? }))?;
    Ok(rows.collect::<rusqlite::Result<_>>()?)
}

/// Returns whether there was one.
pub fn remove(conn: &Connection, name: &str) -> Result<bool> {
    Ok(conn.execute("DELETE FROM tokens WHERE name = ?1", [name])? > 0)
}

/// The name of the client a token belongs to, and notes that it was used.
pub fn check(conn: &Connection, token: &str, now: i64) -> Result<Option<String>> {
    let token = token.trim();
    if !token.starts_with(PREFIX) {
        return Ok(None);
    }
    let h = hash(token);
    let name: Option<String> =
        conn.query_row("SELECT name FROM tokens WHERE sha256 = ?1", [&h], |r| r.get(0)).optional()?;
    if name.is_some() {
        // At most once a minute, so a long-polling client doesn't write on every request
        conn.execute(
            "UPDATE tokens SET last_used_at = ?1 WHERE sha256 = ?2 AND (last_used_at IS NULL OR last_used_at < ?1 - 60)",
            params![now, h],
        )?;
    }
    Ok(name)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn tokens_are_kept_hashed() {
        crate::config::install_example();
        let conn = Connection::open_in_memory().unwrap();
        crate::queue::migrate(&conn).unwrap();
        let token = add(&conn, "laptop", 10).unwrap();
        assert!(token.starts_with(PREFIX) && token.len() == PREFIX.len() + 64);
        let stored: String = conn.query_row("SELECT sha256 FROM tokens", [], |r| r.get(0)).unwrap();
        assert_ne!(stored, token);
        assert_eq!(check(&conn, &token, 100).unwrap().as_deref(), Some("laptop"));
        assert_eq!(check(&conn, "dq_wrong", 100).unwrap(), None);
        assert_eq!(list(&conn).unwrap()[0].last_used_at, Some(100));
        assert!(matches!(add(&conn, "laptop", 11), Err(QueueError::Conflict(_))));
        assert!(matches!(add(&conn, "two words", 11), Err(QueueError::Invalid(_))));
        assert!(remove(&conn, "laptop").unwrap());
        assert_eq!(check(&conn, &token, 200).unwrap(), None);
    }
}
