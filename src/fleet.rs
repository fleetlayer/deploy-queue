//! Running as a Fleetlayer plugin (`deploy-queue plugin`): the node starts it and talks to it over JSON-RPC on stdio
//! (Fleetlayer's `docs/protocol.md`). Besides the page and the HTTP API it serves anyway:
//!
//! - **Agents use it through a shared tool** (`deploy-queue tool --caller {caller}`, one process per connection),
//!   which reaches this process on a Unix socket only the node's Unix user can open. The caller is the session the
//!   control plane named, never what the agent says; it becomes the entry's owner, and only the owner may take,
//!   report, release or leave for it. The access policy decides each tool call (`tool:deploy-queue/<tool>@<node>`).
//! - **No keepalive loops.** An entry an owner joined stays connected while that session holds a lease of the
//!   settings' `fleetlayer.lease_kind` with the payload `{"pr": "<number>"}`, as the leases plugin's events say. When
//!   the session dies, its lease ends, and the entry loses its turn after `timing.stale_after` and expires like any other.
//! - **CI events**: each GitHub webhook event on `fleetlayer.ci_channel` about a queued PR (by number or commit)
//!   reads that PR again at once, so phases follow CI within seconds; the regular poll stays as the fallback.
//! - **Announcements** are published as events on `fleetlayer.announce_channel`.
//! - **Your turn**: when an owner's entry is first in line and the environment is free, its session gets a message.
//! - Its health: `_fleetlayer.dev/plugin/status` reports a problem while GitHub can't be read or a subscription
//!   failed, so the node's health shows it.

use std::collections::HashMap;
use std::path::Path;
use std::sync::{Arc, Mutex, OnceLock};
use std::time::Duration;

use async_trait::async_trait;
use axum::http::{Method, StatusCode};
use fleetlayer_plugin::protocol::rpc::RpcError;
use fleetlayer_plugin::{Handler, Peer};
use serde_json::{json, Value};
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::sync::mpsc;

use crate::config::Config;
use crate::github::GitHub;
use crate::queue::{self, Section};
use crate::routes;
use crate::state::AppState;
use crate::time::now;

/// The plugin protocol's methods it uses (Fleetlayer's `docs/protocol.md`, sections 6 and 10).
mod methods {
    pub const EVENT_DELIVER: &str = "_fleetlayer.dev/event/deliver";
    pub const EVENT_SUBSCRIBE: &str = "_fleetlayer.dev/event/subscribe";
    pub const EVENT_MISSED: &str = "_fleetlayer.dev/event/missed";
    pub const EVENT_PUBLISH: &str = "_fleetlayer.dev/event/publish";
    pub const MESSAGE_SEND: &str = "_fleetlayer.dev/message/send";
    pub const SERVICE_LISTENING: &str = "_fleetlayer.dev/service/listening";
    pub const PLUGIN_STATUS: &str = "_fleetlayer.dev/plugin/status";
}

/// What the plugin keeps besides the queue.
pub struct Plugin {
    inner: Arc<Inner>,
}

struct Inner {
    state: AppState,
    config: Arc<Config>,
    github: Option<GitHub>,
    /// The page's address, announced once the node has started the plugin.
    url: String,
    peer: OnceLock<Peer>,
    /// PR number → the session holding its lease.
    leases: Mutex<HashMap<i64, String>>,
    /// When a CI event last made each PR be read again.
    last_read: Mutex<HashMap<i64, i64>>,
    /// The entry whose session was last told it's its turn.
    told_turn: Mutex<Option<i64>>,
    /// Problems with the node's channels, for the plugin's status.
    subscribe_problems: Mutex<Vec<String>>,
}

impl Plugin {
    pub fn new(state: AppState, config: Arc<Config>, github: Option<GitHub>, url: String) -> Self {
        Plugin {
            inner: Arc::new(Inner {
                state,
                config,
                github,
                url,
                peer: OnceLock::new(),
                leases: Mutex::new(HashMap::new()),
                last_read: Mutex::new(HashMap::new()),
                told_turn: Mutex::new(None),
                subscribe_problems: Mutex::new(vec![]),
            }),
        }
    }
}

#[async_trait]
impl Handler for Plugin {
    async fn request(&self, peer: &Peer, method: &str, params: Value) -> Result<Value, RpcError> {
        match method {
            "initialize" => {
                if self.inner.peer.set(peer.clone()).is_ok() {
                    tokio::spawn(start(self.inner.clone()));
                }
                Ok(json!({
                    "protocolVersion": 1,
                    "agentInfo": {"name": "deploy-queue", "version": env!("CARGO_PKG_VERSION")},
                    "agentCapabilities": {"_meta": {"fleetlayer.dev/plugin": {"protocol": 1, "roles": {}}}},
                    "authMethods": [],
                }))
            }
            methods::EVENT_DELIVER => {
                event(&self.inner, &params["event"]).await;
                Ok(json!({}))
            }
            "ping" => Ok(json!({})),
            other => Err(RpcError::method_not_found(other)),
        }
    }
}

async fn start(inner: Arc<Inner>) {
    let peer = inner.peer.get().expect("set before start").clone();
    let f = &inner.config.fleetlayer;
    peer.notify(methods::SERVICE_LISTENING, &json!({"name": f.service, "url": inner.url, "health": "/up"}));
    for channel in [&f.lease_channel, &f.ci_channel].into_iter().flatten() {
        match peer.request::<_, Value>(methods::EVENT_SUBSCRIBE, &json!({"channel": channel})).await {
            Ok(_) => {
                // What arrived while it wasn't running: a lease that started or ended, a CI result
                match peer.request::<_, Value>(methods::EVENT_MISSED, &json!({"channel": channel})).await {
                    Ok(v) => {
                        for e in v["events"].as_array().into_iter().flatten() {
                            event(&inner, e.get("event").unwrap_or(e)).await;
                        }
                    }
                    Err(e) => tracing::warn!(%channel, error = %e.message, "reading missed events failed"),
                }
            }
            Err(e) => {
                let problem = format!("can't subscribe to the {channel} channel: {}", e.message);
                tracing::error!("{problem}");
                inner.subscribe_problems.lock().expect("lock").push(problem);
            }
        }
    }
    let (tx, mut rx) = mpsc::unbounded_channel::<String>();
    inner.state.announce_to(tx);
    let announcer = inner.clone();
    tokio::spawn(async move {
        while let Some(text) = rx.recv().await {
            let Some(channel) = &announcer.config.fleetlayer.announce_channel else { continue };
            let event = json!({
                "channel": channel,
                "kind": "deploy-queue.announcement",
                "subject": announcer.config.github.as_ref().map(|g| g.repo.clone()),
                "at": jiff_now(),
                "summary": plain(&text),
                "body": {"text": plain(&text)},
            });
            if let Some(peer) = announcer.peer.get() {
                peer.notify(methods::EVENT_PUBLISH, &event);
            }
        }
    });
    let mut tick = tokio::time::interval(Duration::from_secs(5));
    let mut n = 0u64;
    loop {
        tick.tick().await;
        keep_leased(&inner);
        tell_turn(&inner).await;
        if n.is_multiple_of(12) {
            report_status(&inner);
        }
        n = n.wrapping_add(1);
    }
}

/// An RFC 3339 time for an event.
fn jiff_now() -> String {
    crate::time::fmt_rfc3339(now())
}

/// Slack's text without its markup: `<url|PR #12> Title` → `PR #12 Title (url)`, and the escapes undone.
pub fn plain(text: &str) -> String {
    let mut out = String::with_capacity(text.len());
    let mut rest = text;
    while let Some(start) = rest.find('<') {
        out.push_str(&rest[..start]);
        let Some(end) = rest[start..].find('>') else { break };
        let inner = &rest[start + 1..start + end];
        match inner.split_once('|') {
            Some((url, label)) => {
                out.push_str(label);
                out.push_str(&format!(" ({url})"));
            }
            None => out.push_str(inner),
        }
        rest = &rest[start + end + 1..];
    }
    out.push_str(rest);
    out.replace("&lt;", "<").replace("&gt;", ">").replace("&amp;", "&")
}

/// Handles one event from a channel the plugin subscribes to.
async fn event(inner: &Inner, e: &Value) {
    let f = &inner.config.fleetlayer;
    let channel = e["channel"].as_str().unwrap_or("");
    let kind = e["kind"].as_str().unwrap_or("");
    if f.lease_channel.as_deref() == Some(channel) && kind.starts_with("lease.") {
        let lease = &e["body"]["lease"];
        if lease["kind"].as_str() != Some(f.lease_kind.as_str()) {
            return;
        }
        let (Some(holder), Some(pr)) = (lease["holder"].as_str(), lease["payload"]["pr"].as_str()) else { return };
        let Ok(pr) = pr.trim_start_matches('#').parse::<i64>() else { return };
        let mut leases = inner.leases.lock().expect("lock");
        match kind {
            "lease.started" => {
                leases.insert(pr, holder.to_string());
            }
            "lease.ended" if leases.get(&pr).map(String::as_str) == Some(holder) => {
                leases.remove(&pr);
                tracing::info!(pr, holder, why = lease["why"].as_str(), "an entry's lease ended");
            }
            _ => {}
        }
        return;
    }
    if f.ci_channel.as_deref() == Some(channel) {
        let (Some(github), body) = (&inner.github, &e["body"]) else { return };
        // Only the queue's own repository's events, and each PR at most once every 10 seconds: an event only says
        // "read it again", and GitHub stays the truth
        if !body["repository"].as_str().is_some_and(|r| r.eq_ignore_ascii_case(github.repo())) {
            return;
        }
        let prs: Vec<i64> = {
            let mut last = inner.last_read.lock().expect("lock");
            let t = now();
            prs_for(inner, body)
                .into_iter()
                .filter(|pr| {
                    let fresh = last.get(pr).is_none_or(|at| t - at >= 10);
                    if fresh {
                        last.insert(*pr, t);
                    }
                    fresh
                })
                .collect()
        };
        if !prs.is_empty() {
            inner.state.sync_prs(github, Some(&prs)).await;
        }
    }
}

/// The queued PRs a CI event is about: by its PR number, its commit or its branch.
fn prs_for(inner: &Inner, body: &Value) -> Vec<i64> {
    let Ok(snapshot) = queue::snapshot(&inner.state.db()) else { return vec![] };
    let active = snapshot.staging.iter().chain(&snapshot.waiting).chain(&snapshot.on_hold);
    active
        .filter(|entry| {
            body["number"].as_i64() == Some(entry.pr_number)
                || body["sha"].as_str().is_some_and(|sha| sha == entry.sha)
                || body["branch"].as_str().is_some_and(|b| b == entry.branch)
        })
        .map(|entry| entry.pr_number)
        .collect()
}

/// Every entry whose owner holds its lease counts as connected.
fn keep_leased(inner: &Inner) {
    let leases = inner.leases.lock().expect("lock").clone();
    if leases.is_empty() {
        return;
    }
    let db = inner.state.db();
    let Ok(snapshot) = queue::snapshot(&db) else { return };
    for entry in snapshot.staging.iter().chain(&snapshot.waiting) {
        if entry.owner.is_some() && leases.get(&entry.pr_number) == entry.owner.as_ref() {
            let _ = queue::touch(&db, entry.id, now());
        }
    }
}

/// Tells the first entry's session when the environment is free and it's its turn, once per turn.
async fn tell_turn(inner: &Inner) {
    let turn = {
        let db = inner.state.db();
        let Ok(snapshot) = queue::snapshot(&db) else { return };
        if snapshot.staging.is_some() || snapshot.paused.is_some() {
            None
        } else {
            let now = now();
            snapshot.waiting.into_iter().find(|e| !queue::away(e, now))
        }
    };
    let Some(entry) = turn else {
        *inner.told_turn.lock().expect("lock") = None;
        return;
    };
    let Some(owner) = &entry.owner else { return };
    if *inner.told_turn.lock().expect("lock") == Some(entry.id) {
        return;
    }
    let Some(peer) = inner.peer.get() else { return };
    let text = format!(
        "Deploy queue: it's PR #{}'s turn: {} is free and it's first in line. Rebase, wait for green CI, then take {} \
         (`{} take {}`).",
        entry.pr_number, inner.config.holds, inner.config.holds, inner.config.cli, entry.pr_number
    );
    match peer.request::<_, Value>(methods::MESSAGE_SEND, &json!({"to": owner, "text": text})).await {
        Ok(_) => *inner.told_turn.lock().expect("lock") = Some(entry.id),
        Err(e) => tracing::warn!(to = %owner, error = %e.message, "telling a session it's its turn failed"),
    }
}

fn report_status(inner: &Inner) {
    let Some(peer) = inner.peer.get() else { return };
    let mut problems = inner.subscribe_problems.lock().expect("lock").clone();
    if inner.github.is_some() {
        let ok_at = inner.state.github_ok_at();
        let since = if ok_at == 0 { None } else { Some(now() - ok_at) };
        if since.is_none_or(|s| s > 600) && now() - inner.state.started_at() > 600 {
            problems.push("GitHub hasn't been read for 10 minutes: phases and CI on the page are stale".into());
        }
    }
    let problem = (!problems.is_empty()).then(|| problems.join("; "));
    peer.notify(
        methods::PLUGIN_STATUS,
        &json!({"problem": problem, "detail": {
            "githubOkAt": inner.state.github_ok_at(),
            "leasedEntries": inner.leases.lock().expect("lock").len(),
        }}),
    );
}

/// Serves the shared tool's requests on the settings' socket: one JSON line in (`{op, caller, args}`), one out
/// (`{result}` or `{error}`).
pub async fn serve_socket(state: AppState, path: &Path) -> std::io::Result<()> {
    use std::os::unix::fs::{DirBuilderExt, PermissionsExt};
    // In a folder only this user can open, so nobody reaches the socket in the moment before its own mode is set
    let dir = path.parent().filter(|d| !d.as_os_str().is_empty()).unwrap_or(Path::new("."));
    if !dir.exists() {
        std::fs::DirBuilder::new().recursive(true).mode(0o700).create(dir)?;
    }
    let mode = std::fs::metadata(dir)?.permissions().mode();
    if mode & 0o077 != 0 {
        return Err(std::io::Error::other(format!(
            "{} is open to other users (mode {:o}): give the socket a folder of its own, chmod 700",
            dir.display(),
            mode & 0o777
        )));
    }
    let _ = std::fs::remove_file(path);
    let listener = tokio::net::UnixListener::bind(path)?;
    std::fs::set_permissions(path, std::fs::Permissions::from_mode(0o600))?;
    loop {
        let (stream, _) = listener.accept().await?;
        let state = state.clone();
        tokio::spawn(async move {
            let (r, mut w) = stream.into_split();
            let mut lines = BufReader::new(r).lines();
            let Ok(Some(line)) = lines.next_line().await else { return };
            let answer = match serde_json::from_str::<Value>(&line) {
                Ok(req) => match call(
                    &state,
                    req["op"].as_str().unwrap_or(""),
                    req["caller"].as_str().unwrap_or(""),
                    req["args"].clone(),
                )
                .await
                {
                    Ok(v) => json!({"result": v}),
                    Err(e) => json!({"error": e}),
                },
                Err(e) => json!({"error": format!("not JSON: {e}")}),
            };
            let _ = w.write_all(format!("{answer}\n").as_bytes()).await;
        });
    }
}

/// What each tool may do, for whom. Only the session that joined acts for its entry; holding, putting back and
/// reordering are for anyone the access policy lets call those tools (people's agents they asked).
pub async fn call(state: &AppState, op: &str, caller: &str, mut args: Value) -> Result<Value, String> {
    if !caller.contains('@') || caller.starts_with("-@") {
        return Err("the deploy queue's tool is for agent sessions: this caller isn't one".into());
    }
    let (tab, node) = caller.rsplit_once('@').unwrap_or((caller, ""));
    let api = |status: StatusCode, v: Value| {
        if status.is_success() {
            Ok(v)
        } else {
            Err(v["error"].as_str().map(str::to_owned).unwrap_or_else(|| format!("HTTP {status}")))
        }
    };
    match op {
        "queue" => {
            let (s, v) = routes::internal(state, caller, Method::GET, "/api/queue", Value::Null).await;
            api(s, v)
        }
        "join" => {
            let o = args.as_object_mut().ok_or("join takes the PR's details")?;
            o.entry("agent").or_insert(json!(tab));
            o.entry("host").or_insert(json!(node));
            o.entry("person").or_insert(json!(node));
            let (s, v) = routes::internal(state, caller, Method::POST, "/api/entries", args).await;
            api(s, v)
        }
        "pause" | "unpause" => {
            let mut body = args.clone();
            body["actor"] = json!(caller);
            let (s, v) = routes::internal(state, caller, Method::POST, &format!("/api/{op}"), body).await;
            api(s, v)
        }
        "take" | "status" | "qa" | "release" | "leave" | "deploy" | "hold" | "resume" | "move" | "wait" => {
            // A number, or a string of one (`fleetlayer tools call … take pr=1093` sends strings)
            let pr = args["pr"]
                .as_i64()
                .or_else(|| args["pr"].as_str().and_then(|s| s.trim().trim_start_matches('#').parse().ok()))
                .ok_or("give the PR's number (pr)")?;
            let entry = queue::active_for_pr(&state.db(), pr)
                .map_err(|e| e.to_string())?
                .ok_or_else(|| format!("PR #{pr} isn't in the queue"))?;
            let owners_only = matches!(op, "take" | "status" | "qa" | "release" | "leave" | "deploy" | "wait");
            if owners_only && entry.owner.as_deref() != Some(caller) {
                return Err(match &entry.owner {
                    Some(owner) => format!("PR #{pr} joined as {owner}: only that session acts for it"),
                    None => format!("PR #{pr} joined without Fleetlayer: its own client acts for it"),
                });
            }
            if matches!(op, "hold" | "move" | "resume") {
                args["actor"] = json!(caller);
            }
            if op == "wait" {
                return wait_for_turn(state, caller, entry.id).await;
            }
            let path = format!("/api/entries/{}/{op}", entry.id);
            let (s, v) = routes::internal(state, caller, Method::POST, &path, args).await;
            api(s, v)
        }
        other => Err(format!("no tool called {other}")),
    }
}

/// Answers when it's the entry's turn, it leaves the queue, it's put on hold, or the queue is paused.
async fn wait_for_turn(state: &AppState, caller: &str, id: i64) -> Result<Value, String> {
    loop {
        let path = format!("/api/entries/{id}/watch?until=turn&timeout=50");
        let (s, v) = routes::internal(state, caller, Method::GET, &path, Value::Null).await;
        if !s.is_success() {
            return Err(v["error"].as_str().unwrap_or("watching failed").to_string());
        }
        let on_hold = v["entry"]["section"].as_str() == Some(Section::OnHold.as_str());
        if v["turn"] == true || v["done"] == true || !v["paused"].is_null() || on_hold {
            return Ok(v);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::plain;

    #[test]
    fn slack_text_becomes_plain() {
        assert_eq!(
            plain("<https://github.com/o/r/pull/7|PR #7> Fix &lt;b&gt; &amp; more took staging."),
            "PR #7 (https://github.com/o/r/pull/7) Fix <b> & more took staging."
        );
        assert_eq!(plain("no links"), "no links");
    }
}

#[cfg(test)]
mod socket_tests {
    use std::os::unix::fs::PermissionsExt;

    #[tokio::test]
    async fn the_socket_needs_a_private_folder() {
        let config = crate::config::install_example();
        let conn = rusqlite::Connection::open_in_memory().unwrap();
        let state = crate::state::AppState::new(conn, config, None, 0).unwrap();
        let dir = std::env::temp_dir().join(format!("dq-socket-test-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        std::fs::set_permissions(&dir, std::fs::Permissions::from_mode(0o755)).unwrap();
        let e = super::serve_socket(state, &dir.join("tool.sock")).await.unwrap_err();
        assert!(e.to_string().contains("open to other users"), "{e}");
        std::fs::remove_dir_all(&dir).unwrap();
    }
}
