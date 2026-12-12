use std::convert::Infallible;
use std::time::Duration;

use axum::extract::{FromRequestParts, Path, Query, Request, State};
use axum::http::request::Parts;
use axum::http::{header, Method, StatusCode};
use axum::middleware::{self, Next};
use axum::response::{Html, IntoResponse, Response};
use axum::routing::{get, post};
use axum::{Json, Router};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use tokio::time::Instant;

use crate::auth;
use crate::claims::{self, Claim, ClaimState};
use crate::config::{Auth, Writes};
use crate::page;
use crate::pause::{self, Pause};
use crate::queue::{self, Entry, Move, Outcome, QaResult, QueueError, Section};
use crate::slack::{self, escape};
use crate::state::AppState;
use crate::time::now;

/// Long-polls return after at most this long, well inside Traefik's and most proxies' timeouts.
const DEFAULT_POLL_SECS: u64 = 25;
const MAX_POLL_SECS: u64 = 50;

pub fn router(state: AppState) -> Router {
    Router::new()
        .route("/", get(index))
        .route("/fragment", get(fragment))
        .route("/up", get(up))
        .route("/up/webhook", get(up_webhook))
        .route("/api/queue", get(api_queue))
        .route("/api/changes", get(api_changes))
        .route("/api/pause", post(api_pause))
        .route("/api/unpause", post(api_unpause))
        .route("/api/entries", post(api_join))
        .route("/api/entries/{id}", get(api_entry))
        .route("/api/prs/{pr_number}", get(api_active_for_pr))
        .route("/api/entries/{id}/watch", get(api_watch))
        .route("/api/entries/{id}/take", post(api_take))
        .route("/api/entries/{id}/status", post(api_status))
        .route("/api/entries/{id}/qa", post(api_qa))
        .route("/api/entries/{id}/release", post(api_release))
        .route("/api/entries/{id}/leave", post(api_leave))
        .route("/api/entries/{id}/move", post(api_move))
        .route("/api/entries/{id}/hold", post(api_hold))
        .route("/api/entries/{id}/resume", post(api_resume))
        .route("/api/entries/{id}/deploy", post(api_start_deploy))
        .route("/api/claims", get(api_claims).post(api_claim))
        .route("/api/claims/{id}", get(api_claim_get))
        .route("/api/claims/{id}/watch", get(api_claim_watch))
        .route("/api/claims/{id}/status", post(api_claim_status))
        .route("/api/claims/{id}/apply", post(api_claim_apply))
        .route("/api/claims/{id}/applied", post(api_claim_applied))
        .route("/api/claims/{id}/release", post(api_claim_release))
        .layer(middleware::from_fn_with_state(state.clone(), guard))
        .layer(middleware::from_fn_with_state(state.clone(), authorize))
        .with_state(state)
}

/// Who made a change: a token's client, or the person a signing-in proxy named. Recorded with every change.
#[derive(Clone)]
pub(crate) struct Client(pub(crate) String);

/// The prefix of a client that's a Fleetlayer session, named by the control plane through the shared tool.
const SESSION: &str = "session ";

/// A request from the shared tool (`fleet.rs`), as the session the control plane named. It never crosses the network:
/// the caller travels as a request extension, which nothing outside the process can set.
pub async fn internal(state: &AppState, caller: &str, method: Method, path: &str, body: Value) -> (StatusCode, Value) {
    let mut request = Request::builder()
        .method(method)
        .uri(path)
        .header(header::CONTENT_TYPE, "application/json")
        .body(axum::body::Body::from(body.to_string()))
        .expect("a request");
    request.extensions_mut().insert(Client(format!("{SESSION}{caller}")));
    let response = match tower::ServiceExt::oneshot(router(state.clone()), request).await {
        Ok(r) => r,
        Err(never) => match never {},
    };
    let status = response.status();
    let bytes = axum::body::to_bytes(response.into_body(), 4 << 20).await.unwrap_or_default();
    (status, serde_json::from_slice(&bytes).unwrap_or(Value::Null))
}

/// What only an entry's owner may do to it.
const OWNERS_ONLY: &[&str] = &["take", "status", "qa", "release", "leave", "deploy"];
/// Requests whose `actor` is who did it: the authenticated client replaces whatever the body says.
const ACTOR_FROM_CLIENT: &[&str] = &["hold", "move", "resume", "pause", "unpause", "release"];

/// The rules every change follows, whichever way it came in (the tool, a token, the page):
/// - only the session that joined an entry through Fleetlayer may take, report, release or leave for it;
/// - the person or client recorded as having done something is the authenticated one, never the body's word;
/// - a change must be JSON, and a browser's request must come from the page itself (no cross-site forms).
async fn guard(State(state): State<AppState>, request: Request, next: Next) -> Response {
    if matches!(*request.method(), Method::GET | Method::HEAD) {
        return next.run(request).await;
    }
    let client = request.extensions().get::<Client>().map(|c| c.0.clone());
    let internal = client.as_deref().is_some_and(|c| c.starts_with(SESSION));
    if !internal {
        let json = request
            .headers()
            .get(header::CONTENT_TYPE)
            .and_then(|v| v.to_str().ok())
            .is_some_and(|v| v.starts_with("application/json"));
        if !json {
            return refuse(StatusCode::UNSUPPORTED_MEDIA_TYPE, "Changes are JSON: Content-Type: application/json");
        }
        if let Some(origin) = request.headers().get(header::ORIGIN).and_then(|v| v.to_str().ok()) {
            // The page's own address: server.public_url when a proxy in front rewrites Host, else the Host asked for
            let ours = match &state.config().server.public_url {
                Some(url) => url.trim_end_matches('/').to_string(),
                None => {
                    let host = request.headers().get(header::HOST).and_then(|v| v.to_str().ok()).unwrap_or("");
                    let scheme = origin.split("://").next().unwrap_or("https");
                    format!("{scheme}://{host}")
                }
            };
            if !origin.eq_ignore_ascii_case(&ours) {
                return refuse(StatusCode::FORBIDDEN, "A change from another site's page is refused");
            }
        }
    }
    let path = request.uri().path().to_string();
    let parts: Vec<&str> = path.trim_start_matches('/').split('/').collect();
    let op = match parts.as_slice() {
        ["api", "entries", id, op] => {
            if OWNERS_ONLY.contains(op) {
                let Ok(id) = id.parse::<i64>() else { return next.run(request).await };
                let owner = queue::get(&state.db(), id).ok().and_then(|e| e.owner.map(|o| (e.pr_number, o)));
                if let Some((pr, owner)) = owner {
                    if client.as_deref() != Some(format!("{SESSION}{owner}").as_str()) {
                        return refuse(
                            StatusCode::FORBIDDEN,
                            &format!("PR #{pr} joined as {owner}: only that session acts for it"),
                        );
                    }
                }
            }
            op.to_string()
        }
        ["api", "claims", id, op] => {
            // A claim is changed only by the client that made it; a signed-in person may release it for them
            let Ok(id) = id.parse::<i64>() else { return next.run(request).await };
            let maker = claims::get(&state.db(), id).ok().and_then(|c| c.client);
            if let Some(maker) = maker {
                let person_releasing = *op == "release" && client.as_deref().is_some_and(|c| c.starts_with("person "));
                if client.as_deref() != Some(maker.as_str()) && !person_releasing {
                    return refuse(
                        StatusCode::FORBIDDEN,
                        &format!("Claim {id} is {maker}'s: only it changes the claim"),
                    );
                }
            }
            op.to_string()
        }
        ["api", op] => op.to_string(),
        _ => String::new(),
    };
    // Who did it is the client that's signed in or holds the token, whatever the body says
    let Some(client) = client.filter(|_| ACTOR_FROM_CLIENT.contains(&op.as_str())) else {
        return next.run(request).await;
    };
    let actor =
        [SESSION, "person ", "token "].iter().find_map(|p| client.strip_prefix(p)).unwrap_or(&client).to_string();
    let (parts, body) = request.into_parts();
    let Ok(bytes) = axum::body::to_bytes(body, 64 << 10).await else {
        return refuse(StatusCode::PAYLOAD_TOO_LARGE, "The request is too long");
    };
    let mut value: Value = serde_json::from_slice(&bytes).unwrap_or_else(|_| json!({}));
    if let Some(o) = value.as_object_mut() {
        o.insert("actor".into(), json!(actor));
    }
    next.run(Request::from_parts(parts, axum::body::Body::from(value.to_string()))).await
}

fn refuse(status: StatusCode, message: &str) -> Response {
    (status, Json(json!({ "error": message }))).into_response()
}

/// Every request that changes the queue needs a token (or a signed-in person) when `server.auth` is `tokens`. Reads
/// don't: anyone who can reach the server can see the queue.
async fn authorize(State(state): State<AppState>, mut request: Request, next: Next) -> Response {
    // The shared tool's requests are already named by the control plane
    if request.extensions().get::<Client>().is_some() {
        return next.run(request).await;
    }
    // Reads need nothing, but one that carries a client's token is that client's (a claim's watch keeps it alive)
    if matches!(*request.method(), Method::GET | Method::HEAD) {
        if let Auth::Tokens { .. } = state.config().server.auth {
            let token = request
                .headers()
                .get(header::AUTHORIZATION)
                .and_then(|v| v.to_str().ok())
                .and_then(|v| v.strip_prefix("Bearer "))
                .map(str::to_owned);
            if let Some(token) = token {
                if let Ok(Some(name)) = auth::check(&state.db(), &token, now()) {
                    request.extensions_mut().insert(Client(format!("token {name}")));
                }
            }
        }
        return next.run(request).await;
    }
    match state.config().server.writes {
        Writes::All => {}
        Writes::People if matches!(state.config().server.auth, Auth::Tokens { user_header: Some(_) }) => {}
        Writes::People | Writes::None => {
            return refuse(
                StatusCode::FORBIDDEN,
                "This queue takes changes through Fleetlayer's deploy-queue tool, not over HTTP",
            )
        }
    }
    let Auth::Tokens { user_header } = &state.config().server.auth else {
        return next.run(request).await;
    };
    let bearer = request
        .headers()
        .get(header::AUTHORIZATION)
        .and_then(|v| v.to_str().ok())
        .and_then(|v| v.strip_prefix("Bearer "))
        .map(str::to_owned);
    // With writes: people, only the person a signing-in proxy names may change it here, never a token
    let bearer = bearer.filter(|_| state.config().server.writes == Writes::All);
    let client = match bearer {
        Some(token) => match auth::check(&state.db(), &token, now()) {
            Ok(Some(name)) => Some(format!("token {name}")),
            Ok(None) => None,
            Err(e) => return e.into_response(),
        },
        None => user_header
            .as_ref()
            .and_then(|h| request.headers().get(h.as_str()))
            .and_then(|v| v.to_str().ok())
            .map(str::trim)
            .filter(|v| !v.is_empty())
            .map(|person| format!("person {person}")),
    };
    match client {
        Some(client) => {
            request.extensions_mut().insert(Client(client));
            next.run(request).await
        }
        None => (
            StatusCode::UNAUTHORIZED,
            Json(json!({"error": "Changing the queue needs a token: Authorization: Bearer dq_... (deploy-queue token add <name>)"})),
        )
            .into_response(),
    }
}

impl IntoResponse for QueueError {
    fn into_response(self) -> Response {
        let status = match &self {
            QueueError::NotFound(_) => StatusCode::NOT_FOUND,
            QueueError::Conflict(_) => StatusCode::CONFLICT,
            QueueError::Invalid(_) => StatusCode::UNPROCESSABLE_ENTITY,
            QueueError::Db(e) => {
                tracing::error!(error = %e, "database error");
                StatusCode::INTERNAL_SERVER_ERROR
            }
        };
        (status, Json(json!({ "error": self.to_string() }))).into_response()
    }
}

type ApiResult<T> = Result<T, QueueError>;

/// The address a request came from, as Traefik saw it. Traefik drops an X-Forwarded-For sent by a client and adds its
/// own last, so a client can't forge the last address.
struct ClientIp(String);

impl<S: Sync> FromRequestParts<S> for ClientIp {
    type Rejection = Infallible;

    async fn from_request_parts(parts: &mut Parts, _state: &S) -> Result<Self, Infallible> {
        let forwarded =
            parts.headers.get_all("x-forwarded-for").iter().next_back().and_then(|value| value.to_str().ok());
        let ip = forwarded.and_then(|value| value.rsplit(',').next()).map(str::trim).filter(|ip| !ip.is_empty());
        let ip = ip.unwrap_or("unknown");
        // The authenticated client goes with the address: "100.64.0.7 (token laptop)"
        Ok(ClientIp(match parts.extensions.get::<Client>() {
            Some(Client(client)) => format!("{ip} ({client})"),
            None => ip.to_owned(),
        }))
    }
}

fn record(state: &AppState, action: &str, entry: &Entry, actor: Option<&str>, ip: &ClientIp) {
    // The request has already changed the queue, so failing to record it mustn't fail the request
    if let Err(error) = queue::record_change(&state.db(), now(), action, entry, actor, &ip.0) {
        tracing::error!(%error, pr = entry.pr_number, action, ip = %ip.0, "couldn't record a change");
    }
}

fn poll_duration(timeout: Option<u64>) -> Duration {
    Duration::from_secs(timeout.unwrap_or(DEFAULT_POLL_SECS).min(MAX_POLL_SECS))
}

async fn up(State(state): State<AppState>) -> ApiResult<&'static str> {
    state.db().query_row("SELECT 1", [], |_| Ok(()))?;
    Ok("ok")
}

/// Whether step notices reach the webhook: 200 while they do (or there's none), 503 once one was given up on, until
/// the next gets through. For a monitor: `/up` stays about the server itself.
async fn up_webhook(State(state): State<AppState>) -> Response {
    if state.config().webhook.is_none() {
        return "no webhook".into_response();
    }
    match crate::webhook::failing_since() {
        None => "ok".into_response(),
        Some(t) => (
            StatusCode::SERVICE_UNAVAILABLE,
            format!("step notices haven't reached the webhook since {}", crate::time::fmt_utc(t)),
        )
            .into_response(),
    }
}

async fn index(State(state): State<AppState>) -> ApiResult<Response> {
    let version = state.version();
    let snapshot = queue::snapshot(&state.db())?;
    let html = page::index(&snapshot, version, now(), state.config());
    Ok(([(header::CACHE_CONTROL, "no-store")], Html(html)).into_response())
}

#[derive(Deserialize)]
struct FragmentQuery {
    /// The version the page has: wait until the queue changes from it.
    after: Option<u64>,
    timeout: Option<u64>,
}

async fn fragment(State(state): State<AppState>, Query(q): Query<FragmentQuery>) -> ApiResult<Response> {
    if let Some(after) = q.after {
        let mut rx = state.subscribe();
        if *rx.borrow_and_update() == after {
            // A timeout returns the same version: the page re-renders to show which clients are still connected
            let _ = tokio::time::timeout(poll_duration(q.timeout), rx.changed()).await;
        }
    }
    let version = state.version();
    let snapshot = queue::snapshot(&state.db())?;
    let html = page::queue(&snapshot, version, now(), state.config());
    Ok(([(header::CACHE_CONTROL, "no-store")], Html(html)).into_response())
}

#[derive(Serialize)]
struct QueueResponse {
    version: u64,
    /// The commit the server's image was built from (its `GIT_SHA`), when the build said
    #[serde(skip_serializing_if = "Option::is_none")]
    commit: Option<String>,
    /// The database's schema version: `queue::LATEST_VERSION` once the server has migrated it
    schema: i64,
    warn_after_secs: i64,
    stale_after_secs: i64,
    waiting_stale_after_secs: i64,
    #[serde(flatten)]
    snapshot: queue::Snapshot,
}

async fn api_queue(State(state): State<AppState>) -> ApiResult<Json<QueueResponse>> {
    let version = state.version();
    let snapshot = queue::snapshot(&state.db())?;
    let config = state.config();
    let schema = state.db().query_row("PRAGMA user_version", [], |r| r.get(0))?;
    Ok(Json(QueueResponse {
        version,
        commit: std::env::var("DEPLOY_QUEUE_COMMIT").ok().filter(|c| !c.is_empty()),
        schema,
        warn_after_secs: config.timing.warn_after_secs,
        stale_after_secs: config.timing.stale_after_secs,
        waiting_stale_after_secs: config.timing.waiting_stale_after_secs,
        snapshot,
    }))
}

#[derive(Deserialize)]
struct ChangesQuery {
    pr: Option<i64>,
}

async fn api_changes(
    State(state): State<AppState>,
    Query(q): Query<ChangesQuery>,
) -> ApiResult<Json<Vec<queue::Change>>> {
    Ok(Json(queue::changes(&state.db(), q.pr, queue::CHANGES_LIMIT)?))
}

async fn api_entry(State(state): State<AppState>, Path(id): Path<i64>) -> ApiResult<Json<Entry>> {
    Ok(Json(queue::get(&state.db(), id)?))
}

#[derive(Deserialize)]
struct PrQuery {
    /// Fall back to the PR's latest Done entry, e.g. to see that it shipped and released staging on its own.
    #[serde(default)]
    include_done: bool,
}

async fn api_active_for_pr(
    State(state): State<AppState>,
    Path(pr_number): Path<i64>,
    Query(q): Query<PrQuery>,
) -> ApiResult<Json<Entry>> {
    let db = state.db();
    let entry =
        if q.include_done { queue::latest_for_pr(&db, pr_number)? } else { queue::active_for_pr(&db, pr_number)? };
    entry.map(Json).ok_or_else(|| QueueError::NotFound(format!("PR #{pr_number} isn't in the queue")))
}

async fn api_join(
    State(state): State<AppState>,
    ip: ClientIp,
    client: Option<axum::Extension<Client>>,
    Json(mut new): Json<queue::NewEntry>,
) -> ApiResult<Response> {
    new.owner = client.and_then(|c| c.0 .0.strip_prefix(SESSION).map(str::to_owned));
    let entry = queue::join(&mut state.db(), &new, now())?;
    tracing::info!(pr = entry.pr_number, person = %entry.person, agent = %entry.agent, ip = %ip.0, "joined");
    record(&state, "join", &entry, Some(entry.person.as_str()), &ip);
    state.changed();
    Ok((StatusCode::CREATED, Json(entry)).into_response())
}

#[derive(Deserialize)]
#[serde(rename_all = "snake_case")]
enum Until {
    /// The entry's turn: Staging is empty and it's on top of Waiting.
    Turn,
    /// The entry has left the queue. Clients keep this one open the whole time they're in the queue.
    Done,
}

#[derive(Deserialize)]
struct WatchQuery {
    until: Until,
    timeout: Option<u64>,
}

#[derive(Serialize)]
struct WatchResponse {
    entry: Entry,
    turn: bool,
    done: bool,
    /// Set while the whole queue is paused: the poll returns at once; a client may keep its place by polling again
    paused: Option<Pause>,
}

/// A long-poll that counts as the entry's client being connected. Each poll touches the entry when it starts, and
/// clients start the next one straight away, so a connected client is never more than 25 seconds old.
async fn api_watch(
    State(state): State<AppState>,
    Path(id): Path<i64>,
    Query(q): Query<WatchQuery>,
    client: Option<axum::Extension<Client>>,
) -> ApiResult<Json<WatchResponse>> {
    // An entry a session owns is kept alive by that session (its lease, or its own watch), never by someone else's
    let keeps_alive = {
        let entry = queue::get(&state.db(), id)?;
        match &entry.owner {
            None => true,
            Some(owner) => client.as_ref().is_some_and(|c| c.0 .0 == format!("{SESSION}{owner}")),
        }
    };
    let deadline = Instant::now() + poll_duration(q.timeout);
    let mut rx = state.subscribe();
    loop {
        rx.borrow_and_update();
        let (entry, turn, paused) = {
            let db = state.db();
            if keeps_alive {
                queue::touch(&db, id, now())?;
            }
            let entry = queue::get(&db, id)?;
            let paused = pause::get(&db)?;
            let turn = paused.is_none() && queue::is_turn(&db, &entry, now())?;
            (entry, turn, paused)
        };
        let done = entry.section == Section::Done;
        if done || paused.is_some() || (turn && matches!(q.until, Until::Turn)) {
            return Ok(Json(WatchResponse { entry, turn, done, paused }));
        }
        tokio::select! {
            changed = rx.changed() => {
                if changed.is_err() {
                    return Ok(Json(WatchResponse { entry, turn, done, paused }));
                }
            }
            // No touch here: a client that went away mid-poll must not look connected for another 25 seconds
            _ = tokio::time::sleep_until(deadline) => return Ok(Json(WatchResponse { entry, turn, done, paused })),
        }
    }
}

async fn api_take(State(state): State<AppState>, Path(id): Path<i64>, ip: ClientIp) -> ApiResult<Json<Entry>> {
    let entry = queue::take(&mut state.db(), id, now())?;
    tracing::info!(pr = entry.pr_number, ip = %ip.0, "took staging");
    record(&state, "take", &entry, None, &ip);
    state.changed();
    state.notify(format!(
        "{} took {} ({}'s agent {}).",
        slack::pr_link(&entry),
        state.config().holds,
        escape(&entry.person),
        escape(&entry.agent)
    ));
    Ok(Json(entry))
}

#[derive(Deserialize)]
struct StatusBody {
    status: String,
    sha: Option<String>,
}

async fn api_status(
    State(state): State<AppState>,
    Path(id): Path<i64>,
    ip: ClientIp,
    Json(body): Json<StatusBody>,
) -> ApiResult<Json<Entry>> {
    let entry = queue::set_status(&state.db(), id, &body.status, body.sha.as_deref(), now())?;
    tracing::info!(pr = entry.pr_number, ip = %ip.0, "status");
    record(&state, "status", &entry, None, &ip);
    state.changed();
    Ok(Json(entry))
}

#[derive(Deserialize)]
struct QaBody {
    result: QaResult,
    note: Option<String>,
    /// The commit that was tested
    sha: Option<String>,
}

async fn api_qa(
    State(state): State<AppState>,
    Path(id): Path<i64>,
    ip: ClientIp,
    Json(body): Json<QaBody>,
) -> ApiResult<Json<Entry>> {
    let entry = queue::record_qa(&state.db(), id, body.result, body.note.as_deref(), body.sha.as_deref(), now())?;
    tracing::info!(pr = entry.pr_number, result = body.result.as_str(), ip = %ip.0, "staging QA");
    record(&state, "qa", &entry, None, &ip);
    state.changed();
    if body.result == QaResult::Failed {
        state.notify(format!(
            "{} failed {}: {}. It keeps {} while the fix goes in.",
            slack::pr_link(&entry),
            escape(&state.config().report_step().map(|(_, s)| s.label.clone()).unwrap_or_else(|| "its report".into())),
            escape(&entry.status),
            state.config().holds
        ));
    }
    Ok(Json(entry))
}

#[derive(Deserialize)]
struct ReleaseBody {
    outcome: Outcome,
    note: Option<String>,
}

async fn api_release(
    State(state): State<AppState>,
    Path(id): Path<i64>,
    ip: ClientIp,
    Json(body): Json<ReleaseBody>,
) -> ApiResult<Json<Entry>> {
    let (entry, next) = {
        let db = state.db();
        let entry = queue::release(&db, id, body.outcome, body.note.as_deref(), now())?;
        (entry, queue::next_in_line(&db, now())?)
    };
    tracing::info!(pr = entry.pr_number, outcome = body.outcome.as_str(), ip = %ip.0, "released staging");
    record(&state, "release", &entry, None, &ip);
    state.changed();
    let what = match (body.outcome, entry.outcome_note.as_deref()) {
        (Outcome::BackedOff, Some(note)) => format!("backed off ({})", escape(note)),
        _ => "shipped".into(),
    };
    state.notify(format!(
        "{} {what} and released {}. {}",
        slack::pr_link(&entry),
        state.config().holds,
        slack::next_line(next.as_ref())
    ));
    Ok(Json(entry))
}

#[derive(Deserialize)]
struct LeaveBody {
    note: Option<String>,
}

async fn api_leave(
    State(state): State<AppState>,
    Path(id): Path<i64>,
    ip: ClientIp,
    Json(body): Json<LeaveBody>,
) -> ApiResult<Json<Entry>> {
    let entry = queue::leave(&state.db(), id, body.note.as_deref(), now())?;
    tracing::info!(pr = entry.pr_number, ip = %ip.0, "left the queue");
    record(&state, "leave", &entry, None, &ip);
    state.changed();
    Ok(Json(entry))
}

#[derive(Deserialize)]
struct MoveBody {
    /// `top`, `up`, `down`, `bottom`, or a position counted from 1.
    to: String,
    actor: String,
}

async fn api_move(
    State(state): State<AppState>,
    Path(id): Path<i64>,
    ip: ClientIp,
    Json(body): Json<MoveBody>,
) -> ApiResult<Json<Vec<Entry>>> {
    let to: Move = body.to.parse()?;
    let waiting = queue::move_entry(&mut state.db(), id, to, &body.actor)?;
    tracing::info!(id, to = %body.to, actor = %body.actor, ip = %ip.0, "moved");
    if let Some(entry) = waiting.iter().find(|entry| entry.id == id) {
        record(&state, "move", entry, Some(body.actor.as_str()), &ip);
    }
    state.changed();
    Ok(Json(waiting))
}

#[derive(Deserialize)]
struct HoldBody {
    actor: String,
    note: Option<String>,
}

async fn api_hold(
    State(state): State<AppState>,
    Path(id): Path<i64>,
    ip: ClientIp,
    Json(body): Json<HoldBody>,
) -> ApiResult<Json<Entry>> {
    let (held_staging, entry, next) = {
        let db = state.db();
        let held_staging = queue::get(&db, id)?.section == Section::Staging;
        let entry = queue::hold(&db, id, &body.actor, body.note.as_deref(), now())?;
        (held_staging, entry, queue::next_in_line(&db, now())?)
    };
    tracing::info!(pr = entry.pr_number, actor = %body.actor, held_staging, ip = %ip.0, "put on hold");
    record(&state, "hold", &entry, Some(body.actor.as_str()), &ip);
    state.changed();
    if held_staging {
        state.notify(format!(
            "{} is on hold, and {} is free. {}. {}",
            slack::pr_link(&entry),
            state.config().holds,
            escape(&entry.status),
            slack::next_line(next.as_ref())
        ));
    }
    Ok(Json(entry))
}

#[derive(Deserialize)]
struct ResumeBody {
    /// Who put it back, when it isn't the owner's agent.
    actor: Option<String>,
}

async fn api_resume(
    State(state): State<AppState>,
    Path(id): Path<i64>,
    ip: ClientIp,
    Json(body): Json<ResumeBody>,
) -> ApiResult<Json<Entry>> {
    let entry = queue::resume(&mut state.db(), id, now())?;
    let actor = body.actor.as_deref().map(str::trim).filter(|a| !a.is_empty());
    tracing::info!(pr = entry.pr_number, actor, section = entry.section.as_str(), ip = %ip.0, "resumed");
    record(&state, "resume", &entry, actor, &ip);
    state.changed();
    if entry.section == Section::Staging {
        let by = actor.map(|a| format!(" (put back by {})", escape(a))).unwrap_or_default();
        state.notify(format!("{} holds {} again{by}.", slack::pr_link(&entry), state.config().holds));
    }
    Ok(Json(entry))
}

#[derive(Deserialize)]
struct DeployBody {
    /// Environment ids from the settings: `staging`, `us`, `eu`
    #[serde(default)]
    racks: Vec<String>,
    /// Take back a deploy started by mistake: its environments no longer count as deploying (sc-12577).
    #[serde(default)]
    cancel: bool,
}

/// The holder's agent is about to show its person a deploy approval. Refused (409) while a claim's apply runs on one
/// of the racks; the CLI waits and asks again.
async fn api_start_deploy(
    State(state): State<AppState>,
    Path(id): Path<i64>,
    ip: ClientIp,
    Json(body): Json<DeployBody>,
) -> ApiResult<Json<Entry>> {
    if body.cancel {
        let entry = queue::cancel_deploy(&mut state.db(), id, now())?;
        tracing::info!(pr = entry.pr_number, ip = %ip.0, "took back a deploy's approval");
        record(&state, "deploy_cancel", &entry, None, &ip);
        state.changed();
        return Ok(Json(entry));
    }
    let entry = queue::start_deploy(&mut state.db(), id, &body.racks, now())?;
    tracing::info!(pr = entry.pr_number, racks = %entry.deploy_racks.join(","), ip = %ip.0, "approving a deploy");
    record(&state, "deploy", &entry, None, &ip);
    state.changed();
    Ok(Json(entry))
}

#[derive(Deserialize)]
struct PauseBody {
    actor: String,
    #[serde(default)]
    note: String,
}

#[derive(Serialize)]
struct PauseResponse {
    paused: Option<Pause>,
    /// Whether this request changed it: false when the queue already was paused (or running)
    changed: bool,
}

/// Pauses the whole queue, e.g. overnight. Every client's long-poll returns, and nothing expires until it runs again.
async fn api_pause(
    State(state): State<AppState>,
    ip: ClientIp,
    Json(body): Json<PauseBody>,
) -> ApiResult<Json<PauseResponse>> {
    let (paused, changed) = pause::pause(&state.db(), &body.actor, &body.note, now())?;
    if changed {
        tracing::info!(by = %paused.by, ip = %ip.0, "paused the queue");
        record_pause(&state, "pause", &paused.by, &ip);
        state.changed();
        state.notify(format!(
            "The deploy queue is {}. Nothing expires, and nobody can take staging or start a deploy until someone runs it again \
             (`{} unpause`, or the page).",
            escape(&paused.describe()),
            escape(&state.config().cli)
        ));
    }
    Ok(Json(PauseResponse { paused: Some(paused), changed }))
}

#[derive(Deserialize)]
struct UnpauseBody {
    actor: String,
}

/// Runs the queue again. Entries whose clients haven't reconnected keep their places for an hour.
async fn api_unpause(
    State(state): State<AppState>,
    ip: ClientIp,
    Json(body): Json<UnpauseBody>,
) -> ApiResult<Json<PauseResponse>> {
    let actor = body.actor.trim();
    if actor.is_empty() {
        return Err(QueueError::Invalid("actor is required: who is running the queue again".into()));
    }
    let ended = pause::unpause(&mut state.db(), now())?;
    if ended.is_some() {
        tracing::info!(by = actor, ip = %ip.0, "the queue runs again");
        record_pause(&state, "unpause", actor, &ip);
        state.changed();
        state.notify(format!(
            "The deploy queue is running again ({}). Entries whose sessions haven't reconnected keep their places for {}.",
            escape(actor),
            crate::time::human_duration(pause::resume_grace_secs())
        ));
    }
    Ok(Json(PauseResponse { paused: None, changed: ended.is_some() }))
}

fn record_pause(state: &AppState, action: &str, actor: &str, ip: &ClientIp) {
    if let Err(error) = pause::record_change(&state.db(), now(), action, actor, &ip.0) {
        tracing::error!(%error, action, ip = %ip.0, "couldn't record a change");
    }
}

fn record_claim(state: &AppState, action: &str, claim: &Claim, actor: Option<&str>, ip: &ClientIp) {
    if let Err(error) = claims::record_change(&state.db(), now(), action, claim, actor, &ip.0) {
        tracing::error!(%error, claim = claim.id, action, ip = %ip.0, "couldn't record a change");
    }
}

#[derive(Serialize)]
struct ClaimsResponse {
    held: Vec<Claim>,
    waiting: Vec<Claim>,
    done: Vec<Claim>,
}

async fn api_claims(State(state): State<AppState>) -> ApiResult<Json<ClaimsResponse>> {
    let db = state.db();
    Ok(Json(ClaimsResponse {
        held: claims::held(&db)?,
        waiting: claims::waiting(&db)?,
        done: claims::done(&db, claims::DONE_LIMIT)?,
    }))
}

async fn api_claim(
    State(state): State<AppState>,
    ip: ClientIp,
    client: Option<axum::Extension<Client>>,
    Json(mut new): Json<claims::NewClaim>,
) -> ApiResult<Response> {
    new.client = client.map(|c| c.0 .0.clone());
    let claim = claims::request(&mut state.db(), &new, now())?;
    tracing::info!(
        claim = claim.id,
        components = %claim.components_label(),
        state = claim.state.as_str(),
        agent = %claim.agent,
        ip = %ip.0,
        "claim"
    );
    record_claim(&state, "claim", &claim, Some(claim.person.as_str()), &ip);
    state.changed();
    Ok((StatusCode::CREATED, Json(claim)).into_response())
}

async fn api_claim_get(State(state): State<AppState>, Path(id): Path<i64>) -> ApiResult<Json<Claim>> {
    Ok(Json(claims::get(&state.db(), id)?))
}

#[derive(Deserialize)]
#[serde(rename_all = "snake_case")]
enum ClaimUntil {
    /// The claim holds its components.
    Held,
    /// The claim has ended. Its client keeps this one open the whole time.
    Done,
}

#[derive(Deserialize)]
struct ClaimWatchQuery {
    until: ClaimUntil,
    timeout: Option<u64>,
}

#[derive(Serialize)]
struct ClaimWatchResponse {
    claim: Claim,
    held: bool,
    done: bool,
    /// For a waiting claim: the held or earlier claims it waits for.
    waiting_for: Vec<Claim>,
}

/// A long-poll that counts as the claim's client being connected, like an entry's.
async fn api_claim_watch(
    State(state): State<AppState>,
    Path(id): Path<i64>,
    Query(q): Query<ClaimWatchQuery>,
    client: Option<axum::Extension<Client>>,
) -> ApiResult<Json<ClaimWatchResponse>> {
    // Only the client that made a claim keeps it alive
    let keeps_alive = match claims::get(&state.db(), id)?.client {
        None => true,
        Some(maker) => client.as_ref().is_some_and(|c| c.0 .0 == maker),
    };
    let deadline = Instant::now() + poll_duration(q.timeout);
    let mut rx = state.subscribe();
    loop {
        rx.borrow_and_update();
        let response = {
            let db = state.db();
            if keeps_alive {
                claims::touch(&db, id, now())?;
            }
            let claim = claims::get(&db, id)?;
            let waiting_for =
                if claim.state == ClaimState::Waiting { claims::blockers(&db, &claim)? } else { Vec::new() };
            ClaimWatchResponse {
                held: claim.state == ClaimState::Held,
                done: claim.state == ClaimState::Done,
                claim,
                waiting_for,
            }
        };
        if response.done || (response.held && matches!(q.until, ClaimUntil::Held)) {
            return Ok(Json(response));
        }
        tokio::select! {
            changed = rx.changed() => {
                if changed.is_err() {
                    return Ok(Json(response));
                }
            }
            _ = tokio::time::sleep_until(deadline) => return Ok(Json(response)),
        }
    }
}

#[derive(Deserialize)]
struct ClaimStatusBody {
    status: String,
}

async fn api_claim_status(
    State(state): State<AppState>,
    Path(id): Path<i64>,
    ip: ClientIp,
    Json(body): Json<ClaimStatusBody>,
) -> ApiResult<Json<Claim>> {
    let claim = claims::set_status(&state.db(), id, &body.status, now())?;
    record_claim(&state, "status", &claim, None, &ip);
    state.changed();
    Ok(Json(claim))
}

#[derive(Deserialize)]
struct ApplyBody {
    component: String,
}

async fn api_claim_apply(
    State(state): State<AppState>,
    Path(id): Path<i64>,
    ip: ClientIp,
    Json(body): Json<ApplyBody>,
) -> ApiResult<Json<Claim>> {
    let claim = claims::start_apply(&mut state.db(), id, &body.component, now())?;
    let component = claim.applying.clone().unwrap_or_default();
    tracing::info!(claim = claim.id, %component, ip = %ip.0, "apply started");
    record_claim(&state, "apply", &claim, None, &ip);
    state.changed();
    state.notify(format!(
        "{}: {} is applying `{}` ({}).",
        escape(&state.config().claims.label),
        escape(&claim.owner()),
        escape(&component),
        escape(&claim.purpose)
    ));
    Ok(Json(claim))
}

#[derive(Deserialize)]
struct AppliedBody {
    #[serde(default)]
    failed: bool,
}

async fn api_claim_applied(
    State(state): State<AppState>,
    Path(id): Path<i64>,
    ip: ClientIp,
    Json(body): Json<AppliedBody>,
) -> ApiResult<Json<Claim>> {
    let now = now();
    let during = claims::finish_apply(&state.db(), id, now)?;
    let component = during.applying.clone().unwrap_or_default();
    let took = crate::time::human_duration(now - during.applying_at.unwrap_or(now));
    tracing::info!(claim = id, %component, failed = body.failed, ip = %ip.0, "apply ended");
    let claim = claims::get(&state.db(), id)?;
    record_claim(&state, if body.failed { "apply_failed" } else { "applied" }, &claim, None, &ip);
    state.changed();
    let (owner, component) = (escape(&claim.owner()), escape(&component));
    let label = escape(&state.config().claims.label);
    state.notify(if body.failed {
        format!("{label}: {owner}'s apply of `{component}` failed after {took}.")
    } else {
        format!("{label}: {owner} finished applying `{component}` in {took}.")
    });
    Ok(Json(claim))
}

#[derive(Deserialize)]
struct ClaimReleaseBody {
    /// Who released it, when it isn't the owner's session.
    actor: Option<String>,
}

async fn api_claim_release(
    State(state): State<AppState>,
    Path(id): Path<i64>,
    ip: ClientIp,
    Json(body): Json<ClaimReleaseBody>,
) -> ApiResult<Json<Claim>> {
    let actor = body.actor.as_deref().map(str::trim).filter(|a| !a.is_empty());
    let (claim, granted) = claims::release(&mut state.db(), id, actor, now())?;
    tracing::info!(claim = claim.id, actor, granted = granted.len(), ip = %ip.0, "claim released");
    record_claim(&state, "release", &claim, actor, &ip);
    state.changed();
    Ok(Json(claim))
}
