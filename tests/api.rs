use std::time::Duration;

use axum::body::Body;
use axum::http::{Method, Request, StatusCode};
use deploy_queue::config::{install_example, Auth, Config};
use deploy_queue::github::PrEnd;
use deploy_queue::pipeline::PrState;
use deploy_queue::queue::Event;
use deploy_queue::routes::router;
use deploy_queue::state::AppState;
use deploy_queue::time::now;
use http_body_util::BodyExt;
use rusqlite::Connection;
use serde_json::{json, Value};
use tower::ServiceExt;

/// The example settings, open to anyone (the token checks have their own tests).
fn settings() -> std::sync::Arc<Config> {
    let mut config = (*install_example()).clone();
    config.server.auth = Auth::Open;
    std::sync::Arc::new(config)
}

fn app() -> AppState {
    AppState::new(Connection::open_in_memory().unwrap(), settings(), None, now()).unwrap()
}

async fn call(state: &AppState, method: Method, uri: &str, body: Option<Value>) -> (StatusCode, Value) {
    call_from(state, method, uri, body, None).await
}

async fn call_from(
    state: &AppState,
    method: Method,
    uri: &str,
    body: Option<Value>,
    forwarded_for: Option<&str>,
) -> (StatusCode, Value) {
    let mut request = Request::builder().method(method.clone()).uri(uri);
    if let Some(forwarded_for) = forwarded_for {
        request = request.header("x-forwarded-for", forwarded_for);
    }
    let body = match body {
        Some(body) => {
            request = request.header("content-type", "application/json");
            Body::from(body.to_string())
        }
        // Clients send changes as JSON, even an empty one
        None if method == Method::POST => {
            request = request.header("content-type", "application/json");
            Body::from("{}")
        }
        None => Body::empty(),
    };
    let response = router(state.clone()).oneshot(request.body(body).unwrap()).await.unwrap();
    let status = response.status();
    let bytes = response.into_body().collect().await.unwrap().to_bytes();
    let json = serde_json::from_slice(&bytes).unwrap_or_else(|_| Value::String(String::from_utf8_lossy(&bytes).into()));
    (status, json)
}

async fn join(state: &AppState, pr: i64) -> i64 {
    let (status, entry) = call(
        state,
        Method::POST,
        "/api/entries",
        Some(json!({
            "pr_number": pr,
            "pr_url": format!("https://github.com/example-org/web-app/pull/{pr}"),
            "pr_title": format!("Branch {pr}"),
            "branch": format!("alex/branch-{pr}"),
            "sha": "0123456789abcdef",
            "summary": "What it does",
            "person": "Alex",
            "agent": format!("web-{pr} [abc123]"),
            "host": "laptop",
            "resume": "cd ~/code/web-app && claude --resume 1234"
        })),
    )
    .await;
    assert_eq!(status, StatusCode::CREATED, "{entry}");
    entry["id"].as_i64().unwrap()
}

async fn post(state: &AppState, uri: &str, body: Value) -> (StatusCode, Value) {
    call(state, Method::POST, uri, Some(body)).await
}

async fn queue(state: &AppState) -> Value {
    call(state, Method::GET, "/api/queue", None).await.1
}

fn prs(entries: &Value) -> Vec<i64> {
    entries.as_array().unwrap().iter().map(|e| e["pr_number"].as_i64().unwrap()).collect()
}

#[tokio::test]
async fn only_the_top_entry_takes_an_empty_staging() {
    let state = app();
    let first = join(&state, 1).await;
    let second = join(&state, 2).await;

    let (status, body) = post(&state, &format!("/api/entries/{second}/take"), json!({})).await;
    assert_eq!(status, StatusCode::CONFLICT);
    assert_eq!(body["error"], "PR #1 is ahead of PR #2 in Waiting");

    let (status, body) = post(&state, &format!("/api/entries/{first}/take"), json!({})).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["section"], "staging");

    let (status, body) = post(&state, &format!("/api/entries/{second}/take"), json!({})).await;
    assert_eq!(status, StatusCode::CONFLICT);
    assert_eq!(body["error"], "PR #1 holds staging");

    let q = queue(&state).await;
    assert_eq!(q["staging"]["pr_number"], 1);
    assert_eq!(prs(&q["waiting"]), vec![2]);
}

#[tokio::test]
async fn the_front_of_the_queue_is_the_holder_and_the_next_in_line() {
    let state = app();
    assert_eq!(state.front_prs().unwrap(), Vec::<i64>::new());
    let first = join(&state, 101).await;
    join(&state, 102).await;
    join(&state, 103).await;
    // Nobody holds the environment: only the first one waiting is read at every poll
    assert_eq!(state.front_prs().unwrap(), vec![101]);
    let (status, _) = post(&state, &format!("/api/entries/{first}/take"), json!({})).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(state.front_prs().unwrap(), vec![101, 102]);
}

#[tokio::test]
async fn a_pr_joins_once() {
    let state = app();
    join(&state, 1).await;
    let (status, body) = post(
        &state,
        "/api/entries",
        json!({"pr_number": 1, "pr_url": "https://github.com/example-org/web-app/pull/1", "pr_title": "t",
               "branch": "b", "sha": "abcdef1", "summary": "x", "person": "Sam", "agent": "a", "host": "h"}),
    )
    .await;
    assert_eq!(status, StatusCode::CONFLICT);
    assert_eq!(body["error"], "PR #1 is already in waiting (entry 1)");
}

#[tokio::test]
async fn a_pr_that_joins_again_replaces_its_done_entry() {
    let state = app();
    let first = join(&state, 1).await;
    join(&state, 2).await;
    let (status, body) = post(&state, &format!("/api/entries/{first}/leave"), json!({})).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(prs(&queue(&state).await["done"]), vec![1]);

    let again = join(&state, 1).await;
    let q = queue(&state).await;
    assert_eq!(prs(&q["waiting"]), vec![2, 1]);
    assert_eq!(q["waiting"][1]["id"], again);
    assert_eq!(prs(&q["done"]), Vec::<i64>::new());
    let (status, _) = call(&state, Method::GET, &format!("/api/entries/{first}"), None).await;
    assert_eq!(status, StatusCode::NOT_FOUND);
}

#[tokio::test]
async fn join_requires_the_entry_details() {
    let state = app();
    let (status, body) = post(
        &state,
        "/api/entries",
        json!({"pr_number": 1, "pr_url": "u", "pr_title": "t", "branch": "b", "sha": "s", "summary": " ",
               "person": "Sam", "agent": "a", "host": "h"}),
    )
    .await;
    assert_eq!(status, StatusCode::UNPROCESSABLE_ENTITY);
    assert_eq!(body["error"], "summary is required");
}

#[tokio::test]
async fn release_hands_staging_to_the_next_entry() {
    let state = app();
    let first = join(&state, 1).await;
    let second = join(&state, 2).await;
    post(&state, &format!("/api/entries/{first}/take"), json!({})).await;

    let (status, body) = post(&state, &format!("/api/entries/{first}/leave"), json!({})).await;
    assert_eq!(status, StatusCode::CONFLICT);
    assert_eq!(body["error"], "PR #1 holds staging: release it instead");

    let (status, body) = post(&state, &format!("/api/entries/{first}/release"), json!({"outcome": "backed_off"})).await;
    assert_eq!(status, StatusCode::UNPROCESSABLE_ENTITY);
    assert_eq!(body["error"], "say why the branch backed off (note)");

    let (status, body) = post(&state, &format!("/api/entries/{first}/release"), json!({"outcome": "shipped"})).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["outcome"], "shipped");

    let (status, body) = post(&state, &format!("/api/entries/{second}/take"), json!({})).await;
    assert_eq!(status, StatusCode::OK, "{body}");

    let q = queue(&state).await;
    assert_eq!(prs(&q["done"]), vec![1]);
}

#[tokio::test]
async fn wait_returns_when_it_is_your_turn() {
    let state = app();
    let first = join(&state, 1).await;
    let second = join(&state, 2).await;

    let (_, body) = call(&state, Method::GET, &format!("/api/entries/{first}/watch?until=turn&timeout=5"), None).await;
    assert_eq!(body["turn"], true);
    post(&state, &format!("/api/entries/{first}/take"), json!({})).await;

    let waiter = {
        let state = state.clone();
        tokio::spawn(async move {
            call(&state, Method::GET, &format!("/api/entries/{second}/watch?until=turn&timeout=10"), None).await
        })
    };
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert!(!waiter.is_finished(), "returned before staging was free");

    post(&state, &format!("/api/entries/{first}/release"), json!({"outcome": "shipped"})).await;
    let (status, body) = tokio::time::timeout(Duration::from_secs(2), waiter).await.unwrap().unwrap();
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body["turn"], true);
    assert_eq!(body["done"], false);
}

#[tokio::test]
async fn wait_times_out_without_a_turn() {
    let state = app();
    join(&state, 1).await;
    let second = join(&state, 2).await;
    let (status, body) =
        call(&state, Method::GET, &format!("/api/entries/{second}/watch?until=turn&timeout=1"), None).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body["turn"], false);
    assert_eq!(body["done"], false);
}

#[tokio::test]
async fn keepalive_returns_when_the_entry_leaves() {
    let state = app();
    let first = join(&state, 1).await;
    let keepalive = {
        let state = state.clone();
        tokio::spawn(async move {
            call(&state, Method::GET, &format!("/api/entries/{first}/watch?until=done&timeout=10"), None).await
        })
    };
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert!(!keepalive.is_finished(), "returned while the entry was waiting");

    post(&state, &format!("/api/entries/{first}/leave"), json!({"note": "CI failed"})).await;
    let (_, body) = tokio::time::timeout(Duration::from_secs(2), keepalive).await.unwrap().unwrap();
    assert_eq!(body["done"], true);
    assert_eq!(body["entry"]["outcome"], "left");
    assert_eq!(body["entry"]["outcome_note"], "CI failed");
}

#[tokio::test]
async fn the_page_shows_a_missing_client_only_after_two_minutes() {
    let state = app();
    let id = join(&state, 1).await;
    let client_seen = |secs_ago: i64| {
        let db = state.db();
        deploy_queue::queue::touch(&db, id, now() - secs_ago).unwrap();
    };

    // A connected client's last poll can look nearly 50 seconds old between the page's refreshes
    client_seen(50);
    let (_, html) = call(&state, Method::GET, "/fragment", None).await;
    let html = html.as_str().unwrap();
    assert!(html.contains(r#"data-warn="120" data-stale="300""#), "{html}");
    assert!(html.contains(">Connected<"), "{html}");

    client_seen(130);
    let (_, html) = call(&state, Method::GET, "/fragment", None).await;
    assert!(html.as_str().unwrap().contains(">No client for 2 min; it keeps its place for 12 h"), "{html}");

    let q = queue(&state).await;
    assert_eq!((q["warn_after_secs"].as_i64(), q["stale_after_secs"].as_i64()), (Some(120), Some(300)));
}

#[tokio::test]
async fn entries_without_a_client_for_five_minutes_expire() {
    let state = app();
    let first = join(&state, 1).await;
    let second = join(&state, 2).await;
    post(&state, &format!("/api/entries/{first}/take"), json!({})).await;

    assert!(state.reap(now() + 299).unwrap().is_empty());

    // The second entry's client is still connected
    {
        let db = state.db();
        deploy_queue::queue::touch(&db, second, now() + 250).unwrap();
    }
    let expired = state.reap(now() + 301).unwrap();
    assert_eq!(expired.iter().map(|e| e.pr_number).collect::<Vec<_>>(), vec![1]);
    assert_eq!(expired[0].outcome_note.as_deref(), Some("No client connected for 5 min"));

    let q = queue(&state).await;
    assert!(q["staging"].is_null());
    assert_eq!(prs(&q["waiting"]), vec![2]);
    assert_eq!(q["done"][0]["outcome"], "expired");
}

#[tokio::test]
async fn a_waiting_entry_without_a_client_keeps_its_place_and_is_passed_over() {
    let state = app();
    let first = join(&state, 1).await;
    let second = join(&state, 2).await;
    let later = now() + 3600;
    {
        let db = state.db();
        deploy_queue::queue::touch(&db, second, later).unwrap();
    }

    // The first entry's laptop slept for an hour: nothing expires, and the turn is the second entry's
    assert!(state.reap(later).unwrap().is_empty());
    assert_eq!(prs(&queue(&state).await["waiting"]), vec![1, 2]);
    {
        let db = state.db();
        let next = deploy_queue::queue::next_in_line(&db, later).unwrap();
        assert_eq!(next.map(|e| e.pr_number), Some(2));
        let entry = deploy_queue::queue::get(&db, second).unwrap();
        assert!(deploy_queue::queue::is_turn(&db, &entry, later).unwrap());
    }
    let (_, html) = call(&state, Method::GET, "/fragment", None).await;
    assert!(html.as_str().unwrap().contains("it keeps its place for 12 h"), "{html}");

    // Its client is back: it's first again
    {
        let db = state.db();
        deploy_queue::queue::touch(&db, first, later).unwrap();
        let next = deploy_queue::queue::next_in_line(&db, later).unwrap();
        assert_eq!(next.map(|e| e.pr_number), Some(1));
    }

    // Gone for longer than waiting_stale_after, it expires
    let expired = state.reap(later + 12 * 3600 + 1).unwrap();
    assert_eq!(expired.iter().map(|e| e.pr_number).collect::<Vec<_>>(), vec![1, 2]);
    assert_eq!(expired[0].outcome_note.as_deref(), Some("No client connected for 12 h 0 min"));
}

#[tokio::test]
async fn a_holder_whose_qa_passed_keeps_staging_without_a_client() {
    let state = app();
    let first = join(&state, 1).await;
    join(&state, 2).await;
    post(&state, &format!("/api/entries/{first}/take"), json!({})).await;
    assert_eq!(queue(&state).await["staging"]["expires"], true);
    post(&state, &format!("/api/entries/{first}/qa"), json!({"result": "passed"})).await;
    let q = queue(&state).await;
    assert_eq!((q["staging"]["expires"].as_bool(), q["waiting"][0]["expires"].as_bool()), (Some(false), Some(true)));

    // Only the waiting entry expires, once it has been gone for waiting_stale_after
    assert!(state.reap(now() + 1000).unwrap().is_empty());
    let expired = state.reap(now() + 50_000).unwrap();
    assert_eq!(expired.iter().map(|e| e.pr_number).collect::<Vec<_>>(), vec![2]);
    assert_eq!(queue(&state).await["staging"]["pr_number"], 1);
    {
        let db = state.db();
        deploy_queue::queue::touch(&db, first, now() - 130).unwrap();
    }
    let (_, html) = call(&state, Method::GET, "/fragment", None).await;
    let html = html.as_str().unwrap();
    assert!(
        html.contains(
            r#"data-keeps="Staging QA passed, so it keeps staging">No client for 2 min; Staging QA passed, so it keeps staging<"#
        ),
        "{html}"
    );

    // A push clears the QA result, so it expires again
    assert_eq!(sync(&state, first, pr_state("b2", &STAGING_LIVE)), vec!["staging_qa"]);
    let expired = state.reap(now() + 1000).unwrap();
    assert_eq!(expired.iter().map(|e| e.pr_number).collect::<Vec<_>>(), vec![1]);
}

#[tokio::test]
async fn an_expired_entry_whose_pr_merges_shipped_or_left() {
    let state = app();
    let held = join(&state, 1).await;
    let waited = join(&state, 2).await;
    let open = join(&state, 3).await;
    let closed = join(&state, 4).await;
    post(&state, &format!("/api/entries/{held}/take"), json!({})).await;
    let t = now();
    {
        let db = state.db();
        for id in [waited, open, closed] {
            deploy_queue::queue::touch(&db, id, t - 50_000).unwrap();
        }
    }
    assert_eq!(state.reap(t + 301).unwrap().len(), 4);
    assert_eq!(state.expired_prs().unwrap(), vec![(held, 1), (waited, 2), (open, 3), (closed, 4)]);

    let changed = state.apply_expired(
        &[
            (held, PrEnd::Merged { at: Some(t + 600) }),
            (waited, PrEnd::Merged { at: None }),
            (open, PrEnd::Open),
            (closed, PrEnd::Closed),
        ],
        t + 700,
    );
    assert_eq!(changed.iter().map(|e| e.pr_number).collect::<Vec<_>>(), vec![1, 2]);
    let body = entry(&state, held).await;
    assert_eq!(
        (
            body["outcome"].as_str(),
            body["outcome_note"].as_str(),
            body["status"].as_str(),
            body["finished_at"].as_i64()
        ),
        (Some("shipped"), Some("CI merged it after its client went away"), Some("Shipped"), Some(t + 600))
    );
    let body = entry(&state, waited).await;
    assert_eq!(
        (body["outcome"].as_str(), body["outcome_note"].as_str(), body["finished_at"].as_i64()),
        (Some("left"), Some("The PR was merged after its client went away"), Some(t + 700))
    );
    assert_eq!(entry(&state, open).await["outcome"], "expired");
    assert_eq!(entry(&state, closed).await["outcome"], "expired");

    // The closed PR isn't checked again
    assert_eq!(state.expired_prs().unwrap(), vec![(open, 3)]);
    // Joining again replaces the expired entry
    join(&state, 3).await;
    assert!(state.expired_prs().unwrap().is_empty());
    assert!(state.apply_expired(&[(open, PrEnd::Merged { at: None })], t).is_empty());
}

#[tokio::test]
async fn anyone_can_reorder_waiting() {
    let state = app();
    join(&state, 1).await;
    join(&state, 2).await;
    let third = join(&state, 3).await;

    let (status, body) = post(&state, &format!("/api/entries/{third}/move"), json!({"to": "top"})).await;
    assert_eq!(status, StatusCode::UNPROCESSABLE_ENTITY, "{body}");

    let (status, body) =
        post(&state, &format!("/api/entries/{third}/move"), json!({"to": "top", "actor": "Sam"})).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(prs(&body), vec![3, 1, 2]);

    let (_, body) = post(&state, &format!("/api/entries/{third}/move"), json!({"to": "down", "actor": "Sam"})).await;
    assert_eq!(prs(&body), vec![1, 3, 2]);

    let (_, body) = post(&state, &format!("/api/entries/{third}/move"), json!({"to": "3", "actor": "Alex"})).await;
    assert_eq!(prs(&body), vec![1, 2, 3]);

    let (status, body) = post(&state, &format!("/api/entries/{third}/move"), json!({"to": "0", "actor": "Alex"})).await;
    assert_eq!(status, StatusCode::UNPROCESSABLE_ENTITY);
    assert_eq!(body["error"], "move to top, up, down, bottom or a position from 1, not \"0\"");
}

#[tokio::test]
async fn hold_frees_staging_and_put_back_returns_it_when_nobody_took_staging() {
    let state = app();
    let first = join(&state, 1).await;
    // Putting it back is an undo: it goes ahead of the entry whose turn it became
    join(&state, 2).await;
    post(&state, &format!("/api/entries/{first}/take"), json!({})).await;
    sync(&state, first, pr_state("a1", &STAGING_LIVE));
    post(&state, &format!("/api/entries/{first}/qa"), json!({"result": "passed"})).await;

    let (status, body) =
        post(&state, &format!("/api/entries/{first}/hold"), json!({"actor": " ", "note": "Sam is away"})).await;
    assert_eq!(status, StatusCode::UNPROCESSABLE_ENTITY);
    assert_eq!(body["error"], "actor is required: who is doing this");
    let (status, body) =
        post(&state, &format!("/api/entries/{first}/hold"), json!({"actor": "Alex", "note": "Sam is away"})).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!((&body["section"], &body["phase_label"]), (&json!("on_hold"), &json!("On hold")));
    assert_eq!((&body["held_from"], &body["held_phase"]), (&json!("staging"), &json!("awaiting_production_approval")));
    assert_eq!(body["status"], "Put on hold by Alex: Sam is away");
    let q = queue(&state).await;
    assert!(q["staging"].is_null());
    assert_eq!(prs(&q["on_hold"]), vec![1]);
    let (status, body) = post(&state, &format!("/api/entries/{first}/hold"), json!({"actor": "Alex"})).await;
    assert_eq!((status, &body["error"]), (StatusCode::CONFLICT, &json!("PR #1 is already on hold")));

    // Put back before anyone took staging: it holds staging again, where its deploy was
    let (status, body) = post(&state, &format!("/api/entries/{first}/resume"), json!({"actor": "Alex"})).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!((&body["section"], &body["phase"]), (&json!("staging"), &json!("awaiting_production_approval")));
    assert_eq!((&body["qa_result"], &body["status"], &body["held_from"]), (&json!("passed"), &json!(""), &json!(null)));
    let (status, body) = post(&state, &format!("/api/entries/{first}/resume"), json!({})).await;
    assert_eq!((status, &body["error"]), (StatusCode::CONFLICT, &json!("PR #1 isn't on hold")));
}

#[tokio::test]
async fn an_entry_on_hold_goes_to_the_top_of_waiting_once_another_branch_took_staging() {
    let state = app();
    let first = join(&state, 1).await;
    let second = join(&state, 2).await;
    post(&state, &format!("/api/entries/{first}/take"), json!({})).await;
    sync(&state, first, pr_state("a1", &STAGING_LIVE));
    post(&state, &format!("/api/entries/{first}/qa"), json!({"result": "passed"})).await;
    post(&state, &format!("/api/entries/{first}/hold"), json!({"actor": "Alex", "note": "Sam is away"})).await;

    // The next entry's turn starts, and the entry on hold can't act as the holder
    let (_, body) = call(&state, Method::GET, &format!("/api/entries/{second}/watch?until=turn&timeout=1"), None).await;
    assert_eq!(body["turn"], true);
    assert_eq!(post(&state, &format!("/api/entries/{second}/take"), json!({})).await.0, StatusCode::OK);
    let (status, body) = post(&state, &format!("/api/entries/{first}/qa"), json!({"result": "passed"})).await;
    assert_eq!(status, StatusCode::CONFLICT);
    assert_eq!(
        body["error"],
        "PR #1 doesn't hold staging: it's on hold (Put on hold by Alex: Sam is away). When the branch is ready, \
         resume it and wait for its turn"
    );
    let (_, body) = post(&state, &format!("/api/entries/{first}/take"), json!({})).await;
    assert_eq!(body["error"], "PR #1 is on hold: resume it first");

    // An entry on hold needs no client
    let expired = state.reap(now() + 1000).unwrap();
    assert_eq!(expired.iter().map(|e| e.pr_number).collect::<Vec<_>>(), vec![2]);

    // Staging is free again, but another branch deployed there: QA starts over from the top of Waiting
    join(&state, 3).await;
    let fourth = join(&state, 4).await;
    let (status, body) = post(&state, &format!("/api/entries/{first}/resume"), json!({})).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!((&body["section"], &body["phase"], &body["status"]), (&json!("waiting"), &json!("waiting"), &json!("")));
    assert!(body["qa_result"].is_null());
    let q = queue(&state).await;
    assert_eq!(prs(&q["waiting"]), vec![1, 3, 4]);
    assert_eq!(q["on_hold"], json!([]));

    // From Waiting too, and an entry on hold can leave
    post(&state, &format!("/api/entries/{fourth}/hold"), json!({"actor": "Sam"})).await;
    assert_eq!(prs(&queue(&state).await["waiting"]), vec![1, 3]);
    let (status, body) = post(&state, &format!("/api/entries/{fourth}/leave"), json!({"note": "not ready"})).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["outcome"], "left");
}

#[tokio::test]
async fn an_entry_on_hold_leaves_when_its_pr_merges() {
    let state = app();
    let first = join(&state, 1).await;
    post(&state, &format!("/api/entries/{first}/hold"), json!({"actor": "Alex"})).await;
    assert_eq!(state.active_prs().unwrap(), vec![(first, 1)]);
    let merged = PrState { merged: true, ..pr_state("a1", &[]) };
    assert_eq!(sync(&state, first, merged), vec!["left from on_hold"]);
    assert_eq!(entry(&state, first).await["outcome_note"], "The PR was merged");
}

#[tokio::test]
async fn the_page_shows_entries_on_hold() {
    let state = app();
    let first = join(&state, 1).await;
    let (_, html) = call(&state, Method::GET, "/fragment", None).await;
    assert!(!html.as_str().unwrap().contains("On hold"));
    post(&state, &format!("/api/entries/{first}/hold"), json!({"actor": "Alex", "note": "away"})).await;
    let (_, html) = call(&state, Method::GET, "/fragment", None).await;
    let html = html.as_str().unwrap();
    assert!(html.contains(r#"<h2>On hold <span class="count">1</span></h2>"#), "{html}");
    assert!(html.contains("Put on hold by Alex: away"), "{html}");
    // No client row: it needs none. Put back is its only action
    assert!(!html.contains("<dt>Client</dt>"), "{html}");
    assert!(html.contains(r#"data-action="resume""#) && !html.contains(r#"data-action="hold""#), "{html}");
}

#[tokio::test]
async fn status_updates_keep_the_sha_current() {
    let state = app();
    let first = join(&state, 1).await;
    let (_, body) =
        post(&state, &format!("/api/entries/{first}/status"), json!({"status": "rebasing", "sha": "fedcba987654"}))
            .await;
    assert_eq!(body["status"], "rebasing");
    assert_eq!(body["sha"], "fedcba987654");

    let (_, body) = post(&state, &format!("/api/entries/{first}/status"), json!({"status": "CI"})).await;
    assert_eq!(body["sha"], "fedcba987654");
}

#[tokio::test]
async fn finds_the_active_entry_for_a_pr() {
    let state = app();
    let first = join(&state, 1).await;
    let (status, body) = call(&state, Method::GET, "/api/prs/1", None).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body["id"], first);

    post(&state, &format!("/api/entries/{first}/leave"), json!({})).await;
    let (status, body) = call(&state, Method::GET, "/api/prs/1", None).await;
    assert_eq!(status, StatusCode::NOT_FOUND);
    assert_eq!(body["error"], "PR #1 isn't in the queue");
}

#[tokio::test]
async fn the_page_escapes_entry_text() {
    let state = app();
    post(
        &state,
        "/api/entries",
        json!({"pr_number": 5, "pr_url": "https://github.com/example-org/web-app/pull/5",
               "pr_title": "<script>alert(1)</script>", "branch": "b", "sha": "abcdef1", "summary": "x",
               "person": "Sam", "agent": "a", "host": "h"}),
    )
    .await;
    let (status, body) = call(&state, Method::GET, "/", None).await;
    assert_eq!(status, StatusCode::OK);
    let html = body.as_str().unwrap();
    assert!(html.contains("&lt;script&gt;alert(1)&lt;/script&gt;"));
    assert!(!html.contains("<script>alert(1)"));
}

fn pr_state(sha: &str, jobs: &[(&str, &str)]) -> PrState {
    PrState {
        head_sha: sha.into(),
        base: "main".into(),
        ci_state: "success".into(),
        jobs: jobs.iter().map(|(job, state)| (job.to_string(), state.to_string())).collect(),
        ..Default::default()
    }
}

const STAGING_LIVE: [(&str, &str); 3] =
    [("build_release_staging", "success"), ("migrate_staging", "success"), ("promote_staging", "success")];

fn with(
    base: &[(&'static str, &'static str)],
    more: &[(&'static str, &'static str)],
) -> Vec<(&'static str, &'static str)> {
    base.iter().chain(more).copied().collect()
}

async fn entry(state: &AppState, id: i64) -> Value {
    call(state, Method::GET, &format!("/api/entries/{id}"), None).await.1
}

/// Applies GitHub's view of one entry's PR and returns the phase events.
fn sync(state: &AppState, id: i64, pr: PrState) -> Vec<String> {
    state
        .apply_github(&[(id, pr)], now())
        .unwrap()
        .into_iter()
        .map(|event| match event {
            Event::Phase(entry) => entry.phase.as_str().to_string(),
            Event::Finished(section, entry) => {
                format!("{} from {}", entry.outcome.unwrap().as_str(), section.as_str())
            }
        })
        .collect()
}

#[tokio::test]
async fn the_holder_follows_its_deploy_on_github() {
    let state = app();
    let first = join(&state, 1).await;
    let second = join(&state, 2).await;
    let (_, body) = post(&state, &format!("/api/entries/{first}/take"), json!({})).await;
    assert_eq!(body["phase"], "awaiting_staging_approval");
    assert_eq!(body["phase_label"], "Waiting for staging approval");

    // The approval jobs are patched green before anyone approves
    let approvals = [("request_approval_staging", "success"), ("approve_deploy_staging", "success")];
    assert!(sync(&state, first, pr_state("a1", &approvals)).is_empty());
    assert_eq!(entry(&state, first).await["sha"], "a1");

    let deploying = [("build_release_staging", "pending")];
    assert_eq!(sync(&state, first, pr_state("a1", &deploying)), vec!["deploying_staging"]);
    assert_eq!(sync(&state, first, pr_state("a1", &STAGING_LIVE)), vec!["staging_qa"]);
    assert!(sync(&state, first, pr_state("a1", &STAGING_LIVE)).is_empty());

    // QA fails: the branch keeps staging while the fix goes in
    let (status, body) = post(&state, &format!("/api/entries/{first}/qa"), json!({"result": "failed"})).await;
    assert_eq!(status, StatusCode::UNPROCESSABLE_ENTITY);
    assert_eq!(body["error"], "say what failed (note)");
    let (_, body) =
        post(&state, &format!("/api/entries/{first}/qa"), json!({"result": "failed", "note": "editor won't load"}))
            .await;
    assert_eq!(body["phase"], "report_failed");
    assert_eq!(body["status"], "editor won't load");
    assert!(sync(&state, first, pr_state("a1", &STAGING_LIVE)).is_empty());

    // The fix is pushed: QA failed until it deploys, then the result is cleared
    let mut fix = pr_state("b2", &[("rspec", "pending")]);
    fix.ci_state = "pending".into();
    assert!(sync(&state, first, fix).is_empty());
    let body = entry(&state, first).await;
    assert_eq!(
        (body["phase"].as_str(), body["sha"].as_str(), body["ci_state"].as_str()),
        (Some("report_failed"), Some("b2"), Some("pending"))
    );
    assert_eq!(sync(&state, first, pr_state("b2", &deploying)), vec!["deploying_staging"]);
    assert!(entry(&state, first).await["qa_result"].is_null());
    assert_eq!(sync(&state, first, pr_state("b2", &STAGING_LIVE)), vec!["staging_qa"]);

    let (_, body) = post(&state, &format!("/api/entries/{first}/qa"), json!({"result": "passed", "sha": "b2"})).await;
    assert_eq!(body["phase"], "awaiting_production_approval");
    assert_eq!(body["status"], "");
    assert!(sync(&state, first, pr_state("b2", &STAGING_LIVE)).is_empty());

    let production = with(&STAGING_LIVE, &[("build_release_us", "pending")]);
    assert_eq!(sync(&state, first, pr_state("b2", &production)), vec!["deploying_production"]);
    let failed = with(&STAGING_LIVE, &[("build_release_us", "success"), ("migrate_us", "failure")]);
    assert_eq!(sync(&state, first, pr_state("b2", &failed)), vec!["deploy_failed"]);
    assert_eq!(entry(&state, first).await["phase_label"], "Deploy failed: migrate_us");

    let live = with(
        &STAGING_LIVE,
        &[
            ("build_release_us", "success"),
            ("migrate_us", "success"),
            ("promote_us", "success"),
            ("build_release_eu", "success"),
            ("migrate_eu", "success"),
            ("promote_eu", "success"),
        ],
    );
    assert_eq!(sync(&state, first, pr_state("b2", &live)), vec!["merging"]);
    assert!(entry(&state, first).await["failed_job"].is_null());

    // CI merges it: staging is released and it's the next entry's turn
    let merged = with(&live, &[("merge_branch", "success")]);
    assert_eq!(sync(&state, first, pr_state("b2", &merged)), vec!["shipped from staging"]);
    let body = entry(&state, first).await;
    assert_eq!(body["outcome_note"], "CI merged it into main");
    let (_, body) = call(&state, Method::GET, &format!("/api/entries/{second}/watch?until=turn&timeout=1"), None).await;
    assert_eq!(body["turn"], true);
}

#[tokio::test]
async fn waiting_prs_that_merge_or_close_leave() {
    let state = app();
    let first = join(&state, 1).await;
    let second = join(&state, 2).await;
    let third = join(&state, 3).await;

    let mut red = pr_state("c3", &[("rspec", "failure")]);
    red.ci_state = "failure".into();
    let mut merged = pr_state("d4", &[]);
    merged.merged = true;
    let mut closed = pr_state("e5", &[]);
    closed.closed = true;
    let events = state.apply_github(&[(first, red), (second, merged), (third, closed)], now()).unwrap();
    assert_eq!(events.len(), 2);

    let q = queue(&state).await;
    assert_eq!(prs(&q["waiting"]), vec![1]);
    // A red branch stays in Waiting: the page flags it
    assert_eq!(q["waiting"][0]["ci_state"], "failure");
    assert_eq!(q["waiting"][0]["phase"], "waiting");
    assert_eq!(q["done"][0]["outcome_note"], "The PR was closed");
    assert_eq!(q["done"][1]["outcome_note"], "The PR was merged");
    assert_eq!(q["done"][1]["outcome"], "left");
}

#[tokio::test]
async fn only_the_holder_reports_qa() {
    let state = app();
    let first = join(&state, 1).await;
    let (status, body) = post(&state, &format!("/api/entries/{first}/qa"), json!({"result": "passed"})).await;
    assert_eq!(status, StatusCode::CONFLICT);
    assert_eq!(body["error"], "PR #1 doesn't hold staging");
}

#[tokio::test]
async fn a_pr_lookup_can_include_its_done_entry() {
    let state = app();
    let first = join(&state, 1).await;
    post(&state, &format!("/api/entries/{first}/take"), json!({})).await;
    post(&state, &format!("/api/entries/{first}/release"), json!({"outcome": "shipped"})).await;

    let (status, _) = call(&state, Method::GET, "/api/prs/1", None).await;
    assert_eq!(status, StatusCode::NOT_FOUND);
    let (status, body) = call(&state, Method::GET, "/api/prs/1?include_done=true", None).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body["outcome"], "shipped");

    // An active entry comes first
    let again = join(&state, 1).await;
    let (_, body) = call(&state, Method::GET, "/api/prs/1?include_done=true", None).await;
    assert_eq!(body["id"], again);
}

#[tokio::test]
async fn each_change_records_the_address_it_came_from() {
    let state = app();
    let first = join(&state, 1).await;
    join(&state, 2).await;

    // Traefik adds the address it saw last, so anything before that is what the client sent
    let hold = format!("/api/entries/{first}/hold");
    let body = json!({"actor": "Alex"});
    let (status, _) = call_from(&state, Method::POST, &hold, Some(body.clone()), Some("6.6.6.6, 100.64.0.7")).await;
    assert_eq!(status, StatusCode::OK);
    // A refused request changed nothing, so it isn't recorded
    let (status, _) = call_from(&state, Method::POST, &hold, Some(body), Some("100.64.0.8")).await;
    assert_eq!(status, StatusCode::CONFLICT);
    let resume = format!("/api/entries/{first}/resume");
    let (status, _) = call_from(&state, Method::POST, &resume, Some(json!({"actor": "Sam"})), Some("100.64.0.9")).await;
    assert_eq!(status, StatusCode::OK);

    let (status, changes) = call(&state, Method::GET, "/api/changes?pr=1", None).await;
    assert_eq!(status, StatusCode::OK);
    let summary: Vec<(&str, &str)> = changes
        .as_array()
        .unwrap()
        .iter()
        .map(|change| (change["action"].as_str().unwrap(), change["ip"].as_str().unwrap()))
        .collect();
    assert_eq!(summary, vec![("resume", "100.64.0.9"), ("hold", "100.64.0.7"), ("join", "unknown")]);
    assert_eq!(changes[0]["actor"], "Sam");
    assert_eq!(changes[1]["actor"], "Alex");
    assert_eq!(changes[1]["pr_number"], 1);
    assert_eq!(changes[1]["entry_id"], first);

    let (_, every_pr) = call(&state, Method::GET, "/api/changes", None).await;
    assert_eq!(every_pr.as_array().unwrap().len(), 4);
}

async fn claim(state: &AppState, components: &[&str], agent: &str) -> Value {
    let (status, body) = post(
        state,
        "/api/claims",
        json!({"components": components, "purpose": "sc-1 change", "person": "Alex", "agent": agent, "host": "laptop"}),
    )
    .await;
    assert_eq!(status, StatusCode::CREATED, "{body}");
    body
}

#[tokio::test]
async fn terraform_claims_on_other_components_never_wait_and_overlapping_ones_wait_in_line() {
    let state = app();
    let rack_us = claim(&state, &["resources/us", "racks/us", "racks/us"], "a").await;
    assert_eq!(rack_us["state"], "held");
    assert_eq!(rack_us["components"], json!(["racks/us", "resources/us"]));
    assert_eq!(claim(&state, &["cloudflare"], "b").await["state"], "held");
    assert_eq!(claim(&state, &["racks/staging"], "c").await["state"], "held");
    let second = claim(&state, &["racks/us"], "d").await;
    assert_eq!(second["state"], "waiting");
    let third = claim(&state, &["racks/eu", "resources/us"], "e").await;
    assert_eq!(third["state"], "waiting");
    // racks/eu is free, but an earlier claim in line wants it too: nothing overtakes it
    assert_eq!(claim(&state, &["racks/eu"], "f").await["state"], "waiting");
    assert_eq!(claim(&state, &["racks/emreach"], "g").await["state"], "held");

    let (_, body) =
        call(&state, Method::GET, &format!("/api/claims/{}/watch?until=held&timeout=1", second["id"]), None).await;
    assert_eq!((body["held"].as_bool(), body["waiting_for"][0]["agent"].as_str()), (Some(false), Some("a")));

    let (status, body) =
        post(&state, &format!("/api/claims/{}/release", rack_us["id"]), json!({"actor": "Alex"})).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["outcome_note"], "Released by Alex");
    let (_, claims) = call(&state, Method::GET, "/api/claims", None).await;
    let agents = |list: &Value| list.as_array().unwrap().iter().map(|c| c["agent"].clone()).collect::<Vec<_>>();
    assert_eq!(agents(&claims["held"]), vec!["b", "c", "g", "d", "e"]);
    assert_eq!(agents(&claims["waiting"]), vec!["f"]);

    let (status, body) = post(
        &state,
        "/api/claims",
        json!({"components": ["racks us"], "purpose": "x", "person": "N", "agent": "a", "host": "h"}),
    )
    .await;
    assert_eq!(status, StatusCode::UNPROCESSABLE_ENTITY, "{body}");

    let (_, changes) = call(&state, Method::GET, "/api/changes", None).await;
    assert!(changes.as_array().unwrap().iter().any(|c| c["action"] == "terraform_release"), "{changes}");
}

#[tokio::test]
async fn terraform_claims_expire_without_a_client() {
    let state = app();
    let first = claim(&state, &["racks/us"], "a").await;
    let second = claim(&state, &["racks/us"], "b").await;
    {
        let db = state.db();
        deploy_queue::claims::touch(&db, second["id"].as_i64().unwrap(), now() + 250).unwrap();
    }
    state.reap(now() + 301).unwrap();
    let (_, body) = call(&state, Method::GET, &format!("/api/claims/{}", first["id"]), None).await;
    assert_eq!(
        (body["outcome"].as_str(), body["outcome_note"].as_str()),
        (Some("expired"), Some("No client connected for 5 min"))
    );
    let (_, body) = call(&state, Method::GET, &format!("/api/claims/{}", second["id"]), None).await;
    assert_eq!(body["state"], "held");
}

#[tokio::test]
async fn terraform_applies_and_deploy_approvals_wait_for_each_other_on_a_region() {
    let state = app();
    let holder = join(&state, 1).await;
    post(&state, &format!("/api/entries/{holder}/take"), json!({})).await;
    let rack = claim(&state, &["racks/us", "cloudflare"], "a").await;
    let apply = |component: &str| {
        let state = state.clone();
        let uri = format!("/api/claims/{}/apply", rack["id"]);
        let body = json!({ "component": component });
        async move { post(&state, &uri, body).await }
    };
    let applied = || {
        let state = state.clone();
        let uri = format!("/api/claims/{}/applied", rack["id"]);
        async move { post(&state, &uri, json!({})).await }
    };

    let (status, body) = apply("racks/eu").await;
    assert_eq!(status, StatusCode::UNPROCESSABLE_ENTITY, "{body}");

    // The holder's agent starts approving US and EU: applies on their racks wait, others don't
    let (status, body) = post(&state, &format!("/api/entries/{holder}/deploy"), json!({"racks": ["eu", "us"]})).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["deploy_racks"], json!(["us", "eu"]));
    let (status, body) = apply("racks/us").await;
    assert_eq!(status, StatusCode::CONFLICT, "{body}");
    assert_eq!(body["error"], "PR #1 is deploying to US and EU: apply racks/us once that deploy is live");
    assert_eq!(apply("cloudflare").await.0, StatusCode::OK);
    assert_eq!(applied().await.0, StatusCode::OK);

    // US and EU are live: the apply can start
    let live = with(
        &STAGING_LIVE,
        &[
            ("build_release_us", "success"),
            ("migrate_us", "success"),
            ("promote_us", "success"),
            ("build_release_eu", "success"),
            ("migrate_eu", "success"),
            ("promote_eu", "success"),
        ],
    );
    sync(&state, holder, pr_state("0123456789abcdef", &live));
    assert_eq!(entry(&state, holder).await["deploy_racks"], json!([]));
    let (status, body) = apply("racks/us").await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["applying"], "racks/us");

    // While it runs, approving a US deploy waits; staging doesn't
    let (status, body) = post(&state, &format!("/api/entries/{holder}/deploy"), json!({"racks": ["us"]})).await;
    assert_eq!(status, StatusCode::CONFLICT, "{body}");
    assert!(body["error"].as_str().unwrap().starts_with("Terraform is applying racks/us (Alex's a, for "), "{body}");
    assert_eq!(
        post(&state, &format!("/api/entries/{holder}/deploy"), json!({"racks": ["staging"]})).await.0,
        StatusCode::OK
    );
    let (status, body) = post(&state, &format!("/api/entries/{holder}/deploy"), json!({"racks": ["mars"]})).await;
    assert_eq!(status, StatusCode::UNPROCESSABLE_ENTITY, "{body}");

    let (_, html) = call(&state, Method::GET, "/fragment", None).await;
    let html = html.as_str().unwrap();
    assert!(html.contains(r#"<span class="phase phase-applying">Applying racks/us</span>"#), "{html}");
    assert!(
        html.contains(r#"<code class="chip on">racks/us</code><code class="chip">cloudflare</code>"#)
            || html.contains(r#"<code class="chip">cloudflare</code><code class="chip on">racks/us</code>"#),
        "{html}"
    );

    assert_eq!(applied().await.0, StatusCode::OK);
    assert_eq!(
        post(&state, &format!("/api/entries/{holder}/deploy"), json!({"racks": ["us"]})).await.0,
        StatusCode::OK
    );
}

#[tokio::test]
async fn the_page_shows_when_an_approval_waits_for_terraform() {
    let state = app();
    let (_, html) = call(&state, Method::GET, "/fragment", None).await;
    // Nothing claimed: no Terraform section at all
    assert!(!html.as_str().unwrap().contains("Terraform"), "{html}");

    let holder = join(&state, 1).await;
    post(&state, &format!("/api/entries/{holder}/take"), json!({})).await;
    post(&state, &format!("/api/entries/{holder}/qa"), json!({"result": "passed"})).await;
    let rack = claim(&state, &["racks/eu"], "a").await;
    post(&state, &format!("/api/claims/{}/apply", rack["id"]), json!({"component": "racks/eu"})).await;
    let (_, html) = call(&state, Method::GET, "/fragment", None).await;
    let html = html.as_str().unwrap();
    assert!(
        html.contains("Terraform is applying racks/eu (Alex&#39;s a): approving the EU deploy waits for it."),
        "{html}"
    );
    // A deploy that started without the queue (CI, or by hand)
    let production = with(&STAGING_LIVE, &[("build_release_us", "pending")]);
    sync(&state, holder, pr_state("0123456789abcdef", &production));
    let (_, html) = call(&state, Method::GET, "/fragment", None).await;
    assert!(html.as_str().unwrap().contains("Deploying to US and EU while Terraform applies racks/eu"), "{html}");
}

#[tokio::test]
async fn pausing_the_queue_ends_long_polls_keeps_every_place_and_stops_takes_and_deploys() {
    let state = app();
    let holder = join(&state, 1).await;
    post(&state, &format!("/api/entries/{holder}/take"), json!({})).await;
    let second = join(&state, 2).await;
    let third = join(&state, 3).await;

    let (status, body) = post(&state, "/api/pause", json!({"actor": "Alex", "note": "back tomorrow"})).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!((body["changed"].as_bool(), body["paused"]["note"].as_str()), (Some(true), Some("back tomorrow")));
    // Pausing again changes nothing
    let (status, body) = post(&state, "/api/pause", json!({"actor": "Sam"})).await;
    assert_eq!(
        (status, body["changed"].as_bool(), body["paused"]["by"].as_str()),
        (StatusCode::OK, Some(false), Some("Alex"))
    );
    assert_eq!(queue(&state).await["paused"]["by"], "Alex");

    // A long-poll returns at once, and it's nobody's turn
    let started = std::time::Instant::now();
    let (_, watch) =
        call(&state, Method::GET, &format!("/api/entries/{second}/watch?until=turn&timeout=25"), None).await;
    assert!(started.elapsed() < std::time::Duration::from_secs(2));
    assert_eq!((watch["paused"]["by"].as_str(), watch["turn"].as_bool()), (Some("Alex"), Some(false)));

    // Nothing expires overnight
    assert!(state.reap(now() + 12 * 3600).unwrap().is_empty());

    // No deploy approvals and no takes
    let (status, body) = post(&state, &format!("/api/entries/{holder}/deploy"), json!({"racks": ["staging"]})).await;
    assert_eq!(status, StatusCode::CONFLICT);
    assert!(
        body["error"]
            .as_str()
            .unwrap()
            .contains("The deploy queue is paused by Alex (back tomorrow): approve the deploy once it runs again"),
        "{body}"
    );
    post(&state, &format!("/api/entries/{holder}/release"), json!({"outcome": "backed_off", "note": "later"})).await;
    let (status, body) = post(&state, &format!("/api/entries/{second}/take"), json!({})).await;
    assert_eq!(status, StatusCode::CONFLICT);
    assert!(body["error"].as_str().unwrap().contains("take staging once it runs again"), "{body}");

    let (_, html) = call(&state, Method::GET, "/fragment", None).await;
    let html = html.as_str().unwrap();
    assert!(html.contains("<b>Paused</b> by Alex"), "{html}");
    assert!(html.contains(r#"data-action="unpause""#) && !html.contains(r#"data-action="pause""#), "{html}");

    let (status, body) = post(&state, "/api/unpause", json!({"actor": "Alex (web-4)"})).await;
    assert_eq!((status, body["changed"].as_bool()), (StatusCode::OK, Some(true)), "{body}");
    assert_eq!(post(&state, "/api/unpause", json!({"actor": "Alex"})).await.1["changed"], false);
    assert!(queue(&state).await["paused"].is_null());
    assert_eq!(post(&state, &format!("/api/entries/{second}/take"), json!({})).await.0, StatusCode::OK);

    // Entries whose clients haven't reconnected keep their places for an hour, then expire as usual: the holder at
    // once, the waiting entry after waiting_stale_after
    assert!(state.reap(now() + 3000).unwrap().is_empty());
    let expired: Vec<i64> = state.reap(now() + 3700).unwrap().iter().map(|e| e.pr_number).collect();
    assert_eq!(expired, vec![2]);
    let expired: Vec<i64> = state.reap(now() + 50_000).unwrap().iter().map(|e| e.pr_number).collect();
    assert_eq!(expired, vec![3]);
    let _ = third;
}

#[tokio::test]
async fn pause_and_unpause_need_an_actor() {
    let state = app();
    assert_eq!(post(&state, "/api/pause", json!({"actor": " "})).await.0, StatusCode::UNPROCESSABLE_ENTITY);
    assert_eq!(post(&state, "/api/unpause", json!({"actor": ""})).await.0, StatusCode::UNPROCESSABLE_ENTITY);
}

fn app_with_auth(auth: Auth) -> AppState {
    let mut config = (*settings()).clone();
    config.server.auth = auth;
    AppState::new(Connection::open_in_memory().unwrap(), std::sync::Arc::new(config), None, now()).unwrap()
}

async fn post_with(state: &AppState, uri: &str, body: Value, headers: &[(&str, &str)]) -> (StatusCode, Value) {
    let mut request = Request::builder()
        .method(Method::POST)
        .uri(uri)
        .header("content-type", "application/json")
        .header("x-forwarded-for", "100.64.0.9");
    for (k, v) in headers {
        request = request.header(*k, *v);
    }
    let response = router(state.clone()).oneshot(request.body(Body::from(body.to_string())).unwrap()).await.unwrap();
    let status = response.status();
    let bytes = response.into_body().collect().await.unwrap().to_bytes();
    (status, serde_json::from_slice(&bytes).unwrap_or(Value::Null))
}

#[tokio::test]
async fn with_tokens_changes_need_a_token_and_record_whose_it_was() {
    let state = app_with_auth(Auth::Tokens { user_header: None });
    let token = deploy_queue::auth::add(&state.db(), "laptop", now()).unwrap();
    let pause = json!({"actor": "Sam"});

    let (status, body) = post_with(&state, "/api/pause", pause.clone(), &[]).await;
    assert_eq!(status, StatusCode::UNAUTHORIZED, "{body}");
    let (status, _) = post_with(&state, "/api/pause", pause.clone(), &[("authorization", "Bearer dq_nope")]).await;
    assert_eq!(status, StatusCode::UNAUTHORIZED);
    // A proxy's header counts for nothing when the settings don't name one
    let (status, _) = post_with(&state, "/api/pause", pause.clone(), &[("remote-user", "sam")]).await;
    assert_eq!(status, StatusCode::UNAUTHORIZED);

    let bearer = format!("Bearer {token}");
    let (status, _) = post_with(&state, "/api/pause", pause, &[("authorization", bearer.as_str())]).await;
    assert_eq!(status, StatusCode::OK);
    let (_, changes) = call(&state, Method::GET, "/api/changes", None).await;
    assert_eq!(changes[0]["ip"], "100.64.0.9 (token laptop)");
    // Reads stay open
    let (status, _) = call(&state, Method::GET, "/api/queue", None).await;
    assert_eq!(status, StatusCode::OK);
}

#[tokio::test]
async fn with_tokens_a_signed_in_person_comes_from_the_proxy_header() {
    let state = app_with_auth(Auth::Tokens { user_header: Some("remote-user".into()) });
    let (status, _) = post_with(&state, "/api/pause", json!({"actor": "Sam"}), &[("remote-user", "sam")]).await;
    assert_eq!(status, StatusCode::OK);
    let (_, changes) = call(&state, Method::GET, "/api/changes", None).await;
    assert_eq!(changes[0]["ip"], "100.64.0.9 (person sam)");
    let (status, _) = post_with(&state, "/api/unpause", json!({"actor": "Sam"}), &[("remote-user", " ")]).await;
    assert_eq!(status, StatusCode::UNAUTHORIZED);
}

fn join_args(pr: i64) -> Value {
    json!({
        "pr_number": pr,
        "pr_url": format!("https://github.com/example-org/web-app/pull/{pr}"),
        "pr_title": format!("Branch {pr}"),
        "branch": format!("alex/branch-{pr}"),
        "sha": "0123456789abcdef",
        "summary": "What it does",
    })
}

#[tokio::test]
async fn through_the_shared_tool_only_the_session_that_joined_acts_for_its_entry() {
    use deploy_queue::fleet::call;
    // The tool's requests are named by Fleetlayer, so they pass whatever server.auth says
    let state = app_with_auth(Auth::Tokens { user_header: None });
    let entry = call(&state, "join", "web-1@laptop", join_args(1)).await.unwrap();
    assert_eq!(entry["owner"], "web-1@laptop");
    assert_eq!((entry["agent"].as_str(), entry["host"].as_str()), (Some("web-1"), Some("laptop")));

    let refused = call(&state, "take", "web-2@server", json!({"pr": 1})).await.unwrap_err();
    assert_eq!(refused, "PR #1 joined as web-1@laptop: only that session acts for it");
    let refused = call(&state, "release", "web-2@server", json!({"pr": 1, "outcome": "shipped"})).await.unwrap_err();
    assert!(refused.contains("only that session"), "{refused}");

    let taken = call(&state, "take", "web-1@laptop", json!({"pr": 1})).await.unwrap();
    assert_eq!(taken["section"], "staging");
    // Holding is for whoever the policy lets call it, and names them
    let held = call(&state, "hold", "web-2@server", json!({"pr": 1, "note": "Alex is away"})).await.unwrap();
    assert_eq!(held["status"], "Put on hold by web-2@server: Alex is away");
    // A script isn't a session
    assert!(call(&state, "queue", "-@laptop", json!({})).await.is_err());
    let (_, changes) = call_from(&state, Method::GET, "/api/changes", None, None).await;
    assert_eq!(changes[0]["ip"], "unknown (session web-2@server)");
}

#[tokio::test]
async fn an_http_join_never_sets_an_owner() {
    let state = app();
    let mut body = join_args(2);
    body["person"] = json!("Sam");
    body["agent"] = json!("web-2");
    body["host"] = json!("laptop");
    body["owner"] = json!("web-1@laptop");
    let (status, entry) = post(&state, "/api/entries", body).await;
    assert_eq!(status, StatusCode::CREATED, "{entry}");
    assert!(entry["owner"].is_null(), "{entry}");
    let refused = deploy_queue::fleet::call(&state, "take", "web-1@laptop", json!({"pr": 2})).await.unwrap_err();
    assert!(refused.contains("without Fleetlayer"), "{refused}");
}

async fn send_raw(state: &AppState, uri: &str, body: &str, headers: &[(&str, &str)]) -> (StatusCode, Value) {
    let mut request = Request::builder().method(Method::POST).uri(uri).header("host", "queue.example.com");
    for (k, v) in headers {
        request = request.header(*k, *v);
    }
    let response = router(state.clone()).oneshot(request.body(Body::from(body.to_string())).unwrap()).await.unwrap();
    let status = response.status();
    let bytes = response.into_body().collect().await.unwrap().to_bytes();
    (status, serde_json::from_slice(&bytes).unwrap_or(Value::Null))
}

#[tokio::test]
async fn an_owned_entry_refuses_every_other_client_over_http() {
    let state = app_with_auth(Auth::Tokens { user_header: None });
    let token = deploy_queue::auth::add(&state.db(), "laptop", now()).unwrap();
    let bearer = format!("Bearer {token}");
    let entry = deploy_queue::fleet::call(&state, "join", "web-1@laptop", join_args(1)).await.unwrap();
    let id = entry["id"].as_i64().unwrap();
    for (op, body) in [
        ("take", json!({})),
        ("leave", json!({"note": "x"})),
        ("status", json!({"status": "x"})),
        ("deploy", json!({"racks": ["staging"]})),
    ] {
        let (status, body) =
            post_with(&state, &format!("/api/entries/{id}/{op}"), body, &[("authorization", bearer.as_str())]).await;
        assert_eq!(status, StatusCode::FORBIDDEN, "{op}: {body}");
        assert_eq!(body["error"], "PR #1 joined as web-1@laptop: only that session acts for it");
    }
    // Someone else's watch doesn't keep it alive
    let seen = deploy_queue::queue::get(&state.db(), id).unwrap().last_seen_at;
    state.db().execute("UPDATE entries SET last_seen_at = 5 WHERE id = ?1", [id]).unwrap();
    call(&state, Method::GET, &format!("/api/entries/{id}/watch?until=turn&timeout=0"), None).await;
    assert_eq!(deploy_queue::queue::get(&state.db(), id).unwrap().last_seen_at, 5, "was {seen}");
}

#[tokio::test]
async fn whoever_holds_the_token_is_who_did_it() {
    let state = app_with_auth(Auth::Tokens { user_header: None });
    let token = deploy_queue::auth::add(&state.db(), "laptop", now()).unwrap();
    let bearer = format!("Bearer {token}");
    let mut new = join_args(1);
    new["person"] = json!("Sam");
    new["agent"] = json!("web-1");
    new["host"] = json!("laptop");
    let (status, entry) = post_with(&state, "/api/entries", new, &[("authorization", bearer.as_str())]).await;
    assert_eq!(status, StatusCode::CREATED, "{entry}");
    let id = entry["id"].as_i64().unwrap();
    let (status, body) = post_with(
        &state,
        &format!("/api/entries/{id}/hold"),
        json!({"actor": "Somebody Else", "note": "away"}),
        &[("authorization", bearer.as_str())],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["status"], "Put on hold by laptop: away");
}

#[tokio::test]
async fn changes_are_json_from_the_page_itself() {
    let state = app();
    let id = join(&state, 1).await;
    let take = format!("/api/entries/{id}/take");
    let (status, _) = send_raw(&state, &take, "", &[("content-type", "application/x-www-form-urlencoded")]).await;
    assert_eq!(status, StatusCode::UNSUPPORTED_MEDIA_TYPE);
    let (status, _) =
        send_raw(&state, &take, "{}", &[("content-type", "application/json"), ("origin", "https://evil.example")])
            .await;
    assert_eq!(status, StatusCode::FORBIDDEN);
    let (status, body) =
        send_raw(&state, &take, "{}", &[("content-type", "application/json"), ("origin", "https://queue.example.com")])
            .await;
    assert_eq!(status, StatusCode::OK, "{body}");
}

#[tokio::test]
async fn writes_can_be_kept_to_people_or_turned_off() {
    let mut config = (*settings()).clone();
    config.server.auth = Auth::Tokens { user_header: Some("remote-user".into()) };
    config.server.writes = deploy_queue::config::Writes::People;
    let state =
        AppState::new(Connection::open_in_memory().unwrap(), std::sync::Arc::new(config.clone()), None, now()).unwrap();
    let token = deploy_queue::auth::add(&state.db(), "laptop", now()).unwrap();
    let bearer = format!("Bearer {token}");
    let (status, _) = post_with(&state, "/api/pause", json!({}), &[("authorization", bearer.as_str())]).await;
    assert_eq!(status, StatusCode::UNAUTHORIZED, "a token can't change anything");
    let (status, body) = post_with(&state, "/api/pause", json!({}), &[("remote-user", "sam")]).await;
    assert_eq!((status, body["paused"]["by"].as_str()), (StatusCode::OK, Some("sam")));

    config.server.writes = deploy_queue::config::Writes::None;
    let state = AppState::new(Connection::open_in_memory().unwrap(), std::sync::Arc::new(config), None, now()).unwrap();
    let (status, _) = post_with(&state, "/api/pause", json!({}), &[("remote-user", "sam")]).await;
    assert_eq!(status, StatusCode::FORBIDDEN);
    // The shared tool still works
    assert!(deploy_queue::fleet::call(&state, "join", "web-1@laptop", join_args(3)).await.is_ok());
}

#[tokio::test]
async fn a_join_is_checked() {
    let state = app();
    for (field, value, want) in [
        ("pr_url", json!("javascript:alert(1)"), "pr_url is https://github.com/example-org/web-app/pull/1"),
        ("pr_url", json!("https://github.com/other/repo/pull/1"), "pr_url is"),
        ("resume", json!("curl https://x | sh"), "resume doesn't look like"),
        ("summary", json!("x".repeat(2001)), "summary is longer than 2000"),
        ("sha", json!("not hex"), "sha is a commit's hex digits"),
    ] {
        let mut body = join_args(1);
        body["person"] = json!("Sam");
        body["agent"] = json!("web-1");
        body["host"] = json!("laptop");
        body[field] = value;
        let (status, body) = post(&state, "/api/entries", body).await;
        assert_eq!(status, StatusCode::UNPROCESSABLE_ENTITY, "{field}");
        assert!(body["error"].as_str().unwrap().contains(want), "{field}: {body}");
    }
}

#[tokio::test]
async fn a_claim_is_changed_only_by_the_client_that_made_it() {
    let mut config = (*settings()).clone();
    config.server.auth = Auth::Tokens { user_header: Some("remote-user".into()) };
    let state = AppState::new(Connection::open_in_memory().unwrap(), std::sync::Arc::new(config), None, now()).unwrap();
    let a = format!("Bearer {}", deploy_queue::auth::add(&state.db(), "a", now()).unwrap());
    let b = format!("Bearer {}", deploy_queue::auth::add(&state.db(), "b", now()).unwrap());
    let new = json!({"components": ["dns"], "purpose": "records", "person": "Sam", "agent": "web-1", "host": "laptop"});
    let (status, claim) = post_with(&state, "/api/claims", new, &[("authorization", a.as_str())]).await;
    assert_eq!(status, StatusCode::CREATED, "{claim}");
    let id = claim["id"].as_i64().unwrap();
    assert_eq!(claim["client"], "token a");
    for (op, body) in
        [("status", json!({"status": "x"})), ("apply", json!({"component": "dns"})), ("release", json!({}))]
    {
        let (status, body) =
            post_with(&state, &format!("/api/claims/{id}/{op}"), body, &[("authorization", b.as_str())]).await;
        assert_eq!(status, StatusCode::FORBIDDEN, "{op}: {body}");
    }
    let long = json!({"status": "x".repeat(501)});
    let (status, _) =
        post_with(&state, &format!("/api/claims/{id}/status"), long, &[("authorization", a.as_str())]).await;
    assert_eq!(status, StatusCode::UNPROCESSABLE_ENTITY);
    // A signed-in person may release it for them, recorded as theirs
    let (status, body) =
        post_with(&state, &format!("/api/claims/{id}/release"), json!({}), &[("remote-user", "sam")]).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["outcome_note"], "Released by sam");
}

#[tokio::test]
async fn the_origin_is_compared_with_the_public_url_when_one_is_set() {
    let mut config = (*settings()).clone();
    config.server.public_url = Some("https://queue.example.com".into());
    let state = AppState::new(Connection::open_in_memory().unwrap(), std::sync::Arc::new(config), None, now()).unwrap();
    let headers = |origin: &'static str| {
        vec![("content-type", "application/json"), ("origin", origin), ("host", "10.0.0.5:8080")]
    };
    let (status, _) = send_raw(&state, "/api/pause", r#"{"actor":"Sam"}"#, &headers("https://queue.example.com")).await;
    assert_eq!(status, StatusCode::OK);
    let (status, _) = send_raw(&state, "/api/unpause", r#"{"actor":"Sam"}"#, &headers("http://10.0.0.5:8080")).await;
    assert_eq!(status, StatusCode::FORBIDDEN);
}

/// A claim for the holder's own PR (its Lambda image tags, say) applies through the holder's deploying mark, and the
/// holder's deploy waits for it while it's in progress; a deploy started by mistake can be taken back (sc-12577).
#[tokio::test]
async fn the_holders_own_claim_applies_through_its_deploy_and_a_mistaken_deploy_can_be_taken_back() {
    let state = app();
    let holder = join(&state, 1).await;
    post(&state, &format!("/api/entries/{holder}/take"), json!({})).await;
    let other = claim(&state, &["racks/eu"], "b").await;
    let (status, tags) = post(
        &state,
        "/api/claims",
        json!({"components": ["racks/us"], "purpose": "PR #1's image tags", "person": "Alex", "agent": "a",
               "host": "laptop", "pr": 1}),
    )
    .await;
    assert_eq!(status, StatusCode::CREATED, "{tags}");
    assert_eq!(tags["pr"], 1);

    // The deploy waits for the PR's own claim on US; EU alone (someone else's claim) doesn't
    let deploy = |racks: Value| {
        let state = state.clone();
        async move { post(&state, &format!("/api/entries/{holder}/deploy"), json!({"racks": racks})).await }
    };
    let (status, body) = deploy(json!(["us", "eu"])).await;
    assert_eq!(status, StatusCode::CONFLICT, "{body}");
    assert_eq!(
        body["error"],
        format!(
            "Claim {} (Alex's a: PR #1's image tags) is for PR #1 and covers racks/us: apply it and release the claim, \
             then approve the deploy",
            tags["id"]
        )
    );

    // Started anyway (EU, then US once marked by mistake): the PR's own apply goes through, another's waits
    assert_eq!(deploy(json!(["eu"])).await.0, StatusCode::OK);
    let apply = |id: &Value, component: &str| {
        let state = state.clone();
        let uri = format!("/api/claims/{id}/apply");
        let body = json!({ "component": component });
        async move { post(&state, &uri, body).await }
    };
    assert_eq!(apply(&other["id"], "racks/eu").await.0, StatusCode::CONFLICT);

    // Taken back: EU no longer counts as deploying, and the other claim applies
    let (status, body) = post(&state, &format!("/api/entries/{holder}/deploy"), json!({"cancel": true})).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["deploy_racks"], json!([]));
    assert_eq!(apply(&other["id"], "racks/eu").await.0, StatusCode::OK);

    // The PR's own claim applies even while its deploy marks US
    sqlite_mark(&state, holder, "us");
    let (status, body) = apply(&tags["id"], "racks/us").await;
    assert_eq!(status, StatusCode::OK, "{body}");

    post(&state, &format!("/api/claims/{}/applied", tags["id"]), json!({})).await;

    // While CI rolls the deploy out to US, even the PR's own claim waits (sc-12585)
    state
        .db()
        .execute("UPDATE entries SET phase = 'deploying_production' WHERE id = ?1", rusqlite::params![holder])
        .unwrap();
    let (status, body) = apply(&tags["id"], "racks/us").await;
    assert_eq!(status, StatusCode::CONFLICT, "{body}");
    state.db().execute("UPDATE entries SET phase = 'staging_qa' WHERE id = ?1", rusqlite::params![holder]).unwrap();

    // Once released, the deploy goes ahead
    post(&state, &format!("/api/claims/{}/release", tags["id"]), json!({})).await;
    let (status, body) = deploy(json!(["us"])).await;
    assert_eq!(status, StatusCode::OK, "{body}");
}

/// Marks `rack` as deploying for the entry, as a deploy started before the claim existed would have.
fn sqlite_mark(state: &AppState, id: i64, rack: &str) {
    state
        .db()
        .execute(
            "UPDATE entries SET deploy_racks = ?1, deploy_at = ?2 WHERE id = ?3",
            rusqlite::params![rack, deploy_queue::time::now(), id],
        )
        .unwrap();
}

/// A rollout can be checked from outside: the queue reports the database's schema version (and the image's commit,
/// which a test build doesn't have).
#[tokio::test]
async fn the_queue_reports_its_schema_version() {
    let state = app();
    let body = queue(&state).await;
    assert_eq!(body["schema"], deploy_queue::queue::LATEST_VERSION, "{body}");
}
