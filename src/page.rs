//! The queue page. Server-rendered; a small script long-polls `/fragment` and swaps in the new queue.

use crate::claims::{racks_label, region, Claim};
use crate::config::Config;
use crate::pause::{self, Pause};
use crate::pipeline;
use crate::queue::{deploying_racks, Entry, Outcome, Snapshot};
use crate::time::{fmt_utc, human_duration};

pub fn index(snapshot: &Snapshot, version: u64, now: i64, config: &Config) -> String {
    let mut html = String::with_capacity(16 * 1024);
    html.push_str(
        r#"<!doctype html>
<html lang="en">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<title>{TITLE}</title>
<link rel="icon" href="data:image/svg+xml,%3Csvg xmlns='http://www.w3.org/2000/svg' viewBox='0 0 16 16'%3E%3Crect x='1' y='2' width='14' height='3' rx='1.5' fill='%232457d6'/%3E%3Crect x='1' y='7' width='10' height='3' rx='1.5' fill='%238a94a6'/%3E%3Crect x='1' y='12' width='7' height='3' rx='1.5' fill='%238a94a6'/%3E%3C/svg%3E">
<link rel="preconnect" href="https://fonts.googleapis.com">
<link rel="preconnect" href="https://fonts.gstatic.com" crossorigin>
<link rel="stylesheet" href="https://fonts.googleapis.com/css2?family=IBM+Plex+Mono:wght@400;500;600&family=IBM+Plex+Sans:wght@400;500;600;700&display=swap">
<style>"#,
    );
    html.push_str(CSS);
    html.push_str(
        r#"</style>
</head>
<body>
<div class="wrap">
<header class="top">
  <h1>{TITLE}</h1>
  <label class="actor"><span>Acting as</span><input id="actor" autocomplete="off" spellcheck="false" placeholder="Your name"></label>
</header>
<p id="flash" class="flash" role="status" hidden></p>
"#,
    );
    let mut html = html.replace("{TITLE}", &esc(&config.title));
    html.push_str(&queue(snapshot, version, now, config));
    let footer = if config.footer.is_empty() { String::new() } else { format!("{} ", code_spans(&config.footer)) };
    html.push_str(&format!(r#"<footer>{footer}JSON: <a href="/api/queue">/api/queue</a></footer>"#));
    html.push_str(
        r#"
</div>
<script>"#,
    );
    html.push_str(JS);
    html.push_str("</script>\n</body>\n</html>\n");
    html
}

/// The part of the page that changes. `/fragment` returns just this.
pub fn queue(snapshot: &Snapshot, version: u64, now: i64, config: &Config) -> String {
    let mut html = format!(
        r#"<main id="queue" data-version="{version}" data-now="{now}" data-warn="{}" data-stale="{}">"#,
        config.timing.warn_after_secs, config.timing.stale_after_secs
    );

    let ctx = Ctx { now, config, paused: snapshot.paused.is_some(), resumed_at: snapshot.resumed_at };
    if let Some(pause) = &snapshot.paused {
        html.push_str(&paused_banner(pause));
    }
    html.push_str(&glance(snapshot, config));
    html.push_str(&terraform(snapshot, now, config));

    html.push_str(&format!(
        r#"<div class="layout"><div class="col-main"><section class="block"><h2>{}</h2>"#,
        esc(&capital(config.holds_label()))
    ));
    match &snapshot.staging {
        Some(entry) => {
            if let Some(note) = terraform_note(entry, &snapshot.terraform.held, now, config) {
                html.push_str(&note);
            }
            html.push_str(&card(entry, Kind::Staging, &ctx));
        }
        None => html.push_str(&format!(
            r#"<p class="empty">{} is free. The top entry in Waiting can take it.</p>"#,
            esc(&capital(config.holds_label()))
        )),
    }
    html.push_str("</section>");

    html.push_str(&format!(
        r#"<section class="block" id="waiting"><h2>Waiting <span class="count">{}</span></h2>"#,
        snapshot.waiting.len()
    ));
    if snapshot.waiting.is_empty() {
        html.push_str(r#"<p class="empty">Nobody is waiting.</p>"#);
    } else {
        html.push_str(r#"<ol class="waiting">"#);
        let last = snapshot.waiting.len() - 1;
        for (i, entry) in snapshot.waiting.iter().enumerate() {
            html.push_str(&format!(r#"<li><span class="pos" aria-hidden="true">{}</span>"#, i + 1));
            let kind = Kind::Waiting { first: i == 0, last: i == last, staging_free: snapshot.staging.is_none() };
            html.push_str(&card(entry, kind, &ctx));
            html.push_str("</li>");
        }
        html.push_str("</ol>");
    }
    html.push_str("</section>");

    if !snapshot.on_hold.is_empty() {
        html.push_str(&format!(
            r#"<section class="block" id="on-hold"><h2>On hold <span class="count">{}</span></h2><div class="held">"#,
            snapshot.on_hold.len()
        ));
        for entry in &snapshot.on_hold {
            html.push_str(&card(entry, Kind::OnHold, &ctx));
        }
        html.push_str("</div></section>");
    }

    html.push_str(r#"</div><aside class="col-side"><section class="block"><h2>Done</h2>"#);
    if snapshot.done.is_empty() {
        html.push_str(r#"<p class="empty">Nothing has left the queue yet.</p>"#);
    } else {
        html.push_str(r#"<ul class="done">"#);
        for entry in &snapshot.done {
            html.push_str(&done_row(entry));
        }
        html.push_str("</ul>");
    }
    html.push_str("</section></aside></div></main>");
    html
}

/// One line that stays above the fold: who holds staging, and how many wait, are on hold or claim Terraform.
fn glance(snapshot: &Snapshot, config: &Config) -> String {
    let held = esc(&capital(config.holds_label()));
    let mut html = String::from(r#"<p class="glance">"#);
    match &snapshot.staging {
        Some(entry) => {
            html.push_str(&format!(r#"<span><b>{held}</b>#{} {}</span>"#, entry.pr_number, esc(&entry.phase_label)))
        }
        None => html.push_str(&format!(r#"<span><b>{held}</b>free</span>"#)),
    }
    let waiting = snapshot.waiting.len();
    let hot = if waiting > 0 { " class=\"hot\"" } else { "" };
    html.push_str(&format!(r##"<a href="#waiting"{hot}><b>Waiting</b><span class="n">{waiting}</span></a>"##));
    if !snapshot.on_hold.is_empty() {
        html.push_str(&format!(
            r##"<a href="#on-hold"><b>On hold</b><span class="n">{}</span></a>"##,
            snapshot.on_hold.len()
        ));
    }
    let tf = &snapshot.terraform;
    let claims = tf.held.len() + tf.waiting.len();
    if claims > 0 {
        let applying: Vec<&str> = tf.held.iter().filter_map(|c| c.applying.as_deref()).collect();
        let what =
            if applying.is_empty() { String::new() } else { format!(", applying {}", esc(&applying.join(", "))) };
        html.push_str(&format!(
            r#"<span><b>{}</b><span class="n">{claims}</span>{what}</span>"#,
            esc(&config.claims.label)
        ));
    }
    if snapshot.paused.is_none() {
        html.push_str(r#"<button type="button" class="btn quiet pause" data-action="pause" title="Overnight, say: nothing expires, and nobody takes staging or starts a deploy until someone runs the queue again">Pause the queue</button>"#);
    }
    html.push_str("</p>");
    html
}

/// The Terraform claims: one row each, and nothing at all when nothing is claimed.
fn terraform(snapshot: &Snapshot, now: i64, config: &Config) -> String {
    let tf = &snapshot.terraform;
    if tf.held.is_empty() && tf.waiting.is_empty() {
        return String::new();
    }
    let mut html = format!(
        r#"<section class="block terraform"><h2>{} <span class="count">{}</span></h2><ul class="claims">"#,
        esc(&config.claims.label),
        tf.held.len() + tf.waiting.len()
    );
    for claim in &tf.held {
        html.push_str(&claim_row(claim, None, now, config));
    }
    for claim in &tf.waiting {
        // What it waits for: held claims, and earlier ones in line, with one of its components
        let ahead: Vec<String> = tf
            .held
            .iter()
            .chain(tf.waiting.iter().filter(|other| other.id < claim.id))
            .filter(|other| other.components.iter().any(|c| claim.components.contains(c)))
            .map(Claim::owner)
            .collect();
        html.push_str(&claim_row(claim, Some(&ahead), now, config));
    }
    html.push_str("</ul></section>");
    html
}

fn claim_row(claim: &Claim, waiting_for: Option<&[String]>, now: i64, config: &Config) -> String {
    let class = match (&claim.applying, waiting_for) {
        (Some(_), _) => "claim applying",
        (None, Some(_)) => "claim waiting",
        (None, None) => "claim",
    };
    let mut html = format!(
        r#"<li class="{class}" data-claim="{}"><div class="claim-main"><p class="claim-head"><span class="chips">"#,
        claim.id
    );
    for component in &claim.components {
        let on = if claim.applying.as_deref() == Some(component.as_str()) { " on" } else { "" };
        html.push_str(&format!(r#"<code class="chip{on}">{}</code>"#, esc(component)));
    }
    html.push_str(r#"</span><span class="claim-state">"#);
    match (&claim.applying, claim.applying_at, waiting_for) {
        (Some(component), Some(at), _) => html.push_str(&format!(
            r#"<span class="phase phase-applying">Applying {}</span> since {}"#,
            esc(component),
            time_tag(at)
        )),
        (_, _, Some(ahead)) => html.push_str(&format!(
            r#"<span class="phase">Waiting</span> since {} for {}"#,
            time_tag(claim.joined_at),
            esc(&ahead.join(", "))
        )),
        _ => html.push_str(&format!(
            r#"<span class="phase phase-held">Claimed</span> since {}"#,
            time_tag(claim.held_at.unwrap_or(claim.joined_at))
        )),
    }
    html.push_str(&format!(r#"</span></p><p class="claim-body"><span class="purpose">{}</span>"#, esc(&claim.purpose)));
    if !claim.status.is_empty() {
        html.push_str(&format!(r#"<span class="tf-status">{}</span>"#, esc(&claim.status)));
    }
    html.push_str(&format!(
        r#"<span class="who">{}&#39;s {} on {} {}</span></p></div>"#,
        esc(&claim.person),
        esc(&claim.agent),
        esc(&claim.host),
        claim_connection(claim, now, config)
    ));
    html.push_str(r#"<button type="button" class="btn quiet release" data-action="release-claim" title="End the claim for a session that's gone or away">Release</button></li>"#);
    html
}

/// The page script keeps this current between renders.
fn claim_connection(claim: &Claim, now: i64, config: &Config) -> String {
    let age = now - claim.last_seen_at;
    if age < config.timing.warn_after_secs {
        format!(r#"<span class="conn ok" data-seen="{}">Connected</span>"#, claim.last_seen_at)
    } else {
        format!(
            r#"<span class="conn warn" data-seen="{}">No client for {}; expires after {}</span>"#,
            claim.last_seen_at,
            human_duration(age),
            human_duration(config.timing.stale_after_secs)
        )
    }
}

/// A claim's apply on an environment the holder deploys to: its approval waits, or (when the deploy started without the
/// queue, from CI or by hand) the two are running together.
fn terraform_note(holder: &Entry, held: &[Claim], now: i64, config: &Config) -> Option<String> {
    let deploying = deploying_racks(holder, now);
    let approving = pipeline::approving_environments(config, &holder.phase);
    for claim in held {
        let Some(component) = claim.applying.as_deref() else { continue };
        let Some(region) = region(component) else { continue };
        if deploying.contains(&region) {
            return Some(format!(
                r#"<p class="tf-note bad">Deploying to {} while {} applies {} ({}).</p>"#,
                esc(&racks_label(&deploying)),
                esc(&config.claims.label),
                esc(component),
                esc(&claim.owner())
            ));
        }
        if approving.contains(&region.as_str()) {
            return Some(format!(
                r#"<p class="tf-note">{} is applying {} ({}): approving the {} deploy waits for it.</p>"#,
                esc(&config.claims.label),
                esc(component),
                esc(&claim.owner()),
                esc(&racks_label(&[region]))
            ));
        }
    }
    None
}

#[derive(Clone, Copy)]
enum Kind {
    Staging,
    Waiting { first: bool, last: bool, staging_free: bool },
    OnHold,
}

/// What every card needs besides its entry.
struct Ctx<'a> {
    now: i64,
    config: &'a Config,
    paused: bool,
    resumed_at: Option<i64>,
}

fn paused_banner(pause: &Pause) -> String {
    let note = if pause.note.is_empty() { String::new() } else { format!(": {}", esc(&pause.note)) };
    format!(
        r#"<div class="paused"><p><b>Paused</b> by {} at {}{note}. Nothing expires, and nobody can take staging or start a deploy until it runs again.</p><button type="button" class="btn" data-action="unpause">Run the queue</button></div>"#,
        esc(&pause.by),
        time_tag(pause.at)
    )
}

fn card(entry: &Entry, kind: Kind, ctx: &Ctx) -> String {
    let class = match kind {
        Kind::Staging if pipeline::phase_class(ctx.config, &entry.phase) == "failed" => "card holder failed",
        Kind::Staging => "card holder",
        Kind::Waiting { .. } => "card",
        Kind::OnHold => "card on-hold",
    };
    let (phase_class, phase_label) = match kind {
        Kind::Staging | Kind::OnHold => (pipeline::phase_class(ctx.config, &entry.phase), entry.phase_label.as_str()),
        Kind::Waiting { first: true, staging_free: true, .. } => ("turn", "Its turn"),
        Kind::Waiting { first: true, .. } => ("next", "Up next"),
        Kind::Waiting { .. } => ("waiting", "Waiting"),
    };
    let mut html = format!(r#"<article class="{class}" data-id="{}">"#, entry.id);
    html.push_str(&format!(
        r#"<div class="head"><a class="pr" href="{url}" target="_blank" rel="noopener">#{n}</a><h3>{title}</h3><p class="status"><span class="phase phase-{phase_class}">{label}</span> since {since}{ci}</p></div>"#,
        url = esc(&entry.pr_url),
        n = entry.pr_number,
        title = esc(&entry.pr_title),
        label = esc(phase_label),
        since = time_tag(entry.phase_at),
        ci = ci_badge(entry, ctx.config),
    ));
    if matches!(kind, Kind::Staging) {
        html.push_str(&stage_track(entry, ctx.config));
    }
    if !entry.status.is_empty() {
        html.push_str(&format!(
            r#"<p class="note"><span>{}</span> {}</p>"#,
            esc(&entry.status),
            time_tag(entry.status_at)
        ));
    }
    html.push_str(&format!(r#"<p class="summary">{}</p>"#, esc(&entry.summary)));

    html.push_str(r#"<div class="foot"><p class="meta">"#);
    html.push_str(&format!(
        r#"<span><code>{}</code> at <code>{}</code></span><span>{}&#39;s {} on {}</span>"#,
        esc(&entry.branch),
        esc(short_sha(&entry.sha)),
        esc(&entry.person),
        esc(&entry.agent),
        esc(&entry.host)
    ));
    // An entry on hold needs no client: its owner resumes it
    if !matches!(kind, Kind::OnHold) {
        html.push_str(&connection(entry, ctx));
    }
    if !entry.resume.is_empty() {
        html.push_str(&format!(
            r#"<button type="button" class="copy" data-copy="{0}" title="{0}">Copy resume command</button>"#,
            esc(&entry.resume)
        ));
    }
    html.push_str(r#"</p><div class="actions">"#);
    if let Kind::Waiting { first, last, .. } = kind {
        html.push_str(&move_button("top", "Top", first));
        html.push_str(&move_button("up", "Up", first));
        html.push_str(&move_button("down", "Down", last));
    }
    if matches!(kind, Kind::OnHold) {
        html.push_str(&format!(
            r#"<button type="button" class="btn" data-action="resume" title="Back on {} if nobody has taken it since, or else to the top of Waiting. Its agent starts keepalive again.">Put back</button>"#,
            esc(&ctx.config.holds)
        ));
    } else {
        html.push_str(r#"<button type="button" class="btn quiet hold" data-action="hold">Put on hold</button>"#);
    }
    html.push_str("</div></div></article>");
    html
}

/// The holder's steps, from taking the environment to merging, with where it is and whether that step waits, runs or
/// failed.
fn stage_track(entry: &Entry, config: &Config) -> String {
    let Some((current, state)) = pipeline::track_position(config, &entry.phase, entry.failed_job.as_deref()) else {
        return String::new();
    };
    let mut html = String::from(r#"<ol class="track" aria-label="Deploy steps">"#);
    for (i, step) in config.steps.iter().enumerate() {
        let class = match i.cmp(&current) {
            std::cmp::Ordering::Less => "step past".to_string(),
            std::cmp::Ordering::Equal => format!("step now {state}"),
            std::cmp::Ordering::Greater => "step".to_string(),
        };
        let current = if i == current { r#" aria-current="step""# } else { "" };
        html.push_str(&format!(r#"<li class="{class}"{current}><span>{}</span></li>"#, esc(&step.label)));
    }
    html.push_str("</ol>");
    html
}

/// The head commit's CI, until a deploy starts: a waiting branch with red CI isn't ready.
fn ci_badge(entry: &Entry, config: &Config) -> &'static str {
    let first = config.steps.first().map(|s| s.id.as_str());
    let before_deploy = entry.phase == pipeline::WAITING
        || entry.phase == pipeline::REPORT_FAILED
        || Some(entry.phase.as_str()) == first;
    if !before_deploy {
        return "";
    }
    match entry.ci_state.as_deref() {
        Some("pending") => r#" <span class="ci running">CI running</span>"#,
        Some("success") => r#" <span class="ci ok">CI green</span>"#,
        Some("failure" | "error") => r#" <span class="ci bad">CI failed</span>"#,
        _ => "",
    }
}

fn move_button(to: &str, label: &str, disabled: bool) -> String {
    let disabled = if disabled { " disabled" } else { "" };
    format!(r#"<button type="button" class="btn" data-action="move" data-to="{to}"{disabled}>{label}</button>"#)
}

/// The page script keeps this current between renders.
/// `data-keeps` holds why a missing client's entry doesn't expire, for the page script.
fn connection(entry: &Entry, ctx: &Ctx) -> String {
    let age = ctx.now - entry.last_seen_at;
    let keeps = if ctx.paused {
        Some("the queue is paused, so it keeps its place".to_string())
    } else if pause::keeps_place(false, ctx.resumed_at, entry.last_seen_at, ctx.now) {
        Some(format!("it keeps its place for {} after the queue ran again", human_duration(pause::resume_grace_secs())))
    } else if entry.section == crate::queue::Section::Waiting {
        Some(format!(
            "it keeps its place for {}, and its turn passes to the next entry after {} away",
            human_duration(ctx.config.timing.waiting_stale_after_secs),
            human_duration(ctx.config.timing.stale_after_secs)
        ))
    } else if !entry.expires {
        let report = ctx.config.report_step().map(|(_, s)| s.label.as_str()).unwrap_or("Its report");
        Some(format!("{report} passed, so it keeps {}", ctx.config.holds))
    } else {
        None
    };
    let keeps_attr = keeps.as_ref().map(|k| format!(r#" data-keeps="{}""#, esc(k))).unwrap_or_default();
    if age < ctx.config.timing.warn_after_secs {
        format!(r#"<span class="conn ok" data-seen="{}"{keeps_attr}>Connected</span>"#, entry.last_seen_at)
    } else {
        let then =
            keeps.unwrap_or_else(|| format!("expires after {}", human_duration(ctx.config.timing.stale_after_secs)));
        format!(
            r#"<span class="conn warn" data-seen="{}"{keeps_attr}>No client for {}; {}</span>"#,
            entry.last_seen_at,
            human_duration(age),
            esc(&then)
        )
    }
}

fn done_row(entry: &Entry) -> String {
    let outcome = entry.outcome.unwrap_or(Outcome::Removed);
    let mut html = format!(r#"<li class="row"><span class="badge {}">{}</span>"#, outcome.as_str(), outcome.label());
    html.push_str(&format!(
        r#"<div class="row-main"><p><a class="pr" href="{url}" target="_blank" rel="noopener">#{n}</a> {title}</p>"#,
        url = esc(&entry.pr_url),
        n = entry.pr_number,
        title = esc(&entry.pr_title)
    ));
    if let Some(note) = &entry.outcome_note {
        html.push_str(&format!(r#"<p class="note">{}</p>"#, esc(note)));
    }
    html.push_str(&format!(r#"<p class="who">{}&#39;s {}</p></div>"#, esc(&entry.person), esc(&entry.agent)));
    if let Some(finished_at) = entry.finished_at {
        html.push_str(&time_tag(finished_at));
    }
    html.push_str("</li>");
    html
}

/// Escapes text, and shows `backticked` parts as code.
fn code_spans(text: &str) -> String {
    text.split('`')
        .enumerate()
        .map(|(i, part)| if i % 2 == 1 { format!("<code>{}</code>", esc(part)) } else { esc(part) })
        .collect()
}

/// "staging" → "Staging", for a heading.
fn capital(text: &str) -> String {
    let mut c = text.chars();
    match c.next() {
        Some(first) => first.to_uppercase().collect::<String>() + c.as_str(),
        None => String::new(),
    }
}

fn time_tag(ts: i64) -> String {
    format!(r#"<time data-ts="{ts}">{}</time>"#, fmt_utc(ts))
}

fn short_sha(sha: &str) -> &str {
    sha.get(..10).unwrap_or(sha)
}

fn esc(text: &str) -> String {
    let mut out = String::with_capacity(text.len());
    for c in text.chars() {
        match c {
            '&' => out.push_str("&amp;"),
            '<' => out.push_str("&lt;"),
            '>' => out.push_str("&gt;"),
            '"' => out.push_str("&quot;"),
            '\'' => out.push_str("&#39;"),
            c => out.push(c),
        }
    }
    out
}

const CSS: &str = r#"
:root {
  --bg: #e8ecf0; --panel: #ffffff; --sunk: #f3f5f8; --ink: #17202b; --muted: #545e6c; --faint: #848f9d;
  --line: #d6dce3; --line-strong: #b4bec9;
  --blue: #1f5fd1; --blue-tint: #e2ebfb; --amber: #f0b03c; --amber-ink: #87500a; --amber-tint: #fcf0d6; --on-amber: #2a1a00;
  --green: #1d7a4b; --green-tint: #e0f1e7; --red: #c0352b; --red-tint: #fbe4e2; --on-fill: #ffffff;
  --sans: "IBM Plex Sans", system-ui, -apple-system, "Segoe UI", sans-serif;
  --mono: "IBM Plex Mono", ui-monospace, SFMono-Regular, Menlo, monospace;
  --raise: 0 1px 0 rgba(23, 32, 43, .04), 0 2px 6px rgba(23, 32, 43, .05);
  color-scheme: light;
}
@media (prefers-color-scheme: dark) {
  :root {
    --bg: #0f141a; --panel: #171e27; --sunk: #131921; --ink: #e3e8ee; --muted: #9ba6b4; --faint: #6c7684;
    --line: #26303b; --line-strong: #3a4552;
    --blue: #79a2ff; --blue-tint: #172441; --amber: #f0b03c; --amber-ink: #f2c46a; --amber-tint: #2a2112; --on-amber: #2a1a00;
    --green: #5cca8f; --green-tint: #10261a; --red: #ff8479; --red-tint: #33191a; --on-fill: #0f141a;
    --raise: none;
    color-scheme: dark;
  }
}
*, *::before, *::after { box-sizing: border-box; }
body { margin: 0; background: var(--bg); color: var(--ink); font: 13px/1.45 var(--sans); -webkit-font-smoothing: antialiased; }
.wrap { max-width: 1240px; margin: 0 auto; padding: 12px 20px 32px; }
a { color: var(--blue); text-decoration: none; }
a:hover { text-decoration: underline; }
:focus-visible { outline: 2px solid var(--blue); outline-offset: 2px; }
code { font-family: var(--mono); font-size: 11.5px; background: var(--sunk); border: 1px solid var(--line); padding: 0 4px; border-radius: 3px; overflow-wrap: anywhere; }

.top { display: flex; gap: 16px; justify-content: space-between; align-items: center; flex-wrap: wrap; padding-bottom: 10px; margin-bottom: 10px; border-bottom: 1px solid var(--line-strong); }
h1 { font-size: 17px; line-height: 1.2; font-weight: 700; letter-spacing: -.01em; margin: 0; }
.actor { display: flex; align-items: center; gap: 8px; color: var(--muted); font-size: 12px; }
.actor input { font: inherit; font-size: 12.5px; color: var(--ink); background: var(--panel); border: 1px solid var(--line-strong); border-radius: 5px; padding: 3px 8px; width: 150px; }
.actor input:focus { outline: 2px solid var(--blue); outline-offset: -1px; border-color: transparent; }
.flash { background: var(--red-tint); color: var(--red); border: 1px solid currentColor; border-radius: 6px; padding: 6px 10px; margin: 0 0 10px; font-weight: 500; }

/* At a glance */
.glance { display: flex; flex-wrap: wrap; gap: 6px 18px; margin: 0 0 14px; font-size: 12.5px; color: var(--muted); }
.glance a, .glance span { color: inherit; white-space: nowrap; }
.glance b { color: var(--ink); font-weight: 600; margin-right: 4px; }
.glance .n { font-family: var(--mono); font-weight: 600; color: var(--ink); }
.glance .hot .n { color: var(--blue); }
.glance .pause { margin-left: auto; }
.paused { display: flex; align-items: center; gap: 12px; margin: 0 0 12px; padding: 8px 12px; border-radius: 8px; background: var(--blue-tint); border: 1px solid var(--blue); }
.paused p { margin: 0; flex: 1; }
.paused b { color: var(--blue); }

.block { margin-bottom: 18px; }
h2 { font-size: 13px; font-weight: 600; color: var(--ink); margin: 0 0 6px; display: flex; align-items: baseline; gap: 6px; }
.count { font-family: var(--mono); font-size: 12px; font-weight: 500; color: var(--faint); }
.empty { margin: 0; padding: 8px 12px; border: 1px dashed var(--line-strong); border-radius: 8px; color: var(--muted); font-size: 12.5px; }

.layout { display: grid; grid-template-columns: minmax(0, 1fr) 340px; gap: 20px; align-items: start; }
.col-side .block { margin-bottom: 0; }

/* Entries */
.card { background: var(--panel); border: 1px solid var(--line); border-radius: 8px; padding: 8px 12px; box-shadow: var(--raise); min-width: 0; flex: 1; }
.card.holder { border-radius: 10px; padding: 12px 14px; border-color: var(--line-strong); box-shadow: inset 0 3px 0 var(--blue), var(--raise); }
.card.holder.failed { box-shadow: inset 0 3px 0 var(--red), var(--raise); }
.card.on-hold { background: var(--sunk); border-style: dashed; border-color: var(--line-strong); box-shadow: none; }
.head { display: grid; grid-template-columns: auto minmax(0, 1fr); grid-template-areas: "pr status" "title title"; gap: 1px 8px; align-items: center; }
.head .pr { grid-area: pr; }
.head h3 { grid-area: title; margin: 0; font-size: 13.5px; font-weight: 600; line-height: 1.3; min-width: 0; }
.holder .head h3 { font-size: 15px; }
.pr { font-family: var(--mono); font-weight: 600; font-size: 12.5px; white-space: nowrap; }
.head .status { grid-area: status; justify-self: end; margin: 0; color: var(--muted); font-size: 12px; white-space: nowrap; }
.phase { display: inline-block; background: var(--sunk); color: var(--muted); border: 1px solid var(--line); font-weight: 600; font-size: 11.5px; line-height: 1.5; border-radius: 999px; padding: 0 8px; margin-right: 3px; }
.phase-next, .phase-deploy, .phase-merge, .phase-held { background: var(--blue-tint); border-color: transparent; color: var(--blue); }
.phase-turn { background: var(--blue); border-color: var(--blue); color: var(--on-fill); }
.phase-approval { background: var(--amber); border-color: var(--amber); color: var(--on-amber); }
.phase-report { background: var(--green-tint); border-color: transparent; color: var(--green); }
.phase-failed { background: var(--red); border-color: var(--red); color: var(--on-fill); }
.ci { margin-left: 6px; font-weight: 600; white-space: nowrap; }
.ci::before, .conn::before { content: ""; display: inline-block; width: 6px; height: 6px; border-radius: 50%; margin-right: 5px; vertical-align: 1px; background: currentColor; }
.ci.ok, .conn.ok { color: var(--green); }
.ci.running { color: var(--amber-ink); }
.ci.bad { color: var(--red); }
.conn { font-weight: 500; white-space: nowrap; }
.conn.warn { color: var(--amber-ink); white-space: normal; }
.card .note { margin: 4px 0 0; font-size: 12.5px; }
.card .note time { color: var(--faint); font-size: 12px; margin-left: 4px; }
.summary { margin: 4px 0 0; color: var(--muted); white-space: pre-line; max-width: 90ch; }
.card:not(.holder) .summary { white-space: normal; display: -webkit-box; -webkit-line-clamp: 2; -webkit-box-orient: vertical; overflow: hidden; }
.foot { display: flex; align-items: flex-end; gap: 4px 12px; margin-top: 6px; font-size: 12px; color: var(--muted); }
.foot .meta { flex: 1 1 auto; margin: 0; display: flex; flex-wrap: wrap; align-items: center; gap: 2px 10px; min-width: 0; }
.copy { font: inherit; font-size: 11.5px; color: var(--muted); background: none; border: 1px solid var(--line); border-radius: 4px; padding: 0 6px; cursor: copy; }
.copy:hover { color: var(--ink); border-color: var(--line-strong); }

/* The holder's steps */
.track { list-style: none; margin: 10px 0 2px; padding: 0; display: grid; grid-template-columns: repeat(6, minmax(0, 1fr)); max-width: 640px; }
.step { position: relative; padding: 16px 6px 0 0; font-size: 11.5px; line-height: 1.25; color: var(--faint); }
.step::before { content: ""; position: absolute; z-index: 1; top: 1px; left: 0; width: 11px; height: 11px; border-radius: 50%; background: var(--panel); border: 2px solid var(--line-strong); }
.step::after { content: ""; position: absolute; top: 6px; left: 11px; right: 0; height: 1px; background: var(--line-strong); }
.step:last-child::after { display: none; }
.step.past { color: var(--muted); }
.step.past::before { background: var(--blue); border-color: var(--blue); }
.step.past::after { background: var(--blue); height: 2px; top: 5.5px; }
.step.now { color: var(--ink); font-weight: 600; }
.step.now.run::before { background: var(--blue-tint); border-color: var(--blue); box-shadow: 0 0 0 3px var(--blue-tint); animation: beat 2s ease-in-out infinite; }
.step.now.wait::before { background: var(--amber); border-color: var(--amber); box-shadow: 0 0 0 3px var(--amber-tint); }
.step.now.fail::before { background: var(--red); border-color: var(--red); box-shadow: 0 0 0 3px var(--red-tint); }
@keyframes beat { 50% { box-shadow: 0 0 0 5px var(--blue-tint); } }
@media (prefers-reduced-motion: reduce) { .step.now.run::before { animation: none; } }

/* Buttons */
.btn { font: inherit; font-size: 12px; font-weight: 500; color: var(--ink); background: var(--panel); border: 1px solid var(--line-strong); border-radius: 5px; padding: 1px 8px; cursor: pointer; }
.btn:hover:not(:disabled) { background: var(--sunk); }
.btn:disabled { color: var(--faint); border-color: var(--line); cursor: default; }
.btn.quiet { color: var(--muted); border-color: var(--line); }
.btn.quiet:hover:not(:disabled) { color: var(--ink); border-color: var(--line-strong); }
.btn.armed, .btn.armed:hover:not(:disabled) { background: var(--amber); border-color: var(--amber); color: var(--on-amber); }
.actions { flex: none; display: flex; gap: 4px; margin-left: auto; }

/* Waiting and on hold */
.held { display: grid; gap: 6px; }
.waiting { list-style: none; margin: 0; padding: 0; display: grid; gap: 6px; }
.waiting li { display: flex; gap: 8px; align-items: flex-start; }
.pos { flex: none; width: 18px; padding-top: 9px; text-align: right; font-family: var(--mono); font-size: 12.5px; font-weight: 600; color: var(--faint); }
.waiting li:first-child .pos { color: var(--blue); }

/* Done */
.done { list-style: none; margin: 0; padding: 0; border-top: 1px solid var(--line-strong); }
.row { display: grid; grid-template-columns: minmax(0, 1fr) auto; gap: 0 10px; padding: 6px 0; border-bottom: 1px solid var(--line); font-size: 12.5px; }
.row-main { grid-column: 1 / -1; min-width: 0; }
.row-main p { margin: 0; }
.row .pr { font-size: 12px; }
.row .note, .row .who { color: var(--muted); font-size: 12px; }
.row time { grid-row: 1; grid-column: 2; color: var(--faint); font-size: 12px; white-space: nowrap; }
.badge { grid-row: 1; grid-column: 1; font-size: 11.5px; font-weight: 600; color: var(--muted); }
.badge::before { content: ""; display: inline-block; width: 7px; height: 7px; border-radius: 2px; margin-right: 6px; vertical-align: 0; background: var(--line-strong); }
.badge.shipped { color: var(--green); }
.badge.shipped::before { background: var(--green); }
.badge.backed_off { color: var(--amber-ink); }
.badge.backed_off::before { background: var(--amber); }
.badge.expired { color: var(--red); }
.badge.expired::before { background: var(--red); }

/* Terraform */
.terraform { margin-bottom: 16px; }
.claims { list-style: none; margin: 0; padding: 0; background: var(--panel); border: 1px solid var(--line); border-radius: 8px; box-shadow: var(--raise); overflow: hidden; }
.claim { display: flex; gap: 12px; align-items: flex-start; padding: 6px 12px 6px 14px; border-top: 1px solid var(--line); box-shadow: inset 3px 0 0 var(--blue); font-size: 12.5px; }
.claim:first-child { border-top: 0; }
.claim.applying { box-shadow: inset 3px 0 0 var(--amber); background: var(--amber-tint); }
.claim.waiting { box-shadow: inset 3px 0 0 var(--line-strong); background: var(--sunk); }
.claim-main { flex: 1; min-width: 0; }
.claim-main p { margin: 0; }
.claim-head { display: flex; flex-wrap: wrap; align-items: center; gap: 4px 10px; }
.chips { display: flex; flex-wrap: wrap; gap: 4px; }
.chip { font-weight: 600; font-size: 11.5px; color: var(--ink); background: var(--panel); border-color: var(--line-strong); padding: 0 5px; }
.chip.on { border-color: var(--amber); box-shadow: inset 0 -2px 0 var(--amber); }
.claim-state { color: var(--muted); font-size: 12px; }
.phase-applying { background: var(--amber); border-color: var(--amber); color: var(--on-amber); }
.purpose { display: inline; color: var(--ink); font-weight: 500; }
.claim .purpose::after { content: ""; margin-right: 10px; }
.tf-status, .claim .who { display: inline; color: var(--muted); font-size: 12px; }
.tf-status::after { content: ""; margin-right: 10px; }
.claim .who .conn { margin-left: 8px; }
.claim-body { margin-top: 2px; }
.release { flex: none; }
.tf-note { margin: 0 0 6px; padding: 5px 10px; border-radius: 6px; background: var(--amber-tint); border: 1px solid var(--amber); color: var(--ink); font-size: 12.5px; font-weight: 500; }
.tf-note::before { content: ""; display: inline-block; width: 7px; height: 7px; border-radius: 50%; margin-right: 7px; vertical-align: 1px; background: var(--amber); }
.tf-note.bad { background: var(--red-tint); border-color: var(--red); }
.tf-note.bad::before { background: var(--red); }

footer { color: var(--faint); font-size: 12px; margin-top: 24px; padding-top: 10px; border-top: 1px solid var(--line); }
@media (max-width: 900px) {
  .layout { grid-template-columns: minmax(0, 1fr); gap: 0; }
  .col-side .block { margin-bottom: 18px; }
}
@media (max-width: 560px) {
  .wrap { padding: 12px 16px 32px; }
  .pos { display: none; }
  .claim { flex-wrap: wrap; }
  .foot { flex-wrap: wrap; }
  .step { font-size: 0; }
  .step.now { font-size: 11.5px; white-space: nowrap; }
}
"#;

const JS: &str = r#"
(() => {
  const actor = document.getElementById('actor');
  const flash = document.getElementById('flash');
  try { actor.value = localStorage.getItem('deployQueueActor') || ''; } catch (e) {}
  actor.addEventListener('input', () => {
    try { localStorage.setItem('deployQueueActor', actor.value.trim()); } catch (e) {}
  });

  let flashTimer;
  const show = (message) => {
    flash.textContent = message;
    flash.hidden = false;
    clearTimeout(flashTimer);
    flashTimer = setTimeout(() => { flash.hidden = true; }, 6000);
  };

  const pad = (n) => String(n).padStart(2, '0');
  const fmtTime = (ts) => {
    const d = new Date(ts * 1000);
    const hm = pad(d.getHours()) + ':' + pad(d.getMinutes());
    if (d.toDateString() === new Date().toDateString()) return hm;
    return d.toLocaleDateString(undefined, { day: 'numeric', month: 'short' }) + ' ' + hm;
  };
  const fmtDur = (s) => {
    s = Math.max(0, Math.round(s));
    if (s < 60) return s + ' s';
    const m = Math.floor(s / 60);
    return m < 60 ? m + ' min' : Math.floor(m / 60) + ' h ' + (m % 60) + ' min';
  };

  let version = 0;
  let skew = 0;
  const refresh = () => {
    const root = document.getElementById('queue');
    const warn = Number(root.dataset.warn);
    const stale = Number(root.dataset.stale);
    const now = Date.now() / 1000 + skew;
    root.querySelectorAll('time[data-ts]').forEach((t) => {
      const ts = Number(t.dataset.ts);
      t.textContent = fmtTime(ts);
      t.title = new Date(ts * 1000).toString();
    });
    root.querySelectorAll('[data-seen]').forEach((el) => {
      const age = now - Number(el.dataset.seen);
      if (age < warn) {
        el.textContent = 'Connected';
        el.className = 'conn ok';
      } else {
        const then = el.dataset.keeps || 'expires after ' + fmtDur(stale);
        el.textContent = 'No client for ' + fmtDur(age) + '; ' + then;
        el.className = 'conn warn';
      }
    });
  };
  const adopt = (root) => {
    version = Number(root.dataset.version);
    skew = Number(root.dataset.now) - Date.now() / 1000;
    refresh();
  };
  const swap = (html) => {
    const tpl = document.createElement('template');
    tpl.innerHTML = html.trim();
    const next = tpl.content.firstElementChild;
    document.getElementById('queue').replaceWith(next);
    adopt(next);
  };
  adopt(document.getElementById('queue'));
  setInterval(refresh, 5000);

  const sleep = (ms) => new Promise((resolve) => setTimeout(resolve, ms));
  (async () => {
    for (;;) {
      try {
        const res = await fetch('/fragment?after=' + version + '&timeout=25', { cache: 'no-store' });
        if (!res.ok) throw new Error('HTTP ' + res.status);
        swap(await res.text());
      } catch (e) {
        await sleep(5000);
      }
    }
  })();

  document.addEventListener('click', async (event) => {
    const copy = event.target.closest('.copy');
    if (copy) {
      try {
        await navigator.clipboard.writeText(copy.dataset.copy || copy.textContent);
        copy.textContent = 'Copied';
        setTimeout(() => { copy.textContent = 'Copy resume command'; }, 2000);
      } catch (e) {
        show('Copy failed: select the command and copy it yourself.');
      }
      return;
    }
    const button = event.target.closest('button[data-action]');
    if (!button) return;
    if (button.dataset.action === 'pause' || button.dataset.action === 'unpause') {
      const who = actor.value.trim();
      if (!who) {
        show('Type your name in "Acting as" first.');
        actor.focus();
        return;
      }
      if (button.dataset.action === 'pause' && !button.classList.contains('armed')) {
        button.classList.add('armed');
        button.textContent = 'Pause it';
        setTimeout(() => { button.classList.remove('armed'); button.textContent = 'Pause the queue'; }, 4000);
        return;
      }
      button.disabled = true;
      try {
        const res = await fetch('/api/' + button.dataset.action, {
          method: 'POST',
          headers: { 'Content-Type': 'application/json' },
          body: JSON.stringify({ actor: who }),
        });
        if (!res.ok) {
          const json = await res.json().catch(() => ({}));
          show(json.error || 'HTTP ' + res.status);
        }
        const fresh = await fetch('/fragment', { cache: 'no-store' });
        if (fresh.ok) swap(await fresh.text());
      } catch (e) {
        show(String(e));
      } finally {
        button.disabled = false;
      }
      return;
    }
    const claim = button.closest('[data-claim]');
    const id = claim ? claim.dataset.claim : button.closest('[data-id]').dataset.id;
    const who = actor.value.trim();
    if (!who) {
      show('Type your name in "Acting as" first.');
      actor.focus();
      return;
    }
    let path;
    let body;
    if (button.dataset.action === 'move') {
      path = 'move';
      body = { to: button.dataset.to, actor: who };
    } else if (button.dataset.action === 'resume') {
      path = 'resume';
      body = { actor: who };
    } else if (button.dataset.action === 'release-claim') {
      if (!button.classList.contains('armed')) {
        button.classList.add('armed');
        button.textContent = 'Release it';
        setTimeout(() => { button.classList.remove('armed'); button.textContent = 'Release'; }, 4000);
        return;
      }
      path = 'release';
      body = { actor: who };
    } else {
      if (!button.classList.contains('armed')) {
        button.classList.add('armed');
        button.textContent = 'Put it on hold';
        setTimeout(() => { button.classList.remove('armed'); button.textContent = 'Put on hold'; }, 4000);
        return;
      }
      path = 'hold';
      body = { actor: who };
    }
    button.disabled = true;
    try {
      const res = await fetch((claim ? '/api/claims/' : '/api/entries/') + id + '/' + path, {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify(body),
      });
      if (!res.ok) {
        const json = await res.json().catch(() => ({}));
        show(json.error || 'HTTP ' + res.status);
      }
      const fresh = await fetch('/fragment', { cache: 'no-store' });
      if (fresh.ok) swap(await fresh.text());
    } catch (e) {
      show(String(e));
    } finally {
      button.disabled = false;
    }
  });
})();
"#;

#[cfg(test)]
mod tests {
    use super::{code_spans, esc, CSS};

    #[test]
    fn the_css_closes_every_block() {
        // An unclosed @media block once left the light theme with no styles at all
        let mut depth = 0i32;
        for c in CSS.chars() {
            match c {
                '{' => depth += 1,
                '}' => depth -= 1,
                _ => {}
            }
            assert!(depth >= 0, "a closing brace with nothing open");
        }
        assert_eq!(depth, 0, "a block is never closed");
    }

    #[test]
    fn footer_code_spans() {
        assert_eq!(code_spans("see `docs/a.md` & more"), "see <code>docs/a.md</code> &amp; more");
    }

    #[test]
    fn escapes_html() {
        assert_eq!(esc(r#"<a href="x">'&'</a>"#), "&lt;a href=&quot;x&quot;&gt;&#39;&amp;&#39;&lt;/a&gt;");
    }
}
