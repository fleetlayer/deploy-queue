//! The settings file: everything about one project's queue. The repository, the environments, the steps a branch
//! goes through while it holds the queue's environment, which CI jobs mean what, the claimable components, the
//! timings and where announcements go. Nothing project-specific lives in the code.

use std::collections::BTreeSet;
use std::path::{Path, PathBuf};
use std::sync::{Arc, RwLock};

use serde::Deserialize;

use crate::glob::Glob;

/// The settings this process runs with: one queue per process. Entries read from the database label their phases with
/// it. Tests share the example settings.
static CURRENT: RwLock<Option<Arc<Config>>> = RwLock::new(None);

/// The settings the process runs with, installed by `Config::install`.
pub fn current() -> Arc<Config> {
    CURRENT.read().expect("settings lock").clone().expect("the settings are installed before the queue is used")
}

/// Installs the example settings (`examples/deploy-queue.yaml`): for tests.
pub fn install_example() -> Arc<Config> {
    Config::parse(include_str!("../examples/deploy-queue.yaml"), Path::new("/tmp"))
        .expect("the example reads")
        .install()
}

#[derive(Debug, Clone)]
pub struct Config {
    /// The page's title.
    pub title: String,
    /// The environment one branch holds at a time (its `id`), e.g. staging.
    pub holds: String,
    /// Every environment the pipeline deploys to, in deploy order.
    pub environments: Vec<Environment>,
    /// The steps a branch goes through from taking the queue's environment until it's merged.
    pub steps: Vec<Step>,
    /// A job matching one of these that fails is a failed deploy.
    pub failure_jobs: Vec<Glob>,
    /// A job matching this that succeeds means the branch shipped (its merge), as well as the PR merging.
    pub shipped_job: Option<Glob>,
    pub ci: Ci,
    pub github: Option<GitHubConfig>,
    pub claims: Claims,
    pub timing: Timing,
    pub slack: Option<SlackConfig>,
    /// Where each entry's step notices go as signed webhooks (`webhook.rs`), when the queue doesn't run as a
    /// Fleetlayer plugin or its sessions are on another plane.
    pub webhook: Option<Arc<crate::webhook::WebhookConfig>>,
    /// The CLI agents use, as people should type it in announcements ("bin/deploy-queue").
    pub cli: String,
    /// How the report notice tells the holder to report its result, in Markdown: `{cli}` and `{pr}` are filled in.
    /// Each client names its own subcommands, so the server never guesses them.
    pub report_command: String,
    /// One line under the page: where the instructions for agents live.
    pub footer: String,
    /// What an entry's resume command must look like (the page offers it to copy into a terminal).
    pub resume_pattern: regex::Regex,
    pub server: Server,
    /// How it runs as a Fleetlayer plugin (`deploy-queue plugin`).
    pub fleetlayer: Fleetlayer,
}

/// The Fleetlayer side: the shared tool's socket, the lease kind that keeps entries alive, and the channels.
#[derive(Debug, Clone)]
pub struct Fleetlayer {
    /// The name the page is announced under (the gateway serves it at `<service>.<domain>`).
    pub service: String,
    /// Where `deploy-queue tool` reaches the running plugin. Only the node's Unix user can open it.
    pub socket: PathBuf,
    /// An entry's client is connected while its session holds a lease of this kind with `{"pr": "<number>"}`.
    pub lease_kind: String,
    /// The channel that kind's `lease.started` and `lease.ended` events go to (its `events:`).
    pub lease_channel: Option<String>,
    /// GitHub webhook events (statuses, check runs, pull requests): each one about a queued PR reads it again at once.
    pub ci_channel: Option<String>,
    /// Announcements (taking and releasing staging, deploys, shipping) are published here as events.
    pub announce_channel: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Environment {
    pub id: String,
    pub label: String,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum StepKind {
    /// Waits for someone's approval, in CI or in a deploy tool. Done once a later deploy step starts.
    Approval,
    /// A deploy to one or more environments, followed through its CI jobs.
    Deploy,
    /// A result the agent reports (staging QA): passed or failed.
    Report,
    /// Everything is live; the branch merges next.
    Merge,
}

#[derive(Debug, Clone)]
pub struct Step {
    /// Stored as the holder's phase. Keep it stable: renaming it makes holders show the first step until CI is read.
    pub id: String,
    pub kind: StepKind,
    /// Short, for the holder's track of steps ("Deploy staging").
    pub label: String,
    /// What the holder is doing during this step ("Deploying to staging").
    pub phase: String,
    /// For a report step: the phase when it failed ("QA failed: fixing").
    pub failed_phase: String,
    /// For a deploy step: the environments it deploys to. For an approval step: the environments of the deploy it
    /// approves (the next deploy step), filled in when the settings are read.
    pub environments: Vec<String>,
    /// For a deploy step: the CI jobs that make up the deploy. Any of them seen means it started.
    pub jobs: Vec<Glob>,
    /// For a deploy step: every one of these must have succeeded (and every matching job too) for it to be live.
    pub live: Vec<Glob>,
    /// For an approval step: where the approval happens, shown with the phase ("the deploy tool").
    pub approval_in: Option<String>,
}

#[derive(Debug, Clone)]
pub struct Ci {
    /// Commit status contexts that are CI jobs start with one of these; the rest is the job's name. A job name with
    /// slashes (`workflow/job`) is cut to its last part.
    pub status_prefixes: Vec<String>,
    /// Also read GitHub check runs (GitHub Actions jobs) as jobs.
    pub check_runs: bool,
    /// Jobs never read: ones that report success before anything happened (approval holds).
    pub ignore: Vec<Glob>,
}

#[derive(Clone)]
pub struct GitHubConfig {
    /// `owner/name`
    pub repo: String,
    pub token: Option<String>,
    /// Reads sign in as this GitHub App's installation, on the app's own allowance. Wins over `token`.
    pub app: Option<GitHubApp>,
}

#[derive(Clone)]
pub struct GitHubApp {
    pub id: String,
    pub private_key: String,
    /// Looked up from the repo when not given.
    pub installation_id: Option<i64>,
}

impl std::fmt::Debug for GitHubConfig {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("GitHubConfig")
            .field("repo", &self.repo)
            .field("token", &self.token.as_ref().map(|_| "…"))
            .field("app", &self.app.as_ref().map(|a| &a.id))
            .finish()
    }
}

impl GitHubConfig {
    /// The client the sync reads with: as the app if there is one, else with the token; none without either.
    pub fn client(&self) -> Option<crate::github::GitHub> {
        use crate::github::{Auth, GitHub};
        let auth = match (&self.app, &self.token) {
            (Some(app), _) => Auth::App(Box::new(
                crate::github_app::AppAuth::new(app.id.clone(), &app.private_key, app.installation_id)
                    .expect("the key was checked when the settings were read"),
            )),
            (None, Some(token)) => Auth::Token(token.clone()),
            (None, None) => return None,
        };
        Some(GitHub::new(auth, self.repo.clone()))
    }
}

#[derive(Debug, Clone)]
pub struct Claims {
    /// The section's title on the page ("Terraform").
    pub label: String,
    /// Which environment a component belongs to, for the rule that an apply and a deploy on one environment wait for
    /// each other. `{environment}` in a pattern stands for any environment's id.
    pub components: Vec<(String, Option<String>)>,
}

#[derive(Debug, Clone, Copy)]
pub struct Timing {
    /// The page and the CLI show a client as missing after this long.
    pub warn_after_secs: i64,
    /// A claim, or the entry holding the environment, with no client this long expires. A Waiting entry whose client
    /// has been gone this long is away: it keeps its place, and the turn passes to the next entry until it reconnects.
    pub stale_after_secs: i64,
    /// A Waiting entry with no client this long expires.
    pub waiting_stale_after_secs: i64,
    /// How often active PRs are read from GitHub.
    pub poll_secs: u64,
    /// After the queue runs again, an entry whose client hasn't reconnected keeps its place this long.
    pub resume_grace_secs: i64,
}

#[derive(Debug, Clone)]
pub struct SlackConfig {
    pub channel: String,
    pub token: String,
}

#[derive(Debug, Clone)]
pub struct Server {
    pub listen: String,
    pub database: PathBuf,
    /// Who may change the queue over HTTP.
    pub auth: Auth,
    /// The page's address as browsers see it (`https://deploy-queue.example.com`), when a proxy in front rewrites the
    /// Host header: a change from a browser must come from this origin. Without it, from the Host asked for.
    pub public_url: Option<String>,
    /// Which changes the HTTP API takes at all. In plugin mode, `people` (the page's signed-in people only) or `none`
    /// keeps every agent on the shared tool, where the access policy decides each call.
    pub writes: Writes,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Writes {
    /// Tokens' clients and signed-in people (or anyone, with auth: open).
    All,
    /// Only the people a signing-in proxy names (`auth: tokens` with `user_header`); tokens can't change anything.
    People,
    /// None: reads only.
    None,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Auth {
    /// Anyone who can reach the server: only on a private network that already decides who that is.
    Open,
    /// Agents send a token (`deploy-queue token add`); the page's person comes from a header a proxy in front sets
    /// after signing them in. Reads stay open to anyone who can reach it.
    Tokens { user_header: Option<String> },
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Raw {
    #[serde(default = "default_title")]
    title: String,
    holds: String,
    environments: Vec<RawEnvironment>,
    steps: Vec<RawStep>,
    #[serde(default)]
    failure_jobs: Vec<String>,
    shipped_job: Option<String>,
    #[serde(default)]
    ci: RawCi,
    github: Option<RawGitHub>,
    #[serde(default)]
    claims: RawClaims,
    #[serde(default)]
    timing: RawTiming,
    slack: Option<RawSlack>,
    webhook: Option<RawWebhook>,
    #[serde(default = "default_cli")]
    cli: String,
    report_command: Option<String>,
    #[serde(default)]
    footer: String,
    resume_pattern: Option<String>,
    #[serde(default)]
    server: RawServer,
    #[serde(default)]
    fleetlayer: RawFleetlayer,
}

#[derive(Deserialize, Default)]
#[serde(deny_unknown_fields)]
struct RawFleetlayer {
    service: Option<String>,
    socket: Option<PathBuf>,
    lease_kind: Option<String>,
    lease_channel: Option<String>,
    ci_channel: Option<String>,
    announce_channel: Option<String>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct RawEnvironment {
    id: String,
    label: Option<String>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct RawStep {
    id: String,
    kind: StepKind,
    label: String,
    phase: Option<String>,
    failed_phase: Option<String>,
    #[serde(default)]
    environments: Vec<String>,
    #[serde(default)]
    jobs: Vec<String>,
    #[serde(default)]
    live: Vec<String>,
    approval_in: Option<String>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct RawCi {
    #[serde(default)]
    status_prefixes: Vec<String>,
    #[serde(default)]
    check_runs: bool,
    #[serde(default)]
    ignore: Vec<String>,
}

impl Default for RawCi {
    fn default() -> Self {
        Self { status_prefixes: vec![], check_runs: true, ignore: vec![] }
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct RawGitHub {
    repo: String,
    /// A file holding the token, or else the variable it's in (default GITHUB_TOKEN).
    token_file: Option<PathBuf>,
    token_env: Option<String>,
    app: Option<RawGitHubApp>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct RawGitHubApp {
    id: u64,
    installation_id: Option<i64>,
    /// A file holding the app's private key (PEM), or else the variable it's in (default GITHUB_APP_PRIVATE_KEY).
    private_key_file: Option<PathBuf>,
    private_key_env: Option<String>,
}

#[derive(Deserialize, Default)]
#[serde(deny_unknown_fields)]
struct RawClaims {
    label: Option<String>,
    #[serde(default)]
    components: Vec<RawComponent>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct RawComponent {
    pattern: String,
    environment: Option<String>,
}

#[derive(Deserialize, Default)]
#[serde(deny_unknown_fields)]
struct RawTiming {
    warn_after: Option<String>,
    stale_after: Option<String>,
    waiting_stale_after: Option<String>,
    poll: Option<String>,
    resume_grace: Option<String>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct RawSlack {
    channel: String,
    token_file: Option<PathBuf>,
    token_env: Option<String>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct RawWebhook {
    url_file: Option<PathBuf>,
    url_env: Option<String>,
    secret_file: Option<PathBuf>,
    secret_env: Option<String>,
}

#[derive(Deserialize, Default)]
#[serde(deny_unknown_fields)]
struct RawServer {
    listen: Option<String>,
    database: Option<PathBuf>,
    auth: Option<String>,
    user_header: Option<String>,
    writes: Option<String>,
    public_url: Option<String>,
}

/// `cd ~/code/app && claude --resume 49c034c6-…`, `codex resume …`: a folder, then a harness resuming a session ID.
const DEFAULT_RESUME: &str = r"(cd [A-Za-z0-9_./~ -]{1,200} && )?(claude --resume|codex resume) [A-Za-z0-9_-]{1,80}";

fn default_title() -> String {
    "Deploy queue".into()
}

fn default_cli() -> String {
    "deploy-queue".into()
}

/// The report notice's command when the settings don't name one.
pub const DEFAULT_REPORT_COMMAND: &str = "`{cli} qa {pr} passed|failed`";

/// `90s`, `5m`, `2h`, `1d`, or plain seconds.
pub fn parse_duration(s: &str) -> Result<i64, String> {
    let s = s.trim();
    let (number, unit) = s.split_at(s.find(|c: char| !c.is_ascii_digit()).unwrap_or(s.len()));
    let n: i64 = number.parse().map_err(|_| format!("{s:?} isn't a duration like 90s, 5m or 2h"))?;
    let unit = match unit.trim() {
        "" | "s" => 1,
        "m" => 60,
        "h" => 3600,
        "d" => 86400,
        _ => return Err(format!("{s:?} isn't a duration like 90s, 5m or 2h")),
    };
    Ok(n * unit)
}

impl Config {
    /// Makes these the settings the process runs with (`current`).
    pub fn install(self) -> Arc<Config> {
        let config = Arc::new(self);
        *CURRENT.write().expect("settings lock") = Some(config.clone());
        config
    }

    pub fn load(path: &Path) -> Result<Self, String> {
        let text = std::fs::read_to_string(path).map_err(|e| format!("reading {}: {e}", path.display()))?;
        Self::parse(&text, path.parent().unwrap_or(Path::new(".")))
    }

    /// Reads settings from YAML. Relative paths are relative to `base` (the settings file's folder).
    pub fn parse(text: &str, base: &Path) -> Result<Self, String> {
        let raw: Raw = yaml_serde::from_str(text).map_err(|e| format!("settings: {e}"))?;
        let mut problems = Vec::new();

        let environments: Vec<Environment> = raw
            .environments
            .into_iter()
            .map(|e| Environment { label: e.label.unwrap_or_else(|| title_case(&e.id)), id: e.id })
            .collect();
        let env_ids: BTreeSet<&str> = environments.iter().map(|e| e.id.as_str()).collect();
        if env_ids.len() != environments.len() {
            problems.push("environments: an id is used twice".to_string());
        }
        for e in &environments {
            if !valid_id(&e.id) {
                problems.push(format!("environments: {:?} isn't an id (lower case letters, digits, - and _)", e.id));
            }
        }
        if !env_ids.contains(raw.holds.as_str()) {
            problems.push(format!("holds: {:?} isn't one of the environments", raw.holds));
        }

        let mut steps = Vec::with_capacity(raw.steps.len());
        let mut step_ids = BTreeSet::new();
        for s in raw.steps {
            if !valid_id(&s.id) || ["waiting", "on_hold", "deploy_failed", "report_failed"].contains(&s.id.as_str()) {
                problems.push(format!("steps: {:?} can't be a step's id", s.id));
            }
            if !step_ids.insert(s.id.clone()) {
                problems.push(format!("steps: {:?} is used twice", s.id));
            }
            for e in &s.environments {
                if !env_ids.contains(e.as_str()) {
                    problems.push(format!("steps: {}: {e:?} isn't one of the environments", s.id));
                }
            }
            if s.kind == StepKind::Deploy {
                if s.environments.is_empty() {
                    problems.push(format!("steps: {}: a deploy step names its environments", s.id));
                }
                if s.jobs.is_empty() {
                    problems.push(format!("steps: {}: a deploy step names its jobs", s.id));
                }
            }
            let jobs = globs(&s.jobs, &mut problems);
            let live = globs(&s.live, &mut problems);
            steps.push(Step {
                phase: s.phase.unwrap_or_else(|| s.label.clone()),
                failed_phase: s.failed_phase.unwrap_or_else(|| format!("{}: failed", s.label)),
                id: s.id,
                kind: s.kind,
                label: s.label,
                environments: s.environments,
                jobs,
                live,
                approval_in: s.approval_in,
            });
        }
        if steps.is_empty() {
            problems.push("steps: at least one".into());
        }
        if steps.iter().filter(|s| s.kind == StepKind::Report).count() > 1 {
            problems.push("steps: one report step at most".into());
        }
        // An approval approves the next deploy: it waits on (and holds) that deploy's environments
        for i in 0..steps.len() {
            if steps[i].kind == StepKind::Approval && steps[i].environments.is_empty() {
                if let Some(next) = steps[i + 1..].iter().find(|s| s.kind == StepKind::Deploy) {
                    steps[i].environments = next.environments.clone();
                }
            }
        }

        let failure_jobs = globs(&raw.failure_jobs, &mut problems);
        let shipped_job = raw.shipped_job.as_deref().map(Glob::new);
        let ci = Ci {
            status_prefixes: raw.ci.status_prefixes,
            check_runs: raw.ci.check_runs,
            ignore: globs(&raw.ci.ignore, &mut problems),
        };

        let github = match raw.github {
            None => None,
            Some(g) => {
                if g.repo.split('/').count() != 2 {
                    problems.push(format!("github: repo {:?} isn't owner/name", g.repo));
                }
                let app = g.app.and_then(|a| {
                    let env = a.private_key_env.as_deref().or(Some("GITHUB_APP_PRIVATE_KEY"));
                    let Some(private_key) = secret(a.private_key_file, env, base, &mut problems) else {
                        problems
                            .push("github: app: no private key (private_key_file, or GITHUB_APP_PRIVATE_KEY)".into());
                        return None;
                    };
                    let id = a.id.to_string();
                    if let Err(e) = crate::github_app::AppAuth::new(id.clone(), &private_key, a.installation_id) {
                        problems.push(format!("github: app: {e}"));
                        return None;
                    }
                    Some(GitHubApp { id, private_key, installation_id: a.installation_id })
                });
                if app.is_some() && (g.token_file.is_some() || g.token_env.is_some()) {
                    problems.push("github: give a token or an app, not both".into());
                }
                let token = secret(g.token_file, g.token_env.as_deref().or(Some("GITHUB_TOKEN")), base, &mut problems);
                Some(GitHubConfig { repo: g.repo, token, app })
            }
        };

        let mut components = Vec::new();
        for c in raw.claims.components {
            if let Some(e) = &c.environment {
                if !env_ids.contains(e.as_str()) {
                    problems.push(format!("claims: {}: {e:?} isn't one of the environments", c.pattern));
                }
            } else if !c.pattern.contains("{environment}") {
                problems.push(format!("claims: {}: give an environment, or {{environment}} in the pattern", c.pattern));
            }
            components.push((c.pattern, c.environment));
        }
        let claims = Claims { label: raw.claims.label.unwrap_or_else(|| "Claims".into()), components };

        let dur = |v: &Option<String>, default: i64, name: &str, problems: &mut Vec<String>| match v {
            None => default,
            Some(v) => parse_duration(v).unwrap_or_else(|e| {
                problems.push(format!("timing: {name}: {e}"));
                default
            }),
        };
        let timing = Timing {
            warn_after_secs: dur(&raw.timing.warn_after, 120, "warn_after", &mut problems),
            stale_after_secs: dur(&raw.timing.stale_after, 300, "stale_after", &mut problems),
            waiting_stale_after_secs: dur(
                &raw.timing.waiting_stale_after,
                12 * 3600,
                "waiting_stale_after",
                &mut problems,
            ),
            poll_secs: dur(&raw.timing.poll, 30, "poll", &mut problems).max(5) as u64,
            resume_grace_secs: dur(&raw.timing.resume_grace, 3600, "resume_grace", &mut problems),
        };
        if timing.warn_after_secs >= timing.stale_after_secs {
            problems.push("timing: warn_after must be less than stale_after".into());
        }
        if timing.waiting_stale_after_secs < timing.stale_after_secs {
            problems.push("timing: waiting_stale_after can't be less than stale_after".into());
        }

        let slack = match raw.slack {
            None => None,
            Some(s) => {
                let token =
                    secret(s.token_file, s.token_env.as_deref().or(Some("SLACK_BOT_TOKEN")), base, &mut problems);
                match token {
                    Some(token) => Some(SlackConfig { channel: s.channel, token }),
                    None => {
                        problems.push("slack: no token (token_file, or SLACK_BOT_TOKEN)".into());
                        None
                    }
                }
            }
        };

        let webhook = match raw.webhook {
            None => None,
            Some(w) => {
                let url =
                    secret(w.url_file, w.url_env.as_deref().or(Some("DEPLOY_QUEUE_WEBHOOK_URL")), base, &mut problems);
                let key = secret(
                    w.secret_file,
                    w.secret_env.as_deref().or(Some("DEPLOY_QUEUE_WEBHOOK_SECRET")),
                    base,
                    &mut problems,
                );
                let repo = github.as_ref().map(|g: &GitHubConfig| g.repo.clone());
                match (url, key, repo) {
                    (Some(url), Some(secret), Some(repo)) => {
                        if !url.starts_with("https://") && !url.starts_with("http://") {
                            problems.push("webhook: the URL must start with https:// or http://".into());
                        }
                        Some(Arc::new(crate::webhook::WebhookConfig { url, secret, repo }))
                    }
                    (None, ..) => {
                        problems.push("webhook: no URL (url_file, or DEPLOY_QUEUE_WEBHOOK_URL)".into());
                        None
                    }
                    (_, None, _) => {
                        problems
                            .push("webhook: no signing secret (secret_file, or DEPLOY_QUEUE_WEBHOOK_SECRET)".into());
                        None
                    }
                    (.., None) => {
                        problems.push("webhook: needs github.repo, to name each PR".into());
                        None
                    }
                }
            }
        };

        let auth = match raw.server.auth.as_deref().unwrap_or("tokens") {
            "open" => Auth::Open,
            "tokens" => Auth::Tokens { user_header: raw.server.user_header },
            other => {
                problems.push(format!("server: auth is open or tokens, not {other:?}"));
                Auth::Open
            }
        };
        let writes = match raw.server.writes.as_deref().unwrap_or("all") {
            "all" => Writes::All,
            "people" => Writes::People,
            "none" => Writes::None,
            other => {
                problems.push(format!("server: writes is all, people or none, not {other:?}"));
                Writes::All
            }
        };
        if writes == Writes::People && !matches!(auth, Auth::Tokens { user_header: Some(_) }) {
            problems.push("server: writes: people needs auth: tokens with a user_header".into());
        }
        let database = raw.server.database.unwrap_or_else(|| "deploy-queue.sqlite3".into());
        let server = Server {
            listen: raw.server.listen.unwrap_or_else(|| "127.0.0.1:8080".into()),
            database: if database.is_absolute() { database } else { base.join(database) },
            auth,
            writes,
            public_url: raw.server.public_url,
        };

        let report_command = raw.report_command.unwrap_or_else(|| DEFAULT_REPORT_COMMAND.into());
        if !report_command.contains("{pr}") {
            problems.push(format!("report_command: {report_command:?} doesn't name the PR ({{pr}})"));
        }
        let resume_pattern = raw.resume_pattern.as_deref().unwrap_or(DEFAULT_RESUME);
        let resume_pattern = regex::Regex::new(&format!("^(?:{resume_pattern})$")).unwrap_or_else(|e| {
            problems.push(format!("resume_pattern: {e}"));
            regex::Regex::new(&format!("^(?:{DEFAULT_RESUME})$")).expect("the default pattern")
        });
        let f = raw.fleetlayer;
        let socket = f.socket.unwrap_or_else(|| "deploy-queue.sock".into());
        let fleetlayer = Fleetlayer {
            service: f.service.unwrap_or_else(|| "deploy-queue".into()),
            socket: if socket.is_absolute() { socket } else { base.join(socket) },
            lease_kind: f.lease_kind.unwrap_or_else(|| "deploy-queue".into()),
            lease_channel: f.lease_channel,
            ci_channel: f.ci_channel,
            announce_channel: f.announce_channel,
        };
        if !problems.is_empty() {
            return Err(problems.join("\n"));
        }
        Ok(Config {
            title: raw.title,
            holds: raw.holds,
            environments,
            steps,
            failure_jobs,
            shipped_job,
            ci,
            github,
            claims,
            timing,
            slack,
            webhook,
            cli: raw.cli,
            report_command,
            footer: raw.footer,
            resume_pattern,
            server,
            fleetlayer,
        })
    }

    pub fn environment(&self, id: &str) -> Option<&Environment> {
        self.environments.iter().find(|e| e.id == id)
    }

    /// The label of the environment one branch holds ("Staging").
    pub fn holds_label(&self) -> &str {
        self.environment(&self.holds).map(|e| e.label.as_str()).unwrap_or(&self.holds)
    }

    pub fn step(&self, id: &str) -> Option<(usize, &Step)> {
        self.steps.iter().enumerate().find(|(_, s)| s.id == id)
    }

    pub fn report_step(&self) -> Option<(usize, &Step)> {
        self.steps.iter().enumerate().find(|(_, s)| s.kind == StepKind::Report)
    }

    /// "Staging", "US and EU", "staging, US and EU"
    pub fn environments_label<S: AsRef<str>>(&self, ids: &[S]) -> String {
        let labels: Vec<&str> = ids
            .iter()
            .map(|id| self.environment(id.as_ref()).map(|e| e.label.as_str()).unwrap_or(id.as_ref()))
            .collect();
        join_and(&labels)
    }

    /// Which environment a claimable component belongs to, if any.
    pub fn component_environment(&self, component: &str) -> Option<&str> {
        for (pattern, environment) in &self.claims.components {
            match environment {
                Some(e) if Glob::new(pattern).matches(component) => return self.environment(e).map(|e| e.id.as_str()),
                Some(_) => {}
                None => {
                    for e in &self.environments {
                        if Glob::new(&pattern.replace("{environment}", &e.id)).matches(component) {
                            return Some(&e.id);
                        }
                    }
                }
            }
        }
        None
    }

    /// Environment ids in deploy order, keeping only those in `wanted`.
    pub fn in_deploy_order<'a>(&'a self, wanted: &BTreeSet<&str>) -> Vec<&'a str> {
        self.environments.iter().map(|e| e.id.as_str()).filter(|id| wanted.contains(id)).collect()
    }

    /// Whether a CI job is one the queue reads.
    pub fn reads_job(&self, job: &str) -> bool {
        !self.ci.ignore.iter().any(|g| g.matches(job))
    }
}

/// "a", "a and b", "a, b and c"
pub fn join_and(items: &[&str]) -> String {
    match items {
        [] => String::new(),
        [one] => one.to_string(),
        [rest @ .., last] => format!("{} and {last}", rest.join(", ")),
    }
}

fn title_case(id: &str) -> String {
    let mut c = id.chars();
    match c.next() {
        Some(f) => f.to_uppercase().collect::<String>() + c.as_str(),
        None => String::new(),
    }
}

fn valid_id(id: &str) -> bool {
    !id.is_empty() && id.chars().all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == '-' || c == '_')
}

fn globs(patterns: &[String], problems: &mut Vec<String>) -> Vec<Glob> {
    patterns
        .iter()
        .filter_map(|p| {
            if p.trim().is_empty() {
                problems.push("an empty job pattern".into());
                None
            } else {
                Some(Glob::new(p))
            }
        })
        .collect()
}

/// A secret from a file (trimmed), or else from an environment variable. Never from the settings file itself.
fn secret(file: Option<PathBuf>, env: Option<&str>, base: &Path, problems: &mut Vec<String>) -> Option<String> {
    if let Some(file) = file {
        let path = if file.is_absolute() { file } else { base.join(file) };
        return match std::fs::read_to_string(&path) {
            Ok(s) if !s.trim().is_empty() => Some(s.trim().to_string()),
            Ok(_) => {
                problems.push(format!("{} is empty", path.display()));
                None
            }
            Err(e) => {
                problems.push(format!("reading {}: {e}", path.display()));
                None
            }
        };
    }
    env.and_then(|name| std::env::var(name).ok()).filter(|v| !v.trim().is_empty())
}

#[cfg(test)]
mod tests {
    use super::*;

    pub const EXAMPLE: &str = include_str!("../examples/deploy-queue.yaml");

    /// The webhook's URL and secret come from files (or variables), never the settings themselves.
    #[test]
    fn a_webhook_reads_its_url_and_secret_from_files() {
        let dir = std::env::temp_dir().join(format!("dq-webhook-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        std::fs::write(dir.join("url"), "https://hooks.example.com/h/abc\n").unwrap();
        std::fs::write(dir.join("secret"), "whsec_c2VjcmV0").unwrap();
        let with = |w: &str| format!("{EXAMPLE}\nwebhook:\n{w}");
        let c = Config::parse(&with("  url_file: url\n  secret_file: secret\n"), &dir).unwrap();
        let w = c.webhook.unwrap();
        assert_eq!(
            (w.url.as_str(), w.secret.as_str(), w.repo.as_str()),
            ("https://hooks.example.com/h/abc", "whsec_c2VjcmV0", "example-org/web-app")
        );
        let e = Config::parse(&with("  url_file: url\n  secret_env: DQ_TEST_NOT_SET\n"), &dir).unwrap_err();
        assert!(e.contains("webhook: no signing secret"), "{e}");
        std::fs::write(dir.join("ftp"), "ftp://x").unwrap();
        let e = Config::parse(&with("  url_file: ftp\n  secret_file: secret\n"), &dir).unwrap_err();
        assert!(e.contains("https://"), "{e}");
        assert!(Config::parse(EXAMPLE, &dir).unwrap().webhook.is_none());
        std::fs::remove_dir_all(&dir).unwrap();
    }

    /// The report notice's command comes from the settings, with `{cli}` and `{pr}` filled in by the notice.
    #[test]
    fn the_report_command_is_a_setting() {
        let c = Config::parse(EXAMPLE, Path::new("/tmp")).unwrap();
        assert_eq!(c.report_command, DEFAULT_REPORT_COMMAND);
        let set = format!("{EXAMPLE}\nreport_command: \"`{{cli}} qa-passed {{pr}}`\"\n");
        assert_eq!(Config::parse(&set, Path::new("/tmp")).unwrap().report_command, "`{cli} qa-passed {pr}`");
        let e = Config::parse(&format!("{EXAMPLE}\nreport_command: \"{{cli}} qa\"\n"), Path::new("/tmp")).unwrap_err();
        assert!(e.contains("report_command"), "{e}");
    }

    #[test]
    fn the_example_reads() {
        let c = Config::parse(EXAMPLE, Path::new("/tmp")).unwrap();
        assert_eq!(c.holds_label(), "Staging");
        assert_eq!(c.steps.len(), 6);
        // The production approval waits on the production deploy's environments
        assert_eq!(c.step("awaiting_production_approval").unwrap().1.environments, ["us", "eu"]);
        assert_eq!(c.component_environment("racks/us"), Some("us"));
        assert_eq!(c.component_environment("resources/staging"), Some("staging"));
        assert_eq!(c.component_environment("dns"), None);
        assert_eq!(c.environments_label(&["us", "eu"]), "US and EU");
    }

    #[test]
    fn lists_every_problem() {
        let e = Config::parse(
            "holds: nowhere\nenvironments: [{id: a}, {id: a}]\nsteps: [{id: waiting, kind: deploy, label: X}]\n",
            Path::new("/tmp"),
        )
        .unwrap_err();
        assert!(e.contains("used twice"), "{e}");
        assert!(e.contains("holds"), "{e}");
        assert!(e.contains("can't be a step's id"), "{e}");
        assert!(e.contains("names its jobs"), "{e}");
    }

    #[test]
    fn durations() {
        assert_eq!(parse_duration("90s"), Ok(90));
        assert_eq!(parse_duration("5m"), Ok(300));
        assert_eq!(parse_duration("2h"), Ok(7200));
        assert_eq!(parse_duration("30"), Ok(30));
        assert!(parse_duration("soon").is_err());
    }
}
