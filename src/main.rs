use std::path::PathBuf;
use std::time::Duration;

use clap::{Parser, Subcommand};
use deploy_queue::config::Config;
use deploy_queue::github::GitHub;
use deploy_queue::routes::router;
use deploy_queue::slack::Slack;
use deploy_queue::state::AppState;
use deploy_queue::time::now;
use deploy_queue::{auth, queue};
use rusqlite::Connection;
use tokio::signal::unix::{signal, SignalKind};
use tracing_subscriber::EnvFilter;

#[derive(Parser)]
#[command(
    name = "deploy-queue",
    version,
    about = "Branches take turns on a shared environment, and a page shows where each one is"
)]
struct Cli {
    /// The settings file
    #[arg(long, short, global = true, env = "DEPLOY_QUEUE_CONFIG", default_value = "deploy-queue.yaml")]
    config: PathBuf,
    #[command(subcommand)]
    command: Command,
}

#[derive(Subcommand)]
enum Command {
    /// Run the server: the page, the API, and the GitHub sync
    Serve,
    /// Run as a Fleetlayer plugin: the server, plus the shared tool's socket, lease-kept entries, CI events,
    /// announcements as events and turn messages (the node starts this; see the README)
    Plugin,
    /// The MCP server a Fleetlayer node shares with agents, one process per connection (the node starts this)
    Tool {
        /// The caller the control plane recorded: `{caller}` in node.yaml
        #[arg(long)]
        caller: String,
    },
    /// Check the settings file and list every problem
    Check,
    /// Run beside another deploy queue server and report where this version would show a different phase or CI
    /// (reads that server's /api/queue and GitHub; changes nothing)
    Compare {
        /// The other server's address, e.g. http://deploy-queue-old:8080
        #[arg(long)]
        with: String,
    },
    /// Tokens for clients that change the queue over HTTP (server.auth: tokens)
    Token {
        #[command(subcommand)]
        command: TokenCommand,
    },
}

#[derive(Subcommand)]
enum TokenCommand {
    /// Make a token for a client and print it, once: only its hash is kept
    Add { name: String },
    /// List the clients that have tokens, and when each last changed the queue
    List,
    /// Remove a client's token
    Remove { name: String },
}

#[tokio::main]
async fn main() {
    if let Err(e) = run(Cli::parse()).await {
        eprintln!("deploy-queue: {e}");
        std::process::exit(1);
    }
}

async fn run(cli: Cli) -> Result<(), Box<dyn std::error::Error>> {
    let config = Config::load(&cli.config)?;
    match cli.command {
        Command::Check => {
            println!(
                "{}: fine ({} steps, {} environments).",
                cli.config.display(),
                config.steps.len(),
                config.environments.len()
            );
            Ok(())
        }
        Command::Token { command } => {
            let config = config.install();
            let conn = open(&config)?;
            match command {
                TokenCommand::Add { name } => {
                    let token = auth::add(&conn, &name, now())?;
                    eprintln!("A token for {name}. It's shown once: keep it in the client's secrets, never in a repo.");
                    println!("{token}");
                }
                TokenCommand::List => {
                    for t in auth::list(&conn)? {
                        let used = t.last_used_at.map(deploy_queue::time::fmt_utc).unwrap_or_else(|| "never".into());
                        println!("{}\tmade {}\tlast used {used}", t.name, deploy_queue::time::fmt_utc(t.created_at));
                    }
                }
                TokenCommand::Remove { name } => {
                    if !auth::remove(&conn, &name)? {
                        return Err(format!("no token named {name}").into());
                    }
                    println!("Removed {name}'s token.");
                }
            }
            Ok(())
        }
        Command::Serve => {
            init_logs();
            let config = config.install();
            let (state, _, _) = start(config.clone()).await?;
            deploy_queue::steps::spawn(state, webhook_sink(&config).into_iter().collect());
            std::future::pending::<()>().await;
            Ok(())
        }
        Command::Plugin => {
            init_logs();
            let config = config.install();
            let (state, addr, github) = start(config.clone()).await?;
            let socket = config.fleetlayer.socket.clone();
            let socket_state = state.clone();
            tokio::spawn(async move {
                if let Err(e) = deploy_queue::fleet::serve_socket(socket_state, &socket).await {
                    tracing::error!(error = %e, socket = %socket.display(), "the shared tool's socket failed");
                    std::process::exit(1);
                }
            });
            // Each step goes to its entry's session through the node, and to the webhook when there is one
            let (tx, rx) = tokio::sync::mpsc::unbounded_channel();
            let sinks = std::iter::once(tx).chain(webhook_sink(&config)).collect();
            deploy_queue::steps::spawn(state.clone(), sinks);
            let plugin = deploy_queue::fleet::Plugin::new(state, config, github, format!("http://{addr}"), rx);
            fleetlayer_plugin::serve_stdio(std::sync::Arc::new(plugin)).await;
            // The node closed stdin: it's stopping the plugin
            Ok(())
        }
        Command::Tool { caller } => {
            deploy_queue::tool::run(config.fleetlayer.socket.clone(), caller).await;
            Ok(())
        }
        Command::Compare { with } => {
            init_logs();
            let config = config.install();
            let github = config
                .github
                .as_ref()
                .and_then(|g| g.client())
                .ok_or("compare reads GitHub: set github in the settings, with a token or an app")?;
            deploy_queue::compare::run(&config, &github, &with).await
        }
    }
}

/// The webhook's sender, when the settings have one.
fn webhook_sink(config: &Config) -> Option<tokio::sync::mpsc::UnboundedSender<deploy_queue::steps::Notice>> {
    let webhook = config.webhook.clone()?;
    let (tx, rx) = tokio::sync::mpsc::unbounded_channel();
    deploy_queue::webhook::spawn(webhook, rx);
    Some(tx)
}

fn open(config: &Config) -> Result<Connection, Box<dyn std::error::Error>> {
    let path = &config.server.database;
    let conn = Connection::open(path).map_err(|e| format!("opening {}: {e}", path.display()))?;
    queue::migrate(&conn)?;
    Ok(conn)
}

/// Logs go to stderr: a plugin's stdout is its JSON-RPC to the node.
fn init_logs() {
    tracing_subscriber::fmt()
        .with_env_filter(EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("info")))
        .with_writer(std::io::stderr)
        .init();
}

/// Opens the database and starts the page and API, the reaper and the GitHub sync. Returns the address it listens
/// on (the settings' `server.listen`, whose port may be 0).
async fn start(
    config: std::sync::Arc<Config>,
) -> Result<(AppState, std::net::SocketAddr, Option<GitHub>), Box<dyn std::error::Error>> {
    let slack = config.slack.as_ref().map(|s| Slack::new(s.token.clone(), s.channel.clone()));
    // Without a token, phases change only when agents take the environment and report
    let github = config.github.as_ref().and_then(|g| g.client());
    if config.github.is_some() && github.is_none() {
        tracing::warn!("github: no token or app, so phases change only when agents take the environment and report");
    }
    let conn = open(&config)?;
    let state = AppState::new(conn, config.clone(), slack.clone(), now())?;
    tracing::info!(
        listen = %config.server.listen,
        database = %config.server.database.display(),
        slack = slack.is_some(),
        github = github.is_some(),
        auth = ?config.server.auth,
        "starting"
    );

    let reaper = state.clone();
    tokio::spawn(async move {
        let mut tick = tokio::time::interval(Duration::from_secs(5));
        loop {
            tick.tick().await;
            if let Err(e) = reaper.reap(now()) {
                tracing::error!(error = %e, "reaping stale entries failed");
            }
        }
    });

    let github_for_plugin = github.clone();
    if let Some(github) = github {
        let poller = state.clone();
        let every = config.timing.poll_secs;
        tokio::spawn(async move {
            let mut tick = tokio::time::interval(Duration::from_secs(every));
            // Every poll reads the entry that holds the environment and the next in line: their phases move the queue
            // on. The other waiting entries only show their CI, and an expired one only waits for its PR to merge:
            // every 5 minutes is soon enough for both, and keeps a long queue inside the token's hourly allowance.
            let all_every = (300 / every).max(1);
            let mut n = 0u64;
            loop {
                tick.tick().await;
                if n.is_multiple_of(all_every) {
                    poller.sync_github(&github).await;
                    poller.sync_expired(&github).await;
                } else {
                    poller.sync_front(&github).await;
                }
                n = n.wrapping_add(1);
            }
        });
    }

    // PID 1 in a container ignores SIGTERM unless it handles it. Long-polls just drop: clients reconnect, and the
    // restart gives every entry a fresh window to do so.
    tokio::spawn(async {
        let mut term = signal(SignalKind::terminate()).expect("installing the SIGTERM handler");
        tokio::select! {
            _ = term.recv() => {}
            _ = tokio::signal::ctrl_c() => {}
        }
        tracing::info!("shutting down");
        std::process::exit(0);
    });

    let listener = tokio::net::TcpListener::bind(&config.server.listen).await?;
    let addr = listener.local_addr()?;
    let app = router(state.clone());
    tokio::spawn(async move {
        if let Err(e) = axum::serve(listener, app).await {
            tracing::error!(error = %e, "the server stopped");
            std::process::exit(1);
        }
    });
    Ok((state, addr, github_for_plugin))
}
