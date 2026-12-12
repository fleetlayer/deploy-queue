//! `deploy-queue tool --caller <who>`: the MCP server a Fleetlayer node shares with agents, one process per
//! connection. The node passes the caller the control plane recorded (`{caller}` in `node.yaml`), never anything the
//! agent says; each tool call goes to the running plugin over its Unix socket with that caller.

use std::path::{Path, PathBuf};

use serde_json::{json, Value};
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::sync::mpsc;

/// One request to the plugin's socket: its `result`, or its `error` as an error.
pub async fn ask(socket: &Path, op: &str, caller: &str, args: Value) -> Result<Value, String> {
    let stream = tokio::net::UnixStream::connect(socket)
        .await
        .map_err(|e| format!("can't reach the deploy queue at {} ({e}): is its plugin running?", socket.display()))?;
    let (r, mut w) = stream.into_split();
    let req = json!({"op": op, "caller": caller, "args": args});
    w.write_all(format!("{req}\n").as_bytes()).await.map_err(|e| e.to_string())?;
    let mut lines = BufReader::new(r).lines();
    let line = lines.next_line().await.map_err(|e| e.to_string())?.ok_or("the deploy queue closed the connection")?;
    let v: Value = serde_json::from_str(&line).map_err(|e| e.to_string())?;
    match v.get("error").and_then(Value::as_str) {
        Some(e) => Err(e.to_string()),
        None => Ok(v["result"].clone()),
    }
}

const TOOLS: &[(&str, &str)] = &[
    ("queue", "The whole queue: who holds the environment, who waits, what's on hold, what finished, and the claims."),
    ("join", "Join the end of the line with a PR, once your person says the branch is ready. Then take a lease of the \
              queue's kind with {\"pr\": \"<number>\"} and keep it while you're in the queue: it keeps your entry alive."),
    ("wait", "Wait until it's the PR's turn (or it leaves the queue, is put on hold, or the queue is paused)."),
    ("take", "Take the environment, when it's the PR's turn."),
    ("deploy", "Right before an approval: the environments the deploy is for (racks). Refused while a claim's apply runs \
                there, or while a claim for this PR covers them (apply it first). cancel: true takes back a deploy started \
                by mistake, so applies there can go ahead."),
    ("status", "A note under the PR's phase (rebasing, fixing a flaky spec), and its new commit (sha) after a push."),
    ("qa", "The report step's result: passed or failed (with a note saying what failed)."),
    ("release", "Give the environment back: shipped, or backed_off with a note."),
    ("leave", "Leave the line: the branch isn't ready after all."),
    ("hold", "Put an entry on hold (its owner is away). Only when your person asks."),
    ("resume", "Put an entry on hold back. Only when your person asks."),
    ("move", "Move an entry in Waiting: top, up, down, bottom or a position. Only when your person asks."),
    ("pause", "Pause the whole queue (overnight, say), with a note. Only when your person asks."),
    ("unpause", "Run the queue again. Only when your person asks."),
];

fn schema(name: &str) -> Value {
    let pr = json!({"type": "integer", "description": "The PR's number"});
    let note = json!({"type": "string"});
    let props = match name {
        "queue" | "unpause" => json!({}),
        "pause" => json!({"note": note}),
        "join" => json!({
            "pr_number": pr, "pr_url": {"type": "string"}, "pr_title": {"type": "string"},
            "branch": {"type": "string"}, "sha": {"type": "string"},
            "summary": {"type": "string", "description": "What the branch does, and what its QA covers"},
            "resume": {"type": "string", "description": "The command that resumes this session"},
            "person": {"type": "string", "description": "Who you work for"}
        }),
        "deploy" => {
            json!({"pr": pr, "racks": {"type": "array", "items": {"type": "string"}}, "cancel": {"type": "boolean"}})
        }
        "status" => json!({"pr": pr, "status": note, "sha": {"type": "string"}}),
        "qa" => json!({"pr": pr, "result": {"type": "string", "enum": ["passed", "failed"]}, "note": note,
                       "sha": {"type": "string"}}),
        "release" => json!({"pr": pr, "outcome": {"type": "string", "enum": ["shipped", "backed_off"]}, "note": note}),
        "move" => json!({"pr": pr, "to": {"type": "string"}}),
        _ => json!({"pr": pr, "note": note}),
    };
    let required: Vec<&str> = match name {
        "queue" | "pause" | "unpause" => vec![],
        "join" => vec!["pr_number", "pr_url", "pr_title", "branch", "sha", "summary"],
        "deploy" => vec!["pr"],
        "status" => vec!["pr", "status"],
        "qa" => vec!["pr", "result"],
        "release" => vec!["pr", "outcome"],
        "move" => vec!["pr", "to"],
        _ => vec!["pr"],
    };
    json!({"type": "object", "properties": props, "required": required})
}

pub fn tools() -> Value {
    json!({"tools": TOOLS.iter().map(|(name, description)| json!({
        "name": name, "description": description, "inputSchema": schema(name)
    })).collect::<Vec<_>>()})
}

/// Serves MCP on stdio until the caller closes it.
pub async fn run(socket: PathBuf, caller: String) {
    let (tx, mut rx) = mpsc::unbounded_channel::<String>();
    let writer = tokio::spawn(async move {
        let mut out = tokio::io::stdout();
        while let Some(line) = rx.recv().await {
            if out.write_all(format!("{line}\n").as_bytes()).await.is_err() || out.flush().await.is_err() {
                break;
            }
        }
    });
    let mut lines = BufReader::new(tokio::io::stdin()).lines();
    while let Ok(Some(line)) = lines.next_line().await {
        let Ok(msg) = serde_json::from_str::<Value>(&line) else { continue };
        let method = msg["method"].as_str().unwrap_or("").to_string();
        let Some(id) = msg.get("id").cloned().filter(|_| !method.is_empty()) else { continue };
        let reply = |result: Value| json!({"jsonrpc": "2.0", "id": id, "result": result}).to_string();
        match method.as_str() {
            "initialize" => {
                let version = msg["params"]["protocolVersion"].as_str().unwrap_or("2025-06-18").to_string();
                let _ = tx.send(reply(json!({
                    "protocolVersion": version,
                    "capabilities": {"tools": {}},
                    "serverInfo": {"name": "deploy-queue", "version": env!("CARGO_PKG_VERSION")},
                })));
            }
            "ping" => {
                let _ = tx.send(reply(json!({})));
            }
            "tools/list" => {
                let _ = tx.send(reply(tools()));
            }
            "tools/call" => {
                let (tx, socket, caller) = (tx.clone(), socket.clone(), caller.clone());
                tokio::spawn(async move {
                    let name = msg["params"]["name"].as_str().unwrap_or("").to_string();
                    let args = msg["params"]["arguments"].clone();
                    let args = if args.is_null() { json!({}) } else { args };
                    let result = match ask(&socket, &name, &caller, args).await {
                        Ok(v) => json!({"content": [{"type": "text", "text": v.to_string()}], "structuredContent": v}),
                        Err(e) => json!({"content": [{"type": "text", "text": e}], "isError": true}),
                    };
                    let _ = tx.send(json!({"jsonrpc": "2.0", "id": id, "result": result}).to_string());
                });
            }
            other => {
                let err = json!({"jsonrpc": "2.0", "id": id,
                    "error": {"code": -32601, "message": format!("unknown method {other}")}});
                let _ = tx.send(err.to_string());
            }
        }
    }
    drop(tx);
    let _ = writer.await;
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn every_tool_has_a_schema_whose_required_fields_exist() {
        for t in tools()["tools"].as_array().unwrap() {
            let props = t["inputSchema"]["properties"].as_object().unwrap();
            for r in t["inputSchema"]["required"].as_array().unwrap() {
                assert!(props.contains_key(r.as_str().unwrap()), "{t}");
            }
        }
    }
}
