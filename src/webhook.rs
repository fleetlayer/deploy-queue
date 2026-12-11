//! Sends each step notice (`steps.rs`) to a webhook, signed by the Standard Webhooks spec
//! (https://www.standardwebhooks.com): `webhook-id`, `webhook-timestamp` and `webhook-signature`, an HMAC-SHA256 of
//! `<id>.<timestamp>.<body>`. A Fleetlayer webhook endpoint with the same signing secret checks it, and routes each
//! notice to the sessions subscribed to the PR (`subject`, `<owner/repo>#<number>`).
//!
//! A failed delivery is tried again four times (after 2, 4, 8 and 16 seconds), then logged. Its health is `/up/webhook`
//! (503 while notices don't get through), and the plugin's status.

use std::sync::atomic::{AtomicI64, Ordering};
use std::sync::Arc;
use std::time::Duration;

use base64::Engine;
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use tokio::sync::mpsc;

use crate::steps::Notice;
use crate::time::now;

#[derive(Debug, Clone)]
pub struct WebhookConfig {
    /// Where notices go. It can hold a secret (a Fleetlayer endpoint's URL does), so it's read from a file or a
    /// variable, like a token.
    pub url: String,
    /// The signing secret: `whsec_<base64>` (the spec's form), or any other text, used as its bytes.
    pub secret: String,
    /// The GitHub repository the PRs are in (`github.repo`), for the subject.
    pub repo: String,
}

/// When the webhook started failing (0: it isn't).
static FAILING_SINCE: AtomicI64 = AtomicI64::new(0);

/// Since when a step notice has been given up on, with none getting through after it.
pub fn failing_since() -> Option<i64> {
    Some(FAILING_SINCE.load(Ordering::Relaxed)).filter(|t| *t != 0)
}

/// HMAC-SHA256, from RFC 2104 over sha2, so the queue needs no other crate for it.
fn hmac_sha256(key: &[u8], message: &[u8]) -> [u8; 32] {
    let mut block = [0u8; 64];
    if key.len() > 64 {
        block[..32].copy_from_slice(&Sha256::digest(key));
    } else {
        block[..key.len()].copy_from_slice(key);
    }
    let pad = |b: u8| block.iter().map(|k| k ^ b).collect::<Vec<u8>>();
    let inner = Sha256::new().chain_update(pad(0x36)).chain_update(message).finalize();
    Sha256::new().chain_update(pad(0x5c)).chain_update(inner).finalize().into()
}

/// The `webhook-signature` header for a delivery.
pub fn sign(secret: &str, id: &str, timestamp: i64, body: &[u8]) -> String {
    let b64 = base64::engine::general_purpose::STANDARD;
    let key = match secret.strip_prefix("whsec_") {
        Some(k) => b64.decode(k.trim()).unwrap_or_else(|_| k.as_bytes().to_vec()),
        None => secret.as_bytes().to_vec(),
    };
    let mut message = format!("{id}.{timestamp}.").into_bytes();
    message.extend_from_slice(body);
    format!("v1,{}", b64.encode(hmac_sha256(&key, &message)))
}

/// A notice as the webhook's JSON. `summary` is the words; `subject` the PR, as Fleetlayer's GitHub events name it.
pub fn body(notice: &Notice, repo: &str) -> Value {
    json!({
        "type": "deploy-queue.step",
        "id": notice.id,
        "subject": format!("{repo}#{}", notice.pr),
        "repo": repo,
        "pr": notice.pr,
        "pr_url": notice.pr_url,
        "step": notice.step,
        "section": notice.section,
        "summary": format!("Deploy queue: {}", notice.summary),
        "agent": notice.agent,
    })
}

/// Sends every notice from `rx` to the webhook, one at a time and in order, until the channel closes.
pub fn spawn(config: Arc<WebhookConfig>, mut rx: mpsc::UnboundedReceiver<Notice>) {
    let client = reqwest::Client::builder().timeout(Duration::from_secs(10)).build().expect("an HTTP client");
    tokio::spawn(async move {
        while let Some(notice) = rx.recv().await {
            let body = serde_json::to_vec(&body(&notice, &config.repo)).expect("JSON");
            let mut ok = false;
            for wait in [0u64, 2, 4, 8, 16] {
                tokio::time::sleep(Duration::from_secs(wait)).await;
                // Signed again each try: the timestamp must be recent
                let at = now();
                let result = client
                    .post(&config.url)
                    .header("content-type", "application/json")
                    .header("webhook-id", &notice.id)
                    .header("webhook-timestamp", at.to_string())
                    .header("webhook-signature", sign(&config.secret, &notice.id, at, &body))
                    .body(body.clone())
                    .send()
                    .await;
                match result {
                    Ok(r) if r.status().is_success() => {
                        ok = true;
                        break;
                    }
                    // The URL never goes in a log: it can hold a secret
                    Ok(r) => tracing::warn!(status = %r.status(), pr = notice.pr, "the webhook refused a step notice"),
                    Err(e) => tracing::warn!(error = %e.without_url(), pr = notice.pr, "sending a step notice failed"),
                }
            }
            if ok {
                FAILING_SINCE.store(0, Ordering::Relaxed);
            } else {
                let _ = FAILING_SINCE.compare_exchange(0, now(), Ordering::Relaxed, Ordering::Relaxed);
                tracing::error!(pr = notice.pr, step = %notice.step, "gave up on a step notice after five tries");
            }
        }
    });
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The Standard Webhooks spec's own example.
    #[test]
    fn signs_as_the_spec_does() {
        let sig = sign(
            // The spec's public example key, split so secret scanners don't take it for a real one
            &format!("whsec{}", "_MfKQ9r8GKYqrTwjUPD8ILPZIo2LaLaSw"),
            "msg_p5jXN8AQM9LWM0D4loKWxJek",
            1614265330,
            br#"{"test": 2432232314}"#,
        );
        assert_eq!(sig, "v1,g0hM9SsE+OTPJTGt/tmIKtSyZlE3uFJELVlNIOLJ1OE=");
    }

    /// RFC 4231's test case 2, and case 6 for a key longer than a block.
    #[test]
    fn hmac_matches_rfc_4231() {
        assert_eq!(
            hex(&hmac_sha256(b"Jefe", b"what do ya want for nothing?")),
            "5bdcc146bf60754e6a042426089575c75a003f089d2739839dec58b964ec3843"
        );
        assert_eq!(
            hex(&hmac_sha256(&[0xaa; 131], b"Test Using Larger Than Block-Size Key - Hash Key First")),
            "60e431591ee0b67f0d8a26aacbf5b77f8e0bc6213728c5140546040f0ee37f54"
        );
    }

    fn hex(b: &[u8]) -> String {
        b.iter().map(|x| format!("{x:02x}")).collect()
    }

    #[test]
    fn the_body_names_the_pr_as_fleetlayer_does() {
        let n = Notice {
            id: "7-turn-5".into(),
            entry: 7,
            pr: 1551,
            pr_url: "https://github.com/example-org/web-app/pull/1551".into(),
            step: "turn".into(),
            section: "waiting".into(),
            summary: "It's PR #1551's turn.".into(),
            owner: Some("web@laptop".into()),
            agent: "web".into(),
        };
        let b = body(&n, "example-org/web-app");
        assert_eq!(b["subject"], "example-org/web-app#1551");
        assert_eq!(b["summary"], "Deploy queue: It's PR #1551's turn.");
        assert!(b.get("owner").is_none());
    }
}
