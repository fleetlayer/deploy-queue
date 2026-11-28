//! Posts staging changes to a Slack channel. A failed post is logged, never fails the request.

use serde_json::{json, Value};

use crate::queue::Entry;

#[derive(Clone)]
pub struct Slack {
    client: reqwest::Client,
    token: String,
    channel: String,
}

impl Slack {
    pub fn new(token: String, channel: String) -> Self {
        Self { client: reqwest::Client::new(), token, channel }
    }

    pub fn post(&self, text: String) {
        let slack = self.clone();
        tokio::spawn(async move {
            let response = slack
                .client
                .post("https://slack.com/api/chat.postMessage")
                .bearer_auth(&slack.token)
                .json(&json!({ "channel": slack.channel, "text": text, "unfurl_links": false }))
                .send()
                .await;
            match response {
                Ok(response) => match response.json::<Value>().await {
                    Ok(body) if body["ok"] == true => {}
                    Ok(body) => tracing::error!(error = %body["error"], channel = %slack.channel, "Slack post failed"),
                    Err(e) => tracing::error!(error = %e, "Slack post failed: unreadable response"),
                },
                Err(e) => tracing::error!(error = %e, "Slack post failed"),
            }
        });
    }
}

/// Slack's mrkdwn treats &, < and > as control characters.
pub fn escape(text: &str) -> String {
    text.replace('&', "&amp;").replace('<', "&lt;").replace('>', "&gt;")
}

/// `<url|PR #1093> Title`
pub fn pr_link(entry: &Entry) -> String {
    format!("<{}|PR #{}> {}", entry.pr_url, entry.pr_number, escape(&entry.pr_title))
}

/// "Next: <url|PR #1094> Title (Alex)." or "Waiting is empty."
pub fn next_line(next: Option<&Entry>) -> String {
    match next {
        Some(next) => format!("Next: {} ({}).", pr_link(next), escape(&next.person)),
        None => "Waiting is empty.".into(),
    }
}
