//! Signing in to GitHub as a GitHub App's installation, so the queue reads on the app's own allowance instead of a
//! person's. The app's private key signs a short JWT (RS256), the JWT asks GitHub for an installation token, and that
//! token, good for an hour, signs the reads. A new one is asked for 5 minutes before the last expires.

use base64::Engine;
use ring::rand::SystemRandom;
use ring::signature::{RsaKeyPair, RSA_PKCS1_SHA256};
use serde::Deserialize;
use tokio::sync::Mutex;

use crate::time::{now, parse_utc};

/// A token this close to expiring is replaced before the next read.
const RENEW_BEFORE_SECS: i64 = 300;

pub struct AppAuth {
    app_id: String,
    key: RsaKeyPair,
    installation_id: Mutex<Option<i64>>,
    token: Mutex<Option<(String, i64)>>,
}

#[derive(Deserialize)]
struct Installation {
    id: i64,
}

#[derive(Deserialize)]
struct AccessToken {
    token: String,
    expires_at: String,
}

impl AppAuth {
    /// `private_key` is the PEM GitHub gives when the key is made (PKCS #1, `BEGIN RSA PRIVATE KEY`), or PKCS #8.
    pub fn new(app_id: String, private_key: &str, installation_id: Option<i64>) -> Result<Self, String> {
        let key = parse_key(private_key)?;
        Ok(Self { app_id, key, installation_id: Mutex::new(installation_id), token: Mutex::new(None) })
    }

    /// The installation token to read with: the kept one, or a new one when it's within 5 minutes of expiring.
    pub async fn token(&self, client: &reqwest::Client, api: &str, repo: &str) -> Result<String, String> {
        let mut kept = self.token.lock().await;
        if let Some((token, expires_at)) = kept.as_ref() {
            if expires_at - now() > RENEW_BEFORE_SECS {
                return Ok(token.clone());
            }
        }
        let jwt = self.jwt(now())?;
        let installation = {
            let mut id = self.installation_id.lock().await;
            match *id {
                Some(id) => id,
                None => {
                    let url = format!("{api}/repos/{repo}/installation");
                    let found: Installation = send(client.get(&url), &jwt, &url).await?;
                    *id = Some(found.id);
                    found.id
                }
            }
        };
        let url = format!("{api}/app/installations/{installation}/access_tokens");
        let answer: AccessToken = send(client.post(&url), &jwt, &url).await?;
        let expires_at =
            parse_utc(&answer.expires_at).ok_or_else(|| format!("POST {url}: expires_at {:?}", answer.expires_at))?;
        *kept = Some((answer.token.clone(), expires_at));
        Ok(answer.token)
    }

    /// The app's JWT: issued a minute in the past (GitHub allows for clock drift), valid 9 minutes (at most 10).
    fn jwt(&self, now: i64) -> Result<String, String> {
        let b64 = base64::engine::general_purpose::URL_SAFE_NO_PAD;
        let header = b64.encode(br#"{"alg":"RS256","typ":"JWT"}"#);
        let claims = serde_json::json!({"iat": now - 60, "exp": now + 540, "iss": self.app_id});
        let message = format!("{header}.{}", b64.encode(claims.to_string()));
        let mut signature = vec![0; self.key.public().modulus_len()];
        self.key
            .sign(&RSA_PKCS1_SHA256, &SystemRandom::new(), message.as_bytes(), &mut signature)
            .map_err(|_| "signing the GitHub App's JWT failed".to_string())?;
        Ok(format!("{message}.{}", b64.encode(signature)))
    }
}

async fn send<T: serde::de::DeserializeOwned>(
    request: reqwest::RequestBuilder,
    jwt: &str,
    url: &str,
) -> Result<T, String> {
    let response = request
        .bearer_auth(jwt)
        .header("Accept", "application/vnd.github+json")
        .header("X-GitHub-Api-Version", "2022-11-28")
        .send()
        .await
        .map_err(|e| format!("{url}: {e}"))?;
    let status = response.status();
    let body = response.text().await.map_err(|e| format!("{url}: {e}"))?;
    if !status.is_success() {
        return Err(format!("{url}: HTTP {status}: {}", body.chars().take(200).collect::<String>()));
    }
    serde_json::from_str(&body).map_err(|e| format!("{url}: {e}"))
}

fn parse_key(pem: &str) -> Result<RsaKeyPair, String> {
    let pkcs1 = pem.contains("BEGIN RSA PRIVATE KEY");
    if !pkcs1 && !pem.contains("BEGIN PRIVATE KEY") {
        return Err("the GitHub App's private key isn't a PEM RSA key".into());
    }
    let body: String = pem.lines().filter(|l| !l.starts_with("-----")).map(str::trim).collect();
    let der = base64::engine::general_purpose::STANDARD
        .decode(body)
        .map_err(|e| format!("the GitHub App's private key: {e}"))?;
    let key = if pkcs1 { RsaKeyPair::from_der(&der) } else { RsaKeyPair::from_pkcs8(&der) };
    key.map_err(|e| format!("the GitHub App's private key: {e}"))
}

/// A throwaway 2048-bit RSA key in GitHub's format, for tests: made with openssl each time, so no key is checked in.
#[doc(hidden)]
pub fn test_key() -> String {
    let out = std::process::Command::new("openssl")
        .args(["genrsa", "-traditional", "2048"])
        .stderr(std::process::Stdio::null())
        .output()
        .expect("running openssl genrsa");
    assert!(out.status.success(), "openssl genrsa failed");
    String::from_utf8(out.stdout).unwrap()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_jwt_is_signed_with_the_apps_key_and_names_the_app() {
        let auth = AppAuth::new("123".into(), &test_key(), None).unwrap();
        let jwt = auth.jwt(1_000_000).unwrap();
        let parts: Vec<&str> = jwt.split('.').collect();
        assert_eq!(parts.len(), 3);
        let b64 = base64::engine::general_purpose::URL_SAFE_NO_PAD;
        let claims: serde_json::Value = serde_json::from_slice(&b64.decode(parts[1]).unwrap()).unwrap();
        assert_eq!(claims, serde_json::json!({"iat": 999_940, "exp": 1_000_540, "iss": "123"}));
        let public = ring::signature::UnparsedPublicKey::new(
            &ring::signature::RSA_PKCS1_2048_8192_SHA256,
            auth.key.public().as_ref(),
        );
        let message = format!("{}.{}", parts[0], parts[1]);
        public.verify(message.as_bytes(), &b64.decode(parts[2]).unwrap()).unwrap();
    }

    #[test]
    fn a_key_that_isnt_rsa_pem_is_refused() {
        assert!(AppAuth::new("1".into(), "not a key", None).is_err());
        assert!(AppAuth::new("1".into(), "-----BEGIN RSA PRIVATE KEY-----\nAAAA\n-----END RSA PRIVATE KEY-----", None)
            .is_err());
    }
}
