//! Direct Fluxer HTTP connections; never inherit a media or environment proxy.
use anyhow::{Context, Result, bail, ensure};
use reqwest::{
    Client, StatusCode,
    header::{AUTHORIZATION, HeaderMap, HeaderValue},
};
use serde::Deserialize;
use std::{sync::Arc, time::Duration};
use tokio::sync::Semaphore;
#[derive(Clone)]
pub struct Rest {
    client: Client,
    base: Arc<str>,
    slots: Arc<Semaphore>,
}
#[derive(Deserialize)]
pub struct User {
    pub id: String,
    #[serde(default)]
    pub bot: bool,
}
impl Rest {
    pub fn new(base: &str, token: &str) -> Result<Self> {
        let mut auth = HeaderValue::from_str(&format!("Bot {token}"))?;
        auth.set_sensitive(true);
        let mut headers = HeaderMap::new();
        headers.insert(AUTHORIZATION, auth);
        let client = Client::builder()
            .no_proxy()
            .redirect(reqwest::redirect::Policy::none())
            .default_headers(headers)
            .user_agent("fluxer-music/0.2")
            .connect_timeout(Duration::from_secs(5))
            .timeout(Duration::from_secs(10))
            .build()?;
        Ok(Self {
            client,
            base: base.trim_end_matches('/').into(),
            slots: Arc::new(Semaphore::new(4)),
        })
    }
    pub async fn current_user(&self) -> Result<User> {
        let response = self
            .client
            .get(format!("{}/users/@me", self.base))
            .send()
            .await
            .map_err(|e| e.without_url())?;
        ensure!(
            response.status().is_success(),
            "Fluxer authentication failed (HTTP {})",
            response.status()
        );
        let user: User = response.json().await?;
        ensure!(
            !user.id.is_empty() && user.id.bytes().all(|b| b.is_ascii_digit()),
            "invalid bot user ID"
        );
        ensure!(
            user.bot,
            "token belongs to a user account; a bot token is required"
        );
        Ok(user)
    }
    pub async fn message(&self, channel: &str, content: &str) -> Result<()> {
        ensure!(
            !channel.is_empty() && channel.bytes().all(|b| b.is_ascii_digit()),
            "invalid text channel ID"
        );
        let _slot = self.slots.acquire().await?;
        let mut text = content.to_owned();
        if text.len() > 1800 {
            let mut end = 1800;
            while !text.is_char_boundary(end) {
                end -= 1
            }
            text.truncate(end);
            text.push('…');
        }
        for _ in 0..3 {
            let response = self
                .client
                .post(format!("{}/channels/{channel}/messages", self.base))
                .json(&serde_json::json!({"content":text,"allowed_mentions":{"parse":[]}}))
                .send()
                .await
                .map_err(|e| e.without_url())?;
            if response.status() == StatusCode::TOO_MANY_REQUESTS {
                let v: serde_json::Value = response
                    .json()
                    .await
                    .context("invalid rate-limit response")?;
                let delay = v
                    .get("retry_after")
                    .and_then(|v| v.as_f64())
                    .filter(|v| v.is_finite() && *v >= 0.0)
                    .unwrap_or(1.0);
                ensure!(delay <= 30.0, "Fluxer rate limit exceeds retry budget");
                tokio::time::sleep(Duration::from_secs_f64(delay.max(0.05))).await;
                continue;
            }
            if !response.status().is_success() {
                bail!("Fluxer message failed (HTTP {})", response.status())
            }
            return Ok(());
        }
        bail!("Fluxer message retry budget exhausted")
    }
}
