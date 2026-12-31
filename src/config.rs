//! Validated local configuration. Credentials are read from a separate file.
use anyhow::{Context, Result, ensure};
use serde::Deserialize;
use std::path::{Path, PathBuf};

#[derive(Clone, Deserialize)]
#[serde(default, deny_unknown_fields)]
#[derive(Default)]
pub struct Config {
    pub fluxer: Fluxer,
    pub media: Media,
    pub cache: Cache,
    pub player: Player,
}
#[derive(Clone, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct Fluxer {
    pub api_url: String,
    pub gateway_url: String,
    pub token_file: PathBuf,
    pub prefix: String,
    pub allowed_guilds: Vec<String>,
}
#[derive(Clone, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct Media {
    pub proxy: Option<String>,
    pub allow_direct: bool,
    pub yt_dlp: PathBuf,
    pub ffmpeg: PathBuf,
    pub max_concurrent_downloads: usize,
    pub max_pending_jobs: usize,
    pub timeout_seconds: u64,
    pub max_duration_seconds: u64,
    pub max_file_mib: u64,
    pub search: String,
}
#[derive(Clone, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct Cache {
    pub directory: PathBuf,
    pub database: PathBuf,
    pub max_size_gib: u64,
}
#[derive(Clone, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct Player {
    pub max_guilds: usize,
    pub queue_capacity: usize,
    pub idle_timeout_seconds: u64,
    pub volume: u16,
    pub fade_in_ms: u16,
    pub max_bitrate: u64,
    pub fade_out_ms: u16,
}
fn home() -> PathBuf {
    std::env::var_os("HOME")
        .map(PathBuf::from)
        .unwrap_or_else(|| PathBuf::from("."))
}
impl Default for Fluxer {
    fn default() -> Self {
        let root = std::env::var_os("XDG_CONFIG_HOME")
            .map(PathBuf::from)
            .filter(|p| p.is_absolute())
            .unwrap_or_else(|| home().join(".config"));
        Self {
            api_url: "https://fluxer.example.com/api/v1".into(),
            gateway_url: "wss://fluxer.example.com/gateway?v=1&encoding=json".into(),
            token_file: root.join("fluxer-music/token"),
            prefix: "!".into(),
            allowed_guilds: vec![],
        }
    }
}
impl Default for Media {
    fn default() -> Self {
        Self {
            proxy: None,
            allow_direct: false,
            yt_dlp: "yt-dlp".into(),
            ffmpeg: "ffmpeg".into(),
            max_concurrent_downloads: 2,
            max_pending_jobs: 16,
            timeout_seconds: 120,
            max_duration_seconds: 7200,
            max_file_mib: 256,
            search: "ytsearch1".into(),
        }
    }
}
impl Default for Cache {
    fn default() -> Self {
        let root = std::env::var_os("XDG_STATE_HOME")
            .map(PathBuf::from)
            .filter(|p| p.is_absolute())
            .unwrap_or_else(|| home().join(".local/state"))
            .join("fluxer-music");
        Self {
            directory: root.join("cache"),
            database: root.join("tracks.db"),
            max_size_gib: 20,
        }
    }
}
impl Default for Player {
    fn default() -> Self {
        Self {
            max_guilds: 4,
            queue_capacity: 100,
            idle_timeout_seconds: 300,
            volume: 100,
            fade_in_ms: 60,
            max_bitrate: 384_000,
            fade_out_ms: 160,
        }
    }
}
impl Config {
    pub fn load(path: Option<&Path>) -> Result<Self> {
        let value: Self = if let Some(path) = path {
            toml::from_str(&std::fs::read_to_string(path).context("read config")?)
                .context("parse config")?
        } else {
            Self::default()
        };
        value.validate()?;
        Ok(value)
    }
    pub fn validate(&self) -> Result<()> {
        let api = url::Url::parse(&self.fluxer.api_url)?;
        let gateway = url::Url::parse(&self.fluxer.gateway_url)?;
        ensure!(
            matches!(api.scheme(), "http" | "https") && matches!(gateway.scheme(), "ws" | "wss"),
            "invalid Fluxer endpoints"
        );
        ensure!(
            api.username().is_empty()
                && api.password().is_none()
                && gateway.username().is_empty()
                && gateway.password().is_none(),
            "credentials must not be embedded in Fluxer URLs"
        );
        ensure!(
            !self.fluxer.prefix.is_empty() && self.fluxer.prefix.len() <= 16,
            "invalid command prefix"
        );
        ensure!(
            self.media.max_concurrent_downloads > 0
                && self.media.max_concurrent_downloads <= 8
                && self.media.max_pending_jobs >= self.media.max_concurrent_downloads
                && self.media.max_pending_jobs <= 256,
            "invalid worker limits"
        );
        ensure!(
            self.media.timeout_seconds > 0
                && self.media.timeout_seconds <= 3600
                && self.media.max_duration_seconds > 0
                && self.media.max_file_mib > 0
                && self.media.max_file_mib <= 4096,
            "invalid media limits"
        );
        ensure!(
            self.player.max_guilds > 0
                && self.player.max_guilds <= 64
                && self.player.queue_capacity > 0
                && self.player.queue_capacity <= 1000
                && self.player.volume <= 200
                && (6000..=384000).contains(&self.player.max_bitrate)
                && self.player.fade_in_ms <= 2000
                && self.player.fade_out_ms <= 2000
                && self.player.idle_timeout_seconds >= 10,
            "invalid player limits"
        );
        ensure!(
            self.cache.max_size_gib > 0 && self.cache.max_size_gib <= 1024,
            "invalid cache limit"
        );
        ensure!(
            matches!(self.media.search.as_str(), "ytsearch1" | "scsearch1"),
            "search must be ytsearch1 or scsearch1"
        );
        if let Some(proxy) = &self.media.proxy {
            let u = url::Url::parse(proxy).context("invalid media proxy URL")?;
            ensure!(
                matches!(u.scheme(), "socks5" | "socks5h" | "http" | "https")
                    && u.host_str().is_some(),
                "unsupported media proxy"
            );
        }
        ensure!(
            self.media.proxy.is_some() || self.media.allow_direct,
            "media proxy required when allow_direct=false"
        );
        Ok(())
    }
    pub async fn token(&self) -> Result<String> {
        let raw = tokio::fs::read_to_string(&self.fluxer.token_file)
            .await
            .context("read bot token file")?;
        let token = raw.trim();
        ensure!(
            !token.is_empty() && token.len() <= 256 && !token.contains(char::is_whitespace),
            "invalid bot token file"
        );
        Ok(token.to_owned())
    }
}
#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn rejects_unbounded_workers_and_direct_fallback() {
        let mut c = Config::default();
        c.media.proxy = None;
        assert!(c.validate().is_err());
        c.media.allow_direct = true;
        assert!(c.validate().is_ok());
        c.media.max_concurrent_downloads = 0;
        assert!(c.validate().is_err());
    }
    #[test]
    fn example_parses() {
        let c: Config = toml::from_str(include_str!("../config.example.toml")).unwrap();
        c.validate().unwrap();
    }
}
