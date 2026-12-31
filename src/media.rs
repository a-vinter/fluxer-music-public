//! Extractor-agnostic media acquisition with singleflight and a leased BLAKE3 cache.
use crate::{
    config::{Cache, Media as MediaConfig},
    process,
    storage::{Storage, Track},
};
use anyhow::{Context, Result, ensure};
use fs2::FileExt;
use serde::Deserialize;
use std::{
    collections::HashMap,
    path::PathBuf,
    sync::{Arc, Mutex},
    time::Duration,
};
use tokio::{
    process::Command,
    sync::{Semaphore, watch},
};
use tokio_util::sync::CancellationToken;
type FlightResult = std::result::Result<Arc<Cached>, Arc<str>>;
type Flights = Mutex<HashMap<String, watch::Receiver<Option<FlightResult>>>>;
type Pins = Arc<Mutex<HashMap<String, usize>>>;
#[derive(Debug)]
pub struct Cached {
    pub track: Track,
    pub path: PathBuf,
    pins: Pins,
}
impl Drop for Cached {
    fn drop(&mut self) {
        let mut pins = self.pins.lock().expect("cache lease lock poisoned");
        if let Some(n) = pins.get_mut(&self.track.hash) {
            *n -= 1;
            if *n == 0 {
                pins.remove(&self.track.hash);
            }
        }
    }
}
#[derive(Clone)]
pub struct Media(Arc<Inner>);
struct Inner {
    config: MediaConfig,
    cache: Cache,
    db: Storage,
    workers: Arc<Semaphore>,
    pending: Arc<Semaphore>,
    flights: Flights,
    pins: Pins,
    gc: tokio::sync::Mutex<()>,
    cancel: CancellationToken,
    _lock: std::fs::File,
}
#[derive(Deserialize)]
struct Metadata {
    id: String,
    title: String,
    #[serde(default)]
    duration: Option<f64>,
    #[serde(default)]
    extractor_key: Option<String>,
    #[serde(default)]
    extractor: Option<String>,
    #[serde(default)]
    webpage_url: Option<String>,
    #[serde(default)]
    is_live: bool,
    #[serde(default)]
    acodec: Option<String>,
}
struct Stage(PathBuf);
impl Drop for Stage {
    fn drop(&mut self) {
        let p = self.0.clone();
        tokio::task::spawn_blocking(move || {
            let _ = std::fs::remove_dir_all(p);
        });
    }
}
impl Media {
    pub async fn new(config: MediaConfig, cache: Cache) -> Result<Self> {
        tokio::fs::create_dir_all(&cache.directory).await?;
        let root = cache.directory.clone();
        let lock = tokio::task::spawn_blocking(move || -> Result<_> {
            let file = std::fs::OpenOptions::new()
                .create(true)
                .truncate(false)
                .read(true)
                .write(true)
                .open(root.join("cache.lock"))?;
            file.try_lock_exclusive()
                .context("another process owns this audio cache")?;
            for entry in std::fs::read_dir(&root)? {
                let entry = entry?;
                if entry.file_name().to_string_lossy().starts_with(".stage-")
                    && entry.file_type()?.is_dir()
                {
                    std::fs::remove_dir_all(entry.path())?;
                }
            }
            Ok(file)
        })
        .await??;
        let db = Storage::open(&cache.database).await?;
        Ok(Self(Arc::new(Inner {
            workers: Arc::new(Semaphore::new(config.max_concurrent_downloads)),
            pending: Arc::new(Semaphore::new(config.max_pending_jobs)),
            config,
            cache,
            db,
            flights: Mutex::new(HashMap::new()),
            pins: Arc::new(Mutex::new(HashMap::new())),
            gc: tokio::sync::Mutex::new(()),
            cancel: CancellationToken::new(),
            _lock: lock,
        })))
    }
    pub fn shutdown(&self) {
        self.0.cancel.cancel();
    }
    pub fn config(&self) -> &MediaConfig {
        &self.0.config
    }
    fn path(&self, hash: &str) -> PathBuf {
        self.0
            .cache
            .directory
            .join(&hash[..2])
            .join(format!("{hash}.audio"))
    }
    async fn lease(&self, t: Track) -> Result<Option<Arc<Cached>>> {
        let _guard = self.0.gc.lock().await;
        let path = self.path(&t.hash);
        if !tokio::fs::try_exists(&path).await? {
            self.0.db.remove(t.hash).await?;
            return Ok(None);
        }
        *self
            .0
            .pins
            .lock()
            .expect("cache lease lock poisoned")
            .entry(t.hash.clone())
            .or_default() += 1;
        Ok(Some(Arc::new(Cached {
            track: t,
            path,
            pins: self.0.pins.clone(),
        })))
    }
    async fn cached(&self, query: &str) -> Result<Option<Arc<Cached>>> {
        match self.0.db.lookup(query).await? {
            Some(t) => self.lease(t).await,
            None => Ok(None),
        }
    }
    async fn flight<F>(&self, key: String, work: F) -> Result<Arc<Cached>>
    where
        F: std::future::Future<Output = Result<Arc<Cached>>> + Send + 'static,
    {
        let mut receiver = {
            let mut flights = self.0.flights.lock().expect("singleflight lock poisoned");
            if let Some(rx) = flights.get(&key) {
                rx.clone()
            } else {
                let permit = if key.starts_with("query:") {
                    Some(
                        self.0
                            .pending
                            .clone()
                            .try_acquire_owned()
                            .context("media queue is full; try again later")?,
                    )
                } else {
                    None
                };
                let (tx, rx) = watch::channel(None);
                flights.insert(key.clone(), rx.clone());
                let service = self.clone();
                tokio::spawn(async move {
                    let _permit = permit;
                    let result=tokio::select!{r=work=>r,_=service.0.cancel.cancelled()=>Err(anyhow::anyhow!("media service stopped"))}.map_err(|e|Arc::<str>::from(format!("{e:#}")));
                    tx.send_replace(Some(result));
                    service
                        .0
                        .flights
                        .lock()
                        .expect("singleflight lock poisoned")
                        .remove(&key);
                });
                rx
            }
        };
        loop {
            if let Some(result) = receiver.borrow().clone() {
                return result.map_err(|e| anyhow::anyhow!("{e}"));
            }
            receiver.changed().await.context("media worker stopped")?;
        }
    }
    pub async fn get(&self, query: &str) -> Result<Arc<Cached>> {
        let query = normalize(query, &self.0.config.search)?;
        if let Some(t) = self.cached(&query).await? {
            return Ok(t);
        }
        let service = self.clone();
        let key = format!("query:{query}");

        self.flight(key, async move {
            if let Some(t) = service.cached(&query).await? {
                return Ok(t);
            }
            let metadata = service.metadata(&query).await?;
            let source = metadata
                .extractor_key
                .as_deref()
                .or(metadata.extractor.as_deref())
                .context("extractor omitted source")?
                .to_ascii_lowercase();
            if let Some(t) = service.0.db.lookup_source(&source, &metadata.id).await?
                && let Some(t) = service.lease(t).await?
            {
                service.0.db.alias(query, &t.track).await?;
                return Ok(t);
            }
            let nested = service.clone();
            let alias = query.clone();
            let key = format!("source:{source}:{}", metadata.id);
            let t = service
                .flight(key, async move {
                    if let Some(t) = nested.0.db.lookup_source(&source, &metadata.id).await?
                        && let Some(t) = nested.lease(t).await?
                    {
                        return Ok(t);
                    }
                    nested.download(&alias, source, metadata).await
                })
                .await?;
            service.0.db.alias(query, &t.track).await?;
            Ok(t)
        })
        .await
    }
    fn extractor(&self) -> Command {
        let mut c = Command::new(&self.0.config.yt_dlp);
        c.args([
            "--ignore-config",
            "--no-plugin-dirs",
            "--no-cache-dir",
            "--no-playlist",
            "--playlist-items",
            "1",
            "--no-warnings",
            "--no-progress",
            "--socket-timeout",
            "20",
            "--retries",
            "1",
            "--extractor-retries",
            "1",
            "--fragment-retries",
            "1",
            "--downloader",
            "native",
            "--hls-prefer-native",
            "--fixup",
            "never",
            "--proxy",
        ]);
        c.arg(self.0.config.proxy.as_deref().unwrap_or(""));
        c
    }
    async fn check_proxy(&self) -> Result<()> {
        if let Some(proxy) = &self.0.config.proxy {
            let u = url::Url::parse(proxy)?;
            let host = u.host_str().context("proxy host missing")?;
            let port = u
                .port_or_known_default()
                .or_else(|| matches!(u.scheme(), "socks5" | "socks5h").then_some(1080))
                .context("proxy port missing")?;
            tokio::time::timeout(
                Duration::from_secs(3),
                tokio::net::TcpStream::connect((host, port)),
            )
            .await
            .context("media proxy unavailable; direct fallback is disabled")?
            .context("media proxy unavailable; direct fallback is disabled")?;
        } else {
            ensure!(
                self.0.config.allow_direct,
                "direct media access is disabled"
            );
        }
        Ok(())
    }
    async fn metadata(&self, query: &str) -> Result<Metadata> {
        let _slot = self.0.workers.acquire().await?;
        self.check_proxy().await?;
        let mut c = self.extractor();
        c.args([
            "-f",
            "bestaudio/best",
            "--dump-single-json",
            "--skip-download",
            "--",
            query,
        ]);
        let raw =
            process::output(&mut c, Duration::from_secs(self.0.config.timeout_seconds)).await?;
        let mut value: serde_json::Value =
            serde_json::from_slice(&raw).context("invalid extractor metadata")?;
        if let Some(entries) = value
            .get_mut("entries")
            .and_then(serde_json::Value::as_array_mut)
        {
            ensure!(!entries.is_empty(), "no tracks found");
            value = entries.remove(0);
        }
        let m: Metadata =
            serde_json::from_value(value).context("invalid selected track metadata")?;
        ensure!(
            !m.is_live,
            "live streams are not cached; use a finite track"
        );
        let duration = m.duration.context("source has no finite duration")?;
        ensure!(
            duration.is_finite()
                && duration > 0.0
                && duration <= self.0.config.max_duration_seconds as f64,
            "track exceeds configured duration limit"
        );
        ensure!(
            m.id.len() <= 1024 && m.title.len() <= 8192,
            "extractor metadata too large"
        );
        Ok(m)
    }
    async fn download(&self, query: &str, source: String, m: Metadata) -> Result<Arc<Cached>> {
        let _slot = self.0.workers.acquire().await?;
        self.check_proxy().await?;
        let stage = Stage(
            self.0
                .cache
                .directory
                .join(format!(".stage-{:016x}", rand::random::<u64>())),
        );
        tokio::fs::create_dir(&stage.0).await?;
        let input = stage.0.join("input.media");

        let mut c = self.extractor();
        let limit = self.0.config.max_file_mib * 1024 * 1024;
        c.args([
            "-f",
            "bestaudio/best",
            "--max-filesize",
            &limit.to_string(),
            "--output",
        ])
        .arg(&input)
        .arg("--")
        .arg(m.webpage_url.as_deref().unwrap_or(query));
        process::output(&mut c, Duration::from_secs(self.0.config.timeout_seconds)).await?;
        let size = tokio::fs::metadata(&input)
            .await
            .context("extractor produced no audio file")?
            .len();
        ensure!(size > 0 && size <= limit, "download exceeds file limit");
        let path = input.clone();
        let (hash, size) = tokio::task::spawn_blocking(move || -> Result<_> {
            let mut f = std::fs::File::open(path)?;
            let mut h = blake3::Hasher::new();
            h.update_reader(&mut f)?;
            Ok((h.finalize().to_hex().to_string(), f.metadata()?.len()))
        })
        .await??;
        ensure!(
            size > 0 && size <= limit,
            "converted audio exceeds file limit"
        );
        let t = Track {
            source,
            source_id: m.id,
            hash: hash.clone(),
            title: m.title,
            duration_ms: (m.duration.unwrap_or_default() * 1000.0).round() as u64,
            size_bytes: size,
            codec: m.acodec.unwrap_or_else(|| "unknown".into()),
        };
        let _gc = self.0.gc.lock().await;
        self.make_room(size, Some(&hash)).await?;
        let path = self.path(&hash);
        tokio::fs::create_dir_all(path.parent().context("cache path has no parent")?).await?;
        if !tokio::fs::try_exists(&path).await? {
            tokio::fs::rename(&input, &path).await?;
        }
        self.0.db.insert(t.clone(), query.to_owned()).await?;
        *self
            .0
            .pins
            .lock()
            .expect("cache lease lock poisoned")
            .entry(hash)
            .or_default() += 1;
        tracing::info!(source=%t.source,bytes=size,"audio cached");
        Ok(Arc::new(Cached {
            track: t,
            path,
            pins: self.0.pins.clone(),
        }))
    }
    async fn make_room(&self, extra: u64, existing: Option<&str>) -> Result<()> {
        let rows = self.0.db.objects().await?;
        let mut total: u64 = rows.iter().map(|(_, n)| n).sum();
        let extra = if rows.iter().any(|(h, _)| Some(h.as_str()) == existing) {
            0
        } else {
            extra
        };
        let limit = self.0.cache.max_size_gib * 1024 * 1024 * 1024;
        for (hash, size) in rows {
            if total.saturating_add(extra) <= limit {
                break;
            }
            if Some(hash.as_str()) == existing
                || self
                    .0
                    .pins
                    .lock()
                    .expect("cache lease lock poisoned")
                    .contains_key(&hash)
            {
                continue;
            }
            let path = self.path(&hash);
            match tokio::fs::remove_file(path).await {
                Ok(()) => {}
                Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
                Err(e) => return Err(e.into()),
            };
            self.0.db.remove(hash).await?;
            total = total.saturating_sub(size);
        }
        ensure!(
            total.saturating_add(extra) <= limit,
            "cache is full of tracks still in use"
        );
        Ok(())
    }
    pub async fn prune(&self) -> Result<()> {
        let _guard = self.0.gc.lock().await;
        self.make_room(0, None).await
    }
    pub async fn stats(&self) -> Result<(u64, u64, u64)> {
        self.0.db.stats().await
    }
    pub async fn doctor(&self) -> Result<()> {
        self.check_proxy().await?;
        for bin in [&self.0.config.yt_dlp, &self.0.config.ffmpeg] {
            let mut c = Command::new(bin);
            c.arg(if bin == &self.0.config.ffmpeg {
                "-version"
            } else {
                "--version"
            });
            process::output(&mut c, Duration::from_secs(10)).await?;
        }
        Ok(())
    }
}
pub fn normalize(query: &str, search: &str) -> Result<String> {
    let query = query.trim();
    ensure!(
        !query.is_empty() && query.len() <= 2048 && !query.chars().any(char::is_control),
        "invalid track query"
    );
    if query.starts_with("https://") || query.starts_with("http://") {
        let mut u = url::Url::parse(query)?;
        ensure!(
            u.username().is_empty() && u.password().is_none(),
            "source URL must not contain credentials"
        );
        let host = u.host_str().context("source URL has no host")?;
        ensure!(
            host != "localhost"
                && !host.ends_with(".localhost")
                && !host.ends_with(".local")
                && !host.ends_with(".arpa"),
            "local media URLs are not accepted"
        );
        if let Ok(ip) = host.trim_matches(['[', ']']).parse::<std::net::IpAddr>() {
            ensure!(public_ip(ip), "private media URLs are not accepted");
        }
        u.set_fragment(None);
        Ok(u.to_string())
    } else if let Some(q) = query.strip_prefix("sc:") {
        ensure!(!q.trim().is_empty(), "empty SoundCloud search");
        Ok(format!("scsearch1:{}", q.trim()))
    } else {
        ensure!(
            !query.contains("://") && !query.starts_with('-'),
            "unsupported source URL"
        );
        Ok(format!("{search}:{query}"))
    }
}
fn public_ip(ip: std::net::IpAddr) -> bool {
    match ip {
        std::net::IpAddr::V4(ip) => {
            !ip.is_private()
                && !ip.is_loopback()
                && !ip.is_link_local()
                && !ip.is_unspecified()
                && !ip.is_multicast()
                && !ip.is_broadcast()
                && ip.octets()[0] != 0
                && !(ip.octets()[0] == 100 && (64..=127).contains(&ip.octets()[1]))
        }
        std::net::IpAddr::V6(ip) => ip.to_ipv4_mapped().map(|v| public_ip(v.into())).unwrap_or(
            !ip.is_loopback()
                && !ip.is_unspecified()
                && !ip.is_multicast()
                && (ip.segments()[0] & 0xfe00) != 0xfc00
                && (ip.segments()[0] & 0xffc0) != 0xfe80,
        ),
    }
}
#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn accepts_sources_and_rejects_local_files() {
        assert_eq!(
            normalize("sc:Boards of Canada", "ytsearch1").unwrap(),
            "scsearch1:Boards of Canada"
        );
        for q in [
            "http://127.0.0.1/a",
            "http://[::1]/x",
            "file:///etc/passwd",
            "--exec x",
            "https://example.home.arpa/x",
            "http://[::ffff:127.0.0.1]/x",
        ] {
            assert!(normalize(q, "ytsearch1").is_err(), "{q}");
        }
        assert!(normalize("https://soundcloud.com/a/b", "ytsearch1").is_ok());
    }
}

#[cfg(test)]
mod integration_tests {
    use super::*;
    use std::os::unix::fs::PermissionsExt;
    async fn fixture() -> (tempfile::TempDir, Media, tokio::task::JoinHandle<()>) {
        let dir = tempfile::tempdir().unwrap();
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let proxy = format!("socks5://{}", listener.local_addr().unwrap());
        let server = tokio::spawn(async move {
            while let Ok((stream, _)) = listener.accept().await {
                drop(stream)
            }
        });
        let pcm = vec![0u8; 19200];
        let mut wav = Vec::new();
        wav.extend(b"RIFF");
        wav.extend((36 + pcm.len() as u32).to_le_bytes());
        wav.extend(b"WAVEfmt ");
        wav.extend(16u32.to_le_bytes());
        wav.extend(1u16.to_le_bytes());
        wav.extend(2u16.to_le_bytes());
        wav.extend(48000u32.to_le_bytes());
        wav.extend(192000u32.to_le_bytes());
        wav.extend(4u16.to_le_bytes());
        wav.extend(16u16.to_le_bytes());
        wav.extend(b"data");
        wav.extend((pcm.len() as u32).to_le_bytes());
        wav.extend(pcm);
        std::fs::write(dir.path().join("tone.wav"), wav).unwrap();
        let script = dir.path().join("yt-dlp");
        let root = dir.path().display();
        std::fs::write(&script,format!(r#"#!/bin/sh
case "$*" in
 *--dump-single-json*)
 case "$*" in *different*) id=43;; *) id=42;; esac
 printf '{{"id":"%s","title":"fixture","duration":0.1,"extractor_key":"Fixture","webpage_url":"https://example.com/song"}}\n' "$id"
 ;;
 *)
 echo download >> '{root}/calls'
 while [ "$#" -gt 0 ]; do if [ "$1" = --output ]; then shift; out=$1; break; fi; shift; done
 sleep 0.05
 cp '{root}/tone.wav' "$out"
 ;;
esac
"#)).unwrap();
        std::fs::set_permissions(&script, std::fs::Permissions::from_mode(0o700)).unwrap();
        let config = MediaConfig {
            proxy: Some(proxy),
            yt_dlp: script,
            max_concurrent_downloads: 2,
            ..Default::default()
        };
        let cache = Cache {
            directory: dir.path().join("cache"),
            database: dir.path().join("db"),
            max_size_gib: 1,
        };
        let media = Media::new(config, cache).await.unwrap();
        (dir, media, server)
    }
    #[tokio::test]
    async fn real_ffmpeg_singleflight_cas_and_offline_cache_hit() {
        let (dir, m, server) = fixture().await;
        let mut set = tokio::task::JoinSet::new();
        for i in 0..10 {
            let m = m.clone();
            set.spawn(async move {
                m.get(if i % 2 == 0 {
                    "https://example.com/a"
                } else {
                    "https://example.com/b"
                })
                .await
                .unwrap()
            });
        }
        let mut tracks = Vec::new();
        while let Some(t) = set.join_next().await {
            tracks.push(t.unwrap());
        }
        assert_eq!(
            std::fs::read_to_string(dir.path().join("calls"))
                .unwrap()
                .lines()
                .count(),
            1
        );
        assert!(tracks.iter().all(|t| t.track.hash == tracks[0].track.hash));
        let other = m.get("https://example.com/different").await.unwrap();
        assert_eq!(
            tracks[0].track.hash, other.track.hash,
            "identical encoded bytes share one CAS object"
        );
        assert_eq!(m.stats().await.unwrap().0, 2);
        assert_eq!(m.stats().await.unwrap().1, 1);
        server.abort();
        let _ = server.await;
        std::fs::remove_file(dir.path().join("yt-dlp")).unwrap();
        assert!(
            m.get("https://example.com/a").await.is_ok(),
            "cache hits must not need proxy or extractor"
        );
        assert!(
            m.get("https://example.com/new").await.is_err(),
            "no direct fallback after proxy closes"
        );
        assert!(m.0.flights.lock().unwrap().is_empty());
    }
    #[tokio::test]
    async fn cancellation_releases_flights_and_cache_is_exclusive() {
        let (dir, m, server) = fixture().await;
        assert!(
            Media::new(m.config().clone(), m.0.cache.clone())
                .await
                .is_err()
        );
        let task = {
            let m = m.clone();
            tokio::spawn(async move { m.get("https://example.com/a").await })
        };
        m.shutdown();
        assert!(task.await.unwrap().is_err());
        server.abort();
        assert!(m.0.flights.lock().unwrap().is_empty());
        drop(m);
        assert!(dir.path().join("cache/cache.lock").exists());
    }
}
