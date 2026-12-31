//! Self-hosted Fluxer audio service. No telemetry or implicit global proxy.
mod app;
use fluxer_music::commands;
mod config;
mod diagnostics;
mod gateway;
mod media;
mod player;
mod process;
mod rest;
mod storage;
mod voice;
use anyhow::{Context, Result, bail};
use std::{path::PathBuf, sync::Arc, time::Duration};
use tokio::sync::{mpsc, watch};
use tokio_util::sync::CancellationToken;
#[tokio::main]
async fn main() -> Result<()> {
    rustls::crypto::ring::default_provider()
        .install_default()
        .map_err(|_| anyhow::anyhow!("TLS crypto provider was already initialized"))?;
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| "fluxer_music=info,livekit=warn".into()),
        )
        .with_target(false)
        .init();
    let mut args: Vec<String> = std::env::args().skip(1).collect();
    let config_path = if let Some(i) = args.iter().position(|v| v == "--config") {
        if i + 1 >= args.len() {
            bail!("--config requires a path")
        }
        let p = PathBuf::from(args.remove(i + 1));
        args.remove(i);
        Some(p)
    } else {
        None
    };
    if args
        .first()
        .is_some_and(|v| matches!(v.as_str(), "--help" | "-h"))
    {
        println!(
            "fluxer-music [--config FILE] [run|doctor|gateway-check|voice-check|cache|fetch QUERY]\nRequires yt-dlp and FFmpeg."
        );
        return Ok(());
    }
    let config = config::Config::load(config_path.as_deref())?;
    let media = media::Media::new(config.media.clone(), config.cache.clone()).await?;
    match args.first().map(String::as_str).unwrap_or("run") {
        "cache" => {
            let (t, o, n) = media.stats().await?;
            println!("tracks={t} objects={o} bytes={n}");
            return Ok(());
        }
        "fetch" => {
            let query = args.get(1).context("fetch requires URL or search query")?;
            let t = media.get(query).await?;
            println!(
                "source={} duration_ms={} bytes={} hash={}",
                t.track.source, t.track.duration_ms, t.track.size_bytes, t.track.hash
            );
            return Ok(());
        }
        "doctor" => {
            media.doctor().await?;
            let token = config.token().await?;
            let rest = rest::Rest::new(&config.fluxer.api_url, &token)?;
            let _ = rest.current_user().await?;
            println!(
                "Configuration and bot authentication OK"
            );
            return Ok(());
        }
        "run" | "gateway-check" | "voice-check" => {}
        other => bail!("unknown command {other}; use --help"),
    }
    let token: Arc<str> = config.token().await?.into();
    let rest = rest::Rest::new(&config.fluxer.api_url, &token)?;
    let _ = rest.current_user().await?;
    tracing::info!("Fluxer bot authenticated over direct REST");
    let (event_tx, event_rx) = mpsc::channel(1024);
    let (command_tx, command_rx) = mpsc::channel(64);
    let (status_tx, mut status_rx) = watch::channel(gateway::Status::default());
    let cancel = CancellationToken::new();
    let mut gateway = tokio::spawn(gateway::run(
        config.fluxer.gateway_url.clone(),
        token,
        event_tx,
        command_rx,
        status_tx,
        cancel.clone(),
    ));
    if args.first().is_some_and(|v| v == "voice-check") {
        let result = diagnostics::voice_check(&config, &media, event_rx, command_tx).await;
        cancel.cancel();
        let _ = gateway.await;
        media.shutdown();
        return result;
    }
    if args.first().is_some_and(|v| v == "gateway-check") {
        let drain = tokio::spawn(async move {
            let mut rx = event_rx;
            while rx.recv().await.is_some() {}
        });
        let ready = tokio::time::timeout(Duration::from_secs(20), async {
            loop {
                if status_rx.borrow().ready {
                    break;
                }
                status_rx
                    .changed()
                    .await
                    .context("gateway stopped before READY")?;
            }
            Ok::<_, anyhow::Error>(())
        })
        .await;
        cancel.cancel();
        let _ = gateway.await;
        drain.abort();
        ready.context("gateway check timeout")??;
        println!("OK: direct REST + Gateway READY, no messages sent");
        return Ok(());
    }
    let shutdown_media = media.clone();
    let application = app::run(
        config,
        media,
        rest,
        event_rx,
        command_tx,
        status_rx,
        cancel.clone(),
    );
    tokio::pin!(application);
    let result = tokio::select! {r=&mut application=>r,r=&mut gateway=>r.context("gateway task panicked")?,_ =shutdown_signal()=>{cancel.cancel();tokio::time::timeout(Duration::from_secs(15),&mut application).await.context("player shutdown timed out")?}};
    cancel.cancel();
    shutdown_media.shutdown();
    result
}
async fn shutdown_signal() {
    let mut terminate = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())
        .expect("install SIGTERM handler");
    tokio::select! {_=tokio::signal::ctrl_c()=>{},_=terminate.recv()=>{}}
}
