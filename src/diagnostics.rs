//! Explicit deployment checks. Voice probing only selects an initially empty voice channel.
use crate::{
    config::Config,
    gateway::Event,
    media::Media,
    player::{self, Control},
    voice::{Grant, Voice},
};
use anyhow::{Context, Result, bail, ensure};
use serde_json::json;
use std::{
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering},
    },
    time::Duration,
};
use tokio::sync::{mpsc, watch};
use tokio_util::sync::CancellationToken;
pub async fn voice_check(
    config: &Config,
    media: &Media,
    mut events: mpsc::Receiver<Event>,
    commands: mpsc::Sender<serde_json::Value>,
) -> Result<()> {
    let (guild, channel, bitrate) = tokio::time::timeout(Duration::from_secs(15), async {
        while let Some(event) = events.recv().await {
            if event.t.as_deref() != Some("GUILD_CREATE") {
                continue;
            }
            let d = event.d;
            let Some(guild) = d["id"].as_str() else {
                continue;
            };
            if !config.fluxer.allowed_guilds.is_empty()
                && !config.fluxer.allowed_guilds.iter().any(|g| g == guild)
            {
                continue;
            }
            if let Some(channels) = d["channels"].as_array() {
                for c in channels {
                    let Some(channel) = c["id"].as_str() else {
                        continue;
                    };
                    let occupied = d["voice_states"].as_array().is_some_and(|states| {
                        states
                            .iter()
                            .any(|s| s["channel_id"].as_str() == Some(channel))
                    });
                    if c["type"].as_u64() == Some(2) && !occupied {
                        return Ok::<_, anyhow::Error>((
                            guild.to_owned(),
                            channel.to_owned(),
                            c["bitrate"]
                                .as_u64()
                                .unwrap_or(96000)
                                .min(config.player.max_bitrate),
                        ));
                    }
                }
            }
        }
        bail!("no empty normal voice channel available")
    })
    .await
    .context("no empty voice channel arrived before timeout")??;
    let track = media
        .get("https://www.youtube.com/watch?v=jNQXAC9IVRw")
        .await?;
    commands.send(json!({"op":4,"d":{"guild_id":guild,"channel_id":channel,"self_mute":false,"self_deaf":false,"self_video":false,"p2p":false}})).await?;
    let grant = tokio::time::timeout(Duration::from_secs(15), async {
        while let Some(event) = events.recv().await {
            if event.t.as_deref() == Some("VOICE_SERVER_UPDATE") {
                let g: Grant = serde_json::from_value(event.d)?;
                if g.guild_id.as_deref() == Some(&guild) && g.channel_id == channel {
                    return Ok::<_, anyhow::Error>(g);
                }
            }
        }
        bail!("voice grant event stream closed")
    })
    .await
    .context("voice grant timeout")??;
    let result=async{let voice=Voice::connect(&grant,bitrate).await?;let progress=Arc::new(AtomicU64::new(0));let(_controls,rx)=watch::channel(Control{paused:false,volume:100});let start=std::time::Instant::now();let cpu_before=cpu_ticks();let result=player::play(config.media.ffmpeg.clone(),track.clone(),voice.sink(),rx,CancellationToken::new(),progress.clone(),(config.player.fade_in_ms,config.player.fade_out_ms)).await;let stats=voice.sent().await;let status=std::fs::read_to_string("/proc/self/status").unwrap_or_default();let rss=status.lines().find(|l|l.starts_with("VmHWM:")).and_then(|l|l.split_whitespace().nth(1)).and_then(|n|n.parse::<u64>().ok()).unwrap_or_default();voice.close().await;result?;let(packets,bytes)=stats?;ensure!(packets>0&&bytes>0,"no outbound RTP audio was observed");println!("{}",json!({"check":"voice","guild":guild,"channel":channel,"codec":track.track.codec,"source_bytes":track.track.size_bytes,"configured_bitrate":bitrate,"played_ms":progress.load(Ordering::Relaxed),"elapsed_seconds":start.elapsed().as_secs_f64(),"cpu_ticks":cpu_ticks().saturating_sub(cpu_before),"rss_peak_kib":rss,"packets_sent":packets,"bytes_sent":bytes}));Ok(())}.await;
    let _=commands.send(json!({"op":4,"d":{"guild_id":guild,"channel_id":null,"connection_id":grant.connection_id}})).await;
    result
}
fn cpu_ticks() -> u64 {
    std::fs::read_to_string("/proc/self/stat")
        .ok()
        .and_then(|s| {
            let tail = s.rsplit_once(')')?.1;
            let p: Vec<_> = tail.split_whitespace().collect();
            Some(p.get(11)?.parse::<u64>().ok()? + p.get(12)?.parse::<u64>().ok()?)
        })
        .unwrap_or_default()
}
