//! LiveKit-specific transport is isolated from command, cache and player logic.
use anyhow::{Context, Result, ensure};
use livekit::{
    Room, RoomEvent, RoomOptions,
    e2ee::{
        E2eeOptions, EncryptionType,
        key_provider::{KeyProvider, KeyProviderOptions},
    },
    options::{AudioEncoding, TrackPublishOptions},
    track::{LocalAudioTrack, LocalTrack, TrackSource},
    webrtc::{
        audio_frame::AudioFrame,
        audio_source::{AudioSourceOptions, RtcAudioSource, native::NativeAudioSource},
    },
};
use serde::Deserialize;
use std::{borrow::Cow, time::Duration};
use tokio::{sync::watch, task::JoinHandle};
#[derive(Deserialize)]
pub struct Grant {
    pub guild_id: Option<String>,
    pub channel_id: String,
    pub connection_id: String,
    pub endpoint: Option<String>,
    pub token: Option<String>,
    pub e2ee_key: Option<String>,
    #[serde(default)]
    pub p2p: bool,
}
#[derive(Clone)]
pub struct AudioSink(NativeAudioSource);
impl AudioSink {
    pub async fn capture(&self, samples: &[i16]) -> Result<()> {
        ensure!(
            samples.len() == 1920,
            "audio frame must contain 20ms of 48kHz stereo"
        );
        self.0
            .capture_frame(&AudioFrame {
                data: Cow::Borrowed(samples),
                sample_rate: 48000,
                num_channels: 2,
                samples_per_channel: 960,
            })
            .await
            .context("capture audio frame")
    }
    pub async fn drain(&self) -> Result<()> {
        let silence = [0i16; 1920];
        for _ in 0..2 {
            self.capture(&silence).await?;
        }
        Ok(())
    }
    pub fn clear(&self) {
        self.0.clear_buffer();
    }
}
pub struct Voice {
    room: Room,
    sink: AudioSink,
    events: JoinHandle<()>,
    pub disconnected: watch::Receiver<bool>,
}
impl Voice {
    pub async fn connect(grant: &Grant, bitrate: u64) -> Result<Self> {
        ensure!(
            !grant.p2p,
            "P2P-only voice channels are not supported by this LiveKit backend"
        );
        let endpoint = grant
            .endpoint
            .as_deref()
            .context("voice grant has no endpoint")?;
        let token = grant.token.as_deref().context("voice grant has no token")?;
        let endpoint = websocket_endpoint(endpoint)?;
        let u = url::Url::parse(&endpoint)?;
        ensure!(
            matches!(u.scheme(), "ws" | "wss") && u.username().is_empty() && u.password().is_none(),
            "invalid voice endpoint"
        );
        let source = NativeAudioSource::new(
            AudioSourceOptions {
                echo_cancellation: false,
                noise_suppression: false,
                auto_gain_control: false,
            },
            48000,
            2,
            40,
        );
        let track = LocalAudioTrack::create_audio_track(
            "fluxer-music",
            RtcAudioSource::Native(source.clone()),
        );
        let encryption = grant.e2ee_key.as_ref().map(|key| E2eeOptions {
            encryption_type: EncryptionType::Gcm,
            key_provider: KeyProvider::with_shared_key(
                KeyProviderOptions::default(),
                key.as_bytes().to_vec(),
            ),
        });
        let mut options = RoomOptions::default();
        options.auto_subscribe = false;
        options.encryption = encryption;
        options.join_retries = 1;
        options.connect_timeout = Duration::from_secs(8);
        options.publish_tracks = vec![(
            LocalTrack::Audio(track),
            TrackPublishOptions {
                source: TrackSource::Microphone,
                audio_encoding: Some(AudioEncoding {
                    max_bitrate: bitrate.clamp(6000, 384000),
                }),
                dtx: false,
                red: true,
                ..Default::default()
            },
        )];
        let (room, mut events) = tokio::time::timeout(
            Duration::from_secs(20),
            Room::connect(&endpoint, token, options),
        )
        .await
        .context("voice connect timeout")?
        .map_err(|_| {
            anyhow::anyhow!(
                "LiveKit connection failed; check voice endpoint/ICE and bot SPEAK permission"
            )
        })?;
        let (tx, disconnected) = watch::channel(false);
        let task = tokio::spawn(async move {
            while let Some(event) = events.recv().await {
                if matches!(event, RoomEvent::Disconnected { .. }) {
                    tx.send_replace(true);
                    break;
                }
            }
            tx.send_replace(true);
        });
        Ok(Self {
            room,
            sink: AudioSink(source),
            events: task,
            disconnected,
        })
    }
    pub async fn sent(&self) -> Result<(u64, u64)> {
        let stats = self.room.get_stats().await?;
        let mut result = (0, 0);
        for s in stats.publisher_stats {
            if let livekit::webrtc::stats::RtcStats::OutboundRtp(s) = s {
                result.0 += s.sent.packets_sent;
                result.1 += s.sent.bytes_sent;
            }
        }
        Ok(result)
    }
    pub fn sink(&self) -> AudioSink {
        self.sink.clone()
    }
    pub async fn close(self) {
        self.sink.clear();
        let _ = self.room.close().await;
        self.events.abort();
    }
}

fn websocket_endpoint(endpoint: &str) -> Result<String> {
    let mut u = url::Url::parse(endpoint)?;
    ensure!(
        u.username().is_empty() && u.password().is_none(),
        "voice endpoint must not embed credentials"
    );
    let scheme = match u.scheme() {
        "https" => "wss",
        "http" => "ws",
        "wss" => "wss",
        "ws" => "ws",
        other => anyhow::bail!("unsupported voice endpoint scheme: {other}"),
    };
    u.set_scheme(scheme)
        .map_err(|_| anyhow::anyhow!("cannot normalize voice endpoint"))?;
    Ok(u.to_string())
}

#[cfg(test)]
mod tests {
    use super::*;
    use futures_util::StreamExt;
    use livekit::{track::RemoteTrack, webrtc::audio_stream::native::NativeAudioStream};
    #[test]
    fn normalizes_livekit_endpoint_without_losing_path() {
        assert_eq!(
            websocket_endpoint("https://voice.example/livekit").unwrap(),
            "wss://voice.example/livekit"
        );
        assert_eq!(
            websocket_endpoint("http://127.0.0.1:7880").unwrap(),
            "ws://127.0.0.1:7880/"
        );
        assert!(websocket_endpoint("https://user:secret@voice.example").is_err());
        assert!(websocket_endpoint("file:///a").is_err());
    }
    async fn token(identity: &str, room: &str) -> String {
        let code = r#"import json,base64,hmac,hashlib,time,sys
enc=lambda x:base64.urlsafe_b64encode(json.dumps(x,separators=(',',':')).encode()).rstrip(b'=')
a=enc({'alg':'HS256','typ':'JWT'});b=enc({'iss':'devkey','sub':sys.argv[1],'exp':int(time.time())+120,'nbf':int(time.time())-10,'video':{'roomJoin':True,'room':sys.argv[2],'canPublish':True,'canSubscribe':True}});s=a+b'.'+b
print((s+b'.'+base64.urlsafe_b64encode(hmac.new(b'secretsecretsecretsecretsecretsecret',s,hashlib.sha256).digest()).rstrip(b'=')).decode())"#;
        let out = tokio::process::Command::new("python3")
            .args(["-c", code, identity, room])
            .output()
            .await
            .unwrap();
        assert!(out.status.success());
        String::from_utf8(out.stdout).unwrap().trim().into()
    }
    #[tokio::test]
    #[ignore = "requires isolated LiveKit at ws://127.0.0.1:17880"]
    async fn publishes_real_audio_with_and_without_e2ee() {
        let _ = rustls::crypto::ring::default_provider().install_default();
        for encrypted in [false, true] {
            let room_name = if encrypted {
                "music-encrypted"
            } else {
                "music-plain"
            };
            let key = encrypted.then_some("fixture-encryption-key".to_owned());
            let mut options = RoomOptions::default();
            options.encryption = key.as_ref().map(|k| E2eeOptions {
                encryption_type: EncryptionType::Gcm,
                key_provider: KeyProvider::with_shared_key(
                    KeyProviderOptions::default(),
                    k.as_bytes().to_vec(),
                ),
            });
            let (receiver, mut events) = Room::connect(
                "ws://127.0.0.1:17880",
                &token("listener", room_name).await,
                options,
            )
            .await
            .unwrap();
            let grant = Grant {
                guild_id: Some("1".into()),
                channel_id: "2".into(),
                connection_id: "fixture".into(),
                endpoint: Some("ws://127.0.0.1:17880".into()),
                token: Some(token("publisher", room_name).await),
                e2ee_key: key,
                p2p: false,
            };
            let sender = Voice::connect(&grant, 384000).await.unwrap();
            let track = tokio::time::timeout(Duration::from_secs(8), async {
                loop {
                    if let Some(RoomEvent::TrackSubscribed {
                        track: RemoteTrack::Audio(t),
                        ..
                    }) = events.recv().await
                    {
                        break t;
                    }
                }
            })
            .await
            .unwrap();
            let mut stream = NativeAudioStream::new(track.rtc_track(), 48000, 2);
            let sink = sender.sink();
            let task = tokio::spawn(async move {
                for n in 0..100 {
                    let mut pcm = [0i16; 1920];
                    for (i, stereo) in pcm.as_chunks_mut::<2>().0.iter_mut().enumerate() {
                        let v = ((f64::from(n * 960 + i as u32) * 440.0 * std::f64::consts::TAU
                            / 48000.0)
                            .sin()
                            * 8000.0) as i16;
                        *stereo = [v, v];
                    }
                    sink.capture(&pcm).await.unwrap();
                }
            });
            let mut frames = 0;
            let mut nonzero = 0;
            tokio::time::timeout(Duration::from_secs(8), async {
                while frames < 30 {
                    let f = stream.next().await.unwrap();
                    frames += 1;
                    nonzero += f.data.iter().filter(|v| v.unsigned_abs() > 100).count();
                }
            })
            .await
            .unwrap();
            assert!(
                nonzero > 1000,
                "decoded audio must contain the sent tone, encrypted={encrypted}"
            );
            task.abort();
            let _ = task.await;
            sender.close().await;
            receiver.close().await.unwrap();
            println!(
                "LiveKit loopback encrypted={encrypted} decoded_frames={frames} nonzero_samples={nonzero}"
            );
        }
        let status = std::fs::read_to_string("/proc/self/status").unwrap();
        println!(
            "{}",
            status
                .lines()
                .filter(|l| l.starts_with("VmHWM:") || l.starts_with("Threads:"))
                .collect::<Vec<_>>()
                .join(" ")
        );
    }
}
