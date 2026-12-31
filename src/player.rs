//! Independent, bounded per-guild actors and backpressured 20ms PCM playback.
use crate::{
    commands::{self, Command},
    config::Player as Limits,
    media::{Cached, Media},
    process,
    voice::{AudioSink, Grant, Voice},
};
use anyhow::{Context, Result, bail};
use rand::seq::SliceRandom;
use serde_json::json;
use std::{
    collections::VecDeque,
    path::Path,
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering},
    },
    time::Duration,
};
use tokio::{
    io::{AsyncRead, AsyncReadExt},
    process::Command as Process,
    sync::{mpsc, watch},
    task::JoinHandle,
    time::Instant,
};
use tokio_util::sync::CancellationToken;
#[derive(Clone)]
pub struct Replies(pub mpsc::Sender<(String, String)>);
impl Replies {
    pub fn send(&self, channel: &str, text: impl Into<String>) {
        if self.0.try_send((channel.to_owned(), text.into())).is_err() {
            tracing::warn!("reply queue full or stopped");
        }
    }
}
pub struct Input {
    pub channel: String,
    pub voice_channel: Option<String>,
    pub content: String,
    pub bitrate: u64,
}
#[derive(Clone, Default)]
pub struct Membership {
    pub channel: Option<String>,
    pub connection: Option<String>,
    pub blocked: bool,
}
pub struct Handle {
    pub commands: mpsc::Sender<Input>,
    pub grants: watch::Sender<Option<Arc<Grant>>>,
    pub membership: watch::Sender<Membership>,
    pub cancel: CancellationToken,
    pub task: JoinHandle<()>,
}
#[derive(Clone, Copy, Debug)]
pub struct Control {
    pub paused: bool,
    pub volume: u16,
}
#[derive(Clone)]
struct Entry {
    id: u64,
    query: String,
    ready: Option<Arc<Cached>>,
}
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Repeat {
    Off,
    Track,
    Queue,
}
struct Playing {
    entry: Entry,
    progress: Arc<AtomicU64>,
    cancel: CancellationToken,
    task: JoinHandle<Result<()>>,
}
pub struct Player {
    guild: String,
    limits: Limits,
    media: Media,
    replies: Replies,
    gateway: mpsc::Sender<serde_json::Value>,
    cancel: CancellationToken,
}
impl Player {
    pub fn spawn(
        guild: String,
        limits: Limits,
        media: Media,
        replies: Replies,
        gateway: mpsc::Sender<serde_json::Value>,
        cancel: CancellationToken,
    ) -> Handle {
        let (tx, rx) = mpsc::channel(32);
        let (gt, gr) = watch::channel(None);
        let (mt, mr) = watch::channel(Membership::default());
        let p = Self {
            guild,
            limits,
            media,
            replies,
            gateway,
            cancel: cancel.clone(),
        };
        let task = tokio::spawn(p.run(rx, gr, mr));
        Handle {
            commands: tx,
            grants: gt,
            membership: mt,
            cancel,
            task,
        }
    }
    async fn join(
        &self,
        channel: &str,
        grants: &mut watch::Receiver<Option<Arc<Grant>>>,
        membership: &watch::Receiver<Membership>,
        bitrate: u64,
    ) -> Result<(Voice, Arc<Grant>)> {
        grants.borrow_and_update();
        let connection = membership.borrow().connection.clone();
        self.gateway.send(json!({"op":4,"d":{"guild_id":self.guild,"channel_id":channel,"connection_id":connection,"self_mute":false,"self_deaf":false,"self_video":false,"self_stream":false,"p2p":false}})).await.context("gateway stopped")?;
        let grant = tokio::time::timeout(Duration::from_secs(12), async {
            loop {
                grants
                    .changed()
                    .await
                    .context("voice grant channel closed")?;
                if let Some(g) = grants.borrow().clone()
                    && g.channel_id == channel
                {
                    return Ok::<_, anyhow::Error>(g);
                }
            }
        })
        .await
        .context("voice grant timeout; check CONNECT/SPEAK and voice channel type")??;
        let voice = tokio::select! {_ =self.cancel.cancelled()=>bail!("player stopped"),r=Voice::connect(&grant,bitrate)=>r?};
        Ok((voice, grant))
    }
    async fn run(
        self,
        mut inputs: mpsc::Receiver<Input>,
        mut grants: watch::Receiver<Option<Arc<Grant>>>,
        mut membership: watch::Receiver<Membership>,
    ) {
        let mut voice: Option<Voice> = None;
        let mut grant: Option<Arc<Grant>> = None;
        let mut channel = String::new();
        let mut reply_channel = String::new();
        let mut queue: VecDeque<Entry> = VecDeque::new();
        let mut preparing: Option<(u64, JoinHandle<Result<Arc<Cached>>>)> = None;
        let mut playing: Option<Playing> = None;
        let mut next_id = 0;
        let mut bitrate = self.limits.max_bitrate.min(96000);
        let mut repeat = Repeat::Off;
        let mut paused = false;
        let (controls, control_rx) = watch::channel(Control {
            paused: false,
            volume: self.limits.volume,
        });
        let mut idle_since = Instant::now();
        let mut idle = tokio::time::interval(Duration::from_secs(5));
        idle.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        loop {
            if let Some(connected_voice) = voice.as_ref()
                && playing.is_none()
                && !paused
                && queue.front().is_some_and(|e| e.ready.is_some())
            {
                let entry = queue.pop_front().expect("front was checked");
                let track = entry.ready.as_ref().expect("track was prepared").clone();
                let sink = connected_voice.sink();
                let cancel = self.cancel.child_token();
                let progress = Arc::new(AtomicU64::new(0));
                let task = tokio::spawn(play(
                    self.media.config().ffmpeg.clone(),
                    track,
                    sink,
                    control_rx.clone(),
                    cancel.clone(),
                    progress.clone(),
                    (self.limits.fade_in_ms, self.limits.fade_out_ms),
                ));
                self.replies.send(
                    &reply_channel,
                    format!(
                        "Playing: {}",
                        entry
                            .ready
                            .as_ref()
                            .expect("track was prepared")
                            .track
                            .title
                    ),
                );
                playing = Some(Playing {
                    entry,
                    progress,
                    cancel,
                    task,
                });
            }
            if preparing.is_none()
                && let Some(entry) = queue.iter().find(|e| e.ready.is_none())
            {
                let id = entry.id;
                let query = entry.query.clone();
                let media = self.media.clone();
                preparing = Some((id, tokio::spawn(async move { media.get(&query).await })));
            }
            tokio::select! {
                         _=self.cancel.cancelled()=>break,
                         _=idle.tick()=>{if playing.is_some()||!queue.is_empty(){idle_since=Instant::now();}else if idle_since.elapsed()>=Duration::from_secs(self.limits.idle_timeout_seconds){break}},
                         result=prepared(&mut preparing),if preparing.is_some()=>{let (id,result)=result;preparing=None;match result {Ok(Ok(track))=>{if let Some(e)=queue.iter_mut().find(|e|e.id==id){e.ready=Some(track)}},_=>{queue.retain(|e|e.id!=id);self.replies.send(&reply_channel,"Could not load track");}}},
                         result=finished(&mut playing),if playing.is_some()=>{let old=playing.take().expect("playing task was checked");if let Some(v)=&voice{v.sink().clear();}match result {Ok(Ok(()))=>match repeat{Repeat::Track=>queue.push_front(old.entry),Repeat::Queue=>queue.push_back(old.entry),Repeat::Off=>{}},_=>self.replies.send(&reply_channel,"Playback failed")};idle_since=Instant::now();},
                         result=grants.changed(),if voice.is_some()=>{if result.is_err(){break}let new=grants.borrow().clone();if let Some(new)=new&& new.channel_id==channel&&grant.as_ref().is_some_and(|g|g.token!=new.token||g.e2ee_key!=new.e2ee_key){if let Some(old)=stop_playing(&mut playing).await{queue.push_front(old)}
            if let Some(old)=voice.take(){old.close().await}match Voice::connect(&new,bitrate).await{Ok(v)=>{voice=Some(v);grant=Some(new)},Err(_)=>self.replies.send(&reply_channel,"Voice connection failed")}}},
                         result=membership.changed()=>{if result.is_err(){break}let state=membership.borrow().clone();controls.send_modify(|c|c.paused=paused||state.blocked);if state.channel.is_none()&&voice.is_some(){if let Some(old)=stop_playing(&mut playing).await{queue.push_front(old)}
            if let Some(v)=voice.take(){v.close().await}channel.clear();grant=None;self.replies.send(&reply_channel,"Disconnected");}},
                         _=disconnected(&mut voice),if voice.is_some()=>{if let Some(old)=stop_playing(&mut playing).await{queue.push_front(old)}
            if let Some(v)=voice.take(){v.close().await}self.replies.send(&reply_channel,"Disconnected");},
                         input=inputs.recv()=>{let Some(input)=input else{break};reply_channel=input.channel.clone();let Some(command)=commands::parse(&input.content,"!") else{continue};
                          let Some(user_voice)=input.voice_channel.as_deref()else{self.replies.send(&input.channel,"Join a voice channel first");continue};
                          if !channel.is_empty()&&channel!=user_voice {self.replies.send(&input.channel,"Join the bot's voice channel");continue}
                          if matches!(command,Command::Join|Command::Play(_))&&voice.is_none(){match self.join(user_voice,&mut grants,&membership,input.bitrate.min(self.limits.max_bitrate)).await{Ok((v,g))=>{voice=Some(v);grant=Some(g);bitrate=input.bitrate.min(self.limits.max_bitrate);channel=user_voice.to_owned();if matches!(command,Command::Join){self.replies.send(&input.channel,"Joined");}},Err(_)=>{self.replies.send(&input.channel,"Could not connect");continue}}}
                          match command {
                           Command::Play(query)=>{if queue.len()>=self.limits.queue_capacity{self.replies.send(&input.channel,"Queue full");continue}
            if let Err(e)=crate::media::normalize(query,&self.media.config().search){self.replies.send(&input.channel,format!("{e}"));continue}next_id+=1;queue.push_back(Entry{id:next_id,query:query.to_owned(),ready:None});self.replies.send(&input.channel,format!("Queued #{}",queue.len()));},
                           Command::Join=>{},Command::Leave=>break,
                           Command::Skip=>{stop_playing(&mut playing).await;self.replies.send(&input.channel,"Skipped");},
                           Command::Stop=>{stop_playing(&mut playing).await;queue.clear();if let Some((_,task))=preparing.take(){task.abort();let _=task.await;}paused=false;controls.send_modify(|c|c.paused=membership.borrow().blocked);self.replies.send(&input.channel,"Stopped");},
                           Command::Pause=>{paused=true;controls.send_modify(|c|c.paused=true);if let Some(v)=&voice{v.sink().clear();}self.replies.send(&input.channel,"Paused");},
                           Command::Resume=>{paused=false;controls.send_modify(|c|c.paused=membership.borrow().blocked);self.replies.send(&input.channel,"Resumed");},
                           Command::Queue=>{let text=queue.iter().take(12).enumerate().map(|(i,e)|format!("{}. {}",i+1,e.ready.as_ref().map(|t|t.track.title.as_str()).unwrap_or("Loading"))).collect::<Vec<_>>().join("\n");self.replies.send(&input.channel,if text.is_empty(){"Queue is empty".into()}else{text});},
                           Command::Shuffle=>{queue.make_contiguous().shuffle(&mut rand::rng());self.replies.send(&input.channel,"Shuffled");},
                           Command::Loop(mode)=>{match mode{"off"=>repeat=Repeat::Off,"track"=>repeat=Repeat::Track,"queue"=>repeat=Repeat::Queue,_=>{self.replies.send(&input.channel,"!loop off|track|queue");continue}}self.replies.send(&input.channel,format!("Loop: {mode}"));},
                           Command::Volume(value)=>match value.parse::<u16>(){Ok(v)if v<=200=>{controls.send_modify(|c|c.volume=v);self.replies.send(&input.channel,format!("Volume: {v}%"));},_=>self.replies.send(&input.channel,"!volume 0..200")},
                           Command::NowPlaying=>{if let Some(p)=&playing{let t=&p.entry.ready.as_ref().expect("playing entry has audio").track;self.replies.send(&input.channel,format!("{} · {} / {}s{}",t.title,p.progress.load(Ordering::Relaxed)/1000,t.duration_ms/1000,if paused{" · paused"}else{""}));}else{self.replies.send(&input.channel,"Nothing playing");}},_=>{}
                          }
                         }
                        }
        }
        if let Some((_, task)) = preparing {
            task.abort();
            let _ = task.await;
        }
        stop_playing(&mut playing).await;
        if let Some(v) = voice {
            v.close().await
        }
        let connection = grant
            .as_ref()
            .map(|g| g.connection_id.clone())
            .or_else(|| membership.borrow().connection.clone());
        if let Some(connection) = connection {
            let _=self.gateway.try_send(json!({"op":4,"d":{"guild_id":self.guild,"channel_id":null,"connection_id":connection}}));
        }
        tracing::info!("guild player stopped");
    }
}
async fn prepared(
    task: &mut Option<(u64, JoinHandle<Result<Arc<Cached>>>)>,
) -> (
    u64,
    std::result::Result<Result<Arc<Cached>>, tokio::task::JoinError>,
) {
    let (id, task) = task.as_mut().expect("preparation task is present");
    (*id, task.await)
}
async fn finished(
    task: &mut Option<Playing>,
) -> std::result::Result<Result<()>, tokio::task::JoinError> {
    (&mut task.as_mut().expect("playing task is present").task).await
}
async fn disconnected(voice: &mut Option<Voice>) {
    let v = voice.as_mut().expect("voice is connected");
    if !*v.disconnected.borrow() {
        let _ = v.disconnected.changed().await;
    }
}
async fn stop_playing(task: &mut Option<Playing>) -> Option<Entry> {
    if let Some(p) = task.take() {
        p.cancel.cancel();
        let mut task = p.task;
        if tokio::time::timeout(Duration::from_secs(3), &mut task)
            .await
            .is_err()
        {
            task.abort();
            let _ = task.await;
        }
        Some(p.entry)
    } else {
        None
    }
}
async fn read_frame(
    reader: &mut (impl AsyncRead + Unpin),
    bytes: &mut [u8; 3840],
) -> Result<usize> {
    let mut used = 0;
    while used < bytes.len() {
        let n = reader.read(&mut bytes[used..]).await?;
        if n == 0 {
            break;
        }
        used += n;
    }
    Ok(used)
}
pub async fn play(
    ffmpeg: std::path::PathBuf,
    track: Arc<Cached>,
    sink: AudioSink,
    mut control: watch::Receiver<Control>,
    cancel: CancellationToken,
    progress: Arc<AtomicU64>,
    fade: (u16, u16),
) -> Result<()> {
    let result = stream_pcm(
        &ffmpeg,
        &track.path,
        &sink,
        &mut control,
        &progress,
        &cancel,
        fade,
    )
    .await;
    if result.is_ok() {
        tokio::time::timeout(Duration::from_secs(1), sink.drain())
            .await
            .context("audio drain stalled")??;
    }
    sink.clear();
    result
}
async fn stream_pcm(
    ffmpeg: &Path,
    path: &Path,
    sink: &AudioSink,
    control: &mut watch::Receiver<Control>,
    progress: &AtomicU64,
    cancel: &CancellationToken,
    fade: (u16, u16),
) -> Result<()> {
    let mut command = Process::new(ffmpeg);
    command
        .args([
            "-nostdin",
            "-v",
            "error",
            "-protocol_whitelist",
            "file,pipe",
            "-threads",
            "1",
            "-i",
        ])
        .arg(path)
        .args([
            "-vn",
            "-f",
            "s16le",
            "-acodec",
            "pcm_s16le",
            "-ar",
            "48000",
            "-ac",
            "2",
            "-threads",
            "1",
            "pipe:1",
        ]);
    let (mut child, _group) = process::spawn(&mut command)?;
    let mut stdout = child.stdout.take().context("missing decoder stdout")?;
    let stderr = child.stderr.take().context("missing decoder stderr")?;
    let drain = tokio::spawn(async move {
        let mut stderr = stderr.take(64 * 1024);
        let mut data = Vec::new();
        let _ = stderr.read_to_end(&mut data).await;
    });
    let fade_in = usize::from(fade.0) * 48;
    let fade_out = usize::from(fade.1) * 48;
    let lookahead = fade_out.div_ceil(960);
    let mut pending: VecDeque<[i16; 1920]> = VecDeque::with_capacity(lookahead + 2);
    let mut eof = false;
    let mut stop_left = None;
    let mut rendered = 0usize;
    let mut bytes = [0u8; 3840];
    loop {
        while control.borrow().paused {
            sink.clear();
            tokio::select! {_=cancel.cancelled()=>return Ok(()),r=control.changed()=>{r.context("playback controls closed")?;}}
        }
        while pending.len() <= lookahead && !eof && !cancel.is_cancelled() {
            let n =
                tokio::time::timeout(Duration::from_secs(2), read_frame(&mut stdout, &mut bytes))
                    .await
                    .context("decoder stalled")??;
            if n == 0 {
                eof = true;
                break;
            }
            if n % 4 != 0 {
                bail!("decoder produced a partial stereo sample")
            }
            bytes[n..].fill(0);
            let mut samples = [0i16; 1920];
            for (s, r) in samples.iter_mut().zip(bytes.as_chunks::<2>().0.iter()) {
                *s = i16::from_le_bytes([r[0], r[1]]);
            }
            pending.push_back(samples);
        }
        if pending.is_empty() {
            break;
        }
        if cancel.is_cancelled() && stop_left.is_none() {
            if fade_out == 0 {
                return Ok(());
            }
            stop_left = Some(fade_out.min(pending.len() * 960));
        }
        let remaining = if let Some(left) = stop_left {
            left
        } else if eof {
            pending.len() * 960
        } else {
            usize::MAX
        };
        let mut samples = pending.pop_front().expect("audio lookahead is nonempty");
        let volume = f32::from(control.borrow().volume) / 100.0;
        for (frame, stereo) in samples.as_chunks_mut::<2>().0.iter_mut().enumerate() {
            let gain = volume
                * envelope(
                    rendered + frame,
                    fade_in,
                    remaining.saturating_sub(frame + 1),
                    fade_out,
                );
            for sample in stereo {
                *sample = (f32::from(*sample) * gain) as i16;
            }
        }
        tokio::time::timeout(Duration::from_secs(1), sink.capture(&samples))
            .await
            .context("audio source stalled")??;
        rendered += 960;
        progress.fetch_add(20, Ordering::Relaxed);
        if let Some(left) = stop_left.as_mut() {
            *left = left.saturating_sub(960);
            if *left == 0 {
                return Ok(());
            }
        }
    }
    let status = child.wait().await?;
    let _ = drain.await;
    if !status.success() {
        bail!("audio decoder failed")
    };
    Ok(())
}
fn envelope(position: usize, fade_in: usize, remaining: usize, fade_out: usize) -> f32 {
    let start = if fade_in == 0 {
        1.0
    } else {
        (position as f32 / fade_in as f32).min(1.0)
    };
    let end = if fade_out == 0 {
        1.0
    } else {
        (remaining as f32 / fade_out as f32).min(1.0)
    };
    start.min(end)
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn fade_has_smooth_zero_endpoints() {
        assert_eq!(envelope(0, 2880, 99999, 7680), 0.0);
        assert_eq!(envelope(99999, 2880, 0, 7680), 0.0);
        assert_eq!(envelope(5000, 2880, 99999, 7680), 1.0);
        let gains: Vec<_> = (0..7680)
            .map(|i| envelope(10000 + i, 2880, 7679 - i, 7680))
            .collect();
        assert!(
            gains
                .windows(2)
                .all(|p| p[0] >= p[1] && (p[0] - p[1]) < 0.001)
        );
    }
    #[tokio::test]
    async fn handles_partial_pipe_reads_and_padding() {
        let mut reader = &[1u8, 2, 3, 4][..];
        let mut b = [0u8; 3840];
        assert_eq!(read_frame(&mut reader, &mut b).await.unwrap(), 4);
        assert_eq!(&b[..4], &[1, 2, 3, 4]);
    }
}
