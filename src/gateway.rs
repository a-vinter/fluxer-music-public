//! Gateway heartbeat/resume handling never awaits media, storage or HTTP responses.
use anyhow::{Context, Result, bail, ensure};
use futures_util::{SinkExt, StreamExt};
use serde::Deserialize;
use serde_json::{Value, json};
use std::{sync::Arc, time::Duration};
use tokio::{
    sync::{mpsc, watch},
    time::{Instant, MissedTickBehavior},
};
use tokio_tungstenite::{
    connect_async_with_config,
    tungstenite::{Message, protocol::WebSocketConfig},
};
use tokio_util::sync::CancellationToken;
#[derive(Deserialize)]
pub struct Event {
    pub op: u8,
    #[serde(default)]
    pub t: Option<String>,
    #[serde(default)]
    pub s: Option<u64>,
    #[serde(default)]
    pub d: Value,
}
#[derive(Debug, Clone, Copy, Default)]
pub struct Status {
    pub ready: bool,
    pub heartbeat_rtt_ms: u64,
}
#[derive(Default)]
struct Session {
    id: Option<String>,
    seq: Option<u64>,
    fatal: bool,
}
pub async fn run(
    url: String,
    token: Arc<str>,
    events: mpsc::Sender<Event>,
    mut commands: mpsc::Receiver<Value>,
    status: watch::Sender<Status>,
    cancel: CancellationToken,
) -> Result<()> {
    let mut session = Session::default();
    let mut delay = 1;
    loop {
        if cancel.is_cancelled() {
            return Ok(());
        }
        let result = connection(
            &url,
            &token,
            &events,
            &mut commands,
            &status,
            &cancel,
            &mut session,
        )
        .await;
        if status.borrow().ready {
            delay = 1;
        }
        status.send_modify(|s| s.ready = false);
        if cancel.is_cancelled() {
            return Ok(());
        }
        if session.fatal {
            return result;
        }
        if let Err(error) = result {
            tracing::warn!(error=%error,"gateway reconnecting");
        }
        let sleep = Duration::from_millis(delay * 1000 + rand::random_range(0..250));
        tokio::select! {_ =cancel.cancelled()=>return Ok(()),_=tokio::time::sleep(sleep)=>{}}
        delay = (delay * 2).min(30);
    }
}
async fn connection(
    url: &str,
    token: &str,
    events: &mpsc::Sender<Event>,
    commands: &mut mpsc::Receiver<Value>,
    status: &watch::Sender<Status>,
    cancel: &CancellationToken,
    session: &mut Session,
) -> Result<()> {
    let config = WebSocketConfig::default()
        .max_message_size(Some(8 * 1024 * 1024))
        .max_frame_size(Some(8 * 1024 * 1024));
    let (mut ws, _) = tokio::time::timeout(
        Duration::from_secs(10),
        connect_async_with_config(url, Some(config), false),
    )
    .await
    .context("gateway connect timeout")?
    .context("gateway connect failed")?;
    let hello = tokio::time::timeout(Duration::from_secs(10), ws.next())
        .await
        .context("gateway hello timeout")?
        .context("gateway closed before hello")??;
    let hello: Event = serde_json::from_slice(&hello.into_data())?;
    ensure!(hello.op == 10, "expected gateway hello");
    let millis = hello.d["heartbeat_interval"]
        .as_u64()
        .context("missing heartbeat interval")?;
    ensure!(
        (50..=300_000).contains(&millis),
        "invalid heartbeat interval"
    );
    let identify = match (&session.id, session.seq) {
        (Some(id), Some(seq)) => json!({"op":6,"d":{"token":token,"session_id":id,"seq":seq}}),
        _ => {
            json!({"op":2,"d":{"token":token,"properties":{"os":"Linux","browser":"fluxer-music","device":"headless","e2ee_capable":true}}})
        }
    };
    ws.send(Message::text(identify.to_string())).await?;
    let interval = Duration::from_millis(millis);
    let mut timer = tokio::time::interval_at(Instant::now() + interval, interval);
    timer.set_missed_tick_behavior(MissedTickBehavior::Delay);
    let mut pending = None;
    let mut identified = false;
    let ready_deadline = tokio::time::sleep(Duration::from_secs(30));
    tokio::pin!(ready_deadline);
    loop {
        tokio::select! {biased;
         _=cancel.cancelled()=>{let _=ws.close(None).await;return Ok(())},
         _=&mut ready_deadline,if !identified=>bail!("gateway ready timeout"),
         _=timer.tick()=>{ensure!(pending.is_none(),"gateway heartbeat ACK timeout");ws.send(Message::text(json!({"op":1,"d":session.seq}).to_string())).await?;pending=Some(Instant::now());},
         command=commands.recv(),if identified=>{let Some(command)=command else{return Ok(())};ws.send(Message::text(command.to_string())).await?;},
         message=ws.next()=>{match message.context("gateway disconnected")?? {
          Message::Text(text)=>{let event:Event=serde_json::from_str(&text).context("invalid gateway event")?;match event.op {
           0=>{if event.t.as_deref()==Some("READY"){session.id=event.d["session_id"].as_str().map(str::to_owned);identified=true;status.send_modify(|s|s.ready=true);tracing::info!("gateway ready");}else if event.t.as_deref()==Some("RESUMED"){identified=true;status.send_modify(|s|s.ready=true);tracing::info!("gateway resumed");}let seq=event.s;events.try_send(event).context("gateway event queue is full or closed")?;session.seq=seq;},
           1=>{ws.send(Message::text(json!({"op":1,"d":session.seq}).to_string())).await?;pending=Some(Instant::now());},
           11=>{if let Some(sent)=pending.take(){status.send_modify(|s|s.heartbeat_rtt_ms=sent.elapsed().as_millis()as u64);}},
           7=>bail!("gateway requested reconnect"),9=>{if event.d!=Value::Bool(true){session.id=None;session.seq=None;}bail!("gateway invalidated session")},_=>{}
          }},
          Message::Ping(data)=>ws.send(Message::Pong(data)).await?,
          Message::Close(frame)=>{if let Some(frame)=frame{let code=u16::from(frame.code);session.fatal=matches!(code,4004|4010|4011);if matches!(code,4007|4009){session.id=None;session.seq=None;}bail!("gateway closed (code {code})")}bail!("gateway closed")},_=>{}
         }}
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio_tungstenite::accept_async;
    #[tokio::test]
    async fn heartbeats_and_resumes_last_delivered_sequence() {
        let _ = rustls::crypto::ring::default_provider().install_default();
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("ws://{}", listener.local_addr().unwrap());
        let (done_tx, done_rx) = tokio::sync::oneshot::channel();
        let server = tokio::spawn(async move {
            let (s, _) = listener.accept().await.unwrap();
            let mut ws = accept_async(s).await.unwrap();
            ws.send(Message::text(
                json!({"op":10,"d":{"heartbeat_interval":100}}).to_string(),
            ))
            .await
            .unwrap();
            let id: Value =
                serde_json::from_slice(&ws.next().await.unwrap().unwrap().into_data()).unwrap();
            assert_eq!(id["op"], 2);
            ws.send(Message::text(
                json!({"op":0,"t":"READY","s":1,"d":{"session_id":"fixture"}}).to_string(),
            ))
            .await
            .unwrap();
            ws.send(Message::text(
                json!({"op":0,"t":"VOICE_STATE_UPDATE","s":2,"d":{}}).to_string(),
            ))
            .await
            .unwrap();
            let heartbeat: Value =
                serde_json::from_slice(&ws.next().await.unwrap().unwrap().into_data()).unwrap();
            assert_eq!(heartbeat, json!({"op":1,"d":2}));
            ws.send(Message::text("{\"op\":11,\"d\":null}"))
                .await
                .unwrap();
            drop(ws);
            let (s, _) = listener.accept().await.unwrap();
            let mut ws = accept_async(s).await.unwrap();
            ws.send(Message::text(
                json!({"op":10,"d":{"heartbeat_interval":100}}).to_string(),
            ))
            .await
            .unwrap();
            let resume: Value =
                serde_json::from_slice(&ws.next().await.unwrap().unwrap().into_data()).unwrap();
            assert_eq!(resume["op"], 6);
            assert_eq!(resume["d"]["seq"], 2);
            ws.send(Message::text(
                json!({"op":0,"t":"RESUMED","s":3,"d":{}}).to_string(),
            ))
            .await
            .unwrap();
            let _ = done_tx.send(());
            while let Some(Ok(_)) = ws.next().await {}
        });
        let (tx, mut rx) = mpsc::channel(16);
        let (_cmd, commands) = mpsc::channel(4);
        let (st, _) = watch::channel(Status::default());
        let cancel = CancellationToken::new();
        let task = tokio::spawn(run(
            url,
            "fixture-token".into(),
            tx,
            commands,
            st,
            cancel.clone(),
        ));
        let drain = tokio::spawn(async move { while rx.recv().await.is_some() {} });
        tokio::time::timeout(Duration::from_secs(5), done_rx)
            .await
            .unwrap()
            .unwrap();
        cancel.cancel();
        task.await.unwrap().unwrap();
        server.await.unwrap();
        drain.abort();
    }
}
