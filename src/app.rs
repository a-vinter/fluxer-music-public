//! Gateway state and command admission. Guild actors own all playback state.
use crate::{
    commands::{self, Command},
    config::Config,
    gateway::{Event, Status},
    media::Media,
    player::{self, Handle, Input, Membership, Replies},
    rest::Rest,
    voice::Grant,
};
use anyhow::Result;
use std::{
    collections::{HashMap, HashSet, VecDeque},
    sync::Arc,
};
use tokio::sync::{mpsc, watch};
use tokio_util::sync::CancellationToken;
#[derive(Default)]
struct Roster {
    connections: HashMap<(String, String, String), (Option<String>, u64)>,
}
impl Roster {
    fn update(&mut self, guild: &str, data: &serde_json::Value) {
        let Some(user) = data["user_id"].as_str() else {
            return;
        };
        let key = (
            guild.to_owned(),
            user.to_owned(),
            data["connection_id"]
                .as_str()
                .unwrap_or("legacy")
                .to_owned(),
        );
        let version = data["version"].as_u64().unwrap_or(0);
        if self
            .connections
            .get(&key)
            .is_some_and(|(_, v)| *v > version)
        {
            return;
        }
        let channel = data["channel_id"].as_str().map(str::to_owned);
        if channel.is_none() {
            self.connections.remove(&key);
        } else {
            self.connections.insert(key, (channel, version));
        }
    }
    fn channel(&self, guild: &str, user: &str) -> Option<String> {
        let mut channels = self
            .connections
            .iter()
            .filter(|((g, u, _), _)| g == guild && u == user)
            .filter_map(|(_, (c, _))| c.as_ref());
        let first = channels.next()?.clone();
        channels.all(|c| c == &first).then_some(first)
    }
    fn clear_guild(&mut self, guild: &str) {
        self.connections.retain(|(g, _, _), _| g != guild);
    }
}
pub async fn run(
    config: Config,
    media: Media,
    rest: Rest,
    mut events: mpsc::Receiver<Event>,
    gateway: mpsc::Sender<serde_json::Value>,
    status: watch::Receiver<Status>,
    cancel: CancellationToken,
) -> Result<()> {
    let (tx, mut replies) = mpsc::channel::<(String, String)>(64);
    let reply = Replies(tx);
    let sender = rest.clone();
    let reply_task = tokio::spawn(async move {
        while let Some((channel, text)) = replies.recv().await {
            if let Err(error) = sender.message(&channel, &text).await {
                tracing::warn!(error=%error,"could not send reply");
            }
        }
    });
    let mut players: HashMap<String, Handle> = HashMap::new();
    let mut roster = Roster::default();
    let mut channels = HashMap::<String, String>::new();
    let mut bitrates = HashMap::<String, u64>::new();
    let mut bot = String::new();
    let mut session = String::new();
    let mut seen = HashSet::new();
    let mut recent = VecDeque::new();
    let mut idle = tokio::time::interval(std::time::Duration::from_secs(30));
    idle.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    loop {
        tokio::select! {
                 _=cancel.cancelled()=>break,
                 _=idle.tick()=>{let finished:Vec<_>=players.iter().filter(|(_,h)|h.task.is_finished()).map(|(g,_)|g.clone()).collect();for g in finished{if let Some(h)=players.remove(&g)&& let Err(e)=h.task.await{tracing::error!(error=%e,"guild actor crashed");}}
        if let Err(e)=media.prune().await{tracing::warn!(error=%e,"cache maintenance failed");}},
                 event=events.recv()=>{let Some(event)=event else{break};let d=event.d;match event.t.as_deref(){
                  Some("READY")=>{for(_,h)in players.drain(){h.cancel.cancel();let _=h.task.await;}roster=Roster::default();channels.clear();bot=d["user"]["id"].as_str().unwrap_or_default().into();session=d["session_id"].as_str().unwrap_or_default().into();},
                  Some("GUILD_CREATE"|"GUILD_SYNC")=>{if let Some(guild)=d["id"].as_str(){roster.clear_guild(guild);if let Some(v)=d["voice_states"].as_array(){for state in v{roster.update(guild,state);}}
        if let Some(v)=d["channels"].as_array(){for channel in v{if let Some(id)=channel["id"].as_str(){channels.insert(id.into(),guild.into());if let Some(rate)=channel["bitrate"].as_u64(){bitrates.insert(id.into(),rate);}}}}}},
                  Some("GUILD_DELETE")=>{if let Some(guild)=d["id"].as_str(){roster.clear_guild(guild);channels.retain(|_,g|g!=guild);if let Some(h)=players.remove(guild){h.cancel.cancel();let _=h.task.await;}}},
                  Some("CHANNEL_CREATE"|"CHANNEL_UPDATE")=>{if let(Some(id),Some(guild))=(d["id"].as_str(),d["guild_id"].as_str()){channels.insert(id.into(),guild.into());if let Some(rate)=d["bitrate"].as_u64(){bitrates.insert(id.into(),rate);}}},
                  Some("CHANNEL_DELETE")=>{if let Some(id)=d["id"].as_str(){channels.remove(id);}},
                  Some("VOICE_STATE_UPDATE")=>{if let Some(guild)=d["guild_id"].as_str(){roster.update(guild,&d);if d["user_id"].as_str()==Some(&bot)&&d["session_id"].as_str().is_none_or(|id|id==session)&& let Some(h)=players.get(guild){h.membership.send_replace(Membership{channel:d["channel_id"].as_str().map(str::to_owned),connection:d["connection_id"].as_str().map(str::to_owned),blocked:["mute","deaf","suppress"].iter().any(|key|d[key].as_bool()==Some(true))});}}},
                  Some("VOICE_SERVER_UPDATE")=>{if let Ok(grant)=serde_json::from_value::<Grant>(d)&& let Some(h)=grant.guild_id.as_ref().and_then(|g|players.get(g)){h.grants.send_replace(Some(Arc::new(grant)));}},
                  Some("GATEWAY_ERROR"|"ERROR")=>{tracing::warn!(code=d.get("code").and_then(|v|v.as_str()).unwrap_or("unknown"),"gateway command rejected");},
                  Some("MESSAGE_CREATE")=>{if d["author"]["bot"].as_bool()==Some(true){continue}let(Some(content),Some(text),Some(user),Some(id))=(d["content"].as_str(),d["channel_id"].as_str(),d["author"]["id"].as_str(),d["id"].as_str())else{continue};let Some(command)=commands::parse(content,&config.fluxer.prefix)else{continue};if seen.contains(id){continue}
        if recent.len()==2048&& let Some(old)=recent.pop_front(){seen.remove(&old);}seen.insert(id.to_owned());recent.push_back(id.to_owned());
                   let guild=d["guild_id"].as_str().or_else(||channels.get(text).map(String::as_str));if !config.fluxer.allowed_guilds.is_empty()&&guild.is_none_or(|g|!config.fluxer.allowed_guilds.iter().any(|v|v==g)){continue}
                   match command {
                    Command::Ping=>{let s=*status.borrow();reply.send(text,format!("Pong · {} ms · {}",s.heartbeat_rtt_ms,if s.ready{"online"}else{"reconnecting"}));},
                    Command::Help=>reply.send(text,commands::HELP.replace('!',&config.fluxer.prefix)),
                    Command::Cache=>{let (tracks,objects,bytes)=media.stats().await?;reply.send(text,format!("Cache: {tracks} tracks, {objects} files, {:.1} MiB",bytes as f64/1048576.0));},
                    _=>{let Some(guild)=guild else{reply.send(text,"Server channels only");continue};if !status.borrow().ready{reply.send(text,"Reconnecting");continue}
        if let Some(h)=players.get(guild)&& h.task.is_finished()&& let Some(h)=players.remove(guild){let _=h.task.await;}
                     if !players.contains_key(guild){if !matches!(command,Command::Join|Command::Play(_)){reply.send(text,"Not connected");continue}
        if players.len()>=config.player.max_guilds{reply.send(text,"Player limit reached");continue}players.insert(guild.to_owned(),player::Player::spawn(guild.to_owned(),config.player.clone(),media.clone(),reply.clone(),gateway.clone(),cancel.child_token()));}
                     let voice_channel=roster.channel(guild,user);let bitrate=voice_channel.as_ref().and_then(|c|bitrates.get(c)).copied().unwrap_or(96000);let normalized=format!("!{}",content.trim().strip_prefix(&config.fluxer.prefix).unwrap_or_default());if players.get(guild).expect("guild actor was inserted").commands.try_send(Input{channel:text.into(),voice_channel,content:normalized,bitrate}).is_err(){reply.send(text,"Player busy");}
                    }
                   }
                  },_=>{}
                 }}
                }
    }
    for (_, h) in players {
        h.cancel.cancel();
        let _ = tokio::time::timeout(std::time::Duration::from_secs(10), h.task).await;
    }
    reply_task.abort();
    Ok(())
}
#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn multi_connection_roster_does_not_remove_other_connection() {
        let mut r = Roster::default();
        let state = |id: &str, channel: Option<&str>, version| serde_json::json!({"user_id":"u","connection_id":id,"channel_id":channel,"version":version});
        r.update("g", &state("a", Some("c"), 1));
        r.update("g", &state("b", Some("c"), 1));
        r.update("g", &state("a", None, 2));
        assert_eq!(r.channel("g", "u").as_deref(), Some("c"));
        r.update("g", &state("b", Some("d"), 3));
        r.update("g", &state("b", Some("c"), 2));
        assert_eq!(r.channel("g", "u").as_deref(), Some("d"));
    }
}
