//! SQLite metadata operations stay off Tokio's asynchronous worker threads.
use anyhow::{Context, Result};
use rusqlite::{Connection, OptionalExtension, params};
use std::{
    path::Path,
    sync::{Arc, Mutex},
    time::Duration,
};
#[derive(Debug, Clone)]
pub struct Track {
    pub source: String,
    pub source_id: String,
    pub hash: String,
    pub title: String,
    pub duration_ms: u64,
    pub size_bytes: u64,
    pub codec: String,
}
#[derive(Clone)]
pub struct Storage(Arc<Mutex<Connection>>);
impl Storage {
    pub async fn open(path: &Path) -> Result<Self> {
        let p = path.to_owned();
        tokio::task::spawn_blocking(move || {
            if let Some(parent) = p.parent() {
                std::fs::create_dir_all(parent)?;
            }
            let c = Connection::open(p)?;
            c.busy_timeout(Duration::from_secs(5))?;
            c.execute_batch(include_str!("../migrations/001_initial.sql"))?;
            Ok(Self(Arc::new(Mutex::new(c))))
        })
        .await?
    }
    async fn run<T: Send + 'static>(
        &self,
        f: impl FnOnce(&mut Connection) -> Result<T> + Send + 'static,
    ) -> Result<T> {
        let c = self.0.clone();
        tokio::task::spawn_blocking(move || {
            f(&mut c.lock().expect("SQLite connection lock poisoned"))
        })
        .await?
    }
    pub async fn lookup(&self, alias: &str) -> Result<Option<Track>> {
        let alias = alias.to_owned();
        self.run(move|c|{let row=c.prepare_cached("SELECT t.source,t.source_id,t.content_hash,t.title,t.duration_ms,o.size_bytes,o.codec FROM aliases a JOIN tracks t USING(source,source_id) JOIN objects o ON o.hash=t.content_hash WHERE a.query=?")?.query_row([alias],read_track).optional()?;if let Some(t)=&row{c.execute("UPDATE objects SET last_accessed=unixepoch() WHERE hash=?",[&t.hash])?;}Ok(row)}).await
    }
    pub async fn lookup_source(&self, source: &str, id: &str) -> Result<Option<Track>> {
        let source = source.to_owned();
        let id = id.to_owned();
        self.run(move|c|Ok(c.prepare_cached("SELECT t.source,t.source_id,t.content_hash,t.title,t.duration_ms,o.size_bytes,o.codec FROM tracks t JOIN objects o ON o.hash=t.content_hash WHERE t.source=? AND t.source_id=?")?.query_row(params![source,id],read_track).optional()?)).await
    }
    pub async fn insert(&self, t: Track, alias: String) -> Result<()> {
        self.run(move|c|{let tx=c.transaction()?;tx.execute("INSERT INTO objects(hash,size_bytes,codec) VALUES(?,?,?) ON CONFLICT(hash) DO UPDATE SET last_accessed=unixepoch()",params![t.hash,i64::try_from(t.size_bytes)?,t.codec])?;tx.execute("INSERT INTO tracks(source,source_id,content_hash,title,duration_ms) VALUES(?,?,?,?,?) ON CONFLICT(source,source_id) DO UPDATE SET content_hash=excluded.content_hash,title=excluded.title,duration_ms=excluded.duration_ms",params![t.source,t.source_id,t.hash,t.title,i64::try_from(t.duration_ms)?])?;tx.execute("INSERT INTO aliases(query,source,source_id) VALUES(?,?,?) ON CONFLICT(query) DO UPDATE SET source=excluded.source,source_id=excluded.source_id",params![alias,t.source,t.source_id])?;tx.commit().context("commit track metadata")}).await
    }
    pub async fn alias(&self, alias: String, t: &Track) -> Result<()> {
        let source = t.source.clone();
        let id = t.source_id.clone();
        self.run(move|c|{c.execute("INSERT INTO aliases(query,source,source_id) VALUES(?,?,?) ON CONFLICT(query) DO UPDATE SET source=excluded.source,source_id=excluded.source_id",params![alias,source,id])?;Ok(())}).await
    }
    pub async fn stats(&self) -> Result<(u64, u64, u64)> {
        self.run(|c| {
            let tracks = c.query_row("SELECT count(*) FROM tracks", [], |r| read_u64(r, 0))?;
            let (objects, bytes) = c.query_row(
                "SELECT count(*),coalesce(sum(size_bytes),0) FROM objects",
                [],
                |r| Ok((read_u64(r, 0)?, read_u64(r, 1)?)),
            )?;
            Ok((tracks, objects, bytes))
        })
        .await
    }
    pub async fn objects(&self) -> Result<Vec<(String, u64)>> {
        self.run(|c| {
            let mut stmt = c.prepare_cached(
                "SELECT hash,size_bytes FROM objects ORDER BY last_accessed,cached_at,hash",
            )?;
            let rows = stmt.query_map([], |r| Ok((r.get(0)?, read_u64(r, 1)?)))?;
            Ok(rows.collect::<rusqlite::Result<Vec<_>>>()?)
        })
        .await
    }
    pub async fn remove(&self, hash: String) -> Result<()> {
        self.run(move |c| {
            c.execute("DELETE FROM objects WHERE hash=?", [hash])?;
            Ok(())
        })
        .await
    }
}
fn read_u64(r: &rusqlite::Row<'_>, i: usize) -> rusqlite::Result<u64> {
    let value: i64 = r.get(i)?;
    u64::try_from(value).map_err(|_| rusqlite::Error::IntegralValueOutOfRange(i, value))
}
fn read_track(r: &rusqlite::Row<'_>) -> rusqlite::Result<Track> {
    Ok(Track {
        source: r.get(0)?,
        source_id: r.get(1)?,
        hash: r.get(2)?,
        title: r.get(3)?,
        duration_ms: read_u64(r, 4)?,
        size_bytes: read_u64(r, 5)?,
        codec: r.get(6)?,
    })
}
#[cfg(test)]
mod tests {
    use super::*;
    #[tokio::test]
    async fn deduplicates_objects_and_cascades_aliases() {
        let dir = tempfile::tempdir().unwrap();
        let s = Storage::open(&dir.path().join("db")).await.unwrap();
        for n in 0..2 {
            let t = Track {
                source: "test".into(),
                source_id: n.to_string(),
                hash: "a".repeat(64),
                title: "track".into(),
                duration_ms: 20,
                size_bytes: 10,
                codec: "test".into(),
            };
            s.insert(t, format!("query{n}")).await.unwrap();
        }
        assert_eq!(s.stats().await.unwrap(), (2, 1, 10));
        s.remove("a".repeat(64)).await.unwrap();
        assert!(s.lookup("query0").await.unwrap().is_none());
    }
}
