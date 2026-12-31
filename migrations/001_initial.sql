PRAGMA journal_mode=WAL;
PRAGMA foreign_keys=ON;
CREATE TABLE IF NOT EXISTS objects (
 hash TEXT PRIMARY KEY, size_bytes INTEGER NOT NULL CHECK(size_bytes>=0), codec TEXT NOT NULL,
 cached_at INTEGER NOT NULL DEFAULT(unixepoch()), last_accessed INTEGER NOT NULL DEFAULT(unixepoch())
);
CREATE TABLE IF NOT EXISTS tracks (
 source TEXT NOT NULL, source_id TEXT NOT NULL, content_hash TEXT NOT NULL REFERENCES objects(hash) ON DELETE CASCADE,
 title TEXT NOT NULL, duration_ms INTEGER NOT NULL, PRIMARY KEY(source,source_id)
);
CREATE TABLE IF NOT EXISTS aliases (
 query TEXT PRIMARY KEY, source TEXT NOT NULL, source_id TEXT NOT NULL,
 FOREIGN KEY(source,source_id) REFERENCES tracks(source,source_id) ON DELETE CASCADE
);
CREATE INDEX IF NOT EXISTS objects_lru ON objects(last_accessed);
PRAGMA user_version=1;
