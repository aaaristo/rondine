use rondine::Error;
use rusqlite::Connection;
use std::path::Path;
use std::sync::{Arc, Mutex, MutexGuard};

pub type Db = Arc<Mutex<Connection>>;

const SCHEMA: &str = r#"
CREATE TABLE IF NOT EXISTS docs (
    tbl TEXT NOT NULL, pk TEXT NOT NULL, sk TEXT NOT NULL,
    body TEXT, etag TEXT NOT NULL, hlc_ms INTEGER NOT NULL, hlc_c INTEGER NOT NULL,
    origin TEXT NOT NULL, updated_at INTEGER NOT NULL, deleted INTEGER NOT NULL,
    expires_at INTEGER,
    PRIMARY KEY (tbl, pk, sk)
) WITHOUT ROWID;
CREATE TABLE IF NOT EXISTS idx (
    tbl TEXT NOT NULL, name TEXT NOT NULL, ipk TEXT NOT NULL, isk TEXT NOT NULL,
    pk TEXT NOT NULL, sk TEXT NOT NULL,
    PRIMARY KEY (tbl, name, pk, sk)
) WITHOUT ROWID;
CREATE INDEX IF NOT EXISTS idx_query ON idx (tbl, name, ipk, isk, pk, sk);
CREATE TABLE IF NOT EXISTS changes (
    seq INTEGER PRIMARY KEY AUTOINCREMENT,
    tbl TEXT NOT NULL, pk TEXT NOT NULL, sk TEXT NOT NULL, body TEXT, meta TEXT NOT NULL,
    indexes TEXT, expires_at INTEGER
);
CREATE TABLE IF NOT EXISTS blob_changes (
    seq INTEGER PRIMARY KEY AUTOINCREMENT,
    bucket TEXT NOT NULL, key TEXT NOT NULL, deleted INTEGER NOT NULL
);
CREATE TABLE IF NOT EXISTS failed_changes (
    seq INTEGER PRIMARY KEY, tbl TEXT NOT NULL, pk TEXT NOT NULL, sk TEXT NOT NULL,
    error TEXT NOT NULL, failed_at INTEGER NOT NULL
);
CREATE TABLE IF NOT EXISTS cursors (name TEXT PRIMARY KEY, seq INTEGER NOT NULL);
CREATE TABLE IF NOT EXISTS messages (
    id TEXT PRIMARY KEY, queue TEXT NOT NULL, body BLOB NOT NULL,
    attempts INTEGER NOT NULL, visible_at INTEGER NOT NULL, created_at INTEGER NOT NULL
);
CREATE INDEX IF NOT EXISTS messages_ready ON messages (visible_at, id);
CREATE TABLE IF NOT EXISTS dead_letters (
    id TEXT PRIMARY KEY, queue TEXT NOT NULL, body BLOB NOT NULL, attempts INTEGER NOT NULL,
    error TEXT NOT NULL, failed_at INTEGER NOT NULL
);
CREATE TABLE IF NOT EXISTS schedule_state (
    name TEXT PRIMARY KEY, last_fired INTEGER NOT NULL,
    due INTEGER, attempts INTEGER NOT NULL DEFAULT 0, free_at INTEGER NOT NULL DEFAULT 0
);
CREATE TABLE IF NOT EXISTS blobs (
    bucket TEXT NOT NULL, key TEXT NOT NULL, size INTEGER NOT NULL, etag TEXT NOT NULL,
    content_type TEXT, updated_at INTEGER NOT NULL, data BLOB,
    PRIMARY KEY (bucket, key)
) WITHOUT ROWID;
CREATE TABLE IF NOT EXISTS uploads (
    id TEXT PRIMARY KEY, bucket TEXT NOT NULL, key TEXT NOT NULL, content_type TEXT, started_at INTEGER NOT NULL
);
CREATE TABLE IF NOT EXISTS upload_parts (
    upload TEXT NOT NULL REFERENCES uploads (id), number INTEGER NOT NULL, etag TEXT NOT NULL, data BLOB NOT NULL,
    PRIMARY KEY (upload, number)
);
CREATE TABLE IF NOT EXISTS emails (
    seq INTEGER PRIMARY KEY AUTOINCREMENT, message TEXT NOT NULL UNIQUE, sent_at INTEGER NOT NULL,
    mailer TEXT NOT NULL, id TEXT, repeated INTEGER NOT NULL, body TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS emails_id ON emails (mailer, id);
CREATE TABLE IF NOT EXISTS settings (k TEXT PRIMARY KEY, v BLOB NOT NULL);
"#;

pub fn open(path: Option<&Path>) -> Result<Db, Error> {
    let conn = match path {
        Some(p) => {
            if let Some(parent) = p.parent() {
                std::fs::create_dir_all(parent)
                    .map_err(|e| Error::internal(format!("cannot create {}: {e}", parent.display())))?;
            }
            let c = Connection::open(p).map_err(sql)?;
            c.execute_batch("PRAGMA journal_mode = WAL; PRAGMA synchronous = NORMAL;").map_err(sql)?;
            c
        }
        None => Connection::open_in_memory().map_err(sql)?,
    };
    conn.busy_timeout(std::time::Duration::from_secs(5)).map_err(sql)?;
    conn.execute_batch(SCHEMA).map_err(sql)?;
    // v0 databases: add columns introduced later (fails harmlessly when they exist)
    for stmt in [
        "ALTER TABLE changes ADD COLUMN indexes TEXT",
        "ALTER TABLE changes ADD COLUMN expires_at INTEGER",
        "ALTER TABLE schedule_state ADD COLUMN due INTEGER",
        "ALTER TABLE schedule_state ADD COLUMN attempts INTEGER NOT NULL DEFAULT 0",
        "ALTER TABLE schedule_state ADD COLUMN free_at INTEGER NOT NULL DEFAULT 0",
    ] {
        let _ = conn.execute(stmt, []);
    }
    Ok(Arc::new(Mutex::new(conn)))
}

pub fn sql(e: rusqlite::Error) -> Error {
    Error::internal(format!("sqlite: {e}"))
}

pub fn lock(db: &Db) -> MutexGuard<'_, Connection> {
    db.lock().unwrap_or_else(|p| p.into_inner())
}

pub fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|b| format!("{b:02x}")).collect()
}

pub fn unhex(s: &str) -> Option<Vec<u8>> {
    if s.len() % 2 != 0 {
        return None;
    }
    (0..s.len()).step_by(2).map(|i| u8::from_str_radix(s.get(i..i + 2)?, 16).ok()).collect()
}

pub fn random_bytes<const N: usize>() -> [u8; N] {
    let mut buf = [0u8; N];
    getrandom::getrandom(&mut buf).expect("the OS random number generator is unavailable");
    buf
}
