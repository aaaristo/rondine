//! Connections, transactions and the tables.

use deadpool_postgres::{Manager, ManagerConfig, Object, Pool, PoolError, RecyclingMethod, Runtime};
use rondine::{Error, Result, Timestamp};
use rustls::pki_types::{pem::PemObject, CertificateDer};
use rustls::{ClientConfig, RootCertStore};
use sha2::{Digest, Sha256};
use std::ops::Deref;
use std::sync::atomic::{AtomicBool, AtomicI64, Ordering};
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};
use tokio::sync::Notify;
use tokio_postgres::error::SqlState;
use tokio_postgres::types::{ToSql, Type};
use tokio_postgres::config::SslMode;
use tokio_postgres::tls::{MakeTlsConnect, TlsConnect};
use tokio_postgres::{NoTls, Row, Socket};
use tokio_postgres_rustls::MakeRustlsConnect;

/// A parameter with its type: the server isn't asked for it, which would need a prepared statement.
pub(crate) type Param<'a> = (&'a (dyn ToSql + Sync), Type);

/// Each entry brings a database from the version of its position to the next one. Old versions of the app go on running during a
/// deploy, so an entry only adds what they can ignore. Never change one that was released.
const MIGRATIONS: &[&str] = &[r#"
-- `part` is a hash of the table and the partition key, see `part`. Keys have up to 1023 bytes each, and an index entry at most 2704.
-- Keys sort by their bytes, as on the other targets. `body` is text, because jsonb refuses \u0000.
CREATE TABLE docs (
    part BYTEA NOT NULL, sk TEXT COLLATE "C" NOT NULL,
    tbl TEXT NOT NULL, pk TEXT NOT NULL,
    body TEXT, etag TEXT NOT NULL, hlc_ms BIGINT NOT NULL, hlc_c BIGINT NOT NULL,
    origin TEXT NOT NULL, updated_at BIGINT NOT NULL, deleted BOOLEAN NOT NULL, expires_at BIGINT,
    PRIMARY KEY (part, sk)
);
CREATE INDEX docs_expired ON docs (expires_at) WHERE expires_at IS NOT NULL;
CREATE TABLE idx (
    part BYTEA NOT NULL, sk TEXT COLLATE "C" NOT NULL, name TEXT NOT NULL,
    ipart BYTEA NOT NULL, ipk TEXT NOT NULL, isk TEXT COLLATE "C" NOT NULL,
    PRIMARY KEY (part, sk, name),
    FOREIGN KEY (part, sk) REFERENCES docs (part, sk) ON DELETE CASCADE
);
CREATE INDEX idx_query ON idx (ipart, isk, part, sk);

-- In all tables of work: whoever finds `free_at` in the past may take it, moves `free_at` forward and leaves its name in `holder`.
CREATE TABLE changes (
    seq BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    part BYTEA NOT NULL, tbl TEXT NOT NULL, pk TEXT NOT NULL, sk TEXT NOT NULL, body TEXT, meta TEXT NOT NULL
) WITH (autovacuum_vacuum_scale_factor = 0.02);
CREATE INDEX changes_part ON changes (part, seq);
-- What the versions of the app that run have handlers for, where there can be several: `change` has the table as its `target`, and
-- `message` the queue for new files. The changes of other tables aren't kept.
CREATE TABLE handlers (kind TEXT NOT NULL, target TEXT NOT NULL, name TEXT NOT NULL, PRIMARY KEY (kind, target, name));
-- One row for each partition that has changes: they are delivered one after the other.
CREATE TABLE feeds (
    part BYTEA PRIMARY KEY, tbl TEXT NOT NULL, attempts INT NOT NULL DEFAULT 0, free_at BIGINT NOT NULL, holder TEXT
) WITH (autovacuum_vacuum_scale_factor = 0.02);
CREATE INDEX feeds_due ON feeds (free_at, tbl);
CREATE TABLE failed_changes (
    seq BIGINT PRIMARY KEY, tbl TEXT NOT NULL, pk TEXT NOT NULL, sk TEXT NOT NULL, body TEXT, meta TEXT NOT NULL, error TEXT NOT NULL, failed_at BIGINT NOT NULL
);
CREATE TABLE messages (
    id TEXT PRIMARY KEY, queue TEXT NOT NULL, body BYTEA NOT NULL,
    attempts INT NOT NULL DEFAULT 0, free_at BIGINT NOT NULL, holder TEXT
) WITH (autovacuum_vacuum_scale_factor = 0.02);
CREATE INDEX messages_due ON messages (free_at, queue);
CREATE TABLE dead_letters (
    id TEXT PRIMARY KEY, queue TEXT NOT NULL, body BYTEA NOT NULL, attempts INT NOT NULL, error TEXT NOT NULL, failed_at BIGINT NOT NULL
);
-- `due` is the time of the run that goes on or is tried again. Without one, `free_at` is the next time of `cron`.
CREATE TABLE schedules (
    name TEXT PRIMARY KEY, cron TEXT NOT NULL, last_due BIGINT NOT NULL, due BIGINT,
    attempts INT NOT NULL DEFAULT 0, free_at BIGINT NOT NULL, holder TEXT
);
"#, r#"
-- The files of each bucket as they were when somebody looked last, and the buckets where somebody did.
CREATE TABLE files (bucket TEXT NOT NULL, key TEXT COLLATE "C" NOT NULL, etag TEXT NOT NULL, PRIMARY KEY (bucket, key));
CREATE TABLE watched (bucket TEXT PRIMARY KEY);
"#, r#"
-- When to look into a bucket again: see `uploads.rs`. Files may arrive until `until`, and the last reason for that came at `since`.
ALTER TABLE watched ADD COLUMN look_at BIGINT NOT NULL DEFAULT 0, ADD COLUMN since BIGINT NOT NULL DEFAULT 0, ADD COLUMN until BIGINT NOT NULL DEFAULT 0;
-- For whoever wakes the app: when there is something to do, and nothing about what it is. `handlers` has the queues too, as `queue`.
-- One view for each kind, without calculations and joins: otherwise PostgreSQL reads the whole table instead of an index.
CREATE VIEW due_change AS SELECT free_at FROM feeds WHERE tbl = ANY (ARRAY(SELECT target FROM handlers WHERE kind = 'change'));
CREATE VIEW due_message AS SELECT free_at FROM messages WHERE queue = ANY (ARRAY(SELECT target FROM handlers WHERE kind = 'queue'));
CREATE VIEW due_any_message AS SELECT free_at FROM messages;
CREATE VIEW due_schedule AS SELECT free_at FROM schedules;
CREATE VIEW due_upkeep AS SELECT look_at AS free_at FROM watched;
CREATE VIEW due_expired AS SELECT expires_at AS free_at FROM docs WHERE expires_at IS NOT NULL;
"#];

/// The lock of whoever changes the tables. Those of partitions are hashes, so they could only be equal by accident.
const MIGRATING: i64 = 0x726f_6e64_696e_6501;

/// How long to wait for a connection, a new one or one of the pool.
const WAIT: Duration = Duration::from_secs(10);

fn config(url: &str) -> Result<tokio_postgres::Config> {
    // without the URL, which has the password in it
    let mut config: tokio_postgres::Config = url.parse().map_err(|e| Error::internal(format!("the address of the database: {e}")))?;
    config.connect_timeout(Duration::from_secs(5)).keepalives_idle(Duration::from_secs(10));
    // a node that is gone doesn't answer: find out in seconds, not in the 15 minutes of TCP
    config.tcp_user_timeout(Duration::from_secs(15));
    Ok(config)
}

/// The database of one app.
#[derive(Clone)]
pub struct Db {
    pool: Pool,
    /// Milliseconds that tests have moved time forward.
    offset: Arc<AtomicI64>,
    work: Arc<Notify>,
}

impl Db {
    /// Connects when it is first needed. `url` is like `postgres://user:password@host/database`; `connections` is how many
    /// this process has at most. Nothing is encrypted, unlike [`with_ca`](Self::with_ca).
    pub fn new(url: &str, connections: usize) -> Result<Self> {
        Self::open(config(url)?, NoTls, connections)
    }

    /// The same, but only with TLS, and only to a server whose certificate is for the host in `url` and signed by `ca` (PEM).
    pub fn with_ca(url: &str, connections: usize, ca: &str) -> Result<Self> {
        let bad = |e: String| Error::internal(format!("the certificate authority of the database: {e}"));
        let mut roots = RootCertStore::empty();
        for cert in CertificateDer::pem_slice_iter(ca.as_bytes()) {
            roots.add(cert.map_err(|e| bad(e.to_string()))?).map_err(|e| bad(e.to_string()))?;
        }
        if roots.is_empty() {
            return Err(bad("no certificate in it".into()));
        }
        // named here, because with several compiled in there is no default
        let tls = ClientConfig::builder_with_provider(Arc::new(rustls::crypto::aws_lc_rs::default_provider()))
            .with_safe_default_protocol_versions()
            .map_err(|e| bad(e.to_string()))?
            .with_root_certificates(roots)
            .with_no_client_auth();
        let mut config = config(url)?;
        config.ssl_mode(SslMode::Require);
        Self::open(config, MakeRustlsConnect::new(tls), connections)
    }

    fn open<T>(config: tokio_postgres::Config, tls: T, connections: usize) -> Result<Self>
    where
        T: MakeTlsConnect<Socket> + Clone + Send + Sync + 'static,
        T::Stream: Send + Sync,
        T::TlsConnect: Send + Sync,
        <T::TlsConnect as TlsConnect<Socket>>::Future: Send,
    {
        let manager = Manager::from_config(config, tls, ManagerConfig { recycling_method: RecyclingMethod::Fast });
        let pool = Pool::builder(manager).max_size(connections).runtime(Runtime::Tokio1).wait_timeout(Some(WAIT)).create_timeout(Some(WAIT)).build();
        Ok(Db { pool: pool.map_err(|e| Error::internal(format!("PostgreSQL: {e}")))?, offset: Arc::default(), work: Arc::default() })
    }

    /// Creates or updates the tables. Several processes may do it at the same time.
    pub async fn migrate(&self) -> Result<()> {
        let tx = self.begin().await?;
        let done = async {
            tx.query("SELECT pg_advisory_xact_lock($1)", &[(&MIGRATING, Type::INT8)]).await?;
            tx.batch_execute("CREATE TABLE IF NOT EXISTS rondine_version (version INT NOT NULL)").await.map_err(err)?;
            let have = tx.query("SELECT version FROM rondine_version", &[]).await?.first().map_or(0, |r| r.get::<_, i32>(0));
            for m in MIGRATIONS.iter().skip(have as usize) {
                tx.batch_execute(m).await.map_err(err)?;
            }
            // one that is newer stays as it is
            if (have as usize) < MIGRATIONS.len() {
                tx.batch_execute(&format!("DELETE FROM rondine_version; INSERT INTO rondine_version VALUES ({})", MIGRATIONS.len())).await.map_err(err)?;
            }
            Ok(())
        };
        let done = done.await;
        tx.end(done).await
    }

    /// Lets `role` ask what is due ([`Due`](crate::Due)), if the server has it, and nothing else. Several processes may do it at the same
    /// time.
    pub async fn let_ask(&self, role: &str) -> Result<()> {
        let tx = self.begin().await?;
        let done = async {
            // two that change the same right at the same time would fail
            tx.query("SELECT pg_advisory_xact_lock($1)", &[(&MIGRATING, Type::INT8)]).await?;
            // the second condition is only looked at if there is such a role
            let sql = "SELECT current_database() FROM pg_roles WHERE rolname = $1
                       AND NOT (has_table_privilege(oid, 'due_expired', 'SELECT') AND has_database_privilege(oid, current_database(), 'CONNECT'))";
            if let Some(r) = tx.query(sql, &[(&role, Type::TEXT)]).await?.first() {
                let (database, role) = (quoted(r.get(0)), quoted(role));
                tx.batch_execute(&format!("GRANT CONNECT ON DATABASE {database} TO {role}; GRANT SELECT ON due_change, due_message, due_any_message, due_schedule, due_upkeep, due_expired TO {role}")).await.map_err(err)?;
            }
            Ok(())
        };
        let done = done.await;
        tx.end(done).await
    }

    /// Is told after every commit of this process that left work to do, now or later.
    pub fn work(&self) -> Arc<Notify> {
        self.work.clone()
    }

    /// The time of this process. What is due is decided by the database's clock, see [`Db::sql_now`].
    pub fn now(&self) -> Timestamp {
        let now = SystemTime::now().duration_since(UNIX_EPOCH).map_or(0, |d| d.as_millis() as i64);
        Timestamp::from_millis(now + self.offset.load(Ordering::Relaxed))
    }

    /// Creates another database on the same server (tests).
    #[doc(hidden)]
    pub async fn create_database(&self, name: &str) -> Result<()> {
        self.conn().await?.batch_execute(&format!("CREATE DATABASE {name} TEMPLATE template0")).await.map_err(err)
    }

    /// Moves time forward for everything that uses this `Db` (tests).
    #[doc(hidden)]
    pub fn advance(&self, d: Duration) {
        self.offset.fetch_add(d.as_millis() as i64, Ordering::Relaxed);
    }

    /// The database's time in milliseconds, as SQL. Unlike `clock_timestamp()`, it is the same for a whole statement, or no index
    /// could be used to compare with it.
    pub(crate) fn sql_now(&self) -> String {
        format!("((extract(epoch FROM statement_timestamp()) * 1000)::bigint + {})", self.offset.load(Ordering::Relaxed))
    }

    async fn conn(&self) -> Result<Object> {
        self.pool.get().await.map_err(|e| match e {
            PoolError::Backend(e) => err(e),
            e => Error::unavailable(format!("PostgreSQL: {e}")),
        })
    }

    /// Runs one statement on its own. It may run twice, so the second time must change nothing.
    pub(crate) async fn query(&self, sql: &str, params: &[Param<'_>]) -> Result<Vec<Row>> {
        for _ in 0..self.stale() {
            let c = self.conn().await?;
            match c.query_typed(sql, params).await {
                Err(_) if c.is_closed() => {}
                done => return done.map_err(err),
            }
        }
        self.conn().await?.query_typed(sql, params).await.map_err(err)
    }

    /// Runs one statement that must not run twice. `Err(None)`: the connection was lost, and nobody knows whether it ran.
    pub(crate) async fn query_once(&self, sql: &str, params: &[Param<'_>]) -> std::result::Result<Vec<Row>, Option<Error>> {
        let c = self.conn().await.map_err(Some)?;
        c.query_typed(sql, params).await.map_err(|e| if c.is_closed() { None } else { Some(err(e)) })
    }

    pub(crate) async fn begin(&self) -> Result<Tx> {
        const BEGIN: &str = "BEGIN ISOLATION LEVEL READ COMMITTED";
        for _ in 0..self.stale() {
            let c = self.conn().await?;
            match c.batch_execute(BEGIN).await {
                Err(_) if c.is_closed() => {}
                done => return done.map(|()| self.tx(c)).map_err(err),
            }
        }
        let c = self.conn().await?;
        c.batch_execute(BEGIN).await.map_err(err)?;
        Ok(self.tx(c))
    }

    fn tx(&self, c: Object) -> Tx {
        Tx { conn: Some(c), work: self.work.clone(), left: AtomicBool::new(false) }
    }

    /// How many connections of the pool can have been cut without anyone noticing, as after a failover.
    pub(crate) fn stale(&self) -> usize {
        self.pool.status().size
    }
}

/// A transaction. Dropped before its end, for instance because a request took too long, it closes the connection, and the server
/// then undoes what it did.
pub(crate) struct Tx {
    conn: Option<Object>,
    work: Arc<Notify>,
    left: AtomicBool,
}

impl Deref for Tx {
    type Target = tokio_postgres::Client;
    fn deref(&self) -> &Self::Target {
        self.conn.as_ref().expect("the transaction has ended")
    }
}

impl Tx {
    pub async fn query(&self, sql: &str, params: &[Param<'_>]) -> Result<Vec<Row>> {
        self.query_typed(sql, params).await.map_err(err)
    }

    /// It leaves work to do, if it is committed.
    pub fn leaves_work(&self) {
        self.left.store(true, Ordering::Relaxed);
    }

    /// Commits if `done` went well, and undoes everything otherwise.
    pub async fn end<T>(mut self, done: Result<T>) -> Result<T> {
        let sql = if done.is_ok() { "COMMIT" } else { "ROLLBACK" };
        let ended = self.batch_execute(sql).await;
        if ended.is_ok() {
            drop(self.conn.take());
        }
        let done = done?;
        // also if nobody knows whether it was committed
        if self.left.load(Ordering::Relaxed) {
            self.work.notify_one();
        }
        ended.map_err(err)?;
        Ok(done)
    }
}

impl Drop for Tx {
    fn drop(&mut self) {
        if let Some(c) = self.conn.take() {
            drop(Object::take(c));
        }
    }
}

/// A name in SQL.
fn quoted(name: &str) -> String {
    format!("\"{}\"", name.replace('"', "\"\""))
}

pub(crate) fn err(e: tokio_postgres::Error) -> Error {
    let Some(db) = e.as_db_error() else {
        // the connection; what was sent wrongly is a mistake of this crate
        return match e.is_closed() || std::error::Error::source(&e).is_some_and(|s| s.is::<std::io::Error>()) || e.to_string().contains("connect") {
            true => Error::unavailable(format!("PostgreSQL: {e}")),
            false => Error::internal(format!("PostgreSQL: {e:?}")),
        };
    };
    let code = db.code();
    // connections (also as PgBouncer reports them), resources, shutdowns, and a former primary that only reads
    let passes = ["08", "53", "57"].iter().any(|c| code.code().starts_with(c))
        || [SqlState::READ_ONLY_SQL_TRANSACTION, SqlState::T_R_SERIALIZATION_FAILURE, SqlState::T_R_DEADLOCK_DETECTED, SqlState::LOCK_NOT_AVAILABLE].contains(code);
    let text = format!("PostgreSQL: {} ({})", db.message(), code.code());
    if passes { Error::unavailable(text) } else { Error::internal(text) }
}

/// Identifies a partition of a table or of an index. Nobody finds two with the same one.
pub(crate) fn part(names: &[&str], key: &str) -> Vec<u8> {
    let mut h = Sha256::new();
    // names have no control characters
    for n in names {
        h.update(n.as_bytes());
        h.update([0]);
    }
    h.update(key.as_bytes());
    h.finalize().to_vec()
}

/// Makes this transaction the only one that writes to a partition until it ends, so that its changes get their numbers in the
/// order of the commits. Two partitions with the same number here only wait for each other.
pub(crate) fn lock_id(part: &[u8]) -> i64 {
    i64::from_be_bytes(part[..8].try_into().expect("a hash is longer"))
}

pub(crate) fn random() -> u128 {
    let mut b = [0u8; 16];
    getrandom::getrandom(&mut b).expect("the OS random number generator is unavailable");
    u128::from_le_bytes(b)
}
