#![allow(dead_code)]
//! Each test gets a database of its own on a real server, and reaches it through PgBouncer in transaction mode:
//!
//! ```sh
//! docker network create rn
//! docker run -d --name rn-postgres --network rn -p 5432:5432 -e POSTGRES_PASSWORD=rondine postgres:18.7 -c max_connections=400
//! docker run -d --network rn -p 6432:5432 -e DATABASE_URL='postgres://postgres:rondine@rn-postgres/*' -e AUTH_TYPE=scram-sha-256 \
//!   -e POOL_MODE=transaction -e DEFAULT_POOL_SIZE=20 -e MAX_CLIENT_CONN=1000 -e MAX_PREPARED_STATEMENTS=0 \
//!   -e SERVER_IDLE_TIMEOUT=5 edoburu/pgbouncer:v1.26.2-p0
//! RONDINE_TEST_POSTGRES=postgres://postgres:rondine@localhost:5432 RONDINE_TEST_PGBOUNCER=postgres://postgres:rondine@localhost:6432 \
//!   cargo test -p rondine-postgres
//! ```

use rondine::blob::BlobStore;
use rondine::fan_out::{Outcome, PieceCall};
use rondine::fetch::{FetchRequest, FetchResponse, FetchStream};
use rondine::queue::QueueStore;
use rondine::store::DocStore;
use rondine::{App, BoxFuture, Ctx, Error, Platform, Result, Timestamp};
use rondine_postgres::{Db, PgDocs, PgQueue};
use std::sync::{Arc, OnceLock};
use std::time::Duration;
use tokio_postgres::{Client, NoTls};

pub struct Database {
    url: String,
    direct: String,
}

/// A new database, or `None` if there is no server to test with.
pub async fn database() -> Option<Database> {
    let (Ok(direct), Ok(bouncer)) = (std::env::var("RONDINE_TEST_POSTGRES"), std::env::var("RONDINE_TEST_PGBOUNCER")) else {
        eprintln!("skipped: set RONDINE_TEST_POSTGRES and RONDINE_TEST_PGBOUNCER to run");
        return None;
    };
    let mut b = [0u8; 6];
    getrandom::getrandom(&mut b).unwrap();
    let name = format!("rn{}", b.iter().map(|x| format!("{x:02x}")).collect::<String>());
    // the sort order of another language, which must not matter
    let sql = format!("CREATE DATABASE {name} TEMPLATE template0 LOCALE_PROVIDER icu ICU_LOCALE 'en-US'");
    connect(&format!("{direct}/postgres")).await.batch_execute(&sql).await.unwrap();
    Some(Database { url: format!("{bouncer}/{name}"), direct: format!("{direct}/{name}") })
}

async fn connect(url: &str) -> Client {
    let (client, connection) = tokio_postgres::connect(url, NoTls).await.expect("PostgreSQL");
    tokio::spawn(connection);
    client
}

impl Database {
    /// As another process of the app would connect.
    pub async fn open(&self) -> Db {
        let db = Db::new(&self.url, 8).unwrap();
        db.migrate().await.unwrap();
        db
    }

    /// Who connects, where to, and the name of the database.
    pub fn address(&self) -> ((String, String), String) {
        let (rest, name) = self.url.rsplit_once('/').unwrap();
        let (who, host) = rest.rsplit_once('@').unwrap();
        ((who.to_owned(), host.to_owned()), name.to_owned())
    }

    /// The same one, but reached at `url`.
    pub fn by(&self, url: &str) -> Database {
        Database { url: url.to_owned(), direct: self.direct.clone() }
    }

    /// Without PgBouncer, to look at the tables.
    pub async fn direct(&self) -> Client {
        connect(&self.direct).await
    }
}

/// The local platform, but with everything except files in PostgreSQL.
struct WithPostgres {
    local: Ctx,
    db: Db,
    docs: Arc<PgDocs>,
    queues: Arc<PgQueue>,
    app: Arc<App>,
    /// With this platform, for the pieces of fan-outs.
    own: OnceLock<Ctx>,
}

impl Platform for WithPostgres {
    fn docs(&self) -> Arc<dyn DocStore> {
        self.docs.clone()
    }
    fn blobs(&self) -> Arc<dyn BlobStore> {
        self.local.platform().blobs()
    }
    fn queues(&self) -> Arc<dyn QueueStore> {
        self.queues.clone()
    }
    fn region(&self) -> &str {
        "postgres"
    }
    fn target(&self) -> &str {
        "postgres"
    }
    fn now(&self) -> Timestamp {
        self.db.now()
    }
    fn random_u128(&self) -> u128 {
        self.local.platform().random_u128()
    }
    fn sleep(&self, d: Duration) -> BoxFuture<'static, ()> {
        Box::pin(tokio::time::sleep(d))
    }
    fn var(&self, name: &str) -> Option<String> {
        self.local.platform().var(name)
    }
    fn secret<'a>(&'a self, name: &'a str) -> BoxFuture<'a, Result<String>> {
        self.local.platform().secret(name)
    }
    fn fetch(&self, req: FetchRequest) -> BoxFuture<'static, Result<FetchResponse>> {
        self.local.platform().fetch(req)
    }
    fn fetch_stream(&self, req: FetchRequest) -> BoxFuture<'static, Result<FetchStream>> {
        self.local.platform().fetch_stream(req)
    }
    fn run_piece(&self, call: PieceCall) -> BoxFuture<'static, Outcome> {
        let (app, ctx) = (self.app.clone(), self.own.get().expect("set at the start").clone());
        Box::pin(async move {
            match tokio::spawn(async move { app.handle_piece(&ctx, &call.body).await }).await {
                Ok(answer) => Outcome::Answer(answer.into()),
                Err(_) => Outcome::Failed(Error::internal("the piece panicked")),
            }
        })
    }
}

/// A platform with everything except files in `db`; those, and the configuration, are those of `local`.
pub fn platform(db: &Db, app: &Arc<App>, local: &Ctx) -> (Ctx, Arc<PgDocs>) {
    let docs = Arc::new(PgDocs::new(db.clone(), "postgres"));
    let queues = Arc::new(PgQueue::new(db.clone()));
    let platform = Arc::new(WithPostgres { local: local.clone(), db: db.clone(), docs: docs.clone(), queues, app: app.clone(), own: OnceLock::new() });
    let ctx = Ctx::new(platform.clone());
    let _ = platform.own.set(ctx.clone());
    (ctx, docs)
}
