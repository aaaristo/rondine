//! Says when an app has something to do, to somebody who may not see what.

use crate::db::Db;
use crate::work::{Kind, ABANDONED};
use rondine::Result;
use std::time::Duration;

/// The name for what isn't a handler: looking for new files, and deleting expired documents.
pub const UPKEEP: &str = "upkeep";

/// A sleeping app isn't woken sooner to delete documents: nobody can read one that has expired.
const EXPIRED: Duration = Duration::from_secs(24 * 3600);

/// Asks the database of an app what is due. The views `due_…` are all that it needs to read.
pub struct Due(Db);

/// How much work of one kind waits.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Waiting {
    /// See [`Kind::name`], or [`UPKEEP`].
    pub kind: &'static str,
    /// What could start now, at most as many as asked for.
    pub now: u32,
    /// When the next piece is due that isn't yet: a delayed message, a schedule, or work whose lease ends.
    pub next: Option<Duration>,
}

impl Due {
    pub const KINDS: [&'static str; 4] = ["change", "message", "schedule", UPKEEP];

    pub fn new(db: Db) -> Self {
        Due(db)
    }

    /// `most`: counting further than that is of no use.
    pub async fn ask(&self, most: u32) -> Result<Vec<Waiting>> {
        let now = self.0.sql_now();
        let parts = Self::KINDS.iter().enumerate().map(|(i, kind)| {
            let count = |kind: &str, before: u128, most: u32| format!("(SELECT count(*) FROM (SELECT 1 FROM due_{kind} WHERE free_at <= {now} - {before} LIMIT {most}) x)");
            let mut waiting = count(kind, 0, most);
            if *kind == Kind::Message.name() {
                // one that no version of the app wants is buried in the end
                waiting = format!("{waiting} + {}", count("any_message", ABANDONED.as_millis(), 1));
            }
            if *kind == UPKEEP {
                waiting = format!("{waiting} + {}", count("expired", EXPIRED.as_millis(), 1));
            }
            format!("SELECT {i}, {waiting}, (SELECT free_at - {now} FROM due_{kind} WHERE free_at > {now} ORDER BY free_at LIMIT 1)")
        });
        let sql = parts.collect::<Vec<_>>().join(" UNION ALL ");
        let rows = self.0.query(&sql, &[]).await?;
        Ok(rows
            .iter()
            .map(|r| Waiting {
                kind: Self::KINDS[r.get::<_, i32>(0) as usize],
                now: r.get::<_, i64>(1) as u32,
                next: r.get::<_, Option<i64>>(2).map(|ms| Duration::from_millis(ms.max(0) as u64)),
            })
            .collect())
    }
}
