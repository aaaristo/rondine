//! # rondine-postgres
//!
//! Everything of a Rondine app except its files, in one PostgreSQL database that it has to itself:
//!
//! | rondine | PostgreSQL |
//! |---|---|
//! | documents and indexes | [`PgDocs`]: the tables `docs` and `idx` |
//! | change feed | the table `changes`, written in the document's transaction |
//! | queues, delays, dead letters | [`PgQueue`]: the tables `messages` and `dead_letters` |
//! | schedules | the table `schedules` |
//! | new files, if the storage doesn't report them | [`Uploads`]: the tables `files` and `watched` |
//!
//! [`Worker`] runs what is due. Any number of processes can do that at the same time. [`Due`] only says that there is something, for
//! whoever has to wake the app.
//!
//! It works through PgBouncer in transaction mode: nothing lasts longer than a transaction, and there are no prepared
//! statements. Times come from the database's clock, so the clocks of the processes don't have to agree.

mod db;
mod docs;
mod due;
mod queue;
mod uploads;
mod work;

pub use db::Db;
pub use docs::PgDocs;
pub use due::{Due, Waiting, UPKEEP};
pub use queue::{DeadLetter, PgQueue};
pub use uploads::{Uploads, Watched};
pub use work::{Kind, Worker};
