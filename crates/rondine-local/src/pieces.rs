//! Runs the pieces of fan-outs as tasks of this process.

use crate::platform::LocalPlatform;
use rondine::fan_out::{Outcome, PieceCall};
use rondine::{App, BoxFuture, Ctx, Error};
use std::sync::{Arc, Weak};
use std::time::Duration;
use tokio::sync::Semaphore;

/// A piece that is about to start: see [`crate::LocalBuilder::on_piece`].
#[derive(Debug, Clone)]
pub struct PieceStart {
    pub name: &'static str,
    /// JSON.
    pub input: serde_json::Value,
}

/// What happens to a piece: see [`crate::LocalBuilder::on_piece`].
#[derive(Debug, Clone)]
pub enum Fate {
    Run,
    /// The cloud is busy; the piece is tried again.
    Refuse,
    /// It is not tried again.
    Fail(Error),
    /// It takes this much longer.
    Delay(Duration),
}

pub(crate) type OnPiece = Arc<dyn Fn(&PieceStart) -> Fate + Send + Sync>;

pub(crate) struct LocalPieces {
    app: App,
    platform: Weak<LocalPlatform>,
    places: Arc<Semaphore>,
    on_piece: Option<OnPiece>,
}

impl LocalPieces {
    pub(crate) fn new(app: App, platform: Weak<LocalPlatform>, at_once: usize, on_piece: Option<OnPiece>) -> Self {
        LocalPieces { app, platform, places: Arc::new(Semaphore::new(at_once.min(Semaphore::MAX_PERMITS))), on_piece }
    }

    pub(crate) fn run(&self, call: PieceCall) -> BoxFuture<'static, Outcome> {
        let Ok(place) = self.places.clone().try_acquire_owned() else {
            return done(Outcome::Refused("too many pieces are running".into()));
        };
        let mut wait = Duration::ZERO;
        if let Some(f) = &self.on_piece {
            let body: serde_json::Value = serde_json::from_slice(&call.body).unwrap_or_default();
            let input = body["input"].as_str().and_then(|s| serde_json::from_str(s).ok()).unwrap_or_default();
            match f(&PieceStart { name: call.name, input }) {
                Fate::Run => {}
                Fate::Refuse => return done(Outcome::Refused("a test refused it".into())),
                Fate::Fail(e) => return done(Outcome::Failed(e)),
                Fate::Delay(d) => wait = d,
            }
        }
        let (app, platform) = (self.app.clone(), self.platform.upgrade());
        Box::pin(async move {
            let Some(platform) = platform else { return Outcome::Failed(Error::internal("the runtime has ended")) };
            // a task of its own: it goes on if the caller stops waiting, as in a cloud, and a panic stays in it
            let task = tokio::spawn(async move {
                let _place = place;
                tokio::time::sleep(wait).await;
                app.handle_piece(&Ctx::new(platform), &call.body).await
            });
            match task.await {
                Ok(answer) => Outcome::Answer(answer.into()),
                Err(_) => Outcome::Failed(Error::internal("the piece panicked")),
            }
        })
    }
}

fn done(o: Outcome) -> BoxFuture<'static, Outcome> {
    Box::pin(async move { o })
}
