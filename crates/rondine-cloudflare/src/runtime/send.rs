//! Bridging `worker`'s `!Send` types to the core's `Send` futures.
//!
//! The core requires `Send` futures and `Send + Sync` platforms because native adapters run
//! on multi-threaded runtimes. Inside a Worker, JavaScript values (`Env`, bindings, promises)
//! are `!Send`. We wrap them with `worker::send::{SendWrapper, SendFuture}`, which assert
//! `Send`/`Sync` without checks.
//!
//! Why that is sound here: `wasm32-unknown-unknown` without the `atomics` target feature
//! has exactly one thread. There is no API to spawn another one, so a wrapped value can
//! never be moved to, or observed from, a different thread; `Send` and `Sync` are vacuous.
//! The `compile_error!` below turns the assumption into a build failure should this crate
//! ever be compiled for a threaded wasm target (where `SharedArrayBuffer` workers exist).
//! Nothing here is used on native targets.

#[cfg(target_feature = "atomics")]
compile_error!(
    "rondine-cloudflare wraps !Send JavaScript values as Send, which is only sound on single-threaded \
     wasm32 (no `atomics` target feature)"
);

pub use worker::send::{SendFuture, SendWrapper};

/// Makes a future that holds JavaScript values `Send` (see the module docs).
pub fn send<F: std::future::Future>(f: F) -> SendFuture<F> {
    SendFuture::new(f)
}

/// Runs `attempt` again, after a pause, while `passing` says that its error may pass.
pub async fn again<T, F: std::future::Future<Output = worker::Result<T>>>(passing: impl Fn(&worker::Error) -> bool, mut attempt: impl FnMut() -> F) -> worker::Result<T> {
    let mut pauses = rondine::pauses::Pauses::for_requests();
    loop {
        let e = match attempt().await {
            Err(e) if passing(&e) => e,
            done => return done,
        };
        let mut random = [0u8; 16];
        getrandom::getrandom(&mut random).expect("crypto.getRandomValues");
        match pauses.next(u128::from_le_bytes(random), None) {
            Some(d) => worker::Delay::from(d).await,
            None => return Err(e),
        }
    }
}

pub fn r2(e: &worker::Error) -> bool {
    crate::refusals::r2(&e.to_string())
}
