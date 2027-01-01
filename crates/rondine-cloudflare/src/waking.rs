//! `worker::Delay` wakes only the task that polled it first. A stream is polled by a new task for every chunk, so a
//! delay that began before a keep-alive comment woke nobody, and was only noticed at the next comment.

use futures::task::{waker, ArcWake, AtomicWaker};
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};

struct Last(AtomicWaker);

impl ArcWake for Last {
    fn wake_by_ref(last: &Arc<Self>) {
        last.0.wake();
    }
}

/// A future that wakes the task that polled it last, also if the one inside remembers only the first.
pub(crate) struct WakesLast<F> {
    inner: Pin<Box<F>>,
    last: Arc<Last>,
}

impl<F: Future> WakesLast<F> {
    pub(crate) fn new(inner: F) -> Self {
        WakesLast { inner: Box::pin(inner), last: Arc::new(Last(AtomicWaker::new())) }
    }
}

impl<F: Future> Future for WakesLast<F> {
    type Output = F::Output;

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<F::Output> {
        self.last.0.register(cx.waker());
        let waker = waker(self.last.clone());
        self.inner.as_mut().poll(&mut Context::from_waker(&waker))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::Mutex;
    use std::task::Waker;

    /// Like `worker::Delay`.
    #[derive(Clone, Default)]
    struct First(Arc<Mutex<Option<Waker>>>);

    impl Future for First {
        type Output = ();
        fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<()> {
            self.0.lock().unwrap().get_or_insert_with(|| cx.waker().clone());
            Poll::Pending
        }
    }

    #[derive(Default)]
    struct Task(AtomicUsize);

    impl ArcWake for Task {
        fn wake_by_ref(t: &Arc<Self>) {
            t.0.fetch_add(1, Ordering::SeqCst);
        }
    }

    #[test]
    fn the_last_task_wakes() {
        let (old, new) = (Arc::new(Task::default()), Arc::new(Task::default()));
        let first = First::default();
        let mut f = WakesLast::new(first.clone());
        for task in [&old, &new] {
            assert!(Pin::new(&mut f).poll(&mut Context::from_waker(&waker(task.clone()))).is_pending());
        }
        first.0.lock().unwrap().as_ref().unwrap().wake_by_ref();
        assert_eq!((old.0.load(Ordering::SeqCst), new.0.load(Ordering::SeqCst)), (0, 1));
    }
}
