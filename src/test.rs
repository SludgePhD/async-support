#![cfg_attr(loom, allow(unused))]

use core::{
    pin::Pin,
    task::{Context, Poll, Waker},
    time::Duration,
};
use std::task::Wake;

use crate::libstd::*;

pub(crate) struct TestTask<'a, O> {
    waker: std::sync::Arc<TestWaker>,
    was_polled: bool,
    future: Option<Pin<Box<dyn Future<Output = O> + 'a>>>,
}

impl<'a, O> TestTask<'a, O> {
    fn new<F>(fut: F) -> Self
    where
        F: Future<Output = O> + 'a,
    {
        Self {
            waker: Default::default(),
            was_polled: false,
            future: Some(Box::pin(fut)),
        }
    }

    /// Destructs the [`TestTask`] and returns its waker.
    ///
    /// The wrapped future will be dropped (cancelled).
    pub(crate) fn into_waker(self) -> std::sync::Arc<TestWaker> {
        self.waker
    }

    /// Replaces the waker used by `self` with `waker`.
    pub(crate) fn with_waker(self, waker: std::sync::Arc<TestWaker>) -> Self {
        Self { waker, ..self }
    }

    /// Polls the task's future once.
    pub(crate) fn poll(&mut self) -> Poll<O> {
        self.was_polled = true;

        // We deliberately replace the waker with a fresh one every time the task is polled.
        // This tests that the inner future will correctly re-register wake-up interest using the
        // new waker passed to `Future::poll`, which is required by the `Future` contract.
        self.waker = std::sync::Arc::default();
        let waker = Waker::from(self.waker.clone());
        let mut cx = Context::from_waker(&waker);

        let poll = self
            .future
            .as_mut()
            .expect("`TestTask` polled after completion")
            .as_mut()
            .poll(&mut cx);

        if poll.is_ready() {
            self.future = None;
        }

        poll
    }

    /// Returns whether the task was woken up since the start of the last call to `poll`.
    pub(crate) fn was_woken(&self) -> bool {
        let woken = *self.waker.mtx.lock().unwrap();
        woken
    }

    #[track_caller]
    pub(crate) fn block(mut self) -> O {
        // Only poll the future in the beginning if it wasn't polled yet.
        // This way, missing wakeups cause this method to time out instead of falsely working.
        if !self.was_polled {
            match self.poll() {
                Poll::Ready(val) => return val,
                Poll::Pending => {}
            }
        }

        loop {
            let lock = self.waker.mtx.lock().unwrap();

            let (lock, t) = self
                .waker
                .condvar
                .wait_timeout_while_(lock, Duration::from_millis(100), |woken| !*woken)
                .unwrap();
            drop(lock);
            assert!(
                !t.timed_out(),
                "`TestTask::block` timed out; this indicates a deadlock",
            );

            match self.poll() {
                Poll::Ready(val) => return val,
                Poll::Pending => {}
            }
        }
    }
}

/// Wraps a future in a [`TestTask`] that can be polled and inspected by unit tests.
#[must_use = "the returned `TestTask` must be polled manually"]
pub(crate) fn task<'a, F>(fut: F) -> TestTask<'a, F::Output>
where
    F: IntoFuture,
    F::IntoFuture: 'a,
{
    TestTask::new(fut.into_future())
}

#[derive(Default)]
pub(crate) struct TestWaker {
    mtx: Mutex<bool>,
    condvar: Condvar,
}

impl Wake for TestWaker {
    fn wake(self: std::sync::Arc<Self>) {
        let mut guard = self.mtx.lock().unwrap();
        *guard = true;
        self.condvar.notify_one();
    }
}

pub(crate) trait PollExt<T> {
    fn unwrap_ready(self) -> T;
}
impl<T> PollExt<T> for Poll<T> {
    #[track_caller]
    fn unwrap_ready(self) -> T {
        match self {
            Poll::Ready(t) => t,
            Poll::Pending => panic!("future is pending when it should be ready"),
        }
    }
}

#[cfg(test)]
mod tests {
    use crate::{mc, task::yield_now};

    use super::*;

    #[test]
    fn smoke() {
        mc::run(|| {
            let mut task = task(yield_now());
            assert!(!task.was_woken());
            assert_eq!(task.poll(), Poll::Pending);
            assert!(task.was_woken());
            assert_eq!(task.poll(), Poll::Ready(()));
        });
    }

    #[test]
    fn self_wake() {
        mc::run(|| {
            struct SelfWake(bool);

            impl Future for SelfWake {
                type Output = ();

                fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
                    match self.0 {
                        true => Poll::Ready(()),
                        false => {
                            // This use case is valid and happens in scenarios where a background
                            // reactor thread immediately wakes a task waiting on an IO resource.
                            // It works just like the `thread::{unpark, park}` API, marking the task as
                            // "woken" before it returns `Pending`, so the `Pending` return value just
                            // consumes the "woken" notification.
                            cx.waker().wake_by_ref();
                            self.0 = true;
                            Poll::Pending
                        }
                    }
                }
            }

            task(SelfWake(false)).block();
        });
    }
}
