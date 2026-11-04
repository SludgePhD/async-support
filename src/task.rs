//! Task-based concurrency.
//!
//! This module provides utilities and building blocks for higher-level concurrency than what can
//! be found in [`async_support::future`].
//! The APIs that can be found in this module are more user-friendly and have fewer footguns, but
//! lower performance, than similar APIs in [`async_support::future`].
//!
//! [`async_support::future`]: crate::future

mod mux;
mod scope;

use core::{future::poll_fn, mem, task::Poll};

pub use scope::*;

/// Yields execution to the poller.
///
/// `.await`ing this future will yield control to the executor, allowing it to poll
/// other futures instead, or to cancel the task and stop running.
///
/// # Examples
///
/// Regularly yield from a long-running loop to ensure other tasks aren't starved:
///
/// ```no_run
/// use async_support::{block_on, task::yield_now};
///
/// block_on(async {
///     for item in 0..10_000_000 {
///         yield_now().await;
///
///         process(item);
///     }
/// });
/// # fn process<T>(_: T) {}
/// ```
pub async fn yield_now() {
    let mut done = false;
    poll_fn(|cx| match mem::replace(&mut done, true) {
        true => Poll::Ready(()),
        false => {
            cx.waker().wake_by_ref();
            Poll::Pending
        }
    })
    .await
}

#[cfg(test)]
mod tests {
    use crate::{mc, test::task};

    use super::*;

    #[test]
    fn test_yield_now() {
        mc::run(|| {
            let mut task = task(yield_now());
            assert_eq!(task.poll(), Poll::Pending);
            assert!(task.was_woken());
            assert_eq!(task.poll(), Poll::Ready(()));
        });
    }
}
