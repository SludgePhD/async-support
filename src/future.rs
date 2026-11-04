//! Combinators, adapters, and utilities for [`Future`]s.
//!
//! [`Future`]s are the lower-level building blocks from which asynchronous tasks are composed.
//!
//! **NOTE:** Some primitives in this module (particularly combinators like [`race!`] and
//! [`try_join!`]) are difficult to use right, and have certain footguns around cancellation.
//! For higher-level concurrency that's harder to misuse, but has higher overhead,
//! see [`task::scope()`].
//!
//! [`task::scope()`]: crate::task::scope

/// Private implementation details.
#[doc(hidden)]
pub mod combinators;

#[cfg(test)]
mod tests;

use core::{
    panic::{AssertUnwindSafe, UnwindSafe},
    pin::pin,
};
use std::{
    pin::Pin,
    task::{Context, Poll},
};

#[doc(inline)]
pub use crate::__join as join;

#[doc(inline)]
pub use crate::__try_join as try_join;

#[doc(inline)]
pub use crate::__race as race;

#[doc(inline)]
pub use crate::__race_biased as race_biased;

/// Wraps a future and captures any unwinding panics.
///
/// This is an `async` version of [`std::panic::catch_unwind()`], but it takes a future instead of a
/// closure.
///
/// # Examples
///
/// ```
/// use async_support::{block_on, future::catch_unwind};
///
/// block_on(async {
///     let res = catch_unwind(async {
///         panic!("oops!");
///     }).await;
///
///     assert!(res.is_err());
/// });
/// ```
pub async fn catch_unwind<F: Future + UnwindSafe>(f: F) -> std::thread::Result<F::Output> {
    struct CatchUnwindFuture<'a, Fut>(Pin<&'a mut Fut>);

    impl<Fut: Future + UnwindSafe> Future for CatchUnwindFuture<'_, Fut> {
        type Output = std::thread::Result<Fut::Output>;

        fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
            match std::panic::catch_unwind(AssertUnwindSafe(|| self.0.as_mut().poll(cx))) {
                Ok(Poll::Pending) => Poll::Pending,
                Ok(Poll::Ready(t)) => Poll::Ready(Ok(t)),
                Err(e) => Poll::Ready(Err(e)),
            }
        }
    }

    let fut = pin!(f);
    CatchUnwindFuture(fut).await
}
