//! A minimal `async` support library.
//!
//! `async-support` is a curated collection of building blocks for asynchronous and concurrent
//! programs.
//!
//! It has **zero dependencies**, is fully runtime-agnostic, supports both blocking and `async`
//! usage, and uses a minimal amount of `unsafe` code internally.
//!
//! It is designed to be used by other libraries to provide "minimum viable async support", when
//! a hard dependency on a more fully-featured async runtime like [tokio] or [smol] is not
//! considered appropriate.
//!
//! [tokio]: https://github.com/tokio-rs/tokio
//! [smol]: https://github.com/smol-rs/smol
//!
//! # Included Building Blocks
//!
//! `async-support` currently provides the following features:
//!
//! - [`async_support::sync`]: a straightforward port of [`std::sync`].
//! - [`async_support::block_on`]: a simple thread-blocking executor.
//! - [`async_support::task`]: higher-level task-based concurrency primitives.
//! - [`async_support::future`]: lower-level combinators and adapters for [`Future`]s.
//!
//! [`async_support::sync`]: crate::sync
//! [`async_support::block_on`]: mod@crate::block_on
//! [`async_support::task`]: crate::task
//! [`async_support::future`]: crate::future
//!
//! # Omissions
//!
//! Functionality that would require deeper runtime integration is currently omitted from
//! `async-support`:
//!
//! - Timeout and deadline methods are missing, since `async-support` provides no support for timers.
//!   This means that APIs like [`Receiver::recv_timeout()`] are absent from this library.
//! - A multi-threaded executor is not provided.
//! - I/O functionality is missing.
//!
//! If any of those features are needed, you can either try to implement the missing parts using
//! [`block_on::Executor`] with a custom [`block_on::Driver`], or bite the bullet and depend on
//! a more fully-featured async runtime.
//!
//! [`Receiver::recv_timeout()`]: std::sync::mpsc::Receiver::recv_timeout()
//!
//! # Cancellation and Join Safety
//!
//! Futures can be dropped at any `.await` point, ceasing execution instead of returning a value.
//! The future is "cancelled" and runs the destructors of all local variables, and the `.await`
//! expression instead acts more like a permanent `return`.
//!
//! This process can cause unexpected problems, where code that was intended to perform a sequence
//! of operations only performs part of the sequence and is then cancelled, so cancellation
//! of arbitrary futures should generally be avoided.
//!
//! Nevertheless, there are some important use cases for eagerly cancelling an operation,
//! and whether cancellation happens is always the choice of the caller, so cancellation
//! should be understood and defined well, so that informed decisions can be made.
//!
//! ## Cancellation Safety
//!
//! In this library, a [`Future`] is considered **cancellation-safe** if it undoes any side
//! effects caused due to its existence when it is dropped before yielding [`Poll::Ready`].
//! This includes side effects performed by the cancelled future, but also side effects performed
//! by *other* futures and threads, for example because the cancelled future was waiting in a queue.
//!
//! A function is called *cancellation-safe* if the [`Future`] it returns is *cancellation-safe* as
//! defined above.
//!
//! **Unless otherwise noted, all constructs in this crate are *cancellation-safe*.**
//!
//! ## Join Safety
//!
//! In addition to being *cancellation-safe*, futures may also be considered **join-safe** if the
//! value they produce when yielding [`Poll::Ready`] will *also* undo any side-effects from
//! its production on drop.
//!
//! This is the case for types like mutex guards and semaphore permits, which release
//! themselves on drop, and put the lock into the same state it was in before the
//! future was created.
//!
//! We refer to this property as *join safety* because *join-safe* futures can be used with the
//! [`join!`] combinator *without* making the resulting [`join!`] future cancellation-unsafe
//! (as is usually the case).
//!
//! **By default, constructs in this crate are NOT *join-safe*. Those that are will explicitly
//! document that fact.**
//!
//! # Fairness
//!
//! Most `async` APIs in this crate are *fair*: they will process incoming requests in the order
//! they were made, avoiding starvation.
//!
//! APIs that aren't fair (like [`future::race_biased!`]) will explicitly document that fact.
//!
//! Note that one of the consequences of fairness is that cancelling a "fair" operation by
//! dropping its future will make it lose its place in the list of waiters.
//! This can cause starvation if, for example, [`Mutex::lock()`] is combined with [`race!`] and then
//! invoked in a loop, causing the future to be repeatedly dropped and recreated.
//!
//! [`Poll::Pending`]: std::task::Poll::Pending
//! [`Poll::Ready`]: std::task::Poll::Ready
//! [`Barrier::wait()`]: sync::Barrier::wait()
//! [`mpmc::Receiver::try_recv()`]: sync::mpmc::Receiver::try_recv()
//! [`Mutex::lock()`]: sync::Mutex::lock()
//! [`join!`]: macro@crate::future::join
//! [`race!`]: macro@crate::future::race

#![warn(missing_debug_implementations, missing_docs)]
#![deny(unsafe_code)]

#[macro_use]
mod macros;
#[macro_use]
mod intrusive_list;

#[macro_use]
#[cfg(test)]
mod test;
#[cfg(test)]
mod mc;

#[doc(hidden)]
#[path = "rng.rs"]
pub mod __rng;

pub mod block_on;
pub mod future;
mod libstd;
pub mod sync;
pub mod task;
mod util;

#[doc(inline)]
pub use block_on::block_on;
