//! An `async`-capable version of [`std::sync`].
//!
//! # Included Building Blocks
//!
//! The following types are a straighforward `async` port of their [`std::sync`] counterparts:
//!
//! - [`Mutex`], a mutual exclusion primitive.
//! - [`RwLock`], a reader-writer lock.
//! - [`Barrier`], a synchronization point for multiple futures or threads.
//! - [`OnceLock`], a lock that can be lazily initialized.
//! - [`mpmc`], a multiple-producer, multiple-consumer channel useful as a replacement for
//!   [`std::sync::mpsc`].
//!
//! Additionally, it provides the following APIs that don't (yet) have a [`std::sync`] equivalent,
//! but are often useful in `async`-related code:
//!
//! - [`Semaphore`], a fair semaphore implementation for allocating limited resources.
//! - [`oneshot`], a channel that can send a single value.
//!
//! Note that all locking primitives ([`Mutex`], [`RwLock`]) in this crate are *non-poisoning*,
//! unlike their counterparts in [`std::sync`].
//!
//! # Omissions
//!
//! The following primitives from [`std::sync`] are omitted because they do not map well to
//! `async` programs:
//!
//! - [`std::sync::LazyLock`] runs a blocking initializer on first [`Deref`], which cannot
//!   really be emulated by `async` code. Use [`OnceLock`] instead, it is a fully `async`-capable
//!   alternative.
//! - [`std::sync::Condvar`] is exclusively used in conjunction with a `Mutex`. It is
//!   unclear if a straighforward `async` version of a `Condvar` makes for a useful `async`
//!   primitive.
//!
//! # Comparison Table
//!
//! |   Blocking Equivalent   | Async Equivalent | Notes |
//! |-------------------------|------------------|-------|
//! | [`std::sync::Mutex`]    | [`Mutex`]        |
//! | [`std::sync::RwLock`]   | [`RwLock`]       |
//! | [`std::sync::OnceLock`] | [`OnceLock`]     |
//! | [`std::sync::Barrier`]  | [`Barrier`]      |
//! | [`std::sync::mpsc`]     | [`mpmc`]         |
//! | [`std::sync::Once`]     | (no equivalent)  | Use [`OnceLock`] instead |
//! | [`std::sync::LazyLock`] | (no equivalent)  | Use [`OnceLock`] instead |
//! | [`std::sync::Condvar`]  | (no equivalent)  |
//! | (no equivalent)         | [`Semaphore`]    |
//! | [`std::sync::oneshot`]  | [`oneshot`]      |
//!
//! [`Deref`]: core::ops::Deref
//! [`async_support::sync`]: self

pub mod mpmc;
pub mod oneshot;
pub mod semaphore;

mod barrier;
mod mutex;
mod once_lock;
mod rwlock;

use core::fmt;

#[doc(inline)]
pub use semaphore::Semaphore;

pub use barrier::*;
pub use mutex::*;
pub use once_lock::*;
pub use rwlock::*;

/// A [`Result`] alias returned by `try_lock` methods.
pub type TryLockResult<T> = Result<T, WouldBlock>;

/// Indicates that a `try_lock` operation failed because the resource is in use.
#[derive(Debug)]
pub struct WouldBlock;

impl fmt::Display for WouldBlock {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("operation would block")
    }
}

impl std::error::Error for WouldBlock {}
