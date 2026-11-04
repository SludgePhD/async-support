//! A fair and `async`-capable mutual exclusion primitive.

#[cfg(test)]
mod tests;

use core::ops::{Deref, DerefMut};
use std::{
    cell::Cell,
    fmt,
    sync::{Arc, TryLockError},
};

use crate::{
    block_on, libstd,
    sync::{
        TryLockResult, WouldBlock,
        semaphore::{self, Semaphore, TryAcquireError},
    },
};

/// An async mutex protecting shared data.
///
/// # Cancellation Safety
///
/// Acquisition of the lock is both *cancellation-safe* and *join-safe*.
#[derive(Debug)]
pub struct Mutex<T: ?Sized> {
    sema: Semaphore,
    inner: libstd::Mutex<T>,
}

type_is!(Mutex<u8>, Send + Sync);
type_is!(Mutex<Cell<u8>>, Send + Sync);
expr_is!(Mutex::<Cell<u8>>::lock(todo!()), Future + Send + Sync);
type_is!(Mutex<Arc<Cell<u8>>>, !Send + !Sync);

impl<T: Default> Default for Mutex<T> {
    fn default() -> Self {
        Self::new(T::default())
    }
}
impl<T> From<T> for Mutex<T> {
    fn from(value: T) -> Self {
        Self::new(value)
    }
}

impl<T> Mutex<T> {
    maybe_const! {
        /// Creates a new [`Mutex`] protecting the provided value.
        #[inline]
        pub [const] fn new(value: T) -> Self {
            Self {
                inner: libstd::Mutex::new(value),
                sema: Semaphore::new(1),
            }
        }
    }
}

impl<T: ?Sized> Mutex<T> {
    /// Asynchronously acquires the mutex.
    pub async fn lock(&self) -> MutexGuard<'_, T> {
        let permit = self.sema.acquire().await.unwrap();
        let inner = match self.inner.try_lock() {
            Ok(guard) => guard,
            Err(TryLockError::Poisoned(p)) => p.into_inner(),
            Err(TryLockError::WouldBlock) => {
                panic!("`Mutex` failed to lock despite having a `Permit` (BUG)")
            }
        };
        MutexGuard { permit, inner }
    }

    /// Acquires the mutex, blocking the calling thread.
    pub fn lock_blocking(&self) -> MutexGuard<'_, T> {
        block_on(self.lock())
    }

    /// Tries to lock the [`Mutex`] without blocking.
    ///
    /// If the mutex is already locked, returns a [`WouldBlock`] error.
    pub fn try_lock(&self) -> TryLockResult<MutexGuard<'_, T>> {
        let permit = match self.sema.try_acquire() {
            Ok(p) => p,
            Err(TryAcquireError::NoPermits) => return Err(WouldBlock),
            Err(TryAcquireError::Closed) => unreachable!(),
        };
        let inner = match self.inner.try_lock() {
            Ok(guard) => guard,
            Err(TryLockError::Poisoned(p)) => p.into_inner(),
            Err(TryLockError::WouldBlock) => {
                panic!("`Mutex` failed to lock despite having a `Permit` (BUG)")
            }
        };
        Ok(MutexGuard { inner, permit })
    }

    /// Consumes the mutex, returning the data it protected.
    pub fn into_inner(self) -> T
    where
        T: Sized,
    {
        match self.inner.into_inner() {
            Ok(inner) => inner,
            Err(p) => p.into_inner(),
        }
    }

    /// Returns a mutable reference to the data inside the mutex.
    ///
    /// This takes a `&mut self` reference and borrows the mutex mutably, so the mutable access
    /// is ensured statically.
    /// No lock acquisition will take place.
    pub fn get_mut(&mut self) -> &mut T {
        match self.inner.get_mut() {
            Ok(inner) => inner,
            Err(p) => p.into_inner(),
        }
    }
}

/// A handle to a locked [`Mutex`].
pub struct MutexGuard<'a, T: ?Sized> {
    inner: libstd::MutexGuard<'a, T>,

    #[expect(dead_code)]
    permit: semaphore::Permit<'a>,
    //
    // NOTE: field order is important! The mutex has to be released before the permit is dropped.
    // Loom does not seem to catch this when swapping the fields, but the normal unit test will
    // find it if run often enough.
}

impl<'a, T: ?Sized> Drop for MutexGuard<'a, T> {
    fn drop(&mut self) {
        // (currently handled by the `Drop` implementations of the fields)
    }
}

impl<'a, T> Deref for MutexGuard<'a, T> {
    type Target = T;

    #[inline(always)]
    fn deref(&self) -> &Self::Target {
        &self.inner
    }
}

impl<'a, T> DerefMut for MutexGuard<'a, T> {
    #[inline(always)]
    fn deref_mut(&mut self) -> &mut Self::Target {
        &mut self.inner
    }
}

impl<'a, T: fmt::Debug> fmt::Debug for MutexGuard<'a, T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.inner.fmt(f)
    }
}

impl<'a, T: fmt::Display> fmt::Display for MutexGuard<'a, T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.inner.fmt(f)
    }
}
