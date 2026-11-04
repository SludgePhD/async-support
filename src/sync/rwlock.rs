#[cfg(test)]
mod tests;

use core::ops::{Deref, DerefMut};
use std::sync::TryLockError;

use crate::{
    block_on, libstd,
    sync::{
        TryLockResult, WouldBlock,
        semaphore::{Permit, Semaphore, TryAcquireError},
    },
};

/// A reader-writer lock.
///
/// Unlike [`std::sync::RwLock`], this implementation imposes a (generous) limit on the
/// number of simultaneous readers, exposed as [`RwLock::MAX_READER_LIMIT`].
/// When the limit is reached, any attempts to acquire read access will wait until an existing
/// reader releases its read lock.
///
/// # Cancellation Safety
///
/// Acquisition of read and write locks is both *cancellation-safe* and *join-safe*.
///
/// # Fairness & Starvation
///
/// Like all synchronization primitives in this crate, [`RwLock`] is fair.
/// All attempts to acquire read or write access are queued and processed in FIFO order.
///
/// Both read and write requests are put in the same queue to ensure that readers cannot starve a
/// pending write request.
/// When a write request is pending, no more readers will be processed until all existing readers
/// have released their read lock.
#[derive(Debug)]
pub struct RwLock<T> {
    // FIXME: cannot use `T: ?Sized` due to missing support in loom
    reader_limit: usize,
    sema: Semaphore,
    inner: libstd::RwLock<T>,
}

impl<T: Default> Default for RwLock<T> {
    fn default() -> Self {
        Self::new(T::default())
    }
}
impl<T> From<T> for RwLock<T> {
    fn from(value: T) -> Self {
        Self::new(value)
    }
}

impl<T> RwLock<T> {
    /// The largest supported reader limit.
    ///
    /// This is the maximum supported number of simultaneous readers.
    /// It is an implementation-defined value guaranteed to be at least 100.000.000.
    ///
    /// [`RwLock::new()`] will create an [`RwLock`] with this reader limit.
    /// [`RwLock::with_reader_limit()`] can be used to create a lock with a smaller reader limit
    /// instead.
    pub const MAX_READER_LIMIT: usize = Semaphore::MAX_PERMITS;

    maybe_const! {
        /// Creates a new [`RwLock`] guarding the provided value.
        pub [const] fn new(t: T) -> RwLock<T> {
            Self::with_reader_limit(t, Self::MAX_READER_LIMIT)
        }
    }

    maybe_const! {
        /// Creates a new [`RwLock`] with a custom reader limit.
        ///
        /// # Panics
        ///
        /// If `reader_limit` is 0 or greater than [`RwLock::MAX_READER_LIMIT`], this method will
        /// panic.
        pub [const] fn with_reader_limit(t: T, reader_limit: usize) -> RwLock<T> {
            assert!(reader_limit != 0);
            RwLock {
                reader_limit,
                sema: Semaphore::new(reader_limit),
                inner: libstd::RwLock::new(t),
            }
        }
    }

    /// Asynchronously acquires read access to the value.
    pub async fn read(&self) -> RwLockReadGuard<'_, T> {
        let permit = self.sema.acquire().await.unwrap();
        self.read_guard(permit)
    }

    /// Asynchronously acquires write access to the value.
    pub async fn write(&self) -> RwLockWriteGuard<'_, T> {
        let permit = self.sema.acquire_many(self.reader_limit).await.unwrap();
        self.write_guard(permit)
    }

    /// Blocks the calling thread until read access has been acquired.
    pub fn read_blocking(&self) -> RwLockReadGuard<'_, T> {
        block_on(self.read())
    }

    /// Blocks the calling thread until write access has been acquired.
    pub fn write_blocking(&self) -> RwLockWriteGuard<'_, T> {
        block_on(self.write())
    }

    /// Attempts to acquire a read lock without blocking.
    pub fn try_read(&self) -> TryLockResult<RwLockReadGuard<'_, T>> {
        let permit = match self.sema.try_acquire() {
            Ok(p) => p,
            Err(TryAcquireError::Closed) => unreachable!(),
            Err(TryAcquireError::NoPermits) => return Err(WouldBlock),
        };
        Ok(self.read_guard(permit))
    }

    /// Attempts to acquire a write lock without blocking.
    pub fn try_write(&self) -> TryLockResult<RwLockWriteGuard<'_, T>> {
        let permit = match self.sema.try_acquire_many(self.reader_limit) {
            Ok(p) => p,
            Err(TryAcquireError::Closed) => unreachable!(),
            Err(TryAcquireError::NoPermits) => return Err(WouldBlock),
        };
        Ok(self.write_guard(permit))
    }

    /// Consumes the [`RwLock`], returning the contained value.
    pub fn into_inner(self) -> T {
        match self.inner.into_inner() {
            Ok(val) => val,
            Err(e) => e.into_inner(),
        }
    }

    /// Returns a mutable reference to the contained value.
    ///
    /// This takes `&mut self`, so no actual locking will be performed.
    pub fn get_mut(&mut self) -> &mut T {
        match self.inner.get_mut() {
            Ok(val) => val,
            Err(p) => p.into_inner(),
        }
    }

    fn read_guard<'a>(&'a self, permit: Permit<'a>) -> RwLockReadGuard<'a, T> {
        let inner = match self.inner.try_read() {
            Ok(guard) => guard,
            Err(TryLockError::Poisoned(p)) => p.into_inner(),
            Err(TryLockError::WouldBlock) => {
                unreachable!("failed to lock `RwLock` despite having a permit")
            }
        };
        RwLockReadGuard { permit, inner }
    }

    fn write_guard<'a>(&'a self, permit: Permit<'a>) -> RwLockWriteGuard<'a, T> {
        let inner = match self.inner.try_write() {
            Ok(guard) => guard,
            Err(TryLockError::Poisoned(p)) => p.into_inner(),
            Err(TryLockError::WouldBlock) => {
                unreachable!("failed to lock `RwLock` despite having a permit")
            }
        };
        RwLockWriteGuard { permit, inner }
    }
}

/// RAII guard returned by [`RwLock::read()`].
///
/// Grants read-only access to the contained value via [`Deref`].
#[derive(Debug)]
pub struct RwLockReadGuard<'a, T> {
    inner: libstd::RwLockReadGuard<'a, T>,
    #[allow(dead_code)]
    permit: Permit<'a>,
    //
    // NOTE: field order is important! The lock has to be released before the permit is dropped.
}

impl<'a, T> Drop for RwLockReadGuard<'a, T> {
    fn drop(&mut self) {
        // (currently handled by the field's destructors)
    }
}

impl<'a, T> Deref for RwLockReadGuard<'a, T> {
    type Target = T;

    #[inline(always)]
    fn deref(&self) -> &Self::Target {
        &*self.inner
    }
}

/// RAII guard returned by [`RwLock::write()`].
///
/// Grants read-write access to the contained value via [`DerefMut`].
#[derive(Debug)]
pub struct RwLockWriteGuard<'a, T> {
    inner: libstd::RwLockWriteGuard<'a, T>,
    #[allow(dead_code)]
    permit: Permit<'a>,
    //
    // NOTE: field order is important! The lock has to be released before the permit is dropped.
}

impl<'a, T> Drop for RwLockWriteGuard<'a, T> {
    fn drop(&mut self) {
        // (currently handled by the field's destructors)
    }
}

impl<'a, T> Deref for RwLockWriteGuard<'a, T> {
    type Target = T;

    #[inline(always)]
    fn deref(&self) -> &Self::Target {
        &*self.inner
    }
}

impl<'a, T> DerefMut for RwLockWriteGuard<'a, T> {
    #[inline(always)]
    fn deref_mut(&mut self) -> &mut Self::Target {
        &mut *self.inner
    }
}
