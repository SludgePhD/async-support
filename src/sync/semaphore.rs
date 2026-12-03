//! Provides [`Semaphore`], a basic building block for `async` programs and types.

#[cfg(test)]
mod tests;

use core::{cmp, fmt, future::poll_fn, mem, sync::atomic::Ordering, task::Poll};

use crate::{
    intrusive_list::IntrusiveList,
    libstd::atomic::{AtomicIsize, AtomicUsize},
    util::AtomicWaker,
};

/// A semaphore that manages a finite number of permits.
///
/// Tasks can acquire a [`Permit`] by calling [`Semaphore::acquire()`].
/// Permits are automatically returned back to the semaphore when dropped.
///
/// [`Semaphore`]s can be marked as "closed" by calling [`Semaphore::close()`].
/// This will prevent the [`Semaphore`] from handing out any more permits, and make any future
/// (or pending) call to [`Semaphore::acquire()`] fail with an [`AcquireError`].
///
/// # Fairness
///
/// [`Semaphore`] is fair.
/// All attempts to acquire permits are queued and processed in FIFO order.
///
/// # Cancellation Safety
///
/// Both acquisition of permits and [`Semaphore::close()`] are *cancellation-safe* and *join-safe*.
///
/// If the future returned by [`Semaphore::acquire()`] or [`Semaphore::acquire_many()`] is dropped
/// before completion, any acquired permits are released back into the [`Semaphore`] (or handed
/// to the next task in the queue).
/// The same is true for the acquired [`Permit`] obtained by polling the future to completion.
pub struct Semaphore {
    /// The semaphore state contains the number of available (free) permits.
    ///
    /// If the `STATE_CLOSED` bit is set, the semaphore is closed, and no permits will be handed
    /// out.
    state: AtomicUsize,

    /// The queue of futures waiting for permits.
    ///
    /// The entry data is an `AtomicIsize` representing the number of outstanding permits.
    ///
    /// This value is decremented when new permits are added to the semaphore (or returned by a
    /// dropped [`Permit`]).
    /// When this operation makes it hit zero or become negative, all requested permits have been
    /// fulfilled and the waiter is woken up.
    ///
    /// (this happens while holding the `IntrusiveList` lock, so there's no general need for atomic
    /// operations, just for interior mutability)
    permit_waiters: IntrusiveList<PermitWaiter>,
}

struct PermitWaiter {
    outstanding: AtomicIsize,
    waker: AtomicWaker,
}

impl fmt::Debug for Semaphore {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Semaphore")
            .field("num_permits", &self.num_permits())
            .field("closed", &self.is_closed())
            .finish()
    }
}

/// Bit in the semaphore `state` that indicates that the semaphore has been closed.
const STATE_CLOSED: usize = 1 << (usize::BITS - 1);

type_is!(Semaphore, Send + Sync);
type_is!(Permit<'_>, Send + Sync);
type_is!(OwnedPermit, Send + Sync);
expr_is!(Semaphore::acquire(todo!()), Future + Send + Sync);
expr_is!(Semaphore::acquire_many(todo!(), 123), Future + Send + Sync);
expr_is!(Semaphore::acquire_owned(todo!()), Future + Send + Sync);
expr_is!(
    Semaphore::acquire_many_owned(todo!(), 456),
    Future + Send + Sync
);

impl Semaphore {
    /// The maximum number of permits that a [`Semaphore`] can manage.
    ///
    /// This is an implementation-defined limit that is guaranteed to be at least 100.000.000.
    pub const MAX_PERMITS: usize = usize::MAX >> 5;
    // (we reserve a few bits for future implementation changes)

    maybe_const! {
        /// Creates a new [`Semaphore`] with the given number of permits.
        ///
        /// The number of permits can be increased after the fact by calling
        /// [`Semaphore::add_permits()`].
        ///
        /// # Panics
        ///
        /// `permits` must not be greater than [`Semaphore::MAX_PERMITS`], or this method will
        /// panic.
        #[inline]
        pub [const] fn new(permits: usize) -> Semaphore {
            assert!(permits <= Self::MAX_PERMITS);
            Semaphore {
                state: AtomicUsize::new(permits),
                permit_waiters: IntrusiveList::new(),
            }
        }
    }

    maybe_const! {
        /// Creates a [`Semaphore`] in closed state.
        ///
        /// Equivalent to:
        ///
        /// ```
        /// # use async_support::sync::Semaphore;
        /// let sema = Semaphore::new(0);
        /// sema.close();
        /// ```
        #[inline]
        pub [const] fn new_closed() -> Semaphore {
            Semaphore {
                state: AtomicUsize::new(STATE_CLOSED),
                permit_waiters: IntrusiveList::new(),
            }
        }
    }

    /// Returns the number of free (non-acquired) permits in the semaphore.
    ///
    /// Note that the return value of this function may be subject to race conditions, depending on
    /// how it is used.
    /// Any thread with access to the semaphore can release or acquire permits at any time,
    /// changing the number of free permits.
    ///
    /// # Examples
    ///
    /// ```
    /// # async_support::block_on(async {
    /// use async_support::sync::Semaphore;
    ///
    /// let sema = Semaphore::new(10);
    /// assert_eq!(sema.num_permits(), 10);
    ///
    /// let permit = sema.acquire().await.unwrap();
    /// assert_eq!(sema.num_permits(), 9);
    ///
    /// sema.close();
    /// assert_eq!(sema.num_permits(), 9);
    ///
    /// drop(permit);
    /// assert_eq!(sema.num_permits(), 10);
    /// # });
    /// ```
    #[inline]
    pub fn num_permits(&self) -> usize {
        let state = self.state.load(Ordering::Acquire);
        state & !STATE_CLOSED
    }

    /// Acquires a [`Permit`], removing it from the semaphore.
    ///
    /// If the [`Semaphore`] has been closed, this will fail with an [`AcquireError`].
    ///
    /// [`Permit`] will return the acquired permit back to the semaphore when dropped.
    ///
    /// # Examples
    ///
    /// ```
    /// use async_support::{block_on, sync::Semaphore};
    ///
    /// let sema = Semaphore::new(1);
    /// assert_eq!(sema.num_permits(), 1);
    ///
    /// let permit = block_on(sema.acquire()).unwrap();
    /// assert_eq!(sema.num_permits(), 0);
    ///
    /// drop(permit);
    /// assert_eq!(sema.num_permits(), 1);
    /// ```
    pub async fn acquire(&self) -> Result<Permit<'_>, AcquireError> {
        self.acquire_many(1).await
    }

    /// Acquires a number of permits.
    ///
    /// # Panics
    ///
    /// This method will panic if `requested_permits` is greater than [`Semaphore::MAX_PERMITS`].
    /// Acquisition of zero permits is permitted and behaves as expected.
    pub async fn acquire_many(&self, requested_permits: usize) -> Result<Permit<'_>, AcquireError> {
        assert!(requested_permits <= Self::MAX_PERMITS);

        enum WaiterState<'a, E> {
            New(E),
            Waiting(Waiting<'a>),
            Completed,
        }

        struct Waiting<'a> {
            sema: &'a Semaphore,
            requested_permits: usize,
            waiter: &'a PermitWaiter,
        }

        impl Drop for Waiting<'_> {
            fn drop(&mut self) {
                // Perform Cancellation.
                // Mark the waiter as "done" by setting its state to `0`.
                // If the request was partially (or fully) fulfilled, give back the permits.

                let outstanding = self.waiter.outstanding.swap(0, Ordering::AcqRel);
                let fulfilled = if outstanding > 0 {
                    // `outstanding > 0` -> our request was not fulfilled, but may be partially fulfilled
                    self.requested_permits - outstanding as usize
                } else {
                    // `outstanding <= 0` -> our request was fulfilled, but we are no longer interested in it
                    self.requested_permits
                };
                self.sema.add_permits(fulfilled);
            }
        }

        list_entry!(entry);
        let mut waiter_state = WaiterState::New(entry);

        poll_fn(|cx| {
            match mem::replace(&mut waiter_state, WaiterState::Completed) {
                WaiterState::New(entry) => {
                    // Try to take permits from the semaphore atomic first. This will only work if
                    // there are no waiters.
                    match self.try_acquire_many(requested_permits) {
                        Ok(p) => return Poll::Ready(Ok(p)),
                        Err(TryAcquireError::Closed) => return Poll::Ready(Err(AcquireError)),
                        Err(TryAcquireError::NoPermits) => {}
                    }

                    // Slow path, acquire the mutex and try again. If it still fails, we have to
                    // wait.
                    let mut waiters = self.permit_waiters.lock();

                    // Try to fulfill with free permits.
                    let mut outstanding = requested_permits;
                    loop {
                        let state = self.state.load(Ordering::Acquire);
                        if state & STATE_CLOSED != 0 {
                            return Poll::Ready(Err(AcquireError));
                        }

                        if state == 0 {
                            // `state` will not move from 0 to non-zero while the waitlist is locked.
                            // (it may become `STATE_CLOSED`, but that is followed up by waking all waiters)
                            break;
                        } else {
                            let taken = cmp::min(state, outstanding);
                            let new_state = state - taken;
                            let res = self.state.compare_exchange(
                                state,
                                new_state,
                                Ordering::AcqRel,
                                Ordering::Relaxed,
                            );
                            if res.is_ok() {
                                outstanding -= taken;
                                break;
                            }
                        }
                    }

                    if outstanding == 0 {
                        return Poll::Ready(Ok(Permit {
                            sema: self,
                            count: requested_permits,
                        }));
                    }

                    let outstanding = AtomicIsize::new(outstanding as isize);
                    let waiter = PermitWaiter {
                        outstanding,
                        waker: AtomicWaker::new(cx.waker().clone()),
                    };
                    let waiter = waiters.push_back(entry, waiter);
                    waiter_state = WaiterState::Waiting(Waiting {
                        sema: self,
                        requested_permits,
                        waiter,
                    });
                    Poll::Pending
                }
                WaiterState::Waiting(mut waiting) => {
                    waiting.waiter.waker.set(cx.waker());

                    let state = self.state.load(Ordering::Acquire);
                    if state & STATE_CLOSED != 0 {
                        return Poll::Ready(Err(AcquireError));
                    }

                    // We are already in the queue, so we just have to check our outstanding permit
                    // count.
                    if waiting.waiter.outstanding.load(Ordering::Acquire) <= 0 {
                        // We have our permits.
                        // Whoever decremented the count to 0 is responsible for removing our `Waiter` entry.

                        // However, we need to make sure the `Waiting` destructor
                        // doesn't try to "give back" any permits (for cancellation), so we set
                        // the requested permit count to 0.
                        let requested_permits = mem::replace(&mut waiting.requested_permits, 0);

                        Poll::Ready(Ok(Permit {
                            sema: self,
                            count: requested_permits,
                        }))
                    } else {
                        waiter_state = WaiterState::Waiting(waiting);
                        Poll::Pending
                    }
                }
                WaiterState::Completed => panic!("invalid future state"),
            }
        })
        .await
    }

    /// Acquires an [`OwnedPermit`].
    ///
    /// While [`Permit`] borrows the semaphore it was created from, [`OwnedPermit`] instead stores
    /// an [`Arc<Semaphore>`][`Arc`], making it a bit more flexible.
    ///
    /// This requires that the semaphore is wrapped in an [`Arc`] before invoking this method.
    ///
    /// [`Arc`]: std::sync::Arc
    pub async fn acquire_owned(self: std::sync::Arc<Self>) -> Result<OwnedPermit, AcquireError> {
        self.acquire_many_owned(1).await
    }

    /// Acquires a number of owned permits.
    ///
    /// This is an owned version of [`Semaphore::acquire_many()`].
    pub async fn acquire_many_owned(
        self: std::sync::Arc<Self>,
        permits: usize,
    ) -> Result<OwnedPermit, AcquireError> {
        let permit = self.acquire_many(permits).await?;
        let count = permit.count;
        permit.forget();

        Ok(OwnedPermit { sema: self, count })
    }

    /// Tries to acquire a [`Permit`] without blocking.
    ///
    /// If the [`Semaphore`] is closed or does not currently have any permits available, returns a
    /// [`TryAcquireError`].
    pub fn try_acquire(&self) -> Result<Permit<'_>, TryAcquireError> {
        self.try_acquire_many(1)
    }

    /// Tries to acquire a number of permits without blocking.
    ///
    /// If the [`Semaphore`] is closed or does not currently have any permits available, returns a
    /// [`TryAcquireError`].
    pub fn try_acquire_many(&self, permits: usize) -> Result<Permit<'_>, TryAcquireError> {
        loop {
            let state = self.state.load(Ordering::Acquire);
            if state & STATE_CLOSED != 0 {
                return Err(TryAcquireError::Closed);
            }

            if state < permits {
                return Err(TryAcquireError::NoPermits);
            }

            let new_state = state - permits;
            let res =
                self.state
                    .compare_exchange(state, new_state, Ordering::AcqRel, Ordering::Relaxed);
            if res.is_ok() {
                return Ok(Permit {
                    sema: self,
                    count: permits,
                });
            }

            // another thread modified the semaphore state; we have to retry the loop.
        }
    }

    /// Tries to acquire an [`OwnedPermit`] without blocking.
    ///
    /// If the [`Semaphore`] is closed or does not currently have any permits available, returns a
    /// [`TryAcquireError`].
    pub fn try_acquire_owned(self: std::sync::Arc<Self>) -> Result<OwnedPermit, TryAcquireError> {
        self.try_acquire_many_owned(1)
    }

    /// Tries to acquire a number of owned permits without blocking.
    ///
    /// If the [`Semaphore`] is closed or does not currently have any permits available, returns a
    /// [`TryAcquireError`].
    pub fn try_acquire_many_owned(
        self: std::sync::Arc<Self>,
        permits: usize,
    ) -> Result<OwnedPermit, TryAcquireError> {
        let permit = self.try_acquire_many(permits)?;

        let count = permit.count;
        permit.forget();

        Ok(OwnedPermit { sema: self, count })
    }

    /// Closes the [`Semaphore`].
    ///
    /// This will make any future or currently ongoing attempt at acquiring permits fail with an
    /// [`AcquireError`].
    ///
    /// Returns `true` if the semaphore was successfully closed by this call, and `false` if
    /// the semaphore was already closed prior to it.
    pub fn close(&self) -> bool {
        let prev_state = self.state.fetch_or(STATE_CLOSED, Ordering::AcqRel);
        let did_close = prev_state & STATE_CLOSED == 0;

        // `for_each` releases the list lock when it returns, so the wakers must be invoked only
        // afterwards: a woken task may drop its future (and with it a list entry) inline, and
        // dropping that entry would try to lock the list again.
        let mut wakers = Vec::new();
        self.permit_waiters
            .for_each(|w| wakers.extend(w.waker.take()));
        for waker in wakers {
            waker.wake();
        }

        did_close
    }

    /// Returns whether the [`Semaphore`] has been closed by a call to [`Semaphore::close()`].
    pub fn is_closed(&self) -> bool {
        self.state.load(Ordering::Acquire) & STATE_CLOSED != 0
    }

    /// Adds `n` additional permits to the semaphore.
    ///
    /// Note that the total number of permits in a [`Semaphore`] must not exceed
    /// [`Semaphore::MAX_PERMITS`], or the semaphore will panic or otherwise misbehave.
    ///
    /// # Panics
    ///
    /// This method panics if `n` is greater than [`Semaphore::MAX_PERMITS`].
    /// It may also panic, but isn't guaranteed to, when the total number of available permits
    /// in the [`Semaphore`] exceeds [`Semaphore::MAX_PERMITS`] after adding the additional permits.
    pub fn add_permits(&self, n: usize) {
        assert!(n <= Self::MAX_PERMITS);

        if n == 0 {
            return;
        }

        loop {
            let state = self.state.load(Ordering::Acquire);

            if state > 0 {
                // If there are free permits (or the semaphore is closed), no one is waiting,
                // and we can just add ours.
                let new_state = state + n;
                if self
                    .state
                    .compare_exchange(state, new_state, Ordering::AcqRel, Ordering::Relaxed)
                    .is_ok()
                {
                    hit!(increment_free_permit_count);
                    return;
                }
            } else {
                // If there are no free permits, there might be waiters waiting for permits.
                break;
            }
        }

        // Slow path. Acquire the waiter lock.
        let mut waiters = self.permit_waiters.lock();
        let mut wakers = Vec::new();

        let mut remaining_permits = n;
        while remaining_permits > 0 {
            if let Some(waiter) = waiters.front() {
                // The waiter state is normally equal to the number of outstanding
                // permits, so if we subtract the remaining permits we can
                // hand out, the waiter state will hit zero or become negative when
                // the waiter has all permits it requested.
                let prev = waiter
                    .outstanding
                    .fetch_sub(remaining_permits as isize, Ordering::AcqRel);

                let new = prev - remaining_permits as isize;
                let outstanding = cmp::max(0, prev) as usize;
                let handed_over = cmp::min(outstanding, remaining_permits);

                remaining_permits -= handed_over;

                if new <= 0 {
                    // Ready to go. Take the waker now, but don't invoke it yet: the woken task
                    // may drop its future (and with it a list entry) inline, which would try to
                    // lock the list again.
                    wakers.extend(waiters.with_pop_front(|w| w.waker.take()).flatten());
                    hit!(sema_wake_waiter);
                }
            } else {
                // Out of waiters we could wake. Increment the free permit count instead.
                loop {
                    let state = self.state.load(Ordering::Acquire);

                    let new_state = state + remaining_permits;
                    assert!((new_state & !STATE_CLOSED) <= Self::MAX_PERMITS);
                    let res = self.state.compare_exchange(
                        state,
                        new_state,
                        Ordering::AcqRel,
                        Ordering::Relaxed,
                    );
                    if res.is_ok() {
                        hit!(increment_free_permit_count);
                        // We are done adding permits, so stop the outer loop. The wakers are
                        // invoked below, after the list lock has been released.
                        remaining_permits = 0;
                        break;
                    }
                }
            }
        }

        // Release the list lock before invoking the wakers (see above).
        drop(waiters);
        for waker in wakers {
            waker.wake();
        }
    }
}

/// A [`Semaphore`] permit.
///
/// Returned by [`Semaphore::acquire()`] or [`Semaphore::acquire_many()`].
///
/// When using [`Semaphore::acquire_many()`], a single [`Permit`] object can represent
/// a batch of many permits (including zero).
///
/// [`Permit`]s are released back into the [`Semaphore`] they came from when dropped.
/// [`Permit::forget()`] can be used to destroy the permit without releasing it.
#[derive(Debug)]
pub struct Permit<'a> {
    sema: &'a Semaphore,
    count: usize,
}

impl<'a> Permit<'a> {
    /// "Forgets" this permit, destroying it without adding the permit back to the [`Semaphore`].
    ///
    /// This will decrease the total capacity of the [`Semaphore`].
    /// To increase the capacity again, you can call [`Semaphore::add_permits()`].
    ///
    /// # Examples
    ///
    /// ```
    /// # async_support::block_on(async {
    /// use async_support::sync::Semaphore;
    ///
    /// let sema = Semaphore::new(1);
    ///
    /// // Dropping a `Permit` hands it back to the semaphore...
    /// assert_eq!(sema.num_permits(), 1);
    /// let permit = sema.acquire().await.unwrap();
    /// assert_eq!(sema.num_permits(), 0);
    /// drop(permit);
    /// assert_eq!(sema.num_permits(), 1);
    ///
    /// // ...but `Permit::forget` does not
    /// let permit = sema.acquire().await.unwrap();
    /// assert_eq!(sema.num_permits(), 0);
    /// permit.forget();
    /// assert_eq!(sema.num_permits(), 0);
    /// # });
    /// ```
    #[inline]
    pub fn forget(mut self) {
        self.count = 0;
    }

    /// Returns a reference to the semaphore this permit originates from.
    #[inline]
    pub fn semaphore(&self) -> &Semaphore {
        &self.sema
    }

    /// Returns the number of permits that this [`Permit`] represents.
    #[inline]
    pub fn num_permits(&self) -> usize {
        self.count
    }

    /// Splits off a [`Permit`] containing `n` of the permits in `self`.
    ///
    /// The number of permits in `self` will be reduced by `n`.
    ///
    /// # Panics
    ///
    /// Panics when `self` contains fewer than `n` permits.
    #[track_caller]
    pub fn split(&mut self, n: usize) -> Permit<'a> {
        match self.try_split(n) {
            Some(p) => p,
            None => panic!(
                "attempted to split {n} permits from a `Permit` with count {}",
                self.count
            ),
        }
    }

    /// Splits off a [`Permit`] containing `n` of the permits in `self`.
    ///
    /// The number of permits in `self` will be reduced by `n`.
    ///
    /// Returns [`None`] when `self` contains fewer permits than `n`.
    #[inline]
    pub fn try_split(&mut self, n: usize) -> Option<Permit<'a>> {
        self.count = self.count.checked_sub(n)?;
        Some(Permit {
            sema: self.sema,
            count: n,
        })
    }
}

impl<'a> Drop for Permit<'a> {
    fn drop(&mut self) {
        // Return our permits.
        self.sema.add_permits(self.count);
    }
}

/// An owned [`Semaphore`] permit.
///
/// Returned by [`Semaphore::acquire_owned()`].
#[derive(Debug)]
pub struct OwnedPermit {
    sema: std::sync::Arc<Semaphore>,
    count: usize,
}

impl OwnedPermit {
    /// "Forgets" this permit, destroying it without adding the permit back to the [`Semaphore`].
    ///
    /// This will decrease the total capacity of the [`Semaphore`].
    /// To increase the capacity again, you can call [`Semaphore::add_permits()`].
    #[inline]
    pub fn forget(mut self) {
        self.count = 0;
    }

    /// Returns a reference to the semaphore this permit originates from.
    #[inline]
    pub fn semaphore(&self) -> &std::sync::Arc<Semaphore> {
        &self.sema
    }

    /// Returns the number of permits that this [`OwnedPermit`] represents.
    #[inline]
    pub fn num_permits(&self) -> usize {
        self.count
    }

    /// Splits off an [`OwnedPermit`] containing `n` of the permits in `self`.
    ///
    /// The number of permits in `self` will be reduced by `n`.
    ///
    /// # Panics
    ///
    /// Panics when `self` contains fewer than `n` permits.
    #[track_caller]
    pub fn split(&mut self, n: usize) -> OwnedPermit {
        match self.try_split(n) {
            Some(p) => p,
            None => panic!(
                "attempted to split {n} permits from a `OwnedPermit` with count {}",
                self.count
            ),
        }
    }

    /// Splits off an [`OwnedPermit`] containing `n` of the permits in `self`.
    ///
    /// The number of permits in `self` will be reduced by `n`.
    ///
    /// Returns [`None`] when `self` contains fewer permits than `n`.
    #[inline]
    pub fn try_split(&mut self, n: usize) -> Option<OwnedPermit> {
        self.count = self.count.checked_sub(n)?;
        Some(OwnedPermit {
            sema: self.sema.clone(),
            count: n,
        })
    }
}

impl Drop for OwnedPermit {
    fn drop(&mut self) {
        self.sema.add_permits(self.count);
    }
}

/// An error that indicates that a [`Semaphore`] has been closed and will not hand out permits.
#[derive(Debug)]
pub struct AcquireError;

impl fmt::Display for AcquireError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("semaphore is closed")
    }
}

impl core::error::Error for AcquireError {}

/// Indicates that a `try_acquire` operation failed.
#[derive(Debug, PartialEq, Eq)]
pub enum TryAcquireError {
    /// [`Semaphore::close()`] has been called; the semaphore will not hand out any more permits.
    Closed,
    /// The [`Semaphore`] does not have enough free permits to fulfill the request.
    NoPermits,
}

impl fmt::Display for TryAcquireError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            TryAcquireError::Closed => f.write_str("semaphore is closed"),
            TryAcquireError::NoPermits => f.write_str("semaphore is out of permits"),
        }
    }
}

impl core::error::Error for TryAcquireError {}
