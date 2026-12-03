#[cfg(test)]
mod tests;

use core::{future::poll_fn, sync::atomic::Ordering, task::Poll};
use std::{mem, num::NonZero};

use crate::{
    block_on, intrusive_list::IntrusiveList, libstd::atomic::AtomicUsize, util::AtomicWaker,
};

/// A barrier that synchronizes a number of async tasks or futures.
#[derive(Debug)]
pub struct Barrier {
    /// Number of times [`Barrier::wait()`] has been called (modulo `capacity`).
    ///
    /// Must only be modified while the `waiters` lock is held.
    wait_count: AtomicUsize,

    /// Number of times the barrier has been completed successfully.
    ///
    /// Must only be modified while the `waiters` lock is held.
    generation: AtomicUsize,

    /// List of waiting futures.
    waiters: IntrusiveList<AtomicWaker>,

    /// Capacity of the barrier. Never zero (0 is treated as 1).
    capacity: NonZero<usize>,
}

type_is!(Barrier, Send + Sync);
expr_is!(Barrier::wait(todo!()), Future + Send + Sync);

impl Barrier {
    maybe_const! {
        /// Creates a new [`Barrier`] that will wait for `n` calls to [`Barrier::wait()`].
        ///
        /// If `n` is 0 or 1, the barrier will never wait, matching the behavior of
        /// [`std::sync::Barrier`].
        pub [const] fn new(n: usize) -> Self {
            // To match the libstd behavior, we treat 0 and 1 the same.
            let capacity = if n == 0 { 1 } else { n };
            Self {
                wait_count: AtomicUsize::new(0),
                generation: AtomicUsize::new(0),
                waiters: IntrusiveList::new(),
                capacity: NonZero::new(capacity).unwrap(),
            }
        }
    }

    /// Waits for the barrier to be signaled.
    ///
    /// The returned future resolves to a [`BarrierWaitResult`], whose [`is_leader()`] method
    /// will return `true` for exactly one of the calls to [`Barrier::wait()`].
    ///
    /// Once this future resolves, the [`Barrier`] is reset and can be reused.
    ///
    /// [`is_leader()`]: BarrierWaitResult::is_leader
    ///
    /// # Cancellation Safety
    ///
    /// [`Barrier::wait()`] is **not** cancellation-safe as defined in the
    /// [crate documentation][crate].
    ///
    /// Cancellation safety is hard to define in a useful way for [`Barrier::wait()`], since its only
    /// externally-visible side effect is stopping and resuming a set of futures.
    ///
    /// To make [`Barrier`] as predictable and easy-to-use as possible, *every* call to
    /// [`Barrier::wait()`] will advance the barrier's internal counter and contribute to its
    /// completion, even if the returned future is never polled or later cancelled.
    ///
    /// This is done deliberately to make it harder to cause a deadlock with this API,
    /// for example by dropping one of the barrier futures before the barrier completes.
    pub fn wait(&self) -> impl Future<Output = BarrierWaitResult> + Send + Sync + '_ {
        // Acquire the list lock while modifying the atomics.
        let mut lock = self.waiters.lock();

        let old_count = self.wait_count.fetch_add(1, Ordering::Relaxed);
        let old_gen = self.generation.load(Ordering::Relaxed);

        // The final call to `wait` is declared leader, and is responsible for waking up every other
        // waiter.
        let is_leader = old_count == self.capacity.get() - 1;
        let mut wakers = Vec::new();
        if is_leader {
            self.wait_count.store(0, Ordering::Relaxed);
            self.generation.fetch_add(1, Ordering::Relaxed);
            lock.for_each(|w| wakers.extend(w.take()));
        }
        drop(lock);

        // Only wake the waiters after releasing the list lock: a woken task may drop its future
        // (and with it a list entry) inline, and dropping that entry would try to lock the list.
        for waker in wakers {
            waker.wake();
        }

        async move {
            list_entry!(waiter);

            enum State<'a, W> {
                New(W),
                Waiting(&'a AtomicWaker),
                Invalid,
            }
            let mut state = State::New(waiter);

            poll_fn(|cx| {
                match mem::replace(&mut state, State::Invalid) {
                    State::New(waiter) => {
                        state = State::Waiting(
                            self.waiters
                                .push_back(waiter, AtomicWaker::new(cx.waker().clone())),
                        );
                    }
                    State::Waiting(atomic_waker) => {
                        atomic_waker.set(cx.waker());
                        state = State::Waiting(atomic_waker);
                    }
                    State::Invalid => unreachable!(),
                }

                if self.generation.load(Ordering::Relaxed) != old_gen {
                    Poll::Ready(BarrierWaitResult { is_leader })
                } else {
                    Poll::Pending
                }
            })
            .await
        }
    }

    /// Blocks the calling thread until the barrier resolves.
    pub fn block(&self) -> BarrierWaitResult {
        block_on(self.wait())
    }
}

/// Returned by [`Barrier::wait()`] when all futures have synchronized at the barrier.
#[derive(Debug)]
pub struct BarrierWaitResult {
    is_leader: bool,
}

impl BarrierWaitResult {
    /// Returns `true` if this future was the "leader" of the barrier synchronization.
    ///
    /// When multiple futures returned by [`Barrier::wait()`] successfully synchronize and become
    /// ready, one of those futures is picked arbitrarily as the "leader" of the synchronizing
    /// futures.
    /// For that "leader" future, this method will return `true`, while it will return `false` for
    /// all the other futures that were part of this barrier synchronization.
    #[inline(always)]
    pub fn is_leader(&self) -> bool {
        self.is_leader
    }
}
