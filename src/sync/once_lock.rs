#[cfg(test)]
mod tests;

use std::{future::poll_fn, mem, task::Poll};

use crate::{block_on, intrusive_list::IntrusiveList, sync::Semaphore, util::AtomicWaker};

/// A lock that can be initialized with a value, once.
#[derive(Debug)]
pub struct OnceLock<T> {
    std: std::sync::OnceLock<T>,

    /// This semaphore tracks initialization of the `OnceLock` as follows:
    ///
    /// - 1 available permit: uninitialized; no initialization in progress.
    /// - 0 available permits: a future is currently initializing the `OnceLock`.
    /// - Closed: the `OnceLock` has been successfully initialized.
    ///
    /// This way, if the initializing future is dropped before completion, or panics, the `Permit`
    /// will be dropped and released back to the semaphore, keeping the lock uninitialized, and
    /// matching the libstd behavior.
    sema: Semaphore,

    /// List of tasks waiting on [`OnceLock::wait()`].
    ///
    /// These tasks are uninterested in initializing the lock, and so the semaphore permit should
    /// not be handed to them.
    waiters: IntrusiveList<AtomicWaker>,
}

type_is!(OnceLock<u8>, Send + Sync);
expr_is!(OnceLock::<u8>::set(todo!(), 123), Future + Send + Sync);
expr_is!(
    OnceLock::<u8>::get_or_init(todo!(), async || 123),
    Future + Send + Sync
);

impl<T> OnceLock<T> {
    maybe_const! {
        /// Creates a new, empty [`OnceLock`].
        pub [const] fn new() -> Self {
            Self {
                std: std::sync::OnceLock::new(),
                sema: Semaphore::new(1),
                waiters: IntrusiveList::new(),
            }
        }
    }

    /// Retrieves a reference to the contained value, if the [`OnceLock`] has been initialized.
    pub fn get(&self) -> Option<&T> {
        self.std.get()
    }

    /// Retrieves a mutable reference to the contained value, if the [`OnceLock`] has been
    /// initialized.
    pub fn get_mut(&mut self) -> Option<&mut T> {
        self.std.get_mut()
    }

    /// Asynchronously waits until the [`OnceLock`] is initialized, returning a reference to the
    /// contained value.
    pub async fn wait(&self) -> &T {
        if let Some(val) = self.get() {
            return val;
        }

        list_entry!(entry);

        enum State<'a, E> {
            New(E),
            Waiting(&'a AtomicWaker),
            Invalid,
        }

        let mut state = State::New(entry);
        poll_fn(|cx| {
            match mem::replace(&mut state, State::Invalid) {
                State::New(entry) => {
                    let waker = self
                        .waiters
                        .push_back(entry, AtomicWaker::new(cx.waker().clone()));
                    state = State::Waiting(waker);
                }
                State::Waiting(waker) => {
                    waker.set(cx.waker());
                    state = State::Waiting(waker);
                }
                State::Invalid => unreachable!(),
            }

            match self.get() {
                Some(val) => Poll::Ready(val),
                None => Poll::Pending,
            }
        })
        .await
    }

    fn mark_initialized(&self) {
        self.sema.close();

        // `for_each` releases the list lock when it returns, so the wakers must be invoked only
        // afterwards: a woken task may drop its future (and with it a list entry) inline, and
        // dropping that entry would try to lock the list again.
        let mut wakers = Vec::new();
        self.waiters.for_each(|w| wakers.extend(w.take()));
        for waker in wakers {
            waker.wake();
        }
    }

    /// Blocks the calling thread until the [`OnceLock`] is initialized, returning a reference to
    /// the contained value.
    pub fn block(&self) -> &T {
        block_on(self.wait())
    }

    /// Initializes the [`OnceLock`] to the provided value.
    ///
    /// If the [`OnceLock`] is already initialized, or another task initializes it first, returns
    /// an error.
    /// In that case, the lock will contain whatever value the other task produced.
    pub async fn set(&self, value: T) -> Result<(), T> {
        match self.sema.acquire().await {
            Ok(permit) => {
                self.std
                    .set(value)
                    .ok()
                    .expect("`OnceLock::set` failed despite having a permit");
                self.mark_initialized(); // must happen before the permit is dropped
                drop(permit);
                Ok(())
            }
            Err(_closed) => {
                // `OnceLock` is already initialized with another value.
                Err(value)
            }
        }
    }

    /// Returns a reference to the cell, initializing it with `f` if needed.
    ///
    /// # Panics
    ///
    /// Like the `OnceLock` in the standard library, [`OnceLock`] does not allow reentrant calls to
    /// this method.
    /// Doing so will either deadlock, or panic, or otherwise misbehave.
    ///
    /// # Examples
    ///
    /// ```
    /// # async_support::block_on(async {
    /// use async_support::sync::OnceLock;
    /// use std::future::ready;
    ///
    /// static CELL: OnceLock<u32> = OnceLock::new();
    ///
    /// let value = CELL.get_or_init(async || {
    ///     ready(2).await + ready(3).await
    /// }).await;
    ///
    /// assert_eq!(*value, 5);
    ///
    /// let value = CELL.get_or_init(async || unreachable!()).await;
    /// assert_eq!(*value, 5);
    /// # });
    /// ```
    pub async fn get_or_init<F>(&self, f: F) -> &T
    where
        F: AsyncFnOnce() -> T,
    {
        match self.sema.acquire().await {
            Ok(permit) => {
                // Note: `f` can call `get_or_init` reentrantly, so this behavior has to be safe.
                // Currently, this will deadlock in `sema.acquire()` above ^

                let value = f().await;

                self.std
                    .set(value)
                    .ok()
                    .expect("`OnceLock::set` failed despite having a permit");
                self.mark_initialized(); // must happen before the permit is dropped
                drop(permit);
            }
            Err(_closed) => {
                // `OnceLock` is already initialized with another value.
            }
        }

        self.std.get().expect("`OnceLock` not initialized")
    }

    /// Consumes the [`OnceLock`], returning its contents.
    pub fn into_inner(self) -> Option<T> {
        self.std.into_inner()
    }

    /// Takes the value out of the [`OnceLock`], de-initializing it.
    pub fn take(&mut self) -> Option<T> {
        // Here, we have to reset the semaphore, too.
        let opt = self.std.take();
        self.sema = Semaphore::new(1);
        opt
    }
}

impl<T> Default for OnceLock<T> {
    fn default() -> Self {
        Self::new()
    }
}

impl<T: PartialEq> PartialEq for OnceLock<T> {
    fn eq(&self, other: &Self) -> bool {
        self.std == other.std
    }
}

impl<T: Eq> Eq for OnceLock<T> {}

impl<T: Clone> Clone for OnceLock<T> {
    fn clone(&self) -> Self {
        self.get().cloned().map(Self::from).unwrap_or_default()
    }
}

impl<T> From<T> for OnceLock<T> {
    fn from(value: T) -> Self {
        OnceLock {
            std: std::sync::OnceLock::from(value),
            sema: Semaphore::new_closed(),
            waiters: IntrusiveList::new(),
        }
    }
}
