//! A simple thread-blocking futures executor.
//!
//! This is a lightly extended version of the commonly seen [`block_on()`] executor.
//! It allows other threads to acquire a [`Waker`] and an [`CancellationHandle`], through which they
//! can wake or cancel the future that is being executed.
//!
//! Additionally, a custom [`Driver`] can be used to implement a customized thread-blocking
//! primitive that can perform other useful work instead of just blocking the thread.
//! For example, a driver could use `poll(2)` to wait on an I/O resource to provide minimal I/O
//! capabilities to the executor.

#[cfg(test)]
mod tests;

use core::{fmt, pin::pin, sync::atomic::Ordering, time::Duration};
use std::{
    task::{Context, Poll, Wake, Waker},
    time::Instant,
};

use crate::libstd::{Condvar, CondvarExt, Mutex, atomic::AtomicUsize, cell::RefCell, thread_local};

/// Polls a future to completion, returning its result.
///
/// The calling thread will be blocked until the future resolves.
///
/// # Cancellation Safety
///
/// The provided future will not be cancelled; it will be polled to completion.
///
/// # Examples
///
/// ```
/// use async_support::{block_on, task};
///
/// block_on(async {
///     task::yield_now().await;
///     println!("inside an `async` context");
///     task::yield_now().await;
/// });
/// ```
///
/// Since the future runs only on the current thread, it does not have to implement [`Send`] or
/// [`Sync`] or outlive `'static`:
///
/// ```
/// use async_support::{block_on, task};
/// use std::cell::Cell;
///
/// let cell = &Cell::new(123);
/// block_on(async {
///     task::yield_now().await;
///     println!("inside an `async` context: {}", cell.get());
///     task::yield_now().await;
///     cell.set(456);
/// });
///
/// assert_eq!(cell.get(), 456);
/// ```
pub fn block_on<F: Future>(fut: F) -> F::Output {
    // unwrap: we never cancel the operation, and don't set a timeout,
    // so this cannot return an error
    Executor::new().block_on(fut).unwrap()
}

/// A simple futures executor that blocks the calling thread until a [`Future`] resolves.
pub struct Executor {
    inner: std::sync::Arc<ExecutorInner<dyn Driver>>,
    waker: Waker,
}
impl fmt::Debug for Executor {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Executor").finish_non_exhaustive()
    }
}

struct ExecutorInner<D: ?Sized> {
    state: AtomicUsize,
    driver: D,
}

const STATE_INIT: usize = FLAG_WOKEN; // executor starts out "awake"

const FLAG_WOKEN: usize = 1 << 0;
const FLAG_CANCELLED: usize = 1 << 1;

impl<D: ?Sized> ExecutorInner<D> {
    fn new(driver: D) -> Self
    where
        D: Sized + Driver + Send + Sync + 'static,
    {
        ExecutorInner {
            state: AtomicUsize::new(STATE_INIT),
            driver,
        }
    }

    fn reset(&mut self) {
        // FIXME: use `get_mut()` when loom supports it
        self.state.store(STATE_INIT, Ordering::Relaxed);
    }

    fn cancel(&self) -> bool
    where
        D: Driver,
    {
        let prev = self
            .state
            .fetch_or(FLAG_CANCELLED | FLAG_WOKEN, Ordering::Release);
        let was_cancelled = prev & FLAG_CANCELLED != 0;
        let was_awake = prev & FLAG_WOKEN != 0;
        if !was_awake {
            self.driver.wake();
        }
        !was_cancelled
    }
}
impl<D: ?Sized + Driver> Wake for ExecutorInner<D> {
    fn wake(self: std::sync::Arc<Self>) {
        self.wake_by_ref();
    }

    fn wake_by_ref(self: &std::sync::Arc<Self>) {
        // Waking and polling a task provides a release/acquire barrier to synchronize with.
        let prev = self.state.fetch_or(FLAG_WOKEN, Ordering::Release);
        if prev & FLAG_WOKEN == 0 {
            self.driver.wake();
        }
    }
}

impl Default for Executor {
    fn default() -> Self {
        Self::new()
    }
}

impl Executor {
    /// Creates a new executor.
    ///
    /// Note: the internal executor is cached on a per-thread basis, so this method is typically
    /// very cheap to call.
    pub fn new() -> Self {
        #[cold]
        fn fresh_exec() -> std::sync::Arc<ExecutorInner<DefaultDriver>> {
            std::sync::Arc::new(ExecutorInner::new(DefaultDriver::default()))
        }

        thread_local! {
            static CACHE: RefCell<std::sync::Arc<ExecutorInner<DefaultDriver>>> = RefCell::new(fresh_exec());
        }

        CACHE.with(|cell| {
            let mut arc = cell.borrow_mut();

            // We reuse the cached `ExecutorInner` when there are no existing `Executor` handles.
            match std::sync::Arc::get_mut(&mut *arc) {
                Some(inner) => {
                    inner.reset();
                }
                None => {
                    hit!(need_fresh_exec);
                    *arc = fresh_exec();
                }
            }
            Executor {
                inner: arc.clone(),
                waker: Waker::from(arc.clone()),
            }
        })
    }

    /// Creates a new [`Executor`] with a custom [`Driver`] implementation.
    pub fn with_driver<D: Driver>(driver: D) -> Self {
        let arc = std::sync::Arc::new(ExecutorInner::new(driver));
        Self {
            inner: arc.clone(),
            waker: Waker::from(arc),
        }
    }

    /// Returns a reference to the [`Waker`] that will wake the task.
    #[inline]
    pub fn waker(&self) -> &Waker {
        &self.waker
    }

    /// Cancels the operation.
    ///
    /// If a thread is currently blocked inside [`Executor::block_on()`],
    /// it will return with an error that indicates cancellation (after the polled future
    /// yields back control).
    ///
    /// If no thread is currently inside [`Executor::block_on()`], the next call to
    /// [`Executor::block_on()`] will instead immediately return with an error that indicates
    /// cancellation and clear the cancellation flag.
    ///
    /// Returns `true` if cancellation has been newly requested by this call, or `false` if
    /// cancellation was already requested by a previous call.
    pub fn cancel(&self) -> bool {
        self.inner.cancel()
    }

    /// Returns an owned handle that can be used to remotely cancel the operation.
    #[inline]
    pub fn cancellation_handle(&self) -> CancellationHandle {
        CancellationHandle {
            inner: self.inner.clone(),
        }
    }

    /// Polls a future to completion, returning its result.
    ///
    /// The calling thread will be blocked until the future resolves or the operation is cancelled
    /// externally.
    ///
    /// If [`Executor::cancel()`] or [`CancellationHandle::cancel()`] is used to cancel the
    /// operation, this method returns a [`Error::Cancelled`] error.
    ///
    /// [`Error::Timeout`] will only be returned if a custom [`Driver`] implementation is in use
    /// and its [`Driver::wait()`] implementation returns it.
    ///
    /// **NOTE**: [`Executor`] is **not** reentrant, and can **not** be shared between threads!
    /// Its `block_*` methods will be changed to take `&mut self` in a future release.
    pub fn block_on<F>(&self, fut: F) -> Result<F::Output, Error>
    where
        F: Future,
    {
        self.block_impl(None, fut)
    }

    /// Polls a future to completion, or until a timeout expires.
    ///
    /// If the future does not resolve after `timeout` has expired, this method fails with an
    /// error.
    ///
    /// **NOTE**: [`Executor`] is **not** reentrant, and can **not** be shared between threads!
    /// Its `block_*` methods will be changed to take `&mut self` in a future release.
    pub fn block_for<F>(&self, timeout: Duration, fut: F) -> Result<F::Output, Error>
    where
        F: Future,
    {
        // If `now + timeout` overflows, we treat it as an infinite timeout.
        self.block_impl(Instant::now().checked_add(timeout), fut)
    }

    /// Polls a future until a deadline is reached.
    ///
    /// If the future has not resolved after the `deadline` is reached, this method fails with an
    /// error.
    ///
    /// **NOTE**: [`Executor`] is **not** reentrant, and can **not** be shared between threads!
    /// Its `block_*` methods will be changed to take `&mut self` in a future release.
    pub fn block_until<F>(&self, deadline: Instant, fut: F) -> Result<F::Output, Error>
    where
        F: Future,
    {
        self.block_impl(Some(deadline), fut)
    }

    fn block_impl<F>(&self, deadline: Option<Instant>, fut: F) -> Result<F::Output, Error>
    where
        F: Future,
    {
        let mut cx = Context::from_waker(self.waker());
        let mut fut = pin!(fut);

        loop {
            let prev = self
                .inner
                .state
                .fetch_and(!(FLAG_WOKEN | FLAG_CANCELLED), Ordering::Acquire);
            if prev & FLAG_CANCELLED != 0 {
                return Err(Error::Cancelled);
            }

            match fut.as_mut().poll(&mut cx) {
                Poll::Ready(value) => {
                    // Clear the cancellation flag if set.
                    self.inner
                        .state
                        .fetch_and(!(FLAG_WOKEN | FLAG_CANCELLED), Ordering::Acquire);

                    return Ok(value);
                }
                Poll::Pending => {
                    let timeout = match deadline {
                        Some(t) => {
                            let now = Instant::now();
                            let timeout = t.saturating_duration_since(now);
                            if timeout == Duration::ZERO {
                                return Err(TimeoutError.into());
                            }
                            Some(timeout)
                        }
                        None => None,
                    };

                    self.inner.driver.wait(timeout)?;
                }
            }
        }
    }
}

/// A handle that allows cancelling a blocking operation on an [`Executor`].
///
/// Returned by [`Executor::cancellation_handle()`].
#[derive(Clone)]
pub struct CancellationHandle {
    inner: std::sync::Arc<ExecutorInner<dyn Driver>>,
}
impl fmt::Debug for CancellationHandle {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ExecutorHandle").finish_non_exhaustive()
    }
}

impl CancellationHandle {
    /// Requests cancellation of the task.
    ///
    /// This work just like [`Executor::cancel()`]. Refer to that method for documentation.
    pub fn cancel(&self) -> bool {
        self.inner.cancel()
    }
}

/// Returned by [`Driver::wait()`] to indicate that the timeout has expired.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct TimeoutError;

impl fmt::Display for TimeoutError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("operation timed out")
    }
}
impl core::error::Error for TimeoutError {}

/// Indicates that a `block_on` operation failed due to cancellation or a timeout.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Error {
    /// The timeout expired before the operation could complete.
    Timeout,
    /// The operation was cancelled externally.
    Cancelled,
}
impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Error::Timeout => f.write_str("operation timed out"),
            Error::Cancelled => f.write_str("operation cancelled"),
        }
    }
}
impl core::error::Error for Error {}

impl From<TimeoutError> for Error {
    #[inline]
    fn from(TimeoutError: TimeoutError) -> Self {
        Self::Timeout
    }
}

/// Drivers for the [`block_on`] executor.
///
/// This trait can be implemented by custom types to provide other mechanisms for blocking a thread
/// that is executing an `async` task.
/// For example, a custom driver could use `poll(2)` to block the current thread while also waiting
/// for I/O events.
///
/// Use [`Executor::with_driver()`] to make use of such a custom driver.
///
/// # Examples
///
/// A basic driver implementation can be built around a [`Mutex`] and [`Condvar`].
///
/// ```
/// use async_support::block_on::{Driver, TimeoutError};
/// use std::sync::{Mutex, Condvar};
/// use std::time::Duration;
///
/// struct CondvarDriver {
///     mutex: Mutex<bool>, // The "wake" token
///     condvar: Condvar,
/// }
///
/// impl Driver for CondvarDriver {
///     fn wait(&self, timeout: Option<Duration>) -> Result<(), TimeoutError> {
///         let mut guard = self.mutex.lock().unwrap();
///         if *guard {
///             // Consume token and return.
///             *guard = false;
///             return Ok(());
///         }
///
///         let (mut guard, res) = self
///             .condvar
///             .wait_timeout_while(guard, timeout.unwrap_or(Duration::MAX), |t| *t == false)
///             .unwrap();
///         *guard = false;
///
///         if res.timed_out() {
///             Err(TimeoutError)
///         } else {
///             Ok(())
///         }
///     }
///
///     fn wake(&self) {
///         let mut guard = self.mutex.lock().unwrap();
///         if *guard == false {
///             *guard = true;
///             self.condvar.notify_one();
///         }
///     }
/// }
/// ```
///
/// [`block_on`]: self
pub trait Driver: Send + Sync + 'static {
    /// Blocks the calling thread unless or until [`Driver::wake()`] is called.
    ///
    /// This method has the same "token semantics" as [`std::thread::park()`].
    /// If [`Driver::wake()`] is invoked *before* a thread calls [`Driver::wait()`], the next call
    /// to [`Driver::wait()`] should return immediately and consume the token.
    ///
    /// The `timeout` argument will be set to [`Some`] if [`Executor::block_until()`] or
    /// [`Executor::block_for()`] is used and controls the maximum duration for which the method may
    /// block the calling thread.
    ///
    /// If the timeout expires before the driver is woken, this method must fail with a
    /// [`TimeoutError`].
    fn wait(&self, timeout: Option<Duration>) -> Result<(), TimeoutError>;

    /// Wakes a thread blocking on [`Driver::wait()`].
    ///
    /// If no thread is currently blocking on [`Driver::wait()`], this method should mark the driver
    /// as "woken" and ensure that the *next* thread to call [`Driver::wait()`] wakes up immediately
    /// instead of blocking.
    fn wake(&self);
}

#[derive(Default)]
struct DefaultDriver {
    mutex: Mutex<bool>, // "woken"
    condvar: Condvar,
}

impl Driver for DefaultDriver {
    fn wait(&self, timeout: Option<Duration>) -> Result<(), TimeoutError> {
        let mut guard = self.mutex.lock().unwrap();
        if *guard {
            // Consume token and return.
            *guard = false;
            return Ok(());
        }

        let (mut guard, res) = self
            .condvar
            .wait_timeout_while_(guard, timeout.unwrap_or(Duration::MAX), |t| *t == false)
            .unwrap();
        *guard = false;

        if res.timed_out() {
            Err(TimeoutError)
        } else {
            Ok(())
        }
    }

    fn wake(&self) {
        let mut guard = self.mutex.lock().unwrap();
        if *guard == false {
            *guard = true;
            self.condvar.notify_one();
        }
    }
}
