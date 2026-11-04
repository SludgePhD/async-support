#![expect(unsafe_code)] // The `scope` API cannot be made to work without `unsafe`

use core::{fmt, marker::PhantomData, mem};
use std::{
    panic::UnwindSafe,
    pin::Pin,
    task::{Context, Poll},
};

use crate::{
    libstd,
    task::mux::{DynFut, JoinFuture, JoinHandle, LocalDynFut, LocalMux, Mux, Spawner},
};

/// Creates a scope in which `async` subtasks can be spawned.
///
/// This is an `async` equivalent to [`std::thread::scope()`].
/// It offers structured concurrency for asynchronous tasks, and allows tasks to run concurrently
/// and borrow data from the surrounding scope.
///
/// The closure passed to `scope` has to spawn at least one main task and return its
/// [`ScopedJoinHandle`].
/// The result of this main task will be returned by `scope` when all subtasks have finished
/// execution.
/// In other words, the end of the main task does not cancel any subtasks automatically.
///
/// [`scope()`] can be combined with [`block_on()`] to schedule any number of concurrent `async`
/// tasks on a thread, without risk of unexpected cancellation.
///
/// [`block_on()`]: fn@crate::block_on
///
/// # Cancellation Safety
///
/// If the [`scope()`] future is cancelled, all subtasks in the scope will be cancelled.
/// Results of tasks that have already finished will be dropped.
///
/// This means that [`scope()`] is usually **not** cancellation-safe.
///
/// # Examples
///
/// Subtasks will execute concurrently (but not in parallel), and can return values:
///
/// ```
/// # async_support::block_on(async {
/// use async_support::task::scope;
///
/// let result = scope(|scope| {
///     scope.spawn(async {
///         let a = scope.spawn(async { 1 });
///         let b = scope.spawn(async { 2 });
///         a.await + b.await
///     })
/// })
/// .await;
///
/// assert_eq!(result, 3);
/// # });
/// ```
///
/// The closure and all sub-tasks are allowed to borrow values from the surrounding scope:
///
/// ```
/// # async_support::block_on(async {
/// use async_support::task::scope;
///
/// let mut borrowed = 0;
///
/// scope(|scope| {
///     scope.spawn(async {
///         borrowed += 1;
///
///         scope.spawn(async {
///             borrowed += 1;
///
///             scope.spawn(async {
///                 borrowed += 1;
///             });
///         });
///     })
/// })
/// .await;
///
/// assert_eq!(borrowed, 3);
/// # });
/// ```
pub async fn scope<'env, F, R>(f: F) -> R
where
    for<'scope> F: FnOnce(&'scope Scope<'scope, 'env>) -> ScopedJoinHandle<'scope, R>,
    R: Send,
{
    // Since tasks can borrow `scope`, all tasks have to be dropped before `scope` is dropped.
    // We ensure this by declaring `scope` first, then `mux` (which drops all tasks when it is dropped).
    let mut scope = None;
    let mut mux = Mux::new();
    let scope = scope.insert(Scope::new(&mux));

    let root = f(unsafe { mem::transmute::<&Scope, &Scope>(&*scope) });

    mux.run().await;

    // When all tasks are finished, the root task's output should be available.
    root.inner.try_join().unwrap()
}

expr_is!(scope(|scope| scope.spawn(async {})), Future + Send);

/// Creates a scope in which non-[`Send`] subtasks can be spawned.
///
/// Unlike [`scope()`], the future returned by [`local_scope()`] will not implement [`Send`], but
/// in return will allow for non-[`Send`] subtasks to be spawned using the [`LocalScope`] passed to
/// the closure.
///
/// In all other ways, this function works identically to [`scope()`].
///
/// # Examples
///
/// [`Cell`] implements [`Send`], but not [`Sync`], which makes containing futures non-[`Send`].
///
/// [`Cell`]: core::cell::Cell
///
/// ```
/// # async_support::block_on(async {
/// use async_support::task::local_scope;
/// use std::cell::Cell;
///
/// let borrowed = Cell::new(0);
///
/// local_scope(|scope| {
///     scope.spawn(async {
///         borrowed.set(borrowed.get() + 1);
///
///         scope.spawn(async {
///             borrowed.set(borrowed.get() + 1);
///         });
///
///         scope.spawn(async {
///             borrowed.set(borrowed.get() + 1);
///         });
///     })
/// })
/// .await;
///
/// assert_eq!(borrowed.get(), 3);
/// # });
/// ```
pub async fn local_scope<'env, F, R>(f: F) -> R
where
    for<'scope> F: FnOnce(&'scope LocalScope<'scope, 'env>) -> ScopedJoinHandle<'scope, R>,
{
    let mut scope = None;
    let mut mux = LocalMux::new();
    let scope = scope.insert(LocalScope::new(&mux));

    let root = f(unsafe { mem::transmute::<&LocalScope, &LocalScope>(&*scope) });

    mux.run().await;

    // When all tasks are finished, the root task's output should be available.
    root.inner.try_join().unwrap()
}

expr_is!(local_scope(|scope| scope.spawn(async {})), Future + !Send);
expr_is!(
    local_scope(|scope| scope.spawn(async { libstd::cell::Cell::new(0) })),
    Future + !Send
);

/// An `async` scope.
///
/// See [`scope()`].
pub struct Scope<'scope, 'env: 'scope> {
    spawner: Spawner<DynFut<'scope>>,
    // Make both lifetimes invariant, just like `std::thread::Scope`.
    _p: PhantomData<(&'scope mut &'scope (), &'env mut &'env ())>,
}

impl<'scope, 'env> Scope<'scope, 'env> {
    fn new(exec: &Mux<'scope>) -> Self {
        Self {
            spawner: exec.spawner(),
            _p: PhantomData,
        }
    }

    /// Spawns a future as a subtask.
    ///
    /// Returns a [`ScopedJoinHandle`] that can be used to await the completion of the subtask and
    /// access its result.
    pub fn spawn<F, T>(&'scope self, f: F) -> ScopedJoinHandle<'scope, T>
    where
        F: Future<Output = T> + Send + 'scope,
        T: Send + 'scope,
    {
        let th = self.spawner.spawn(f);

        ScopedJoinHandle {
            inner: th,
            _p: PhantomData,
        }
    }
}

impl fmt::Debug for Scope<'_, '_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Scope").finish_non_exhaustive()
    }
}

/// An `async` scope for non-[`Send`] tasks.
///
/// See [`local_scope()`].
pub struct LocalScope<'scope, 'env: 'scope> {
    spawner: Spawner<LocalDynFut<'scope>>,
    // Make both lifetimes invariant, just like `std::thread::Scope`.
    _p: PhantomData<(&'scope mut &'scope (), &'env mut &'env ())>,
}

impl<'scope, 'env> LocalScope<'scope, 'env> {
    fn new(exec: &LocalMux<'scope>) -> Self {
        Self {
            spawner: exec.spawner(),
            _p: PhantomData,
        }
    }

    /// Spawns a future as a subtask.
    ///
    /// Returns a [`ScopedJoinHandle`] that can be used to await the completion of the subtask and
    /// access its result.
    pub fn spawn<F, T>(&'scope self, f: F) -> ScopedJoinHandle<'scope, T>
    where
        F: Future<Output = T> + 'scope,
        T: 'scope,
    {
        let th = self.spawner.spawn(f);

        ScopedJoinHandle {
            inner: th,
            _p: PhantomData,
        }
    }
}

impl fmt::Debug for LocalScope<'_, '_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("LocalScope").finish_non_exhaustive()
    }
}

/// A handle representing a scoped task.
///
/// Returned by [`Scope::spawn()`] and [`LocalScope::spawn()`].
///
/// The subtask can be joined by directly awaiting the [`ScopedJoinHandle`], or by calling
/// [`ScopedJoinHandle::join()`].
/// This operation is *cancellation-safe*.
/// If the join handle or the returned future are dropped, the task will continue execution.
///
/// # Panic Handling
///
/// Unlike [`std::thread::ScopedJoinHandle::join()`], awaiting the [`ScopedJoinHandle`]
/// will not catch panics that happen in the task.
/// Instead, panics will be propagated out of the call to [`scope()`] or [`local_scope()`],
/// cancelling all other sub-tasks spawned in the scope.
///
/// If you want to catch panics happening inside a [`Future`], you can wrap the future in
/// [`future::catch_unwind()`].
///
/// [`future::catch_unwind()`]: crate::future::catch_unwind
pub struct ScopedJoinHandle<'scope, T> {
    inner: JoinHandle<T>,
    _p: PhantomData<&'scope mut &'scope ()>,
}

type_is!(ScopedJoinHandle<'static, u8>, Send + Sync + !UnwindSafe);
type_is!(ScopedJoinHandle<'static, *mut u8>, !Send + !Sync);

type_is!(ScopedJoinFuture<'static, u8>, Future + Send + Sync);
type_is!(ScopedJoinFuture<'static, *mut u8>, Future + !Send + !Sync);

impl<'scope, T> ScopedJoinHandle<'scope, T> {
    /// Joins the scoped task, returning its result.
    pub async fn join(self) -> T {
        // (does not return a `thread::Result` because it does not catch panics)
        self.inner.join().await
    }

    /// Requests cancellation of the task.
    ///
    /// Returns a [`Future`] that resolves when the task has been cleaned up by the scope's
    /// executor.
    /// The future will yield [`Some`] if the task has already finished executing, and [`None`] if
    /// it was suspended at an `.await` point (or was never polled).
    ///
    /// Cancellation will be requested immediately upon calling this method, even
    /// if the returned future is never polled.
    pub fn cancel(self) -> impl Future<Output = Option<T>> {
        self.inner.cancel()
    }

    /// Returns whether the task has finished running.
    pub fn is_finished(&self) -> bool {
        self.inner.is_finished()
    }
}

expr_is!(
    ScopedJoinHandle::<u8>::cancel(todo!()),
    Future + Send + Sync
);
expr_is!(
    ScopedJoinHandle::<*mut u8>::cancel(todo!()),
    Future + !Send + !Sync
);

impl<'scope, T> IntoFuture for ScopedJoinHandle<'scope, T> {
    type Output = T;
    type IntoFuture = ScopedJoinFuture<'scope, T>;

    fn into_future(self) -> Self::IntoFuture {
        ScopedJoinFuture {
            inner: self.inner.into_future(),
            _p: PhantomData,
        }
    }
}

impl<T> fmt::Debug for ScopedJoinHandle<'_, T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ScopedJoinHandle")
            .field("is_finished", &self.is_finished())
            .finish()
    }
}

/// Future returned by the [`IntoFuture`] implementation of [`ScopedJoinHandle`].
///
/// This future is *cancellation-safe*.
/// When this future is dropped, the task will continue execution.
pub struct ScopedJoinFuture<'scope, T> {
    inner: JoinFuture<T>,
    _p: PhantomData<&'scope mut &'scope ()>,
}

impl<'scope, T> Future for ScopedJoinFuture<'scope, T> {
    type Output = T;

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        Pin::new(&mut self.inner).poll(cx)
    }
}

impl<T> fmt::Debug for ScopedJoinFuture<'_, T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ScopedJoinFuture").finish_non_exhaustive()
    }
}

#[cfg(test)]
mod tests {
    use std::rc::Rc;

    use cov_mark::{check, check_count};

    use crate::{
        libstd::cell::Cell, mc, sync::oneshot, task::yield_now, test::task, util::on_drop,
    };

    use super::*;

    #[test]
    fn empty() {
        mc::run(|| {
            let mut t = task(scope(|scope| scope.spawn(async {})));
            assert_eq!(t.poll(), Poll::Ready(()));
        });
    }

    #[test]
    fn borrowing() {
        mc::run(|| {
            // Test that we can, in fact, borrow data from the surrounding scope as advertised.
            let mut borrowed = 0;

            let mut t = task(scope(|scope| {
                borrowed += 1;
                scope.spawn(async {
                    borrowed += 1;
                    yield_now().await; // 1
                    hit!(bor_resume_1);
                    borrowed += 1;

                    // This should also be allowed in sub-tasks.
                    scope.spawn(async {
                        borrowed += 1;
                        yield_now().await; // 2
                        hit!(bor_resume_2);
                        borrowed += 1;
                    });
                })
            }));

            check_count!(mux_out_of_budget, 0);
            // init -> 1
            {
                check!(scope_waker_wake_parent);
                assert_eq!(t.poll(), Poll::Pending);
                assert!(t.was_woken()); // woken by `yield_now()`
            }
            // 1 -> spawn
            {
                check!(mux_spawn_wake_parent);
                check!(bor_resume_1);
                assert_eq!(t.poll(), Poll::Pending);
                assert!(t.was_woken());
            }
            // spawn -> 2
            {
                check!(scope_waker_wake_parent);
                assert_eq!(t.poll(), Poll::Pending);
                assert!(t.was_woken()); // woken by `yield_now()`
            }
            // 2 -> end
            {
                check_count!(scope_waker_wake_parent, 0);
                check!(bor_resume_2);
                assert_eq!(t.poll(), Poll::Ready(()));
            }
            drop(t);

            assert_eq!(borrowed, 5);
        });
    }

    #[test]
    fn malicious() {
        mc::run(|| {
            let mut borrowed = 0;
            let mut t = task(scope(|scope| {
                scope.spawn(async {
                    // It is possible (and permitted) to use `Scope` methods in destructors.
                    // The `scope()` API has to be resilient to such usage and not allow UB.

                    borrowed += 1;
                    let _d = on_drop(|| {
                        hit!(spawning_subtask_maliciously);
                        borrowed += 1;
                        scope.spawn(async {
                            borrowed += 1;
                            panic!("this should not execute");
                        });
                    });
                    yield_now().await;
                })
            }));

            assert_eq!(t.poll(), Poll::Pending);
            {
                check!(spawning_subtask_maliciously);
                drop(t);
            }
            assert_eq!(borrowed, 2);
        });
    }

    #[test]
    fn local_scope_allows_non_send_data() {
        mc::run(|| {
            let cell = Cell::new(0);
            let non_send_sync = Rc::new(&cell);

            let t = task(local_scope(|scope| {
                scope.spawn(async {
                    non_send_sync.set(non_send_sync.get() + 1);

                    scope.spawn(async {
                        non_send_sync.set(non_send_sync.get() + 1);
                    });

                    let rc = non_send_sync.clone();

                    scope.spawn(async {
                        non_send_sync.set(non_send_sync.get() + 1);
                    });

                    // Make sure to *return* data that is `!Send + !Sync + !'static` as well.
                    rc
                })
            }));

            let rc = t.block();
            assert!(Rc::ptr_eq(&rc, &non_send_sync));
            assert_eq!(rc.get(), 3);
        });
    }

    #[test]
    fn subtasks_keep_running() {
        mc::run(|| {
            // `scope` will not resolve when the main task returns a value.
            // It requires all subtasks to finish before `scope` will finish.

            let (sender, recv) = oneshot::channel();
            let mut t = task(scope(|scope| {
                scope.spawn(async {
                    scope.spawn(async {
                        recv.recv().await.unwrap();
                    });

                    123
                })
            }));

            assert_eq!(t.poll(), Poll::Pending);
            assert_eq!(t.poll(), Poll::Pending);
            assert_eq!(t.poll(), Poll::Pending);
            assert_eq!(t.poll(), Poll::Pending);
            assert_eq!(t.poll(), Poll::Pending);
            assert_eq!(t.poll(), Poll::Pending);
            assert!(!t.was_woken());
            sender.send(456).unwrap();
            assert!(t.was_woken());
            assert_eq!(t.poll(), Poll::Ready(123));
        });
    }
}
