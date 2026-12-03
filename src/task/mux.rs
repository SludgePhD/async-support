//! A multiplexer ("mux") that runs subtasks as part of a parent task.

// FIXME: this is a very suboptimal implementation; ideally tasks would get a single refcounted
// heap allocation that is referenced by a `JoinHandle`, a `PollHandle`, and its `Waker`s.

#[cfg(test)]
mod tests;

use core::{
    pin::Pin,
    sync::atomic::Ordering,
    task::{Context, Poll, Waker, ready},
};
use std::{collections::HashMap, future::poll_fn, sync::mpsc, task::Wake};

use crate::{
    libstd::{
        Arc,
        atomic::{AtomicU8, AtomicU64},
    },
    sync::oneshot::{self, TryRecvError},
    util::AtomicWaker,
};

pub(crate) type DynFut<'a> = dyn Future<Output = ()> + Send + 'a;
pub(crate) type LocalDynFut<'a> = dyn Future<Output = ()> + 'a;

/// The maximum number of subtasks to `poll` in a single [`Mux::poll()`] invocation.
const POLL_BUDGET: usize = 16;

pub(crate) type Mux<'a> = MuxImpl<DynFut<'a>>;
pub(crate) type LocalMux<'a> = MuxImpl<LocalDynFut<'a>>;

type_is!(Mux<'_>, Send);
type_is!(LocalMux<'_>, !Send);

/// A multiplexer for asynchronous tasks.
///
/// [`Mux`] is an executor for async tasks that is itself intended to run as part of a parent task.
/// The subtasks spawned onto the [`Mux`] will be multiplexed onto the parent task, and can make
/// progress concurrently.
pub(crate) struct MuxImpl<F: ?Sized> {
    shared: Arc<Shared>,
    tasks: HashMap<TaskId, (Task<F>, Waker)>,

    // When a pending task becomes runnable, its ID is enqueued in this channel.
    runnable: mpsc::Receiver<TaskId>,

    // The code driving the `Mux` can spawn tasks by sending them to this channel.
    spawn: Option<mpsc::Receiver<Task<F>>>,
    spawn_sender: mpsc::Sender<Task<F>>,
}
struct Shared {
    parent_waker: AtomicWaker,
    next_task_id: AtomicU64,
    runnable: mpsc::Sender<TaskId>,
}
impl Shared {
    fn new(runnable: mpsc::Sender<TaskId>) -> Self {
        Self {
            parent_waker: AtomicWaker::default(),
            next_task_id: AtomicU64::new(0),
            runnable,
        }
    }
}

impl<F: ?Sized> Drop for MuxImpl<F> {
    fn drop(&mut self) {
        // To allow using `Mux` from `scope()` safely, we must ensure that all tasks are
        // cancelled when the `Mux` is dropped.
        // This is because tasks can hold onto a `&Scope` reference, which can spawn new tasks onto
        // the executor, etc., and this can even be done in a task's destructor.

        self.tasks.clear();

        // This is the only receiver for this channel, and the only other sender is in the `Scope`.
        // If this code is running, `scope()` has ownership of the `Scope`, so it can't be used to
        // concurrently send more tasks into the channel.
        let recv = self.spawn.take().unwrap();
        for task in recv.try_iter() {
            drop(task);
        }
        drop(recv);
    }
}

impl<F: ?Sized> MuxImpl<F> {
    pub(crate) fn new() -> Self {
        let (runnable_sender, runnable) = mpsc::channel();
        let (spawn_sender, spawn) = mpsc::channel();
        Self {
            shared: Arc::new(Shared::new(runnable_sender)),
            tasks: HashMap::new(),
            runnable,
            spawn: Some(spawn),
            spawn_sender,
        }
    }

    /// Returns a [`Spawner`] that can be used to remotely spawn tasks on this executor.
    pub(crate) fn spawner(&self) -> Spawner<F> {
        Spawner {
            sender: self.spawn_sender.clone(),
            shared: self.shared.clone(),
        }
    }

    #[cfg(test)]
    fn push_task(&mut self, task: Task<F>) {
        self.spawn_sender.send(task).ok();
    }

    fn spawn_incoming(&mut self) {
        for new_task in self.spawn.as_ref().unwrap().try_iter() {
            hit!(mux_spawn_incoming_task);

            let waker = Waker::from(new_task.waker.clone());
            let id = new_task.waker.task_id;
            self.tasks.insert(id, (new_task, waker));
            self.shared.runnable.send(id).ok();
        }
    }

    pub(crate) async fn run(&mut self)
    where
        F: Future<Output = ()>,
    {
        poll_fn(|cx| self.poll(cx)).await
    }

    /// Polls the executor, advancing its tasks.
    ///
    /// Returns [`Poll::Ready`] if all tasks on the executor have finished.
    pub(crate) fn poll(&mut self, parent_cx: &mut Context<'_>) -> Poll<()>
    where
        F: Future<Output = ()>,
    {
        self.shared.parent_waker.set(parent_cx.waker());

        // First, spawn any incoming tasks, so that we have more to poll.
        self.spawn_incoming();

        // Then, poll up to `POLL_BUDGET` awake sub-futures.
        // We collect up to `POLL_BUDGET` runnable tasks into a buffer, instead of directly consuming
        // `runnable.try_iter()`, to ensure that a self-waking future like `yield_now()` won't
        // immediately be polled again.
        let mut to_poll = [TaskId::INVALID; POLL_BUDGET];
        for (slot, id) in to_poll.iter_mut().zip(self.runnable.try_iter()) {
            *slot = id;
        }
        let budget_exhausted = to_poll.last() != Some(&TaskId::INVALID);

        for runnable in to_poll.iter().take_while(|i| **i != TaskId::INVALID) {
            let Some((task, waker)) = self.tasks.get_mut(runnable) else {
                continue;
            };

            // Clear the task's "runnable" flag before polling, so that any `wake` during or after
            // `poll` will enqueue the task again.
            let old_state = task
                .waker
                .task_state
                .0
                .fetch_and(!FLAG_AWAKE, Ordering::AcqRel);
            let cancelled = old_state & FLAG_CANCELLED != 0;

            if cancelled {
                hit!(mux_cancel_task);
                self.tasks.remove(runnable);
            } else {
                let mut cx = Context::from_waker(waker);
                hit!(mux_poll_task);
                if task.future.as_mut().poll(&mut cx).is_ready() {
                    self.tasks.remove(runnable);
                }
            }
        }

        // If the polling created any new tasks, spawn them.
        self.spawn_incoming();

        // Now, if we're completely out of sub-tasks, we're done.
        if self.tasks.is_empty() {
            Poll::Ready(())
        } else {
            // Otherwise, we either ran out of polling budget, or we polled everything we can, and
            // all remaining tasks are pending.
            // We can't reliably tell the difference since `mpsc::Receiver` doesn't let you "peek",
            // so we self-wake when we started this poll iteration with `POLL_BUDGET` tasks to poll.
            if budget_exhausted {
                parent_cx.waker().wake_by_ref();
                hit!(mux_out_of_budget);
            }
            Poll::Pending
        }
    }
}

pub(crate) struct Spawner<F: ?Sized> {
    sender: mpsc::Sender<Task<F>>,
    shared: Arc<Shared>,
}

impl<F: ?Sized> Spawner<F> {
    fn make_handle<T>(&self, task: Task<F>, recv: oneshot::Receiver<T>) -> JoinHandle<T> {
        let waker = task.waker.clone();
        self.sender.send(task).ok();

        // Make sure the task driving the `Mux` will be polled to process this task.
        hit!(mux_spawn_wake_parent);
        self.shared.parent_waker.wake();

        JoinHandle { recv, waker }
    }
}
impl<'scope> Spawner<DynFut<'scope>> {
    pub(crate) fn spawn<F>(&self, f: F) -> JoinHandle<F::Output>
    where
        F: Future + Send + 'scope,
        F::Output: Send,
    {
        let (t, recv) = Task::new(f, self.shared.clone());
        self.make_handle(t, recv)
    }
}
impl<'scope> Spawner<LocalDynFut<'scope>> {
    pub(crate) fn spawn<F>(&self, f: F) -> JoinHandle<F::Output>
    where
        F: Future + 'scope,
    {
        let (t, recv) = Task::new_local(f, self.shared.clone());
        self.make_handle(t, recv)
    }
}

pub(crate) struct Task<F: ?Sized> {
    waker: std::sync::Arc<MuxWaker>,
    future: Pin<Box<F>>,
}

impl<'a> Task<DynFut<'a>> {
    fn new<Fut>(f: Fut, shared: Arc<Shared>) -> (Self, oneshot::Receiver<Fut::Output>)
    where
        Fut: Future + Send + 'a,
        Fut::Output: Send,
    {
        let (sender, recv) = oneshot::channel();
        let task = Task {
            waker: std::sync::Arc::new(MuxWaker::new(shared)),
            future: Box::pin(async {
                sender.send(f.await).ok();
            }) as Pin<Box<DynFut<'_>>>,
        };
        (task, recv)
    }
}
impl<'a> Task<LocalDynFut<'a>> {
    fn new_local<Fut>(f: Fut, shared: Arc<Shared>) -> (Self, oneshot::Receiver<Fut::Output>)
    where
        Fut: Future + 'a,
    {
        let (sender, recv) = oneshot::channel();
        let task = Task {
            waker: std::sync::Arc::new(MuxWaker::new(shared)),
            future: Box::pin(async {
                sender.send(f.await).ok();
            }) as Pin<Box<LocalDynFut<'_>>>,
        };
        (task, recv)
    }
}

pub(crate) struct JoinHandle<R> {
    recv: oneshot::Receiver<R>,
    waker: std::sync::Arc<MuxWaker>,
}

impl<R> JoinHandle<R> {
    pub(crate) async fn join(self) -> R {
        self.recv.recv().await.unwrap()
    }

    pub(crate) fn try_join(&self) -> Option<R> {
        match self.recv.try_recv() {
            Ok(r) => Some(r),
            Err(TryRecvError::Empty) => None,
            Err(TryRecvError::Disconnected) => panic!("task was already joined, or has panicked"),
        }
    }

    pub(crate) fn is_finished(&self) -> bool {
        !self.recv.will_block()
    }

    pub(crate) fn cancel(self) -> impl Future<Output = Option<R>> {
        if self.waker.task_state.mark_cancelled() {
            self.waker.shared.runnable.send(self.waker.task_id).ok();
            self.waker.shared.parent_waker.wake();
        }

        async move {
            // Wait until the task either completes or is dropped by the mux (closing the channel).
            match self.recv.recv().await {
                Ok(r) => Some(r),
                Err(oneshot::RecvError) => None,
            }
        }
    }
}

impl<R> IntoFuture for JoinHandle<R> {
    type Output = R;
    type IntoFuture = JoinFuture<R>;

    fn into_future(self) -> Self::IntoFuture {
        JoinFuture {
            inner: self.recv.into_future(),
        }
    }
}

pub(crate) struct JoinFuture<R> {
    inner: oneshot::RecvFuture<R>,
}

impl<R> Future for JoinFuture<R> {
    type Output = R;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        match ready!(Pin::new(&mut self.get_mut().inner).poll(cx)) {
            Ok(item) => Poll::Ready(item),
            Err(oneshot::RecvError) => panic!("task was already joined, or has panicked"),
        }
    }
}

#[derive(Clone, Copy, Hash, PartialEq, Eq)]
struct TaskId(u64);

impl TaskId {
    /// An invalid `TaskId` that will never be allocated.
    const INVALID: Self = Self(!0);
}

struct TaskState(AtomicU8);

const FLAG_AWAKE: u8 = 1 << 0;
const FLAG_CANCELLED: u8 = 1 << 1;

impl TaskState {
    fn fresh() -> Self {
        // Tasks start awake.
        Self(AtomicU8::new(FLAG_AWAKE))
    }

    fn mark_woken(&self) -> bool {
        self.0.fetch_or(FLAG_AWAKE, Ordering::AcqRel) & FLAG_AWAKE == 0
    }

    fn mark_cancelled(&self) -> bool {
        self.0.fetch_or(FLAG_CANCELLED, Ordering::Relaxed) & FLAG_CANCELLED == 0
    }
}

/// The "sub-waker" [`Mux`] uses for its subtasks.
struct MuxWaker {
    /// Shared [`Mux`] data, stores the waker of the task using the [`Mux`].
    shared: Arc<Shared>,
    task_state: TaskState,
    task_id: TaskId,
}

impl MuxWaker {
    fn new(shared: Arc<Shared>) -> Self {
        let task_id = shared.next_task_id.fetch_add(1, Ordering::Relaxed);
        Self {
            task_state: TaskState::fresh(),
            task_id: TaskId(task_id),
            shared,
        }
    }
}

impl Wake for MuxWaker {
    fn wake(self: std::sync::Arc<Self>) {
        self.wake_by_ref();
    }

    fn wake_by_ref(self: &std::sync::Arc<Self>) {
        if self.task_state.mark_woken() {
            // The task was not previously awake. Submit it to the runnable list, and wake the
            // parent task to ensure the `Mux` will be polled again.
            self.shared.runnable.send(self.task_id).ok();
            self.shared.parent_waker.wake();
            hit!(scope_waker_wake_parent);
        }
    }
}
