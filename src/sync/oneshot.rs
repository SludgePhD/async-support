//! A channel for sending a single value.
//!
//! This type of channel can be tought of like a "promise" in other languages: An object
//! that is initially empty, and can be filled with a value by calling [`Sender::send()`].
//!
//! # Examples
//!
//! Use a oneshot channel to send a value between `async` tasks:
//!
//! ```
//! # async_support::block_on(async {
//! use async_support::{task, sync::oneshot};
//!
//! task::scope(|scope| {
//!     let (sender, receiver) = oneshot::channel();
//!     scope.spawn(async {
//!         let value = receiver.await.expect("sender was dropped unexpectedly");
//!         assert_eq!(value, 123);
//!     });
//!
//!     scope.spawn(async {
//!         sender.send(123).expect("receiver was dropped unexpectedly");
//!     })
//! }).await;
//! # });
//! ```

#[cfg(test)]
mod tests;

use std::{
    fmt,
    pin::Pin,
    sync::atomic::Ordering,
    task::{Context, Poll},
};

use crate::{
    block_on,
    libstd::{self, Arc, atomic::AtomicU8},
    util::AtomicWaker,
};

/// Creates a new oneshot channel.
pub fn channel<T>() -> (Sender<T>, Receiver<T>) {
    let shared = Arc::new(Shared {
        state: AtomicU8::new(STATE_EMPTY),
        slot: libstd::Mutex::new(None),
        receiver: AtomicWaker::default(),
    });

    let sender = Sender {
        shared: shared.clone(),
        sent: false,
    };
    let receiver = Receiver { shared };
    (sender, receiver)
}

#[derive(Debug)]
struct Shared<T> {
    state: AtomicU8,
    /// The slot storing the transferred value.
    ///
    /// Starts out as [`None`], and is set to `Some(_)` by [`Sender::send()`].
    slot: libstd::Mutex<Option<T>>,
    receiver: AtomicWaker,
}

const STATE_EMPTY: u8 = 0;
const STATE_MESSAGE: u8 = 1;
const STATE_DISCONNECTED: u8 = 2;

impl<T> Shared<T> {
    fn try_recv(&self) -> Option<Result<T, RecvError>> {
        let res = self.state.compare_exchange(
            STATE_MESSAGE,
            STATE_DISCONNECTED,
            Ordering::Release,
            Ordering::Relaxed,
        );
        match res {
            Ok(_) => {
                let item = self.slot.lock().unwrap().take().unwrap();
                Some(Ok(item))
            }
            Err(STATE_DISCONNECTED) => Some(Err(RecvError)),
            Err(STATE_EMPTY) => None,
            Err(_) => unreachable!(),
        }
    }
}

/// The sending half of a oneshot channel.
///
/// Returned by [`channel()`].
#[derive(Debug)]
pub struct Sender<T> {
    shared: Arc<Shared<T>>,
    sent: bool,
}

impl<T> Sender<T> {
    /// Sends a value to the connected [`Receiver`].
    ///
    /// This operation never blocks.
    ///
    /// If the [`Receiver`] has already been dropped, this method will return a [`SendError`].
    pub fn send(mut self, value: T) -> Result<(), SendError<T>> {
        if self.is_disconnected() {
            return Err(SendError(value));
        }

        let mut slot = self.shared.slot.lock().unwrap();
        *slot = Some(value);
        drop(slot); // `wake` is allowed to poll the future in-line, so don't hold the lock then

        self.shared.state.store(STATE_MESSAGE, Ordering::Release);
        self.shared.receiver.wake();

        self.sent = true;

        Ok(())
    }

    /// Returns whether the [`Receiver`] has been dropped, disconnecting the channel.
    ///
    /// If this returns `true`, a subsequent call to [`Sender::send()`] will fail with a
    /// [`SendError`].
    /// If this method returns `false`, [`Sender::send()`] can either succeed or fail, depending
    /// on whether the owner of the [`Receiver`] drops it between the two operations.
    #[doc(alias = "is_closed")]
    pub fn is_disconnected(&self) -> bool {
        Arc::strong_count(&self.shared) == 1
    }
}

impl<T> Drop for Sender<T> {
    fn drop(&mut self) {
        if self.sent {
            return;
        }

        // We haven't sent a message, so we have to disconnect the channel instead.
        match self
            .shared
            .state
            .swap(STATE_DISCONNECTED, Ordering::Release)
        {
            STATE_EMPTY => self.shared.receiver.wake(),
            _ => {}
        }
    }
}

/// The receiving half of a oneshot channel.
///
/// Returned by [`channel()`].
///
/// [`Receiver`] implements [`IntoFuture`] and can be directly `.await`ed.
/// Alternatively, you can call [`Receiver::recv()`] to receive the value.
#[derive(Debug)]
pub struct Receiver<T> {
    shared: Arc<Shared<T>>,
}

impl<T> Receiver<T> {
    /// Asynchronously receives the message from the [`Sender`].
    ///
    /// Returns a [`RecvError`] if the [`Sender`] is dropped without sending a message.
    pub async fn recv(self) -> Result<T, RecvError> {
        self.await
    }

    /// Blocks the calling thread until a message can be received, or the channel is closed.
    pub fn recv_blocking(self) -> Result<T, RecvError> {
        block_on(self.recv())
    }

    /// Attempts to receive a value from the channel without blocking.
    ///
    /// If this succeeds, the channel will become disconnected, and subsequent attempts to receive
    /// an item will fail with an error.
    pub fn try_recv(&self) -> Result<T, TryRecvError> {
        match self.shared.try_recv() {
            Some(Ok(item)) => Ok(item),
            Some(Err(RecvError)) => Err(TryRecvError::Disconnected),
            None => Err(TryRecvError::Empty),
        }
    }

    /// Returns whether the channel has been disconnected.
    ///
    /// A oneshot channel becomes disconnected when its [`Sender`] is dropped without sending a
    /// message, or when a message is successfully received by the [`Receiver`].
    ///
    /// If this returns `true`, subsequent attempts to receive a message will fail without blocking.
    #[doc(alias = "is_closed")]
    pub fn is_disconnected(&self) -> bool {
        self.shared.state.load(Ordering::Relaxed) == STATE_DISCONNECTED
    }

    /// Returns whether reception of a message has to block or wait asynchronously.
    ///
    /// If this returns `false`, either a message is available, or the channel has been
    /// disconnected.
    /// This means that [`Receiver::recv()`] and [`Receiver::recv_blocking()`]
    /// will return immediately, either yielding the sent item, or a [`RecvError`].
    pub fn will_block(&self) -> bool {
        // Only the EMPTY state requires the receiver to wait.
        let state = self.shared.state.load(Ordering::Relaxed);
        state == STATE_EMPTY
    }
}

impl<T> IntoFuture for Receiver<T> {
    type Output = Result<T, RecvError>;
    type IntoFuture = RecvFuture<T>;

    #[inline]
    fn into_future(self) -> Self::IntoFuture {
        RecvFuture { recv: self }
    }
}

/// The future returned by [`Receiver::into_future()`].
#[derive(Debug)]
pub struct RecvFuture<T> {
    recv: Receiver<T>,
}

impl<T> Future for RecvFuture<T> {
    type Output = Result<T, RecvError>;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        if let Some(res) = self.recv.shared.try_recv() {
            return Poll::Ready(res);
        }
        self.recv.shared.receiver.set(cx.waker());
        if let Some(res) = self.recv.shared.try_recv() {
            return Poll::Ready(res);
        }
        Poll::Pending
    }
}

/// Error indicating that the [`Receiver`] was dropped.
///
/// This may be returned by [`Sender::send()`].
/// It indicates that the receiving end has hung up and will not see the message.
#[derive(PartialEq, Eq)]
pub struct SendError<T>(pub T);

impl<T> fmt::Debug for SendError<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_tuple("SendError").finish_non_exhaustive()
    }
}
impl<T> fmt::Display for SendError<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("attempted to send to a closed channel")
    }
}

impl<T> std::error::Error for SendError<T> {}

/// Error produced by [`Receiver`] indicating that a oneshot channel was disconnected.
///
/// A channel becomes disconnected when its [`Sender`] is dropped before [`Sender::send()`]
/// is called, or when a [`Receiver`] successfully receives its message.
#[derive(Debug, PartialEq, Eq)]
pub struct RecvError;

impl fmt::Display for RecvError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("attempted to receive on a closed channel")
    }
}

impl std::error::Error for RecvError {}

/// An error that can be returned by [`Receiver::try_recv()`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TryRecvError {
    /// The [`Sender`] has not yet produced an item.
    Empty,
    /// The [`Sender`] was dropped, or the item has already been received from the channel.
    Disconnected,
}

impl fmt::Display for TryRecvError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            TryRecvError::Empty => f.write_str("channel is empty"),
            TryRecvError::Disconnected => f.write_str("channel is disconnected"),
        }
    }
}

impl std::error::Error for TryRecvError {}

impl From<RecvError> for TryRecvError {
    #[inline]
    fn from(RecvError: RecvError) -> Self {
        Self::Disconnected
    }
}
