//! A multi-producer, multi-consumer channel.
//!
//! This module can be used as an `async`-capable replacement for [`std::sync::mpsc`],
//! with the following caveats:
//!
//! - Zero-capacity ("rendezvous") channels are not supported. Rendezvous channels do not lend
//!   themselves to an `async` implementation. Use a channel with capacity 1 instead.
//! - There is an implementation-defined limit to the maximum channel capacity, exposed as
//!   [`MAX_CAPACITY`].
//!
//! Call [`mpmc::bounded()`][bounded()] to create a new channel with a fixed capacity, and
//! [`mpmc::unbounded()`][unbounded()] to create an unbounded channel.
//!
//! # Cancellation Safety
//!
//! The MPMC queue is *cancellation-safe*: a future, whether obtained from [`Sender::send()`] or
//! [`Receiver::recv()`], will not have visible side-effects when dropped before it completes.
//!
//! This means that no items will get lost when the [`Receiver::recv()`] future is dropped before it
//! is polled to completion.
//!
//! However, if an item is taken from the queue by polling a receiver future to completion,
//! the caller is responsible for that item.
//! If the calling future is canceled, the item may get "lost" after it is successfully
//! removed from the queue:
//!
//! ```
//! # use async_support::sync::mpmc;
//! # async fn unrelated_function() {}
//! # fn consume(_item: u8) {}
//! # let _ = async {
//! let (sender, receiver) = mpmc::bounded(1);
//!
//! let item = receiver.recv().await?;
//! unrelated_function().await; // <- possible cancellation point
//! consume(item); // <- might never be reached!
//! # Ok::<_, mpmc::RecvError>(()) };
//! ```
//!
//! This also means that [`Receiver::recv()`] is **not** *join-safe*, since *join safety* describes
//! essentially the same property.
//!
//! # Disconnection
//!
//! Like [`std::sync::mpsc`], MPMC channels will become *disconnected* when all [`Receiver`]s
//! or [`Sender`]s have been dropped, causing every subsequent call to [`Sender::send()`] to fail
//! with an error.
//!
//! If the channel is *disconnected* and contains no more messages that could be received,
//! [`Receiver::recv()`] will also fail with an error, indicating the end of the channel.

#[cfg(test)]
mod tests;

use core::{error::Error, sync::atomic::Ordering};
use std::{collections::VecDeque, fmt, num::NonZero};

use crate::{
    block_on,
    libstd::{Arc, Mutex, MutexGuard, atomic::AtomicUsize},
    sync::semaphore::{self, Semaphore, TryAcquireError},
};

/// The maximum permitted channel capacity.
///
/// This is an implementation-defined value guaranteed to be at least 100.000.000.
/// Attempting to create a channel with a greater capacity will panic.
pub const MAX_CAPACITY: usize = Semaphore::MAX_PERMITS;

/// Creates a new channel with the given capacity.
///
/// A buffer for up to `capacity` elements will be pre-allocated.
///
/// # Panics
///
/// `capacity` must be greater than zero and at most [`MAX_CAPACITY`], or this method will panic.
pub fn bounded<T>(capacity: usize) -> (Sender<T>, Receiver<T>) {
    assert!(capacity > 0, "channel capacity must not be zero");
    assert!(capacity <= MAX_CAPACITY);

    let shared = Arc::new(Shared {
        sender_count: AtomicUsize::new(1),
        receiver_count: AtomicUsize::new(1),
        capacity: Some(NonZero::new(capacity).unwrap()),
        sema_send: Semaphore::new(capacity),
        sema_recv: Semaphore::new(0),
        items: Mutex::new(VecDeque::with_capacity(capacity)),
    });

    let sender = Sender {
        shared: shared.clone(),
    };
    let receiver = Receiver { shared };
    (sender, receiver)
}

/// Creates a new, unbounded channel.
pub fn unbounded<T>() -> (Sender<T>, Receiver<T>) {
    let shared = Arc::new(Shared {
        sender_count: AtomicUsize::new(1),
        receiver_count: AtomicUsize::new(1),
        capacity: None,
        sema_send: Semaphore::new(MAX_CAPACITY),
        sema_recv: Semaphore::new(0),
        items: Mutex::new(VecDeque::new()),
    });

    let sender = Sender {
        shared: shared.clone(),
    };
    let receiver = Receiver { shared };
    (sender, receiver)
}

#[derive(Debug)]
struct Shared<T> {
    sender_count: AtomicUsize,
    receiver_count: AtomicUsize,

    capacity: Option<NonZero<usize>>,

    /// Sender semaphore that tracks the remaining channel capacity.
    ///
    /// Senders will acquire a permit before pushing an item, even in an unbounded channel
    /// (where this semaphore will be initialized with maximum capacity).
    /// The semaphore will be closed to signal disconnection of the channel.
    sema_send: Semaphore,

    sema_recv: Semaphore,

    // FIXME: a preallocated `VecDeque` works fine for a bounded queue, but will cause latency
    // spikes when used for an unbounded queue, since senders have to occasionally move all data.
    // Perhaps a better storage method would be `LinkedList<Chunk<T>>` where `Chunk` is a
    // fixed-length `VecDeque`?
    items: Mutex<VecDeque<T>>,
}

impl<T> Shared<T> {
    /// Locks the item buffer.
    fn lock(&self) -> MutexGuard<'_, VecDeque<T>> {
        match self.items.lock() {
            Ok(g) => g,
            Err(p) => p.into_inner(),
        }
    }

    fn is_bounded(&self) -> bool {
        self.capacity.is_some()
    }

    /// Returns whether the channel still has outstanding sender [`Permit`]s
    /// that have been acquired, but not used or dropped.
    fn has_outstanding_permits(&self) -> bool {
        let total_permits = self.capacity.map(NonZero::get).unwrap_or(MAX_CAPACITY);
        self.sema_send.num_permits() != total_permits
    }

    fn is_disconnected(&self) -> bool {
        self.sema_send.is_closed()
    }

    /// When appropriate, signals the end of the stream to all receivers.
    ///
    /// Returns `true` if this call did signal EOF.
    fn maybe_signal_eof(&self) -> bool {
        if !self.is_disconnected() || self.has_outstanding_permits() {
            return false;
        }
        // The permit count is checked *before* locking the queue: while it reports an outstanding
        // send, no item can be missed; once it reports none, `sema_send` being closed guarantees
        // that no further item can be pushed, so this emptiness check is authoritative.
        //
        // The lock guard has to be dropped before `close()` wakes the waiting receivers, so
        // unwrap the result into a local first.
        let is_empty = self.lock().is_empty();
        if is_empty {
            self.sema_recv.close()
        } else {
            false
        }
    }
}

/// The sending half of a channel.
///
/// Returned by [`bounded()`] and [`unbounded()`].
#[derive(Debug)]
pub struct Sender<T> {
    shared: Arc<Shared<T>>,
}
impl<T> Clone for Sender<T> {
    fn clone(&self) -> Self {
        let shared = self.shared.clone();
        shared.sender_count.fetch_add(1, Ordering::Acquire);
        Self { shared }
    }
}
impl<T> Drop for Sender<T> {
    fn drop(&mut self) {
        if self.shared.sender_count.fetch_sub(1, Ordering::Release) == 1 {
            // Last `Sender` has been dropped. The `sender_count` is now 0, so receivers will return
            // an error once the item queue is emptied.
            // If the queue is currently empty, we have to wake up all waiting receivers.
            self.shared.sema_send.close();
            if self.shared.lock().is_empty() {
                self.shared.sema_recv.close();
            }
        }
    }
}

impl<T> Sender<T> {
    /// Sends an item into the channel.
    ///
    /// Returns a [`SendError`] when all receivers have been dropped.
    ///
    /// # Cancellation Safety
    ///
    /// As stated in the [module documentation][self], the returned future is *cancellation-safe*.
    /// The item will only be submitted to the queue if the future is polled to completion.
    ///
    /// However, in the event the future is dropped, the item will be lost.
    ///
    /// To avoid that situation, you can use [`Sender::reserve()`] to obtain permission to send an
    /// item into the channel.
    /// Then, [`Permit::send()`] can be used to send the item immediately, without an intermediate
    /// future.
    pub async fn send(&self, t: T) -> Result<(), SendError<T>> {
        match self.reserve().await {
            Ok(permit) => {
                permit.send(t);
                Ok(())
            }
            Err(_) => Err(SendError(t)),
        }
    }

    /// Sends an item into the channel, blocking the calling thread until the operation completes.
    pub fn send_blocking(&self, t: T) -> Result<(), SendError<T>> {
        block_on(self.send(t))
    }

    /// Acquires permission to send an item into the channel.
    ///
    /// [`Permit::send()`] can then be used to send the item without blocking or waiting.
    ///
    /// # Cancellation Safety
    ///
    /// This method is *cancellation-safe* and *join-safe*.
    pub async fn reserve(&self) -> Result<Permit<'_, T>, SendError<()>> {
        struct EofGuard<'a, T>(&'a Shared<T>);

        impl<'a, T> Drop for EofGuard<'a, T> {
            fn drop(&mut self) {
                if self.0.maybe_signal_eof() {
                    hit!(mpmc_eof_on_reserve_drop);
                }
            }
        }

        let _guard = EofGuard(&self.shared);

        match self.shared.sema_send.acquire().await {
            Ok(permit) => Ok(Permit {
                permit: Some(permit),
                sender: self,
            }),
            Err(_) => {
                // Disconnected.
                Err(SendError(()))
            }
        }
    }

    /// Tries to send an item into the channel, without blocking.
    ///
    /// If there is no more space in the channel, or the channel has been disconnected, returns
    /// a [`TrySendError`].
    pub fn try_send(&self, t: T) -> Result<(), TrySendError<T>> {
        match self.try_reserve() {
            Ok(permit) => {
                permit.send(t);
                Ok(())
            }
            Err(e) => Err(match e {
                TrySendError::Full(_) => TrySendError::Full(t),
                TrySendError::Disconnected(_) => TrySendError::Disconnected(t),
            }),
        }
    }

    /// Tries to acquire permission to send an item into the channel, without blocking.
    ///
    /// If there is no more space in the channel, or the channel has been disconnected, returns
    /// a [`TrySendError`].
    pub fn try_reserve(&self) -> Result<Permit<'_, T>, TrySendError<()>> {
        match self.shared.sema_send.try_acquire() {
            Ok(permit) => Ok(Permit {
                permit: Some(permit),
                sender: self,
            }),
            Err(TryAcquireError::Closed) => Err(TrySendError::Disconnected(())),
            Err(TryAcquireError::NoPermits) => Err(TrySendError::Full(())),
        }
    }
}

/// A reservation that allows sending one item into a channel.
///
/// Returned by [`Sender::reserve()`].
#[must_use = "channel permits do nothing unless `Permit::send()` is called"]
#[derive(Debug)]
pub struct Permit<'a, T> {
    permit: Option<semaphore::Permit<'a>>,
    sender: &'a Sender<T>,
}

impl<'a, T> Permit<'a, T> {
    /// Sends an item, consuming the [`Permit`].
    pub fn send(mut self, t: T) {
        if self.sender.shared.is_bounded() {
            // In a bounded channel, the permit is deleted here, and later added back when a
            // receiver successfully receives a message.
            // In an unbounded channel, dropping the `Permit` will return it to the semaphore
            // immediately.
            self.permit.take().unwrap().forget();
        }

        self.sender.shared.lock().push_back(t);
        self.sender.shared.sema_recv.add_permits(1);
    }
}

impl<'a, T> Drop for Permit<'a, T> {
    fn drop(&mut self) {
        // Return the semaphore permit.
        let p = self.permit.take();
        let was_returned = p.is_some();
        drop(p);

        if was_returned {
            // If this was the last outstanding permit, and the channel has been disconnected,
            // we need to wake up any waiting receivers.
            let shared = &self.sender.shared;
            if shared.maybe_signal_eof() {
                hit!(mpmc_eof_on_permit_drop);
            }
        }
    }
}

/// The receiving half of a channel.
///
/// Returned by [`bounded()`] and [`unbounded()`].
#[derive(Debug)]
pub struct Receiver<T> {
    shared: Arc<Shared<T>>,
}
impl<T> Clone for Receiver<T> {
    fn clone(&self) -> Self {
        let shared = self.shared.clone();
        shared.receiver_count.fetch_add(1, Ordering::Acquire);
        Self { shared }
    }
}
impl<T> Drop for Receiver<T> {
    fn drop(&mut self) {
        if self.shared.receiver_count.fetch_sub(1, Ordering::Release) == 1 {
            // Last `Receiver` has been dropped, close the semaphore to notify all waiting senders.
            self.shared.sema_send.close();
        }
    }
}

impl<T> Receiver<T> {
    /// Asynchronously receives the next message.
    ///
    /// Returns [`RecvError`] when the channel has been *disconnected* and there are
    /// no more messages in the channel buffer.
    ///
    /// When an item is sent into the channel, and there is a waiting receive future, the item will
    /// be "claimed" by the first receiver in the waitlist, but will stay in the queue.
    /// This claim will be released if the receive future is dropped without being completed.
    /// Claimed items will not count towards [`Receiver::len()`], but do count towards the channel
    /// capacity.
    ///
    /// # Cancellation Safety
    ///
    /// As stated in the [module documentation][self], the returned future is *cancellation-safe*,
    /// but not *join-safe*.
    pub async fn recv(&self) -> Result<T, RecvError> {
        let permit = self
            .shared
            .sema_recv
            .acquire()
            .await
            .map_err(|_| RecvError)?;

        Ok(self.recv_impl(permit))
    }

    /// Receives an item from the channel, blocking the calling thread until the operation
    /// completes.
    pub fn recv_blocking(&self) -> Result<T, RecvError> {
        block_on(self.recv())
    }

    /// Tries to receive an item from the channel without blocking.
    ///
    /// This will succeed if there is at least one unclaimed item in the channel buffer.
    /// If all items are claimed by waiting receivers, or the channel buffer is empty, this will
    /// fail with a [`TryRecvError::Empty`].
    pub fn try_recv(&self) -> Result<T, TryRecvError> {
        let permit = self.shared.sema_recv.try_acquire().map_err(|e| match e {
            TryAcquireError::Closed => TryRecvError::Disconnected,
            TryAcquireError::NoPermits => TryRecvError::Empty,
        })?;

        Ok(self.recv_impl(permit))
    }

    fn recv_impl(&self, permit: semaphore::Permit<'_>) -> T {
        // The permit has to come from the receiver semaphore.
        debug_assert_eq!(
            (&raw const *permit.semaphore()).addr(),
            (&raw const self.shared.sema_recv).addr()
        );

        permit.forget();

        let mut lock = self.shared.lock();
        let item = lock
            .pop_front()
            .expect("have recv permit, but queue is empty");
        drop(lock);

        if self.shared.is_bounded() {
            // Add a permit to the sender semaphore so that another
            // item can be sent. This will wake up a sender if one is waiting.
            self.shared.sema_send.add_permits(1);
        }
        if self.shared.maybe_signal_eof() {
            hit!(mpmc_eof_on_recv);
        }
        item
    }

    /// Returns a blocking iterator over the channel contents.
    ///
    /// When the channel is empty, but at least one [`Sender`] is still connected to it,
    /// [`IterBlocking::next()`] will *block* the calling thread until another item is available.
    ///
    /// When the channel is disconnected and contains no more messages, the iterator will end.
    pub fn iter_blocking(&self) -> IterBlocking<'_, T> {
        IterBlocking { receiver: self }
    }

    /// Returns a non-blocking iterator over the items currently in the channel.
    ///
    /// The iterator will end when all unclaimed items from the channel buffer have been yielded
    /// (even if there are still [`Sender`]s connected to it).
    pub fn try_iter(&self) -> TryIter<'_, T> {
        TryIter { receiver: self }
    }
}

macro_rules! shared {
    ( $( $item:item )* ) => {
        impl<T> Sender<T> {
            $(
                $item
            )*
        }
        impl<T> Receiver<T> {
            $(
                $item
            )*
        }
    };
}

shared! {
    /// Disconnects the channel, preventing any more messages from being sent into it.
    ///
    /// Returns `true` when this call disconnected the channel, and `false` if it was already
    /// disconnected.
    ///
    /// Any subsequent calls to [`Sender::send()`] or [`Sender::reserve()`] will fail with a
    /// [`SendError`].
    /// However, any preexisting [`Permit`]s will still be able to submit an item.
    ///
    /// If there are any remaining items in the channel buffer, [`Receiver`]s will still receive
    /// them.
    /// Once the channel is empty and all [`Permit`]s are dropped, [`Receiver::recv()`]
    /// will fail with a [`RecvError`], signaling the end of the stream.
    #[doc(alias = "close")]
    pub fn disconnect(&self) -> bool {
        let disconnected = self.shared.sema_send.close();
        if disconnected && self.shared.maybe_signal_eof() {
            hit!(mpmc_eof_on_disconnect);
        }
        disconnected
    }

    /// Returns whether this channel is disconnected.
    ///
    /// A channel becomes *disconnected* when all [`Sender`]s or [`Receiver`]s of the channel
    /// are dropped, or when [`Sender::disconnect()`] or [`Receiver::disconnect()`] is called
    /// explicitly.
    ///
    /// A disconnected channel does not allow any more messages to be sent into it.
    /// Calls to [`Sender::send()`] and [`Sender::reserve()`] will fail with an error
    /// if the channel is disconnected.
    ///
    /// Existing [`Permit`]s can still be used to send a message into the channel.
    ///
    /// Once the channel buffer is empty, and there are no more outstanding [`Permit`]s,
    /// [`Receiver::recv()`] will also fail with an error, indicating the end of the channel.
    #[doc(alias = "is_closed")]
    pub fn is_disconnected(&self) -> bool {
        self.shared.is_disconnected()
    }

    /// Returns the number of unclaimed items currently in the channel.
    ///
    /// If a receive future is cancelled, any item claims will be released, freeing up the item
    /// for other receivers or future calls to [`Receiver::recv()`].
    /// This will also increment the value returned by this method, even without any [`Sender`]
    /// submitting a new item.
    ///
    /// The value returned by this method is, effectively, the number of times
    /// [`Receiver::try_recv()`] will successfully yield an item, provided that no
    /// other [`Receiver`] handles intervene.
    pub fn len(&self) -> usize {
        self.shared.sema_recv.num_permits()
    }

    /// Returns whether the channel is currently empty (contains no unclaimed items).
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }
}

/// Iterator returned by [`Receiver::iter_blocking()`].
#[derive(Debug)]
pub struct IterBlocking<'a, T> {
    receiver: &'a Receiver<T>,
}

impl<'a, T> Iterator for IterBlocking<'a, T> {
    type Item = T;

    fn next(&mut self) -> Option<Self::Item> {
        self.receiver.recv_blocking().ok()
    }
}

/// Iterator returned by [`Receiver::try_iter()`].
#[derive(Debug)]
pub struct TryIter<'a, T> {
    receiver: &'a Receiver<T>,
}

impl<'a, T> Iterator for TryIter<'a, T> {
    type Item = T;

    fn next(&mut self) -> Option<Self::Item> {
        self.receiver.try_recv().ok()
    }
}

/// Returned by [`Sender::send()`] to indicate that the channel is disconnected.
///
/// Channels are disconnected when all senders or all receivers are dropped.
///
/// When the channel is in this state, no more messages can be sent to it.
#[derive(Clone, Copy, PartialEq, Eq)]
pub struct SendError<T>(pub T);

impl<T> fmt::Debug for SendError<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_tuple("SendError").finish_non_exhaustive()
    }
}

impl<T> fmt::Display for SendError<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("channel is disconnected")
    }
}

impl<T> Error for SendError<T> {}

/// Error that can be returned by [`Sender::try_send()`].
#[derive(Clone, Copy, PartialEq, Eq)]
pub enum TrySendError<T> {
    /// The channel is filled to its capacity.
    Full(T),
    /// The channel has been disconnected (for example, because all [`Receiver`]s have been
    /// dropped).
    Disconnected(T),
}

impl<T> fmt::Debug for TrySendError<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            TrySendError::Full(..) => f.debug_tuple("TrySendError::Full").finish_non_exhaustive(),
            TrySendError::Disconnected(..) => f
                .debug_tuple("TrySendError::Disconnected")
                .finish_non_exhaustive(),
        }
    }
}

impl<T> fmt::Display for TrySendError<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            TrySendError::Full(_) => f.write_str("channel is full"),
            TrySendError::Disconnected(_) => f.write_str("channel is disconnected"),
        }
    }
}

impl<T> Error for TrySendError<T> {}

impl<T> From<SendError<T>> for TrySendError<T> {
    #[inline]
    fn from(value: SendError<T>) -> Self {
        Self::Disconnected(value.0)
    }
}

/// Returned by [`Receiver::recv()`] to indicate that a channel is disconnected.
///
/// Channels are disconnected when all senders or receivers are dropped.
/// After all remaining items are received, reception will fail with this error to indicate that
/// no more items will arrive.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RecvError;

impl fmt::Display for RecvError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("channel is disconnected")
    }
}

impl Error for RecvError {}

/// An error that can be returned by [`Receiver::try_recv()`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TryRecvError {
    /// The channel contains no items.
    Empty,
    /// The channel contains no items and has been disconnected (for example,
    /// because all [`Sender`]s have been dropped).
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

impl Error for TryRecvError {}

impl From<RecvError> for TryRecvError {
    #[inline]
    fn from(RecvError: RecvError) -> Self {
        Self::Disconnected
    }
}
