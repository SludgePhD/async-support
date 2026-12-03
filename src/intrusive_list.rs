#![allow(unsafe_code)] // here be dragons (but hopefully, not in many other places)

use core::{
    cell::UnsafeCell,
    fmt,
    marker::{PhantomData, PhantomPinned},
    pin::Pin,
    ptr::{self, NonNull},
    sync::atomic::Ordering,
};

use crate::libstd::{self, MutexGuard, atomic::AtomicPtr, cell::Cell};

/// An intrusive linked list.
///
/// Each [`IntrusiveList`] manages a list of entries declared with the [`list_entry!`] macro,
/// each holding an instance of `T` as the payload data (typically a waker).
///
/// The shared data `T` can be accessed by the owner of the list entry, and by external code
/// holding the list mutex.
///
/// A list entry can be declared as a local variable via [`list_entry!`].
/// The macro enforces soundness, so that the entry will be removed from the list when dropped.
#[derive(Debug)]
pub(crate) struct IntrusiveList<T> {
    /// Lazily initialized pointer to a heap allocation, to allow `const` construction.
    /// Has to be a heap allocation to ensure pointer stability.
    ptr: AtomicPtr<ListMutex<T>>,

    // `AtomicPtr` is both `Send` and `Sync` (for some reason), so disable that, we use a custom impl.
    _not_send_sync: PhantomData<*mut T>,
}

// `&IntrusiveList` allows access to `&S`.
unsafe impl<T: Sync> Send for IntrusiveList<T> {}
unsafe impl<T: Sync + Send> Sync for IntrusiveList<T> {}

unsafe impl<T: Sync> Send for RawList<T> {}
unsafe impl<T: Sync + Send> Sync for RawList<T> {}

// We apply the same rules to `Node` and `Entry` to make sure futures containing them are `Send`
// and `Sync` when appropriate.
unsafe impl<T: Sync> Sync for RawNode<T> {}
unsafe impl<T: Sync + Send> Send for RawNode<T> {}

unsafe impl<T: Sync> Sync for Entry<'_, '_, T> {}
unsafe impl<T: Sync + Send> Send for Entry<'_, '_, T> {}

type_is!(IntrusiveList<()>, Send + Sync);
type_is!(IntrusiveList<Cell<u8>>, !Send + !Sync);

/// Allocated on the heap; all nodes in the list have a pointer to this struct so that they can
/// remove themselves when they are dropped.
#[derive(Debug)]
struct ListMutex<T> {
    inner: libstd::Mutex<RawList<T>>,
}

impl<T> ListMutex<T> {
    fn new() -> Self {
        Self {
            inner: libstd::Mutex::new(RawList {
                head: None,
                tail: None,
                len: 0,
            }),
        }
    }

    fn lock(&self) -> LockedList<'_, T> {
        let guard = match self.inner.lock() {
            Ok(g) => g,
            Err(p) => p.into_inner(),
        };
        LockedList {
            mutex: self,
            list: guard,
        }
    }
}

pub(crate) struct LockedList<'a, T> {
    mutex: &'a ListMutex<T>,
    list: MutexGuard<'a, RawList<T>>,
}

impl<'l, T> LockedList<'l, T> {
    pub(crate) fn push_back<'e>(&mut self, entry: Entry<'e, 'l, T>, data: T) -> &'e T {
        // Soundness of this method relies on a few things:
        // - `Entry` borrows the `IntrusiveList` it is in via lifetime `'l`, and removes itself
        //   on `Drop` if it hasn't been removed already.
        //   While the list mutex is held, no entries can be removed, so references
        //   into the entry data remain valid.
        // - `list_entry!` guarantees that `Entry`'s destructor will be run before the `Node`
        //   storage is invalidated.
        // Since `Entry`'s destructor *requires* the `IntrusiveList` to still exist, its destructor
        // is guaranteed to run before the list itself is deallocated.

        // Safety: `Entry` allows write access to the `Node` data
        unsafe {
            entry.node.raw.data.get().write(Some(data));
        }

        let mutex_ptr = (&raw const *self.mutex).cast_mut();
        entry.node.raw.list.store(mutex_ptr, Ordering::Release);

        let prev = self.list.tail;

        entry.node.raw.prev.set(prev);
        entry.node.raw.next.set(None);
        match self.list.tail.replace(entry.node_ptr()) {
            Some(pred) => unsafe {
                // Safety: if `tail` is non-NULL, it points to a valid node.
                pred.as_ref().next.set(Some(entry.node_ptr()));
            },
            None => {
                self.list.head = Some(entry.node_ptr());
            }
        }

        self.list.len += 1;
        self.list.check_invariants();

        // Safety: the data is now stored in the `Entry`, so we can borrow it for `'e'.
        unsafe {
            (*entry.node.into_ref().get_ref().raw.data.get())
                .as_ref()
                .unwrap()
        }
    }

    /// Returns a reference to the first list element.
    pub(crate) fn front(&self) -> Option<&T> {
        let node = self.list.head?;

        // Safety: the entry is in the list, and we have mutable access to the list.
        // The lifetime of the returned reference is tied to `&mut self`, so the list remains
        // borrowed mutably as long as the reference is in use.
        let shared = unsafe { &*node.as_ref().data.get() };

        // If a node is still in the list, it must always have a value.
        Some(shared.as_ref().unwrap())
    }

    /// Removes the first entry in the list, and invokes `f` with its data.
    ///
    /// Note that `f` is invoked while the list is locked. It must not run code that could try to
    /// lock the same list again (for example by waking a task that drops a future containing an
    /// entry of this list), as that would deadlock.
    ///
    /// Returns [`Some`] if an entry was popped, [`None`] if the list was empty.
    pub(crate) fn with_pop_front<R>(&mut self, f: impl FnOnce(&T) -> R) -> Option<R> {
        let node = self.list.head?;

        // Safety: `node` is in the list; `RemovedEntry` will set the nodes `list` field to NULL
        // when dropped, and we guarantee that it will be dropped.
        unsafe {
            let re = self.list.unlink_node(node);

            // Unwind-Safety: if `f` unwinds, the `RemovedEntry` destructor will restore safety
            // before returning (by setting the node's `list` field to NULL).
            Some(f(re.data()))
        }
    }

    /// Removes all entries from the list and invokes `f` with them.
    pub(crate) fn for_each(&mut self, mut f: impl FnMut(&T)) {
        while self.with_pop_front(&mut f).is_some() {}
    }
}

struct RawList<T> {
    head: Option<NonNull<RawNode<T>>>,
    tail: Option<NonNull<RawNode<T>>>,
    len: usize,
}

impl<T> fmt::Debug for RawList<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("List")
            .field("len", &self.len)
            .finish_non_exhaustive()
    }
}

impl<T> RawList<T> {
    /// Unlinks a specific element from the list.
    ///
    /// This will update all list pointers to remove the node, but will not modify the atomic
    /// `list` pointer stored in the [`Node`], meaning that the [`Node`] will not be deallocated
    /// while the list mutex is held.
    /// Instead, this method returns a [`RemovedEntry`] that can be used to access the entry data,
    /// and will clear the node's `list` pointer on drop, allowing deallocation.
    ///
    /// # Safety
    ///
    /// The [`Node`] must be an element of `self`.
    unsafe fn unlink_node<'a>(&'a mut self, node_ptr: NonNull<RawNode<T>>) -> RemovedEntry<'a, T> {
        let node = unsafe { node_ptr.as_ref() };

        debug_assert!(
            !node.list.load(Ordering::Acquire).is_null(),
            "node is not linked",
        );

        let next = node.next.take();
        let prev = node.prev.take();

        unsafe {
            match prev {
                Some(prev) => {
                    prev.as_ref().next.set(next);
                }
                None => {
                    debug_assert_eq!(self.head, Some(node_ptr));
                    self.head = next;
                }
            }
            match next {
                Some(next) => next.as_ref().prev.set(prev),
                None => {
                    debug_assert_eq!(self.tail, Some(node_ptr));
                    self.tail = prev;
                }
            }
        }

        self.len -= 1;

        self.check_invariants();

        RemovedEntry { _list: self, node }
    }

    #[cfg(test)]
    fn len(&self) -> usize {
        self.len
    }

    /// Checks internal invariants, panicking when the list links were mismananged.
    fn check_invariants(&self) {
        // This is O(n), so only run this when testing.
        if !cfg!(test) {
            return;
        }

        let mut head = self.head;
        let mut tail = self.tail;
        match (head, tail) {
            (None, None) => {}
            (Some(h), Some(t)) => {
                // First node should not have predecessor, last node no successor.
                unsafe {
                    assert_eq!(h.as_ref().prev.get(), None);
                    assert_eq!(t.as_ref().next.get(), None);
                }

                let mut count = 0;
                while let Some(n) = head {
                    count += 1;
                    unsafe {
                        head = n.as_ref().next.get();
                    }
                }

                assert_eq!(count, self.len);

                while let Some(n) = tail {
                    count -= 1;
                    unsafe {
                        tail = n.as_ref().prev.get();
                    }
                }
                assert_eq!(count, 0, "head and tail chains should have the same length");
            }
            _ => unreachable!(),
        }
    }
}

impl<T> IntrusiveList<T> {
    maybe_const! {
        /// Creates a new, empty list.
        pub(crate) [const] fn new() -> Self {
            Self {
                ptr: AtomicPtr::new(ptr::null_mut()),
                _not_send_sync: PhantomData,
            }
        }
    }

    fn mutex(&self) -> &ListMutex<T> {
        let ptr = self.ptr.load(Ordering::Acquire);
        if ptr.is_null() {
            self.allocate_mutex()
        } else {
            // Safety: if the pointer is non-NULL, it was initialized to a `*mut ListMutex<T>` by
            // a call to `allocate_mutex`. The mutex will live until `self` is dropped.
            unsafe { &*ptr }
        }
    }

    #[cold]
    fn allocate_mutex(&self) -> &ListMutex<T> {
        // Lazily initialize the list pointer with a pointer to a heap allocation.
        let b = Box::into_raw(Box::new(ListMutex::new()));

        match self
            .ptr
            .compare_exchange(ptr::null_mut(), b, Ordering::AcqRel, Ordering::Acquire)
        {
            Ok(_) => {
                // We've successfully set it to `b`.

                // Safety: the `ListMutex` is stored in `self`, and will be deallocated when `self`
                // is dropped, so its lifetime is tied to `self`.
                unsafe { &*b }
            }
            Err(_) => {
                // Another thread initialized the pointer first, deallocate ours.
                // Safety: we just `into_raw`'d this very pointer
                unsafe {
                    drop(Box::from_raw(b));
                }

                // Load the initialized pointer. This does not risk a race condition, because
                // the pointer is only ever initialized from NULL to a single non-NULL value
                // (ie. it cannot change under our feet a second time).
                let ptr = self.ptr.load(Ordering::Acquire);
                debug_assert!(!ptr.is_null());

                // Safety: same reasoning as above, this is just a pointer put in place by another
                // thread.
                unsafe { &*ptr }
            }
        }
    }

    pub(crate) fn lock(&self) -> LockedList<'_, T> {
        self.mutex().lock()
    }

    /// Initializes a list entry and appends it to the list.
    ///
    /// Note that the entry will remove itself when dropped, so its lifetime typically has
    /// to be as long as that of the containing future.
    pub(crate) fn push_back<'e, 'l>(&'l self, entry: Entry<'e, 'l, T>, data: T) -> &'e T {
        // Soundness of this method relies on a few things:
        // - `Entry` borrows the `IntrusiveList` it is in via lifetime `'l`, and removes itself
        //   on `Drop` if it hasn't been removed already.
        //   While the list mutex is held, no entries can be removed, so references
        //   into the entry data remain valid.
        // - `list_entry!` guarantees that `Entry`'s destructor will be run before the `Node`
        //   storage is invalidated.
        // Since `Entry`'s destructor *requires* the `IntrusiveList` to still exist, its destructor is
        // guaranteed to run before the list itself is deallocated.

        self.lock().push_back(entry, data)
    }

    #[cfg(test)]
    fn pop_front(&self) -> Option<T>
    where
        T: Clone,
    {
        let mut l = self.lock();
        l.with_pop_front(|s| s.clone())
    }

    #[cfg(test)]
    fn len(&self) -> usize {
        self.lock().list.len()
    }

    /// Removes all entries from the list and invokes `f` with them.
    ///
    /// Note that `f` is invoked while the list is locked. It must not run code that could try to
    /// lock the list again (see [`LockedList::with_pop_front()`]).
    pub(crate) fn for_each(&self, f: impl FnMut(&T)) {
        // FIXME: don't allocate a list here
        // (doing this runs into some loom bugs that cause test failures,
        // likely https://github.com/tokio-rs/loom/issues/424)
        let mut list = self.lock();
        list.for_each(f);
    }
}

impl<T> Drop for IntrusiveList<T> {
    fn drop(&mut self) {
        let ptr = self.ptr.load(Ordering::Acquire);
        if !ptr.is_null() {
            // All `Entry`s contain a reference to the containing `IntrusiveList` and remove themselves
            // on `Drop` (if they haven't already been removed by `pop_*`), so the `IntrusiveList` should
            // always be empty when dropped.
            debug_assert!(
                self.lock().list.head.is_none(),
                "`IntrusiveList` contains entries on drop"
            );

            // Now we just have to deallocate the box holding the `ListMutex`.
            unsafe {
                drop(Box::from_raw(ptr));
            }
        }
    }
}

#[derive(Debug)]
struct RawNode<T> {
    _pinned: PhantomPinned,

    /// A pointer to the [`ListMutex`], or NULL if the node is not linked into a list.
    ///
    /// This field can be read (atomically) without holding the list mutex, but should
    /// only be modified while the mutex is held.
    list: AtomicPtr<ListMutex<T>>,

    next: Cell<Option<NonNull<RawNode<T>>>>,
    prev: Cell<Option<NonNull<RawNode<T>>>>,

    // Both value fields start out as `None` and are set to `Some` when the entry is appended to
    // the list. The `owned` field can be set back to `None` when the entry is dequeued.
    data: UnsafeCell<Option<T>>,
}

#[derive(Debug)]
pub(crate) struct Node<'l, T> {
    raw: RawNode<T>,
    _p: PhantomData<&'l ListMutex<T>>,
}

impl<T> RawNode<T> {
    fn list(&self) -> Option<&ListMutex<T>> {
        let ptr = self.list.load(Ordering::Acquire);

        // Safety: `ptr` is either NULL or points to the list the node is in.
        // The list lives longer than any of its entries (ensured by signature of `push_back`),
        // so the signature of this method is correct.
        unsafe { ptr.as_ref() }
    }

    fn destruct(&self) -> Option<()> {
        let mutex = self.list()?;

        let mut lock = mutex.lock();

        // The mutex acquisition can race with an ongoing removal of this node.
        // Check the list pointer again after acquiring the mutex to guard against that.
        self.list()?;

        // If we get here, we have to remove ourselves to ensure soundness.

        // Safety: `unlink_node` requires this node to be in the list, which we just checked.
        unsafe {
            lock.list.unlink_node(self.into());
        }

        Some(())
    }
}

// This is a load-bearing `Drop` implementation. It has to be on `Node`, not `RawNode`, so that
// the compiler sees the potential access of lifetime `'l`, and forces the `IntrusiveList` to
// strictly outlive all `Node`s that borrow from it.
// Otherwise, since we didn't actually *use* `Node<'l, T>` after the `IntrusiveList` is dropped,
// rustc would accept `Node`s that outlive their list, which would be unsound.
impl<'l, T> Drop for Node<'l, T> {
    fn drop(&mut self) {
        self.raw.destruct();
    }
}

impl<T> Node<'_, T> {
    pub(crate) fn empty() -> Self {
        Self {
            raw: RawNode {
                _pinned: PhantomPinned,
                list: AtomicPtr::new(ptr::null_mut()),
                next: Cell::new(None),
                prev: Cell::new(None),
                data: UnsafeCell::new(None),
            },
            _p: PhantomData,
        }
    }
}

/// An uninitialized [`IntrusiveList`] entry.
///
/// Created by the [`list_entry!`] macro.
///
/// This type is effectively a pinned reference to the underlying entry data, like [`Pin`].
/// It acts as a one-time-use initialization token for the entry and is consumed by
/// [`IntrusiveList::push_back()`].
/// Unlike [`Pin`], [`Entry`] does not permit reborrows, copies, or coercion to immutable
/// references. This is needed to ensure that [`Entry`] really represents *ownership* of the node,
/// not just a temporary or shared reference that might alias.
#[derive(Debug)]
pub(crate) struct Entry<'e, 'l, T> {
    // `Pin` is required not because of any of its usual guarantees (the `Entry` type could
    // guarantee them itself), but because it is treated as "magic" and turns off the `&mut`
    // aliasing check.
    node: Pin<&'e mut Node<'l, T>>,
}

impl<'e, 'l, T> Entry<'e, 'l, T> {
    /// # Safety
    ///
    /// The pinned reference must be the only reference to the [`Node`], and no further references
    /// to the node must be created.
    ///
    /// The [`list_entry!`] macro can be used to enforce this.
    pub(crate) unsafe fn new(node: Pin<&'e mut Node<'l, T>>) -> Self {
        Self { node }
    }

    /// Returns a pointer to the internal linked-list [`RawNode`] structure.
    fn node_ptr(&self) -> NonNull<RawNode<T>> {
        (&self.node.raw).into()
    }
}

/// Handle to an initialized node that has been unlinked from its list.
///
/// A node in this state still has a non-NULL `list` field, and so can only be accessed while
/// holding that list's lock.
/// For soundness, the `list` field has to be cleared before the lock is released (otherwise the
/// entry would try to remove itself from a list that no longer contains it).
/// This is done by [`RemovedEntry`]'s [`Drop`] implementation, so this type must not be leaked, and
/// must not be part of this module's public API (or callers could leak it).
struct RemovedEntry<'e, T> {
    // Not used for anything, except as a proof that we currently hold the list mutex.
    // Of course, whoever constructs the `RemovedEntry` has to ensure that `node` comes from *this*
    // list, not from some unrelated list.
    _list: &'e mut RawList<T>,
    node: &'e RawNode<T>,
}

impl<'e, T> RemovedEntry<'e, T> {
    fn data(&self) -> &T {
        // Safety: we hold the list mutex, and the node's `list` field is set to that list,
        // preventing deallocation.
        unsafe { (&*self.node.data.get()).as_ref().unwrap() }
    }
}

impl<'e, T> Drop for RemovedEntry<'e, T> {
    fn drop(&mut self) {
        // Tell the node that it is no longer in the list.
        self.node.list.store(ptr::null_mut(), Ordering::Release);
    }
}

/// Allocates a local variable for an [`IntrusiveList`] entry.
///
/// This will declare `$name` as a local variable of type [`Entry<…>`].
///
/// Because the allocated entry will remove itself from the list when dropped, this macro
/// should be used in the outer scope of an `async fn` that wishes to register a waker, outside of
/// any `poll_fn` call or loop.
macro_rules! list_entry {
    ($name:ident) => {
        let $name = ::core::pin::pin!($crate::intrusive_list::Node::empty());

        // Safety: this immediately shadows the only reference to the `Node`.
        #[allow(unsafe_code)]
        let $name = unsafe { $crate::intrusive_list::Entry::new($name) };
    };
}

#[cfg(test)]
mod tests;
