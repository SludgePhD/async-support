use core::fmt;
use std::task::Waker;

use crate::libstd;

#[cfg(not(feature = "std"))]
compile_error!(
    "`async-support` does not currently support `#![no_std]` usage; \
    the 'std' Cargo feature exists only for forward-compatibility"
);

#[cfg(test)]
pub(crate) fn on_drop(f: impl FnOnce()) -> impl Drop {
    struct Dropper<F: FnOnce()>(Option<F>);
    impl<F: FnOnce()> Drop for Dropper<F> {
        fn drop(&mut self) {
            (self.0.take().unwrap())();
        }
    }
    Dropper(Some(f))
}

#[derive(Default)]
pub(crate) struct AtomicWaker {
    waker: libstd::Mutex<Option<Waker>>,
}

impl AtomicWaker {
    pub(crate) fn new(waker: Waker) -> Self {
        Self {
            waker: libstd::Mutex::new(Some(waker)),
        }
    }

    pub(crate) fn set(&self, waker: &Waker) {
        let mut w = self.waker.lock().unwrap();
        match &mut *w {
            Some(w) => w.clone_from(waker),
            None => *w = Some(waker.clone()),
        }
    }

    /// Removes and wakes the contained [`Waker`], if any.
    pub(crate) fn wake(&self) {
        if let Some(waker) = self.waker.lock().unwrap().take() {
            waker.wake();
        }
    }
}

impl fmt::Debug for AtomicWaker {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("AtomicWaker").finish_non_exhaustive()
    }
}
