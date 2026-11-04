//! Wrapper for types from [`std`] (or from "upstream", more generally).
//!
//! The module contents will be replaced with Loom's mock types when `cfg(loom)` is enabled.

#![allow(unused_imports)]

use std::time::{Duration, Instant};

#[cfg(loom)]
pub use ::loom::{sync::*, thread_local};

#[cfg(not(loom))]
pub use std::{sync::*, thread_local};

pub mod cell {
    #[cfg(loom)]
    pub use {
        core::cell::RefCell,
        loom::cell::{Cell, UnsafeCell},
    };

    #[cfg(not(loom))]
    pub use core::cell::*;
}

pub mod thread {
    #[cfg(loom)]
    pub use loom::thread::*;

    #[cfg(not(loom))]
    pub use std::thread::*;

    // loom lacks a wrapper for `thread::sleep`.
    #[cfg(loom)]
    pub use std::thread::sleep;
}

pub trait CondvarExt {
    #[expect(dead_code)]
    fn wait_while_<'a, T, F>(
        &self,
        guard: MutexGuard<'a, T>,
        condition: F,
    ) -> LockResult<MutexGuard<'a, T>>
    where
        F: FnMut(&mut T) -> bool;

    fn wait_timeout_while_<'a, T, F>(
        &self,
        guard: MutexGuard<'a, T>,
        dur: Duration,
        condition: F,
    ) -> LockResult<(MutexGuard<'a, T>, WaitTimeoutResultEx)>
    where
        F: FnMut(&mut T) -> bool;
}

impl CondvarExt for Condvar {
    #[track_caller]
    fn wait_while_<'a, T, F>(
        &self,
        mut guard: MutexGuard<'a, T>,
        mut condition: F,
    ) -> LockResult<MutexGuard<'a, T>>
    where
        F: FnMut(&mut T) -> bool,
    {
        while condition(&mut *guard) {
            guard = self.wait(guard)?;
        }
        Ok(guard)
    }

    #[track_caller]
    fn wait_timeout_while_<'a, T, F>(
        &self,
        mut guard: MutexGuard<'a, T>,
        dur: Duration,
        mut condition: F,
    ) -> LockResult<(MutexGuard<'a, T>, WaitTimeoutResultEx)>
    where
        F: FnMut(&mut T) -> bool,
    {
        let start = Instant::now();
        loop {
            if !condition(&mut *guard) {
                return Ok((guard, WaitTimeoutResultEx(false)));
            }
            let timeout = match dur.checked_sub(start.elapsed()) {
                Some(timeout) => timeout,
                None => return Ok((guard, WaitTimeoutResultEx(true))),
            };

            if cfg!(loom) {
                // loom doesn't implement timing out, and its `wait_timeout` is missing
                // `#[track_caller]`, so use a non-timeout method
                guard = self.wait(guard).map_err(|err| {
                    let guard = err.into_inner();
                    std::sync::PoisonError::new((guard, WaitTimeoutResultEx(false)))
                })?;
            } else {
                guard = self
                    .wait_timeout(guard, timeout)
                    .map_err(|err| {
                        let (guard, res) = err.into_inner();
                        std::sync::PoisonError::new((guard, WaitTimeoutResultEx(res.timed_out())))
                    })?
                    .0;
            }
        }
    }
}

pub struct WaitTimeoutResultEx(bool);
impl WaitTimeoutResultEx {
    pub fn timed_out(&self) -> bool {
        self.0
    }
}
