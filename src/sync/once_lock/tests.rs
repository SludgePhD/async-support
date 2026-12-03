use std::{panic::catch_unwind, task::Poll};

use crate::{
    libstd::*,
    mc,
    sync::OnceLock,
    task::yield_now,
    test::{InlineWaker, PollExt, task},
};

#[test]
fn smoke() {
    mc::run(|| {
        let mut lock = OnceLock::new();

        let mut wait = task(lock.wait());
        assert!(wait.poll().is_pending());

        assert_eq!(lock.get(), None);

        task(lock.set(1)).poll().unwrap_ready().unwrap();
        assert!(wait.was_woken());
        assert_eq!(wait.poll().unwrap_ready(), &1);
        drop(wait);

        assert_eq!(lock.get(), Some(&1));
        assert_eq!(lock.take(), Some(1));
        assert_eq!(lock.get(), None);
        assert_eq!(lock.take(), None);

        task(lock.set(2)).poll().unwrap_ready().unwrap();

        assert_eq!(lock.get(), Some(&2));
        assert_eq!(lock.take(), Some(2));
    });
}

#[test]
fn from_t() {
    mc::run(|| {
        let mut lock = OnceLock::from(123);

        assert_eq!(lock.get(), Some(&123));
        assert_eq!(lock.take(), Some(123));
        assert_eq!(lock.get(), None);

        task(lock.set(456)).poll().unwrap_ready().unwrap();

        assert_eq!(lock.get(), Some(&456));
    })
}

#[test]
fn race_set() {
    mc::run(|| {
        let lock = Arc::new(OnceLock::new());

        let h = {
            let lock = lock.clone();
            thread::spawn(move || match task(lock.set(1)).block() {
                Ok(()) => {
                    assert_eq!(lock.get(), Some(&1));
                }
                Err(i) => {
                    assert_eq!(i, 1);
                    assert_eq!(lock.get(), Some(&2));
                }
            })
        };

        match task(lock.set(2)).block() {
            Ok(()) => {
                assert_eq!(lock.get(), Some(&2));
            }
            Err(i) => {
                assert_eq!(i, 2);
                assert_eq!(lock.get(), Some(&1));
            }
        }

        h.join().unwrap();
    });
}

#[test]
fn race_wait_vs_set() {
    mc::run(|| {
        let lock = Arc::new(OnceLock::<i32>::new());

        let mut wait = task(lock.wait());
        assert_eq!(wait.poll(), Poll::Pending);

        let h = {
            let lock = lock.clone();
            thread::spawn(move || task(lock.wait()).block().clone())
        };

        task(lock.set(123)).block().unwrap();

        assert_eq!(h.join().unwrap(), 123);
        assert!(wait.was_woken());
        assert_eq!(wait.poll(), Poll::Ready(&123));
    });
}

#[test]
fn race_get_or_init_vs_wait() {
    mc::run(|| {
        let lock = Arc::new(OnceLock::<i32>::new());

        let wait = task(lock.wait());

        let h = {
            let lock = lock.clone();
            thread::spawn(move || {
                let mut ran = false;
                task(lock.get_or_init(async || {
                    ran = true;
                    123
                }))
                .block();
                assert!(ran);
            })
        };

        assert_eq!(wait.block(), &123);
        h.join().unwrap();
    });
}

#[test]
fn race_get_or_init() {
    mc::builder().preemption_bound(3).run(|| {
        let lock = Arc::new(OnceLock::new());
        let mutex = Arc::new(crate::sync::Mutex::new(0));

        let h = {
            let lock = lock.clone();
            let mutex = mutex.clone();
            thread::spawn(move || {
                let val = task(lock.get_or_init(async || {
                    let mut guard = mutex.lock().await;
                    *guard += 1;
                    *guard
                }))
                .block();

                assert_eq!(*val, 1);
            })
        };

        let h2 = {
            // A second thread locks the mutex, to test that a `Pending` future in the `get_or_init`
            // closure works right.
            let mutex = mutex.clone();
            thread::spawn(move || {
                let guard = task(mutex.lock()).block();
                assert!(*guard == 0 || *guard == 1);
            })
        };

        let val = task(lock.get_or_init(async || {
            let mut guard = mutex.lock().await;
            *guard += 1;
            *guard
        }))
        .block();

        assert_eq!(*val, 1);

        h.join().unwrap();
        h2.join().unwrap();
    });
}

/// Tests that cancellation of `get_or_init` leaves the `OnceLock` uninitialized.
#[test]
fn cancellation() {
    mc::run(|| {
        let lock = Arc::new(OnceLock::new());

        let h = {
            let lock = lock.clone();
            thread::spawn(move || {
                let mut t = task(lock.get_or_init(async || {
                    yield_now().await;
                    123
                }));
                assert!(t.poll().is_pending());
                drop(t);

                assert_eq!(lock.get(), None);
            })
        };

        let mut t = task(lock.get_or_init(async || {
            yield_now().await;
            456
        }));
        assert!(t.poll().is_pending());
        drop(t);

        assert_eq!(lock.get(), None);

        h.join().unwrap();

        task(lock.set(123)).block().unwrap();

        assert_eq!(lock.get(), Some(&123));
    });
}

/// Tests that panics in `get_or_init` propagate and leave the `OnceLock` uninitialized.
#[test]
fn panic() {
    mc::run(|| {
        let lock = Arc::new(OnceLock::new());
        let _panic = catch_unwind(|| {
            task(lock.get_or_init(async || panic!("test panics"))).block();
        })
        .unwrap_err();
        assert_eq!(lock.get(), None);

        task(lock.set(123)).block().unwrap();

        assert_eq!(lock.get(), Some(&123));
    });
}

/// Regression test: initializing the `OnceLock` must not wake waiters while the waiter list is
/// locked.
///
/// [`InlineWaker`] polls and then drops its future inline, which drops the future's list entry.
/// The entry's destructor locks the list, so waking it under the list lock deadlocks.
#[test]
fn inline_waker_mark_initialized() {
    mc::run(|| {
        let lock = Arc::new(OnceLock::<u8>::new());
        let inline = InlineWaker::install({
            let lock = lock.clone();
            async move {
                lock.wait().await;
            }
        });
        assert!(!inline.was_woken());

        task(lock.set(123)).poll().unwrap_ready().unwrap();
        assert!(inline.was_woken());
        assert_eq!(lock.get(), Some(&123));
    });
}
