use core::{
    future::{pending, ready},
    task::{Context, Poll},
};
use std::{
    future::poll_fn,
    pin::Pin,
    thread::sleep,
    time::{Duration, Instant},
};

use cov_mark::{check, check_count};

use crate::{
    block_on::{Error, Executor, block_on},
    libstd::{
        Arc,
        atomic::{AtomicBool, Ordering},
        thread,
    },
    mc,
    task::yield_now,
};

/// Checks that parking the `block_on` thread works correctly and it doesn't poll in a loop.
#[test]
fn no_busy_poll() {
    struct BusyFut {
        polls: u64,
        done: Arc<AtomicBool>,
    }
    impl Future for BusyFut {
        type Output = u64;

        fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
            if self.polls == 0 {
                let done = self.done.clone();
                let waker = cx.waker().clone();
                thread::spawn(move || {
                    sleep(Duration::from_millis(50));
                    done.store(true, Ordering::Release);
                    waker.wake();
                });
            }
            self.polls += 1;

            if self.done.load(Ordering::Acquire) {
                Poll::Ready(self.polls)
            } else {
                Poll::Pending
            }
        }
    }
    async fn count_polls() -> u64 {
        BusyFut {
            polls: 0,
            done: Arc::default(),
        }
        .await
    }

    mc::builder()
        .libtest_iterations(10)
        .miri_iterations(10)
        .run(|| {
            block_on(async {
                let polls = count_polls().await;
                assert!(polls < 5, "polled {polls} times");
            });
        });
}

#[test]
#[cfg_attr(loom, ignore = "loom bug https://github.com/tokio-rs/loom/issues/422")]
fn park_unpark_robustness() {
    mc::run(|| {
        let thread = thread::current();
        let h = thread::spawn(move || {
            thread.unpark();
        });
        block_on(async {
            yield_now().await;
            thread::park();
            yield_now().await;
        });
        h.join().unwrap();
    });
}

#[test]
fn self_wake() {
    mc::run(|| {
        struct SelfWake(bool);

        impl Future for SelfWake {
            type Output = ();

            fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
                match self.0 {
                    true => Poll::Ready(()),
                    false => {
                        cx.waker().wake_by_ref();
                        self.0 = true;
                        Poll::Pending
                    }
                }
            }
        }

        block_on(SelfWake(false));
    });
}

#[test]
fn cache() {
    mc::run(|| {
        check_count!(need_fresh_exec, 0);

        block_on(ready(1));
        block_on(yield_now());
        block_on(async {
            yield_now().await;
            yield_now().await;
            yield_now().await;
        });
    });
}

#[test]
fn cache_miss() {
    mc::run(|| {
        let _exec = {
            check_count!(need_fresh_exec, 0);

            Executor::new()
        };

        // We still have the `Executor`, so `Executor::new()` needs to create a fresh one.
        {
            check_count!(need_fresh_exec, 1);

            Executor::new();
        }

        // But now the cache will hit.
        {
            check_count!(need_fresh_exec, 0);

            Executor::new();
        }
    });
}

#[test]
fn recursive_robustness() {
    mc::run(|| {
        check!(need_fresh_exec);
        block_on(async {
            block_on(async {
                yield_now().await;
            });
        });
    });
}

#[test]
fn cancellation_state() {
    mc::run(|| {
        check_count!(need_fresh_exec, 0);

        // The cancellation state should be reset when the executor is reused.
        {
            let exec = Executor::new();
            assert!(exec.cancel());
            assert!(!exec.cancel());
            assert_eq!(exec.block_on(ready(())), Err(Error::Cancelled));
            assert!(exec.cancel());
            assert_eq!(exec.block_on(ready(())), Err(Error::Cancelled));
            assert_eq!(exec.block_on(ready(())), Ok(()));
        }
        {
            let exec = Executor::new();
            assert!(exec.cancel());
            assert!(!exec.cancel());
            assert_eq!(exec.block_on(ready(())), Err(Error::Cancelled));
            assert!(exec.cancel());
            assert_eq!(exec.block_on(ready(())), Err(Error::Cancelled));
            assert_eq!(exec.block_on(ready(())), Ok(()));
        }
    });
}

#[test]
fn cancellation_race() {
    mc::run(|| {
        check_count!(need_fresh_exec, 0);

        let exec = Executor::new();

        let h = {
            let handle = exec.cancellation_handle();
            thread::spawn(move || {
                assert!(handle.cancel());
            })
        };

        assert_eq!(exec.block_on(pending::<()>()), Err(Error::Cancelled));

        h.join().unwrap();

        // Cancellation flag should be cleared for future calls to `block_on`.
        exec.block_on(ready(())).unwrap();
    });
}

#[test]
fn cancellation_race_busy() {
    mc::run(|| {
        check_count!(need_fresh_exec, 0);

        let exec = Executor::new();

        let h = {
            let handle = exec.cancellation_handle();
            thread::spawn(move || {
                assert!(handle.cancel());
            })
        };

        let res = exec.block_on(async {
            loop {
                yield_now().await;
                thread::yield_now(); // loom needs to schedule the other thread at least once
            }
        });
        assert_eq!(res, Err(Error::Cancelled));

        h.join().unwrap();

        // Cancellation flag should be cleared for future calls to `block_on`.
        exec.block_on(ready(())).unwrap();
    });
}

#[test]
fn cancellation_overrides_timeout() {
    mc::run(|| {
        let exec = Executor::new();

        let h = exec.cancellation_handle();
        let res = exec.block_for(Duration::from_secs(60 * 60), async {
            assert!(h.cancel());
            pending::<()>().await
        });
        assert_eq!(res, Err(Error::Cancelled));
    });
}

#[test]
fn cancellation_resets_after_poll_ready() {
    mc::run(|| {
        let exec = Executor::new();

        let h = exec.cancellation_handle();
        let res = exec.block_on(async {
            // If a cancellation request arrives with the future's last poll (which yields
            // `Poll::Ready`), the executor should reset the cancellation flag.
            assert!(h.cancel());
        });
        // We deliberately ignore cancellation requests here (and don't return `Error::Cancelled`)
        // to ensure that a future that was polled to completion will return the produced value to
        // the caller.
        assert_eq!(res, Ok(()));

        // The cancellation flag should have been cleared.
        assert_eq!(exec.block_on(ready(())), Ok(()));
    });
}

#[test]
fn wake_race() {
    mc::run(|| {
        check_count!(need_fresh_exec, 0);

        let exec = Executor::new();

        let flag = Arc::new(AtomicBool::new(false));
        let h = {
            let waker = exec.waker().clone();
            let flag = flag.clone();
            thread::spawn(move || {
                // We use relaxed operations to test for the memory barrier in the executor and waker
                flag.store(true, Ordering::Relaxed);
                waker.wake();
            })
        };

        exec.block_on(poll_fn(move |_cx| {
            if flag.load(Ordering::Relaxed) {
                Poll::Ready(())
            } else {
                Poll::Pending
            }
        }))
        .unwrap();

        h.join().unwrap();
    });
}

#[test]
#[cfg_attr(
    loom,
    ignore = "loom does not implement condvar timeouts (treats them as deadlocks)"
)]
fn timeout() {
    mc::builder().libtest_iterations(100).run(|| {
        let exec = Executor::new();

        // If the deadline is expired, the executor will still poll the future at least once.
        assert_eq!(
            exec.block_until(Instant::now() - Duration::from_secs(1), ready(123))
                .unwrap(),
            123,
        );
        assert_eq!(
            exec.block_for(Duration::from_millis(1), pending::<()>()),
            Err(Error::Timeout),
        );

        // A "self-waking" task should still time out properly.
        let now = Instant::now();
        let res = exec.block_for(Duration::from_millis(3), async {
            thread::sleep(Duration::from_millis(1));
            yield_now().await;
            thread::sleep(Duration::from_millis(1));
            yield_now().await;
            thread::sleep(Duration::from_millis(1));
            yield_now().await;
            thread::sleep(Duration::from_millis(1));
            yield_now().await;
        });
        let d = now.elapsed();
        assert_eq!(res, Err(Error::Timeout), "took {d:?}");
    });
}

#[test]
fn large_timeout() {
    const SECS_PER_YEAR: u64 = 31556952;
    mc::run(|| {
        let exec = Executor::new();
        exec.block_for(Duration::MAX, yield_now()).unwrap();
        exec.block_until(
            Instant::now() + Duration::new(SECS_PER_YEAR, 0),
            yield_now(),
        )
        .unwrap();
    });
}
