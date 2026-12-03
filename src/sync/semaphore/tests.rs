use core::sync::atomic::Ordering;
use std::sync::Arc;

use cov_mark::{check, check_count};

use crate::libstd::{atomic::AtomicUsize, *};
use crate::sync::semaphore::{Semaphore, TryAcquireError};
use crate::{
    block_on, mc,
    test::{InlineWaker, PollExt, task},
};

#[test]
fn single_permit() {
    mc::run(|| {
        let sema = Semaphore::new(1);
        assert_eq!(sema.num_permits(), 1);

        let permit = task(sema.acquire()).poll().unwrap_ready().unwrap();
        assert_eq!(permit.count, 1);
        assert_eq!(sema.num_permits(), 0);

        // Since nobody is waiting, dropping the `Permit` should increment the free permit count.
        {
            check!(increment_free_permit_count);
            drop(permit);
        }

        assert_eq!(sema.num_permits(), 1);
    });
}

#[test]
fn owned_permit() {
    mc::run(|| {
        let sema = Arc::new(Semaphore::new(1));
        assert_eq!(sema.num_permits(), 1);

        let permit = task(sema.clone().acquire_owned())
            .poll()
            .unwrap_ready()
            .unwrap();
        assert_eq!(permit.count, 1);
        assert_eq!(sema.num_permits(), 0);

        // Since nobody is waiting, dropping the `Permit` should increment the free permit count.
        {
            check!(increment_free_permit_count);
            drop(permit);
        }

        assert_eq!(sema.num_permits(), 1);
    });
}

#[test]
fn try_acquire() {
    mc::run(|| {
        let sema = Semaphore::new(1);

        let permit = sema.try_acquire().unwrap();
        assert_eq!(sema.try_acquire().unwrap_err(), TryAcquireError::NoPermits);
        assert_eq!(sema.num_permits(), 0);

        let mut acq = task(sema.acquire());
        assert!(acq.poll().is_pending());

        assert_eq!(sema.try_acquire().unwrap_err(), TryAcquireError::NoPermits);
        drop(permit);
        // The permit should have gone to the waiting future.
        assert_eq!(sema.try_acquire().unwrap_err(), TryAcquireError::NoPermits);

        assert!(acq.was_woken());
        let permit = acq.poll().unwrap_ready().unwrap();
        drop(permit);

        assert_eq!(sema.num_permits(), 1);

        let permit = sema.try_acquire().unwrap();
        assert_eq!(sema.num_permits(), 0);
        drop(permit);
        assert_eq!(sema.num_permits(), 1);

        assert!(sema.close());
        assert_eq!(sema.try_acquire().unwrap_err(), TryAcquireError::Closed);
    });
}

#[test]
fn simple_handoff() {
    mc::run(|| {
        let sema = Semaphore::new(1);

        let permit = task(sema.acquire()).poll().unwrap_ready().unwrap();
        assert_eq!(sema.num_permits(), 0);

        // This future should be `Pending` until the existing permit is released.
        let mut waiter = task(sema.acquire());
        assert!(waiter.poll().is_pending());

        assert_eq!(sema.num_permits(), 0);

        // Dropping the permit should now hand its permits to the next waiter.
        {
            check!(sema_wake_waiter);
            drop(permit);
        }

        assert_eq!(sema.num_permits(), 0);

        waiter.poll().unwrap_ready().unwrap();
    });
}

#[test]
fn complex_handoff() {
    mc::run(|| {
        let sema = Semaphore::new(5);
        assert_eq!(sema.num_permits(), 5);

        // Request 2
        let permit = task(sema.acquire_many(2)).poll().unwrap_ready().unwrap();
        assert_eq!(permit.count, 2);
        assert_eq!(sema.num_permits(), 3);

        // Request 4 (only have 3)
        let mut req4 = task(sema.acquire_many(4));
        assert!(req4.poll().is_pending());
        assert_eq!(sema.num_permits(), 0);

        // Request 1
        let mut req1 = task(sema.acquire_many(1));
        assert!(req1.poll().is_pending());

        // Request 3
        let mut req3 = task(sema.acquire_many(3));
        assert!(req3.poll().is_pending());

        {
            // 2 + 3 = 5 -> enough to wake the "4" and the following "1" request.
            check_count!(sema_wake_waiter, 2);
            check_count!(increment_free_permit_count, 0);
            drop(permit);
        }
        assert_eq!(sema.num_permits(), 0);

        assert!(req4.was_woken());
        assert!(req1.was_woken());
        assert!(!req3.was_woken());

        let permit4 = req4.poll().unwrap_ready().unwrap();
        assert_eq!(permit4.count, 4);

        let permit1 = req1.poll().unwrap_ready().unwrap();
        assert_eq!(permit1.count, 1);
        assert_eq!(sema.num_permits(), 0);

        // req3 still needs 3 permits
        assert!(req3.poll().is_pending());

        // Releasing a single permit shouldn't fulfill or wake `req3`.
        {
            check_count!(sema_wake_waiter, 0);
            check_count!(increment_free_permit_count, 0);
            drop(permit1);
        }
        assert!(!req3.was_woken());

        // Releasing 4 permits uses 2 to fulfill `req3`, and 2 are freed.
        {
            check_count!(sema_wake_waiter, 1);
            check_count!(increment_free_permit_count, 1);
            drop(permit4);
        }
        assert!(req3.was_woken());
        assert_eq!(sema.num_permits(), 2);

        let permit3 = req3.poll().unwrap_ready().unwrap();
        assert_eq!(permit3.count, 3);

        // Back where we started.
        {
            check_count!(sema_wake_waiter, 0);
            check_count!(increment_free_permit_count, 1);
            drop(permit3);
        }
        assert_eq!(sema.num_permits(), 5);
    });
}

#[test]
fn split_permits() {
    mc::run(|| {
        let sema = Semaphore::new(10);
        let mut p1 = sema.try_acquire_many(10).unwrap();
        assert_eq!(p1.count, 10);
        assert!(p1.try_split(11).is_none());

        let mut p2 = p1.split(10);
        assert_eq!(p1.count, 0);
        assert_eq!(p2.count, 10);

        let p3 = p2.split(3);
        assert_eq!(p3.count, 3);
        assert_eq!(p2.count, 7);

        assert_eq!(sema.num_permits(), 0);
        p3.forget();
        assert_eq!(sema.num_permits(), 0);
        drop(p2);
        assert_eq!(sema.num_permits(), 7);
    })
}

#[test]
fn acquire_zero() {
    mc::run(|| {
        let sema = Semaphore::new(1);

        let mut permit = sema.try_acquire_many(0).unwrap();
        assert_eq!(permit.num_permits(), 0);
        assert!(permit.try_split(1).is_none());
        permit.split(0);
        drop(permit);

        task(sema.acquire_many(0)).poll().unwrap_ready().unwrap();
        assert_eq!(sema.num_permits(), 1);

        sema.try_acquire().unwrap().forget();
        assert_eq!(sema.num_permits(), 0);

        // Even on an empty semaphore, acquiring zero permits should work.
        sema.try_acquire_many(0).unwrap();
        task(sema.acquire_many(0)).poll().unwrap_ready().unwrap();

        // On a *closed* semaphore, acquiring 0 permits should fail.
        assert!(sema.close());
        assert_eq!(
            sema.try_acquire_many(0).unwrap_err(),
            TryAcquireError::Closed
        );
        task(sema.acquire_many(0))
            .poll()
            .unwrap_ready()
            .unwrap_err();
    });
}

#[test]
fn simple_cancellation() {
    mc::run(|| {
        let sema = Semaphore::new(1);

        let permit = block_on(sema.acquire()).unwrap();

        let mut pending = task(sema.acquire());
        assert!(pending.poll().is_pending());

        drop(pending);

        {
            check_count!(sema_wake_waiter, 0);
            check_count!(increment_free_permit_count, 1);
            drop(permit);
        }
        assert_eq!(sema.num_permits(), 1);
    });
}

#[test]
fn half_fulfilled_cancellation() {
    mc::run(|| {
        let sema = Semaphore::new(1);

        let mut pending = task(sema.acquire_many(2));
        assert!(pending.poll().is_pending());
        assert_eq!(sema.num_permits(), 0);

        drop(pending);

        assert_eq!(sema.num_permits(), 1);
    });
}

#[test]
fn half_fulfilled_cancellation_handoff() {
    mc::run(|| {
        let sema = Semaphore::new(1);

        let mut pending2 = task(sema.acquire_many(2));
        assert!(pending2.poll().is_pending());
        assert_eq!(sema.num_permits(), 0);

        let mut pending1 = task(sema.acquire_many(1));
        assert!(pending1.poll().is_pending());
        assert_eq!(sema.num_permits(), 0);

        assert!(!pending2.was_woken());

        // Dropping the pending future should hand off its permits to the next waiter in line - pending1
        drop(pending2);

        assert!(pending1.was_woken());
        assert_eq!(sema.num_permits(), 0);
        let permit1 = pending1.poll().unwrap_ready().unwrap();
        assert_eq!(sema.num_permits(), 0);

        drop(permit1);

        assert_eq!(sema.num_permits(), 1);
    });
}

#[test]
fn closure() {
    mc::run(|| {
        let sema = Semaphore::new(1);

        let permit = block_on(sema.acquire()).unwrap();
        assert_eq!(sema.num_permits(), 0);

        let mut pending = task(sema.acquire());
        assert!(pending.poll().is_pending());
        assert!(!pending.was_woken());

        let mut pending5 = task(sema.acquire_many(5));
        assert!(pending5.poll().is_pending());
        assert!(!pending5.was_woken());

        assert!(!sema.is_closed());
        assert!(sema.close()); // ---- closed ----
        assert_eq!(sema.num_permits(), 0);
        assert!(sema.is_closed());
        assert!(pending.was_woken());
        assert!(pending5.was_woken());

        pending.poll().unwrap_ready().unwrap_err();
        pending5.poll().unwrap_ready().unwrap_err();

        assert_eq!(sema.num_permits(), 0);
        drop(permit);
        assert_eq!(sema.num_permits(), 1);

        assert!(sema.is_closed()); // stays closed
    });
}

#[test]
fn race_acquire_close() {
    mc::run(|| {
        let sema = Arc::new(Semaphore::new(1));

        let h = {
            let sema = sema.clone();
            thread::spawn(move || match task(sema.acquire()).block() {
                Ok(_permit) => {
                    sema.close();
                    Ok(())
                }
                Err(e) => Err(e),
            })
        };

        let res1 = match task(sema.acquire()).block() {
            Ok(_permit) => {
                sema.close();
                Ok(())
            }
            Err(e) => Err(e),
        };

        let res2 = h.join().unwrap();

        assert!(res1.is_ok() ^ res2.is_ok());
    });
}

#[test]
fn race_add_permits_close() {
    mc::run(|| {
        let sema = Arc::new(Semaphore::new(0));

        let t = {
            let sema = sema.clone();
            thread::spawn(move || sema.add_permits(1))
        };

        assert!(sema.close());
        t.join().unwrap();
        assert_eq!(sema.num_permits(), 1);
    });
}

#[test]
fn acquire_batch_and_close() {
    const N_THREADS: usize = 2;
    const N_PERMITS: usize = 10;

    mc::builder().preemption_bound(2).run(|| {
        let sema = Arc::new(Semaphore::new(N_PERMITS));
        let active = Arc::new(AtomicUsize::new(0));

        let threads = (0..N_THREADS)
            .map(|_| {
                let sema = sema.clone();
                let active = active.clone();
                thread::spawn(move || {
                    for p in [1, 7, 3] {
                        let permit = match task(sema.acquire_many(p)).block() {
                            Ok(p) => p,
                            Err(_) => return, // semaphore is closed
                        };
                        active.fetch_add(p, Ordering::SeqCst);

                        let n_active = active.load(Ordering::SeqCst);
                        assert!(n_active <= N_PERMITS);

                        active.fetch_sub(p, Ordering::SeqCst);
                        drop(permit);
                    }
                })
            })
            .collect::<Vec<_>>();

        // The close operation is done before joining the threads, to allow loom to arbitrarily
        // reorder it wrt the semaphore acquisitions.
        assert!(!sema.is_closed());
        assert!(sema.close());
        assert!(sema.is_closed());
        assert!(!sema.close());

        for h in threads {
            h.join().unwrap();
        }

        assert!(sema.is_closed());
        assert_eq!(active.load(Ordering::SeqCst), 0);
    });
}

#[test]
fn cancellation() {
    mc::run(|| {
        let sema = std::sync::Arc::new(Semaphore::new(0));

        let h = {
            let sema = sema.clone();
            thread::spawn(move || {
                let mut task = task(sema.acquire_owned());
                // Poll the task only once, then throw it away.
                // Loom will enumerate every possible outcome (with `add_permits` happening
                // before and after the poll).
                let _ = task.poll();
                drop(task);
            })
        };

        sema.add_permits(1);
        sema.add_permits(1);

        h.join().unwrap();

        assert_eq!(sema.num_permits(), 2, "{sema:?}");
    });
}

#[test]
fn waker_change_acquire_success() {
    mc::run(|| {
        let sema = Arc::new(Semaphore::new(0));

        let mut acquire = task(sema.acquire());
        assert!(acquire.poll().is_pending());

        let producer = {
            let sema = sema.clone();
            thread::spawn(move || sema.add_permits(1))
        };

        // Poll again with a fresh waker (the `TestTask` harness replaces the waker on
        // every poll). If the hand-off happens after the outstanding check but before
        // the new waker is stored, this returns `Pending` while the permit has already
        // been handed to us, and the old waker is the only one that was notified.
        let second_poll = acquire.poll();
        producer.join().unwrap();

        if second_poll.is_pending() {
            // If we get here:
            // - Other thread has added the permit (since we joined it)
            // - `acquire` future has not managed to acquire it yet
            // In this case, the `acquire` task *must* have been woken by the other thread, so
            // that it will be polled again.
            assert!(acquire.was_woken());
            assert_eq!(acquire.poll().unwrap_ready().unwrap().num_permits(), 1);
        }
    });
}

#[test]
fn waker_change_acquire_closed() {
    mc::run(|| {
        let sema = Arc::new(Semaphore::new(0));

        let mut acquire = task(sema.acquire());
        assert!(acquire.poll().is_pending());

        let producer = {
            let sema = sema.clone();
            thread::spawn(move || assert!(sema.close()))
        };

        // Poll again with a fresh waker (the `TestTask` harness replaces the waker on
        // every poll). If the hand-off happens after the outstanding check but before
        // the new waker is stored, this returns `Pending` while the permit has already
        // been handed to us, and the old waker is the only one that was notified.
        let second_poll = acquire.poll();
        producer.join().unwrap();

        if second_poll.is_pending() {
            // If we get here:
            // - Other thread has added the permit (since we joined it)
            // - `acquire` future has not managed to acquire it yet
            // In this case, the `acquire` task *must* have been woken by the other thread, so
            // that it will be polled again.
            assert!(acquire.was_woken());
            acquire.poll().unwrap_ready().unwrap_err();
        }
    });
}

/// Regression test: the waker must not be invoked while the waiter list is locked.
///
/// [`InlineWaker`] polls and then drops its future inline, which drops the future's list entry.
/// The entry's destructor locks the list, so waking it under the list lock deadlocks.
#[test]
fn inline_waker_add_permits() {
    mc::run(|| {
        let sema = Arc::new(Semaphore::new(0));
        let inline = InlineWaker::install({
            let sema = sema.clone();
            async move {
                let permit = sema.acquire_owned().await.unwrap();
                drop(permit);
            }
        });

        assert!(!inline.was_woken());
        sema.add_permits(1);
        assert!(inline.was_woken());

        // The inline task dropped its (owned) permit again.
        assert_eq!(sema.num_permits(), 1);
    });
}

/// Regression test for `Semaphore::close`: see [`inline_waker_add_permits`].
#[test]
fn inline_waker_close() {
    mc::run(|| {
        let sema = Arc::new(Semaphore::new(0));
        let inline = InlineWaker::install({
            let sema = sema.clone();
            async move {
                sema.acquire_owned().await.unwrap_err();
            }
        });

        assert!(!inline.was_woken());
        assert!(sema.close());
        assert!(inline.was_woken());
    });
}
