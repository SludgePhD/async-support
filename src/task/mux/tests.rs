use std::future::pending;

use cov_mark::{check, check_count};

use crate::{mc, task::yield_now, test::task};

use super::*;

#[test]
fn empty() {
    mc::run(|| {
        let mut t = task(async {
            let mut mux = Mux::new();
            mux.run().await
        });
        assert_eq!(t.poll(), Poll::Ready(()));
    });
}

#[test]
fn simple() {
    mc::run(|| {
        let (sender, recv) = oneshot::channel();
        let mut t = task(async {
            let mut mux = Mux::new();
            mux.spawner().spawn(async {
                sender.send(()).unwrap();
            });
            mux.run().await
        });

        assert!(recv.try_recv().is_err());
        check!(mux_spawn_incoming_task);
        assert_eq!(t.poll(), Poll::Ready(()));
        assert!(recv.try_recv().is_ok());
    });
}

#[test]
fn poll_budget() {
    mc::builder().miri_iterations(1).run(|| {
        // Test that, if there are more pollable tasks than the budget, `Mux` yields to the
        // parent task and self-wakes.
        let mut t = task(async {
            let mut mux = Mux::new();
            for _ in 0..POLL_BUDGET + 1 {
                let (task, _) = Task::new(async {}, mux.shared.clone());
                mux.push_task(task);
            }

            mux.run().await
        });

        {
            check!(mux_out_of_budget);
            assert_eq!(t.poll(), Poll::Pending);
        }
        assert!(t.was_woken());
        assert_eq!(t.poll(), Poll::Ready(()));
    });
}

#[test]
fn subtask_yield_now() {
    mc::run(|| {
        let mut t = task(async {
            let mut mux = Mux::new();
            let spawner = mux.spawner();
            mux.spawner().spawn(async move {
                let h = spawner.spawn(async {
                    hit!(mux_yield_now);
                    yield_now().await;
                    hit!(mux_yield_now_done);
                });
                h.join().await;
            });
            mux.run().await;
        });

        {
            check_count!(mux_poll_task, 1);
            check_count!(mux_spawn_incoming_task, 2);
            assert_eq!(t.poll(), Poll::Pending);
            assert!(t.was_woken());
        }

        {
            check!(mux_yield_now);
            check_count!(mux_poll_task, 1);
            check_count!(mux_spawn_incoming_task, 0);
            assert_eq!(t.poll(), Poll::Pending);
            assert!(t.was_woken());
        }

        {
            check!(mux_yield_now_done);
            check_count!(mux_poll_task, 1);
            check_count!(mux_spawn_incoming_task, 0);
            assert_eq!(t.poll(), Poll::Pending);
        }

        assert_eq!(t.poll(), Poll::Ready(()));
    });
}

#[test]
fn subtask_cancel_before_poll() {
    mc::run(|| {
        task(async {
            let mut mux = Mux::new();
            let spawner = mux.spawner();
            mux.spawner().spawn(async move {
                let h = spawner.spawn(async {
                    panic!("cancelled task polled");
                });
                assert!(!h.is_finished());
                assert_eq!(h.cancel().await, None);
            });
            mux.run().await;
        })
        .block();
    });
}

#[test]
fn subtask_cancel_completed() {
    mc::run(|| {
        task(async {
            let mut mux = Mux::new();
            let spawner = mux.spawner();
            mux.spawner().spawn(async move {
                let h = spawner.spawn(async { 123 });
                yield_now().await; // spawns the task
                yield_now().await; // poll the task once
                assert!(h.is_finished());
                assert_eq!(h.cancel().await, Some(123));
            });
            mux.run().await;
        })
        .block();
    });
}

#[test]
fn subtask_cancel_suspended() {
    mc::run(|| {
        task(async {
            let mut mux = Mux::new();
            let spawner = mux.spawner();
            mux.spawner().spawn(async move {
                check!(subtask_cancel_polled);
                let h = spawner.spawn(async {
                    hit!(subtask_cancel_polled);
                    yield_now().await;
                    panic!("cancelled task polled");
                });
                yield_now().await; // spawns the task and enqueues it
                yield_now().await; // polls the task once, hitting the coverage mark
                assert!(!h.is_finished());
                assert_eq!(h.cancel().await, None);
            });
            mux.run().await;
        })
        .block();
    });
}

#[test]
fn subtask_cancel_waits_for_cleanup() {
    mc::run(|| {
        task(async {
            let mut mux = Mux::new();
            let spawner = mux.spawner();
            mux.spawner().spawn(async move {
                let (sender, recv) = oneshot::channel::<()>();
                let h = spawner.spawn(async move {
                    // Drops `sender` when cancelled.
                    let _guard = sender;
                    pending::<()>().await;
                });

                yield_now().await; // spawn the task
                yield_now().await; // poll the victim once, so that it suspends
                assert!(!h.is_finished());
                assert_eq!(recv.try_recv(), Err(TryRecvError::Empty));

                // Wake ourselves without yielding.
                // This enqueues our runnable entry in the `Mux` *before* the cancellation
                // request below, and leaves us marked awake, so if `cancel()` just uses
                // `yield_now()` once it will not enqueue us a second time.
                poll_fn(|cx| {
                    cx.waker().wake_by_ref();
                    Poll::Ready(())
                })
                .await;

                let cancel = h.cancel();
                assert_eq!(cancel.await, None);

                // `cancel()` must not resolve before the victim was removed from the `Mux`,
                // which drops its future and thereby `_guard`.
                assert_eq!(recv.try_recv(), Err(TryRecvError::Disconnected));
            });
            mux.run().await;
        })
        .block();
    });
}

#[test]
fn spawn_inner() {
    mc::run(|| {
        let (sender, recv) = oneshot::channel();
        let mut t = task(async {
            let mut mux = Mux::new();
            let spawner = mux.spawner();
            mux.spawner().spawn(async move {
                spawner.spawn(async {
                    sender.send(123).unwrap();
                })
            });

            mux.run().await;
        });

        assert!(recv.try_recv().is_err());

        assert_eq!(t.poll(), Poll::Pending);
        assert!(t.was_woken());
        assert!(recv.try_recv().is_err());

        assert_eq!(t.poll(), Poll::Ready(()));
        assert!(recv.try_recv().is_ok());
    });
}
