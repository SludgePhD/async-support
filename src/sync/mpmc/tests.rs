use core::task::Poll;

use cov_mark::{check, check_count};

use crate::{
    libstd::thread,
    mc,
    sync::mpmc::{self, MAX_CAPACITY, RecvError, SendError, TryRecvError, TrySendError},
    test::{PollExt, task},
};

#[test]
fn simple_no_wait() {
    mc::run(|| {
        let (sender, recv) = mpmc::bounded(1);
        assert_eq!(sender.len(), 0);
        assert_eq!(recv.len(), 0);
        assert!(recv.is_empty());

        task(sender.send(1)).poll().unwrap_ready().unwrap();
        assert_eq!(sender.len(), 1);
        assert_eq!(recv.len(), 1);
        assert!(!recv.is_empty());
        assert_eq!(task(recv.recv()).poll().unwrap_ready().unwrap(), 1);
        assert_eq!(sender.len(), 0);
        assert_eq!(recv.len(), 0);

        task(sender.send(2)).poll().unwrap_ready().unwrap();
        assert_eq!(task(recv.recv()).poll().unwrap_ready().unwrap(), 2);
    });
}

#[test]
fn contention_pending_wake() {
    mc::run(|| {
        // Test that both sending and receiving end become `Pending` as expected, and are woken up
        // correctly.

        let (sender, recv) = mpmc::bounded(1);

        // Receiver has to wait.

        let mut recv_task = task(recv.recv());
        assert!(recv_task.poll().is_pending());

        task(sender.send(123)).poll().unwrap_ready().unwrap();
        assert!(recv_task.was_woken());

        assert_eq!(recv_task.poll().unwrap_ready().unwrap(), 123);

        // Sender has to wait.

        task(sender.send(5)).poll().unwrap_ready().unwrap();

        let mut sender_task = task(sender.send(6));
        assert!(sender_task.poll().is_pending());

        assert_eq!(task(recv.recv()).poll().unwrap_ready().unwrap(), 5);
        assert!(sender_task.was_woken());

        sender_task.poll().unwrap_ready().unwrap();
    });
}

#[test]
fn unbounded() {
    mc::run(|| {
        let (sender, recv) = mpmc::unbounded();

        let mut recv_task = task(recv.recv());
        assert!(recv_task.poll().is_pending());

        task(sender.send(1)).poll().unwrap_ready().unwrap();
        assert!(recv_task.was_woken());

        sender.try_send(2).unwrap();
        sender.try_send(3).unwrap();
        assert_eq!(recv.shared.sema_send.num_permits(), MAX_CAPACITY);

        assert_eq!(recv_task.poll().unwrap_ready().unwrap(), 1);
        drop(recv_task);

        assert_eq!(recv.try_recv(), Ok(2));
        assert_eq!(recv.shared.sema_send.num_permits(), MAX_CAPACITY);

        // Both `send` and `try_send` should fail with a disconnected error when `recv` is dropped.
        drop(recv);
        assert_eq!(sender.send_blocking(123), Err(SendError(123)));
        assert_eq!(sender.try_send(123), Err(TrySendError::Disconnected(123)));
    });
}

#[test]
fn recv_cancellation_early() {
    mc::run(|| {
        let (sender, recv) = mpmc::bounded(1);

        let mut cancelled_task = task(recv.recv());
        assert!(cancelled_task.poll().is_pending());

        let mut recv_task = task(recv.recv());
        assert!(recv_task.poll().is_pending());

        // Cancel receive future *before* sending.
        drop(cancelled_task);

        // Sending a message should skip the cancelled task in the waiter queue, and wake the non-cancelled task.
        task(sender.send(1)).poll().unwrap_ready().unwrap();
        assert!(recv_task.was_woken());

        assert_eq!(recv_task.poll().unwrap_ready().unwrap(), 1);
    });
}

#[test]
fn recv_cancellation_late() {
    mc::run(|| {
        let (sender, recv) = mpmc::bounded(1);

        let mut cancelled_task = task(recv.recv());
        assert!(cancelled_task.poll().is_pending());

        let mut recv_task = task(recv.recv());
        assert!(recv_task.poll().is_pending());

        task(sender.send(1)).poll().unwrap_ready().unwrap();
        assert!(cancelled_task.was_woken());

        // Cancel receive future *after* sending.
        drop(cancelled_task);

        assert!(recv_task.was_woken());

        assert_eq!(recv_task.poll().unwrap_ready().unwrap(), 1);
    });
}

#[test]
fn send_cancellation() {
    mc::run(|| {
        let (sender, recv) = mpmc::bounded(1);

        task(sender.send(1)).poll().unwrap_ready().unwrap();

        let mut cancelled_task = task(sender.send(2));
        assert!(cancelled_task.poll().is_pending());

        let mut sender_task = task(sender.send(3));
        assert!(sender_task.poll().is_pending());

        drop(cancelled_task);

        assert_eq!(task(recv.recv()).poll().unwrap_ready().unwrap(), 1);
        // The reception above should have woken up the waiting sender (and skipped the cancelled one).
        assert!(sender_task.was_woken());

        sender_task.poll().unwrap_ready().unwrap();

        assert_eq!(task(recv.recv()).poll().unwrap_ready().unwrap(), 3);
    });
}

#[test]
fn recv_close() {
    mc::run(|| {
        let (sender, recv) = mpmc::bounded(1);
        drop(recv);

        // Should fail, even though there's space in the channel, because all receivers have been dropped.
        task(sender.send(1)).poll().unwrap_ready().unwrap_err();
    });
}

#[test]
fn send_close() {
    mc::run(|| {
        let (sender, recv) = mpmc::bounded(1);

        task(sender.send(1)).poll().unwrap_ready().unwrap();
        drop(sender);

        // Receiver should see the remaining channel content, and only then fail due to disconnection.
        assert_eq!(task(recv.recv()).poll().unwrap_ready().unwrap(), 1);
        task(recv.recv()).poll().unwrap_ready().unwrap_err();
    });
}

#[test]
fn max_capacity() {
    mc::run(|| {
        // Bounded channels preallocate their buffer, so a `MAX_CAPACITY` channel only works with ZSTs.
        let (sender, recv) = mpmc::bounded(MAX_CAPACITY);
        sender.send_blocking(()).unwrap();
        recv.recv_blocking().unwrap();
    });
}

#[test]
fn try_send_recv() {
    mc::run(|| {
        let (sender, recv) = mpmc::bounded(1);

        assert_eq!(recv.try_recv(), Err(TryRecvError::Empty));

        let permit = sender.try_reserve().unwrap();
        drop(permit);
        sender.try_send(1).unwrap();

        assert_eq!(sender.try_send(2), Err(TrySendError::Full(2)));

        assert_eq!(recv.try_recv(), Ok(1));
        sender.try_send(3).unwrap();

        drop(recv);
        assert_eq!(sender.try_send(4), Err(TrySendError::Disconnected(4)));
        drop(sender);

        let (sender, recv) = mpmc::bounded::<u8>(1);
        drop(sender);
        assert_eq!(recv.try_recv(), Err(TryRecvError::Disconnected));
    });
}

#[test]
fn iteration() {
    for ch in [|| mpmc::bounded(4), mpmc::unbounded] {
        mc::run(move || {
            let (sender, recv) = ch();
            assert_eq!(recv.try_iter().collect::<Vec<_>>(), &[]);

            sender.send_blocking(1).unwrap();

            assert_eq!(recv.try_iter().collect::<Vec<_>>(), &[1]);

            sender.send_blocking(2).unwrap();
            drop(sender);

            assert_eq!(recv.iter_blocking().collect::<Vec<_>>(), &[2]);
        });
    }
}

#[test]
fn disconnect() {
    for ch in [|| mpmc::bounded(4), mpmc::unbounded] {
        mc::run(move || {
            let (sender, recv) = ch();

            sender.try_send(123).unwrap();

            let p = sender.try_reserve().unwrap();

            assert!(!sender.is_disconnected());
            assert!(!recv.is_disconnected());

            assert!(recv.disconnect()); // ---- disconnected ---
            assert!(recv.is_disconnected());
            assert!(sender.is_disconnected());
            assert_eq!(
                task(sender.send(456)).poll(),
                Poll::Ready(Err(SendError(456)))
            );
            assert_eq!(sender.try_send(111), Err(TrySendError::Disconnected(111)));
            assert_eq!(recv.try_recv(), Ok(123));
            assert_eq!(task(recv.recv()).poll(), Poll::Pending);
            assert_eq!(recv.try_recv(), Err(TryRecvError::Empty));
            p.send(789);
            {
                cov_mark::check!(mpmc_eof_on_recv);
                assert_eq!(recv.try_recv(), Ok(789));
            }
            assert_eq!(recv.try_recv(), Err(TryRecvError::Disconnected));

            assert!(!recv.disconnect());
            assert!(!sender.disconnect());
        });
    }
}

#[test]
fn eof_on_disconnect_empty() {
    for ch in [|| mpmc::bounded::<()>(4), mpmc::unbounded] {
        mc::run(move || {
            let (_sender, recv) = ch();

            let mut t = task(recv.recv());
            assert_eq!(t.poll(), Poll::Pending);

            {
                // Disconnecting an empty channel should wake up all receive futures.
                cov_mark::check!(mpmc_eof_on_disconnect);
                assert!(recv.disconnect());
            }

            assert!(t.was_woken());
            assert_eq!(t.poll(), Poll::Ready(Err(RecvError)));
        });
    }
}

#[test]
fn eof_on_permit_drop() {
    for ch in [|| mpmc::bounded::<()>(4), mpmc::unbounded] {
        mc::run(move || {
            check_count!(mpmc_eof_on_disconnect, 0);
            check_count!(mpmc_eof_on_recv, 0);

            let (sender, recv) = ch();

            let p = sender.try_reserve().unwrap();
            assert!(recv.disconnect());

            assert_eq!(recv.try_recv(), Err(TryRecvError::Empty));
            let mut t = task(recv.recv());
            assert_eq!(t.poll(), Poll::Pending);
            {
                // Dropping the permit should wake the receiving task, which fails with an error.
                check!(mpmc_eof_on_permit_drop);
                drop(p);
                assert!(t.was_woken());
                assert_eq!(t.poll(), Poll::Ready(Err(RecvError)));
            }
        });
    }
}

#[test]
fn eof_after_reserve_error() {
    mc::run(|| {
        let (sender, recv) = mpmc::bounded::<u8>(1);
        sender.try_send(0).unwrap();

        let mut reserve = task(sender.reserve());
        assert!(reserve.poll().is_pending());

        // `recv()` will assign a semaphore permit to the waiting `reserve()` future.
        assert_eq!(task(recv.recv()).poll().unwrap_ready(), Ok(0));
        assert!(recv.disconnect());

        {
            check!(mpmc_eof_on_reserve_drop);
            // The reservation observes the disconnect and fails.
            reserve.poll().unwrap_ready().unwrap_err();
        }

        assert_eq!(task(recv.recv()).poll(), Poll::Ready(Err(RecvError)));
    });
}

#[test]
fn eof_after_cancelled_reserve() {
    mc::run(|| {
        let (sender, recv) = mpmc::bounded::<u8>(1);
        sender.try_send(0).unwrap();

        let mut reserve = task(sender.reserve());
        assert!(reserve.poll().is_pending());

        assert_eq!(task(recv.recv()).poll().unwrap_ready(), Ok(0));
        assert!(recv.disconnect());

        {
            // Cancellation of the reserve future will also signal EOF.
            check!(mpmc_eof_on_reserve_drop);
            drop(reserve);
        }

        assert_eq!(task(recv.recv()).poll(), Poll::Ready(Err(RecvError)));
    });
}

#[test]
fn eof_concurrent_receivers() {
    mc::builder().preemption_bound(4).run(|| {
        let (sender, recv) = mpmc::bounded(2);
        sender.try_send(0).unwrap();
        sender.try_send(1).unwrap();
        drop(sender);

        let h = {
            let recv = recv.clone();
            thread::spawn(move || task(recv.recv()).block())
        };

        task(recv.recv()).block().unwrap();
        h.join().unwrap().unwrap();

        // Successful reception of the last item in a disconnected channel should signal EOF.
        assert_eq!(recv.try_recv(), Err(TryRecvError::Disconnected));
    });
}

#[test]
fn disconnect_race_try_send() {
    for ch in [|| mpmc::bounded(1), mpmc::unbounded] {
        mc::builder().preemption_bound(3).run(move || {
            let (sender, recv) = ch();

            let sent = &[0, 1];
            let h = thread::spawn(move || {
                for &i in sent {
                    if task(sender.send(i)).block().is_err() {
                        return Some(i);
                    }
                }
                None
            });

            recv.disconnect();
            let mut v = Vec::with_capacity(2);
            v.extend(recv.iter_blocking());
            let i = h.join().unwrap().unwrap_or(sent.len());
            assert_eq!(v, sent[..i]);
        });
    }
}

#[test]
fn drop_sender_try_recv() {
    for ch in [|| mpmc::bounded(4), mpmc::unbounded] {
        mc::run(move || {
            let (sender, recv) = ch();
            sender.try_send(123).unwrap();
            drop(sender);

            {
                hit!(mpmc_eof_on_recv);
                assert_eq!(recv.try_recv(), Ok(123));
            }
            assert_eq!(recv.try_recv(), Err(TryRecvError::Disconnected));
        });
    }
}

#[test]
fn drop_sender_race() {
    for ch in [|| mpmc::bounded(4), mpmc::unbounded] {
        mc::builder().preemption_bound(3).run(move || {
            let (sender, recv) = ch();
            thread::spawn(move || {
                sender.try_send(1).unwrap();
                drop(sender);
            });

            assert_eq!(recv.recv_blocking(), Ok(1));
            assert_eq!(recv.recv_blocking(), Err(RecvError));
            assert_eq!(recv.try_recv(), Err(TryRecvError::Disconnected));
            assert!(recv.is_disconnected());
        });
    }
}

#[test]
fn drop_receiver_race() {
    mc::builder().preemption_bound(3).run(move || {
        let (sender, recv) = mpmc::bounded(1);
        thread::spawn(move || {
            assert_eq!(recv.recv_blocking().unwrap(), 1);
            drop(recv);
        });

        sender.send_blocking(1).unwrap();

        // This can either succeed or fail, depending on whether the other thread has managed to
        // close the receiver already.
        let _ = sender.send_blocking(2);

        assert_eq!(sender.send_blocking(3), Err(SendError(3)));
        assert!(sender.is_disconnected());
    });
}

#[test]
fn drop_multiple_senders() {
    mc::builder().preemption_bound(2).run(move || {
        let (sender, recv) = mpmc::bounded(4);
        let _threads = (0..2)
            .map(|i| {
                let sender = sender.clone();
                thread::spawn(move || {
                    sender.try_send(i).unwrap();
                    drop(sender);
                })
            })
            .collect::<Vec<_>>();
        drop(sender);

        let n = recv.recv_blocking().unwrap();
        assert!(n == 0 || n == 1);

        let m = recv.recv_blocking().unwrap();
        assert!(m == 0 || m == 1);

        assert_ne!(n, m);

        assert!(recv.recv_blocking().is_err());
        assert!(recv.is_disconnected());
    });
}

#[test]
fn contention() {
    mc::builder().preemption_bound(3).run(|| {
        // Channel only fits 1 item, but the threads send and receive 2, testing the contended path.
        let (sender, recv) = mpmc::bounded(1);

        let h = thread::spawn(move || {
            sender.send_blocking(1).unwrap();
            sender.send_blocking(2).unwrap();
        });

        assert_eq!(recv.recv_blocking().unwrap(), 1);
        assert_eq!(recv.recv_blocking().unwrap(), 2);

        h.join().unwrap();
    });
}

#[test]
fn try_recv_race() {
    for ch in [|| mpmc::bounded(4), mpmc::unbounded] {
        mc::builder().preemption_bound(3).run(move || {
            let (sender, recv) = ch();
            let h = {
                let receiver = recv.clone();
                thread::spawn(move || task(receiver.recv()).block())
            };

            sender.send_blocking(123).unwrap();
            match recv.try_recv() {
                Ok(item) => assert_eq!(item, 123),
                Err(TryRecvError::Empty) => {
                    // Other thread must have gotten the item.
                    let res = h.join().unwrap();
                    assert_eq!(res, Ok(123));
                }
                Err(TryRecvError::Disconnected) => unreachable!(),
            }
        });
    }
}

#[test]
fn recv_cancel_race() {
    for ch in [|| mpmc::bounded(4), mpmc::unbounded] {
        mc::builder().preemption_bound(2).run(move || {
            let (sender, receiver) = ch();
            let cancel_thread = {
                let receiver = receiver.clone();
                thread::spawn(move || {
                    // Poll the `recv` future once, then drop it to cancel it (unless it was
                    // immediately `Ready`, of course)
                    task(receiver.recv()).poll().map(|res| res.unwrap())
                })
            };
            let recv_thread = {
                let receiver = receiver.clone();
                thread::spawn(move || receiver.recv_blocking().unwrap())
            };

            task(sender.send(1)).poll().unwrap_ready().unwrap();
            task(sender.send(2)).poll().unwrap_ready().unwrap();

            let poll = cancel_thread.join().unwrap();
            let val = recv_thread.join().unwrap();

            match poll {
                Poll::Ready(val2) => assert_ne!(val, val2),
                Poll::Pending => {
                    assert_eq!(val, 1);
                    assert_eq!(task(receiver.recv()).block().unwrap(), 2);
                }
            }
        });
    }
}

#[test]
fn send_cancel_race() {
    for ch in [|| mpmc::bounded(5), mpmc::unbounded] {
        mc::builder().preemption_bound(3).run(move || {
            let (sender, receiver) = ch();
            let cancel_thread = {
                let sender = sender.clone();
                thread::spawn(move || {
                    // Poll the `send` future once, then drop it to cancel it (unless it was
                    // immediately `Ready`, of course)
                    task(sender.send(0)).poll()
                })
            };
            let send_thread = {
                let sender = sender.clone();
                thread::spawn(move || {
                    sender.send_blocking(1).unwrap();
                })
            };

            drop(sender); // Let the channel close after both threads are joined.

            let poll = cancel_thread.join().unwrap();
            send_thread.join().unwrap();

            let expected: &[_] = if poll.is_pending() { &[1] } else { &[0, 1] };

            let mut actual = receiver.iter_blocking().collect::<Vec<_>>();
            actual.sort();
            assert_eq!(actual, expected);
        });
    }
}
