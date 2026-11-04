use core::task::Poll;

use crate::{
    libstd::thread,
    mc,
    sync::oneshot::{self, RecvError},
    test::{PollExt, task},
};

#[test]
fn uncontended() {
    mc::run(|| {
        let (sender, receiver) = oneshot::channel();

        assert!(!sender.is_disconnected());
        assert!(!receiver.is_disconnected());
        assert!(receiver.will_block());
        sender.send(()).unwrap();
        assert!(!receiver.is_disconnected());
        assert!(!receiver.will_block());

        let mut recv = task(receiver);
        recv.poll().unwrap_ready().unwrap();
        assert!(!recv.was_woken());
    });
}

#[test]
fn contended() {
    mc::run(|| {
        let (sender, receiver) = oneshot::channel();

        let mut recv = task(receiver);
        assert!(recv.poll().is_pending());
        assert!(!recv.was_woken());

        sender.send(()).unwrap();
        assert!(recv.was_woken());
        recv.poll().unwrap_ready().unwrap();
    });
}

#[test]
fn poll() {
    mc::run(|| {
        let (sender, receiver) = oneshot::channel();
        let mut t = task(receiver);
        assert_eq!(t.poll(), Poll::Pending);
        assert_eq!(t.poll(), Poll::Pending);
        assert_eq!(t.poll(), Poll::Pending);

        assert!(!t.was_woken());
        sender.send(1234).unwrap();
        assert!(t.was_woken());
        assert_eq!(t.poll(), Poll::Ready(Ok(1234)));
    });
}

#[test]
fn smoke_concurrent() {
    mc::run(|| {
        let (sender, receiver) = oneshot::channel();

        let h = thread::spawn(move || {
            sender.send(()).unwrap();
        });

        task(receiver).block().unwrap();
        h.join().unwrap();
    });
}

#[test]
fn sender_dropped() {
    mc::run(|| {
        let (sender, receiver) = oneshot::channel::<()>();

        drop(sender);
        assert!(receiver.is_disconnected());
        assert!(!receiver.will_block());

        task(receiver).poll().unwrap_ready().unwrap_err();
    });
}

#[test]
fn sender_dropped_after_registration() {
    mc::run(|| {
        let (sender, receiver) = oneshot::channel::<()>();

        let mut recv = task(receiver);
        assert!(recv.poll().is_pending());

        drop(sender);

        recv.poll().unwrap_ready().unwrap_err();
    });
}

#[test]
fn receiver_dropped() {
    mc::run(|| {
        let (sender, receiver) = oneshot::channel::<()>();

        drop(receiver);
        assert!(sender.is_disconnected());

        sender.send(()).unwrap_err();
    });
}

#[test]
fn sender_dropped_race() {
    mc::run(|| {
        let (sender, receiver) = oneshot::channel::<()>();

        let h = thread::spawn(move || {
            drop(sender);
        });

        task(receiver).block().ok();
        h.join().unwrap();
    });
}

#[test]
fn receiver_dropped_race() {
    mc::run(|| {
        let (sender, receiver) = oneshot::channel::<()>();

        let h = thread::spawn(move || {
            drop(receiver);
        });

        sender.send(()).ok();
        h.join().unwrap();
    });
}

#[test]
fn cancel_receive() {
    mc::run(|| {
        let (sender, receiver) = oneshot::channel();

        let mut fut = receiver.into_future();

        let mut t = task(&mut fut);
        assert!(t.poll().is_pending());

        let h = thread::spawn(move || {
            sender.send(()).unwrap();
        });
        // Cancel the operation.
        let waker = t.into_waker();

        h.join().unwrap();
        task(&mut fut).with_waker(waker).block().unwrap();
    })
}

#[test]
fn cancel_receive_race() {
    mc::run(|| {
        let (sender, receiver) = oneshot::channel();

        let mut fut = receiver.into_future();

        let h = thread::spawn(move || {
            sender.send(()).unwrap();
        });

        let mut recv = task(&mut fut);
        match recv.poll() {
            Poll::Ready(res) => res.unwrap(),
            Poll::Pending => {
                // Cancel the operation.
                drop(recv);

                h.join().unwrap();
                task(fut).block().unwrap();
            }
        }
    })
}

#[test]
fn poll_after_ready() {
    mc::run(|| {
        let (sender, receiver) = oneshot::channel();

        let mut fut = receiver.into_future();

        let h = thread::spawn(move || {
            sender.send(()).unwrap();
        });

        assert_eq!(task(&mut fut).block(), Ok(()));
        assert_eq!(task(&mut fut).block(), Err(RecvError));

        h.join().unwrap();
    });
}
