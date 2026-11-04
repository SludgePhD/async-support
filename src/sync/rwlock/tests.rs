use crate::{
    libstd::*,
    mc,
    sync::RwLock,
    test::{PollExt, task},
};

#[test]
fn smoke() {
    mc::run(|| {
        let lock = RwLock::new(0);

        assert_eq!(*lock.read_blocking(), 0);
        *lock.write_blocking() += 1;
        assert_eq!(*lock.read_blocking(), 1);

        assert_eq!(*task(lock.read()).poll().unwrap_ready(), 1);
        *task(lock.write()).poll().unwrap_ready() += 3;
        assert_eq!(*task(lock.read()).poll().unwrap_ready(), 4);
    });
}

#[test]
#[cfg_attr(loom, ignore = "https://github.com/tokio-rs/loom/issues/423")]
fn try_read_write() {
    mc::run(|| {
        let lock = RwLock::new(0);

        lock.try_read().unwrap();
        *lock.try_write().unwrap() += 100;

        let read = lock.try_read().unwrap();
        assert_eq!(*read, 100);

        lock.try_write().unwrap_err();
        lock.try_read().unwrap();
    });
}

#[test]
fn fairness() {
    mc::run(|| {
        let lock = RwLock::new(0);

        let reader = lock.read_blocking();
        let mut w = task(lock.write());
        assert!(w.poll().is_pending());

        let mut r = task(lock.read());
        assert!(
            r.poll().is_pending(),
            "reader should not be able to starve a waiting writer"
        );
        assert!(!w.was_woken());

        drop(reader);
        assert!(w.was_woken());
        assert!(!r.was_woken());
        *w.block() += 1;
        assert!(r.was_woken());
        assert_eq!(*r.block(), 1);
    })
}

#[test]
fn race_rw() {
    mc::run(|| {
        let lock = Arc::new(RwLock::new(0));

        let w = {
            let lock = lock.clone();
            thread::spawn(move || {
                *task(lock.write()).block() += 1;
            })
        };

        let value = *task(lock.read()).block();
        assert!(value == 0 || value == 1);
        w.join().unwrap();
    });
}
