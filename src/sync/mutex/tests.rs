use crate::{block_on, libstd::*, mc, sync::mutex::Mutex, test::task};

#[test]
fn lock_race_2() {
    // Race 2 threads to increment a value (exhaustive check).
    mc::run(|| {
        let m = Arc::new(Mutex::new(0));

        let h = {
            let m = m.clone();
            thread::spawn(move || {
                let mut guard = task(m.lock()).block();
                *guard += 10;
            })
        };

        let mut guard = task(m.lock()).block();
        *guard += 1;
        drop(guard);

        h.join().unwrap();

        assert_eq!(*task(m.lock()).block(), 11);
    })
}

#[test]
fn lock_race_3() {
    // Race 3 threads to increment a value (bounded model).
    mc::builder()
        .preemption_bound(3)
        .libtest_iterations(10_000)
        .run(|| {
            let m = Arc::new(Mutex::new(0));

            let handles: [_; 2] = [100, 20].map(|i| {
                let m = m.clone();
                thread::spawn(move || {
                    let mut guard = block_on(m.lock());
                    *guard += i;
                })
            });

            let mut guard = block_on(m.lock());
            *guard += 3;
            drop(guard);

            for h in handles {
                h.join().unwrap();
            }

            assert_eq!(*block_on(m.lock()), 123);
        })
}

#[test]
#[cfg_attr(loom, ignore = "loom unwraps poisoned mutexes automatically")]
fn antidote() {
    mc::run(|| {
        let m = Arc::new(Mutex::new(100));

        let h = {
            let m = m.clone();
            thread::spawn(move || {
                std::panic::catch_unwind(move || {
                    let mut guard = block_on(m.lock());
                    *guard += 23;
                    std::panic::resume_unwind(Box::new("poison"));
                })
                .unwrap_err();
            })
        };

        h.join().unwrap();

        let guard = block_on(m.lock());
        assert_eq!(*guard, 123);
    })
}

#[test]
fn try_lock() {
    mc::run(|| {
        let m = Mutex::new(0);

        *m.try_lock().unwrap() += 1;

        let guard = task(m.lock()).block();
        m.try_lock().unwrap_err();
        assert_eq!(*guard, 1);
    });
}

#[test]
fn try_lock_race() {
    mc::run(|| {
        let m = Arc::new(Mutex::new(0));

        let h = {
            let m = m.clone();
            thread::spawn(move || match m.try_lock() {
                Ok(mut g) => *g += 1,
                Err(_) => {}
            })
        };

        let mut guard = task(m.lock()).block();
        *guard += 10;
        drop(guard);

        h.join().unwrap();

        let val = *task(m.lock()).block();
        assert!(val == 10 || val == 11);
    });
}
