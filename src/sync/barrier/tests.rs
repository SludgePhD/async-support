use crate::{
    libstd::*,
    mc,
    sync::Barrier,
    test::{PollExt, task},
};

#[test]
fn zero_one() {
    let barrier = std::sync::Barrier::new(0);
    assert!(barrier.wait().is_leader());
    assert!(barrier.wait().is_leader());

    let barrier = std::sync::Barrier::new(1);
    assert!(barrier.wait().is_leader());
    assert!(barrier.wait().is_leader());

    mc::run(|| {
        let b = Barrier::new(0);
        assert!(task(b.wait()).poll().unwrap_ready().is_leader());
        assert!(task(b.wait()).poll().unwrap_ready().is_leader());

        let b = Barrier::new(1);
        assert!(task(b.wait()).poll().unwrap_ready().is_leader());
        assert!(task(b.wait()).poll().unwrap_ready().is_leader());
    })
}

#[test]
fn smoke() {
    mc::run(|| {
        let b = Barrier::new(3);

        for _ in 0..5 {
            let mut t1 = task(b.wait());
            assert!(t1.poll().is_pending());
            assert!(t1.poll().is_pending());

            let mut t2 = task(b.wait());
            assert!(!t1.was_woken());

            // (did not poll t2)
            let mut t3 = task(b.wait());
            assert!(t1.was_woken());
            assert!(!t2.was_woken());

            assert!(!t1.poll().unwrap_ready().is_leader());
            assert!(!t2.poll().unwrap_ready().is_leader());
            assert!(t3.poll().unwrap_ready().is_leader());
        }
    });
}

#[test]
fn cancellation() {
    mc::run(|| {
        let b = Barrier::new(3);

        for _ in 0..5 {
            let mut t1 = task(b.wait());
            assert!(t1.poll().is_pending());
            drop(t1);

            let t2 = b.wait();
            drop(t2);

            let mut t3 = task(b.wait());
            assert!(t3.poll().unwrap_ready().is_leader());
        }
    });
}

#[test]
fn reuse() {
    mc::run(|| {
        let b = Barrier::new(2);

        let mut t1 = task(b.wait());
        assert!(t1.poll().is_pending());

        let mut t2 = task(b.wait());
        assert!(t2.poll().unwrap_ready().is_leader());
        assert!(t1.was_woken());

        // Reuse the barrier before resolving `t1`.
        let mut t3 = task(b.wait());
        assert!(t3.poll().is_pending());

        assert!(!t1.poll().unwrap_ready().is_leader());
    });
}

#[test]
fn barrier_race2() {
    mc::builder().preemption_bound(4).run(|| {
        let b = Arc::new(Barrier::new(2));

        // do it twice to test that the existing barrier can be reused
        for _ in 0..2 {
            let h = {
                let b = b.clone();
                thread::spawn(move || task(b.wait()).block())
            };

            let res1 = task(b.wait()).block();
            let res2 = h.join().unwrap();
            assert!(res1.is_leader() != res2.is_leader());
        }
    })
}

#[test]
fn barrier_race3() {
    mc::builder().preemption_bound(2).run(|| {
        let b = Arc::new(Barrier::new(3));

        let h1 = {
            let b = b.clone();
            thread::spawn(move || task(b.wait()).block())
        };
        let h2 = {
            let b = b.clone();
            thread::spawn(move || task(b.wait()).block())
        };

        let res1 = task(b.wait()).block();
        let res2 = h1.join().unwrap();
        let res3 = h2.join().unwrap();
        let leaders =
            res1.is_leader() as usize + res2.is_leader() as usize + res3.is_leader() as usize;
        assert_eq!(leaders, 1);
    })
}
