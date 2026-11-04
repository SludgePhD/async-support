use core::{
    future::{pending, ready},
    pin::Pin,
    task::{Context, Poll},
};

use crate::{
    future::{join, race, race_biased, try_join},
    libstd::{Arc, Mutex},
    mc,
    sync::oneshot,
    test::task,
};

#[test]
fn pinned() {
    // The combinators should compile successfully with `!Unpin` futures.
    mc::run(|| {
        async fn ready<T>(t: T) -> T {
            t
        }

        assert_eq!(task(join!(ready(1), ready(2))).poll(), Poll::Ready((1, 2)));
        assert_eq!(task(race!(ready(1), ready(1))).poll(), Poll::Ready(1));
        assert_eq!(
            task(race_biased!(ready(1), ready(1))).poll(),
            Poll::Ready(1)
        );
        assert_eq!(
            task(try_join!(ready(Ok::<_, ()>(1)))).poll(),
            Poll::Ready(Ok(1))
        );
    });
}

///////////////////////////////////////
/////////////// join! /////////////////
///////////////////////////////////////

#[test]
fn join_smoke() {
    mc::run(|| {
        assert_eq!(task(join!(ready(123))).block(), 123);
        assert_eq!(task(join!(ready(123),)).block(), 123);

        let mut t = task(join!(ready(1), pending::<String>()));
        assert!(t.poll().is_pending());
        assert!(t.poll().is_pending());
        assert!(t.poll().is_pending());
        drop(t);

        let (send, recv) = oneshot::channel();
        let mut t = task(join!(ready(1), recv.recv()));
        assert_eq!(t.poll(), Poll::Pending);
        assert_eq!(t.poll(), Poll::Pending);
        assert!(!t.was_woken());
        send.send(456).unwrap();
        assert!(t.was_woken());
        assert_eq!(t.poll(), Poll::Ready((1, Ok(456))));
        drop(t);

        task(async {
            let out = join!(ready(1), ready(2)).await;
            assert_eq!(out, (1, 2));

            let out = join!(ready(1), &mut ready(2),).await;
            assert_eq!(out, (1, 2));

            let mut f1 = ready(1);
            let mut f2 = ready(2);
            let join = join!(&mut f1, &mut f2);
            assert_eq!(join.await, (1, 2));
        })
        .block();
    });
}

#[test]
fn poll_order() {
    mc::run(|| {
        struct Order(usize, Arc<Mutex<Vec<usize>>>);

        impl Future for Order {
            type Output = ();

            fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
                const MAX_PENDING_POLLS: usize = 6;
                let mut g = self.1.lock().unwrap();
                g.push(self.0);
                if g.len() > MAX_PENDING_POLLS {
                    Poll::Ready(())
                } else {
                    cx.waker().wake_by_ref();
                    Poll::Pending
                }
            }
        }

        let poll_orders = Arc::new(Mutex::new(Vec::new()));
        let mut join = task(join!(
            Order(0, poll_orders.clone()),
            Order(1, poll_orders.clone()),
            Order(2, poll_orders.clone()),
        ));
        // On every `poll`, the starting future should be shifted to the next future in the list.
        assert_eq!(join.poll(), Poll::Pending);
        assert_eq!(&*poll_orders.lock().unwrap(), &[0, 1, 2]);
        assert_eq!(join.poll(), Poll::Pending);
        assert_eq!(&*poll_orders.lock().unwrap(), &[0, 1, 2, 1, 2, 0]);
        assert!(join.poll().is_ready());
        assert_eq!(&*poll_orders.lock().unwrap(), &[0, 1, 2, 1, 2, 0, 2, 0, 1]);
    });
}

///////////////////////////////////////
///////////// try_join! ///////////////
///////////////////////////////////////

#[test]
fn try_join_smoke() {
    mc::run(|| {
        assert_eq!(
            task(try_join!(ready(Ok(0)), ready(Ok(1)))).poll(),
            Poll::Ready(Ok::<_, ()>((0, 1)))
        );
        assert_eq!(
            task(try_join!(ready(Ok(0)), ready(Err::<i32, _>(1)))).poll(),
            Poll::Ready(Err(1))
        );
        assert_eq!(
            task(try_join!(
                pending::<Result<i32, i32>>(),
                ready(Err::<i32, _>(1)),
            ))
            .poll(),
            Poll::Ready(Err(1))
        );
        assert_eq!(
            task(try_join!(ready(Err::<i32, _>(0)), ready(Ok(1)))).poll(),
            Poll::Ready(Err(0))
        );
        assert_eq!(
            task(try_join!(
                ready(Err::<&str, _>(0)),
                pending::<Result<i32, _>>(),
            ))
            .poll(),
            Poll::Ready(Err(0))
        );

        let (send, recv) = oneshot::channel();
        let mut t = task(try_join!(ready(Ok(1)), recv.recv()));
        assert_eq!(t.poll(), Poll::Pending);
        assert_eq!(t.poll(), Poll::Pending);
        assert!(!t.was_woken());
        send.send(456).unwrap();
        assert!(t.was_woken());
        assert_eq!(t.poll(), Poll::Ready(Ok((1, 456))));
        drop(t);

        let (send, recv) = oneshot::channel::<u8>();
        let mut t = task(try_join!(ready(Ok(1)), recv.recv()));
        assert_eq!(t.poll(), Poll::Pending);
        assert_eq!(t.poll(), Poll::Pending);
        assert!(!t.was_woken());
        drop(send);
        assert!(t.was_woken());
        assert_eq!(t.poll(), Poll::Ready(Err(oneshot::RecvError)));
        drop(t);

        async fn _inference<T1, T2, E, E2>(
            f1: impl Future<Output = Result<T1, E>>,
            f2: impl Future<Output = Result<T2, E>>,
        ) -> Result<(T1, T2), E2>
        where
            E2: From<E>,
        {
            let (t1, t2) = try_join!(f1, f2).await?;
            Ok((t1, t2))
        }
    });
}

///////////////////////////////////////
/////////////// race! /////////////////
///////////////////////////////////////

#[test]
fn race_smoke() {
    mc::run(|| {
        assert_eq!(task(race!(ready(0))).block(), 0);
        assert_eq!(task(race!(pending(), ready(0))).block(), 0);
        assert_eq!(task(race!(ready(0), pending())).block(), 0);
        assert_eq!(task(race!(pending(), ready(0), pending())).block(), 0);

        let mut t = task(race!(pending::<i32>()));
        assert_eq!(t.poll(), Poll::Pending);
        assert_eq!(t.poll(), Poll::Pending);
        drop(t);

        let (send, recv) = oneshot::channel();
        let mut t = task(race!(pending(), recv.recv()));
        assert_eq!(t.poll(), Poll::Pending);
        assert_eq!(t.poll(), Poll::Pending);
        send.send(123).unwrap();
        assert!(t.was_woken());
        assert_eq!(t.poll(), Poll::Ready(Ok(123)));
    });
}

/// When all futures are ready, a random one will "win".
#[test]
fn random() {
    mc::builder()
        .libtest_iterations(1)
        .miri_iterations(1)
        .run(|| {
            let mut seen = [false; 3];
            while seen != [true; _] {
                let out = task(race!(ready(0), ready(1), ready(2))).block();
                seen[out] = true;
            }
        });
}

///////////////////////////////////////
//////////// race_biased! /////////////
///////////////////////////////////////

#[test]
fn smoke_race_biased() {
    mc::run(|| {
        assert_eq!(task(race_biased!(ready(0), ready(1))).block(), 0);
        assert_eq!(task(race_biased!(pending(), ready(1))).block(), 1);
        assert_eq!(task(race_biased!(ready(0), pending())).block(), 0);

        let mut t = task(race_biased!(pending::<i32>()));
        assert_eq!(t.poll(), Poll::Pending);
        assert_eq!(t.poll(), Poll::Pending);
        drop(t);

        let (send, recv) = oneshot::channel();
        let mut t = task(race_biased!(pending(), recv.recv()));
        assert_eq!(t.poll(), Poll::Pending);
        assert_eq!(t.poll(), Poll::Pending);
        send.send(123).unwrap();
        assert!(t.was_woken());
        assert_eq!(t.poll(), Poll::Ready(Ok(123)));
    });
}

#[test]
fn race_biased_poll_order() {
    mc::builder()
        .libtest_iterations(1)
        .miri_iterations(1)
        .run(|| {
            let mut seen = [false; 3];
            for _ in 0..100 {
                let out = task(race_biased!(ready(0), ready(1), ready(2))).block();
                seen[out] = true;
            }
            assert_eq!(seen, [true, false, false]);
        });
}
