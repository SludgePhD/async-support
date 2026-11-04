use core::{
    mem,
    pin::Pin,
    task::{Context, Poll},
};

// FIXME: ideally the combinators would accept any `IntoFuture`, but that doesn't appear to be
// implementable very easily

/// Polls multiple futures concurrently, returning a tuple of their results.
///
/// [`join!`] is the complement to [`race!`].
///
/// `join!(a, b).await` is mostly equivalent to `(a.await, b.await)`, but with the important
/// distinction that [`join!`] polls all futures concurrently, whereas normal use of `.await`
/// only polls one future at a time.
/// This allows [`join!`] to complete faster, since all futures can make progress independently,
/// rather than in sequence.
///
/// [`join!`] does not specify the precise order in which the futures will be polled.
/// Currently, [`join!`] will attempt to vary which of the futures is polled first, in an effort
/// to avoid starvation.
///
/// # Cancellation Safety
///
/// Unlike [`race!`] and [`try_join!`], [`join!`] will never actively cancel any of the futures
/// passed to it.
///
/// ⚠️ However, [`join!`] is only cancellation-safe when all futures passed to it are *join-safe*
/// (mere *cancellation safety* is not enough).
///
/// This is because [`join!`] can be in a "partially completed" state, where some of the joined
/// futures have finished, while others haven't.
/// If the [`join!`] future is dropped in this state, the pending futures will be cancelled,
/// but the completed work cannot be undone, and so has to simply be dropped.
///
/// Therefore, [`join!`] does not meet the definition of *cancellation-safe* provided in the
/// [crate documentation][crate], unless the futures are specifically *join-safe*.
///
/// [`join!`]: macro@crate::future::join
/// [`try_join!`]: macro@crate::future::try_join
/// [`race!`]: macro@crate::future::race
/// [`Pending`]: core::task::Poll::Pending
/// [`mpmc::Receiver::recv`]: crate::sync::mpmc::Receiver::recv
///
/// # Examples
///
/// ```
/// # async_support::block_on(async {
/// use async_support::future::join;
/// use core::future::ready;
///
/// let out = join!(ready(123), ready("hello")).await;
/// assert_eq!(out, (123, "hello"));
/// # })
/// ```
#[doc(hidden)]
#[macro_export]
macro_rules! __join {
    ( $($future:expr),+ $(,)? ) => {
        $crate::__futures_combinator!(
            call: [ $crate::__join_impl ],
            pos: [ 0 ; ],
            inputs: [ $($future),+ ],
            collect: [],
        )
    };
}

/// Polls multiple fallible futures concurrently, returning a tuple of their results, or an error.
///
/// All futures passed to [`try_join!`] have to resolve to [`Result<T, E>`] (the `T` is allowed
/// to differ between futures, but `E` must be the same for all of them).
/// If any of the futures resolves to [`Err`], [`try_join!`] will short-circuit and immediately
/// yield the error.
/// Otherwise, [`try_join!`] will yield a tuple of results.
///
/// If multiple of the provided futures yield [`Err`] at the same time, only one of them will be
/// forwarded.
///
/// # Cancellation Safety
///
/// ⚠️ Like [`race!`], **[`try_join!`] will cancel all other futures** when one of them yields an
/// error.
/// All futures passed to it must be cancellation-safe.
///
/// ⚠️ Like [`join!`], [`try_join!`] is **not** cancellation-safe, unless all futures passed to it
/// are *join-safe* (mere *cancellation safety* is not enough).
///
/// [`join!`]: macro@crate::future::join
/// [`try_join!`]: macro@crate::future::try_join
/// [`race!`]: macro@crate::future::race
///
/// # Examples
///
/// ```
/// # async_support::block_on(async {
/// use async_support::future::try_join;
/// use core::future::{pending, ready};
///
/// let res: Result<(i32, &str), ()> = try_join!(ready(Ok(1)), ready(Ok("hello"))).await;
/// assert_eq!(res, Ok((1, "hello")));
///
/// let res: Result<(i32, &str), ()> = try_join!(ready(Ok(1)), ready(Err(()))).await;
/// assert_eq!(res, Err(()));
///
/// let res: Result<(i32, &str), ()> = try_join!(pending(), ready(Err(()))).await;
/// assert_eq!(res, Err(()));
/// # })
/// ```
#[doc(hidden)]
#[macro_export]
macro_rules! __try_join {
    ( $($future:expr),+ $(,)? ) => {
        $crate::__futures_combinator!(
            call: [ $crate::__try_join_impl ],
            pos: [ 0 ; ],
            inputs: [ $($future),+ ],
            collect: [],
        )
    };
}

/// Polls multiple futures concurrently, until one of them completes.
///
/// [`race!`] is the complement to [`join!`].
///
/// All futures passed to [`race!`] must yield the same output type.
///
/// # Cancellation Safety
///
/// ⚠️ When one of the futures completes, **[`race!`] will cancel all other futures**, so all
/// futures passed to [`race!`] must be cancellation-safe.
///
/// Only one of the futures will be driven to completion, and its result will be returned by
/// the [`race!`] future.
///
/// # Fairness
///
/// [`race!`] will poll all provided futures in a (somewhat) random order.
/// This ensures that, if one of the futures is *always* ready to deliver its result, it will not
/// starve the other futures in the list when [`race!`] is used in a loop.
///
/// For a version of [`race!`] that will prioritize earlier futures in the list, see
/// [`race_biased!`].
///
/// # Examples
///
/// ```
/// # async_support::block_on(async {
/// use async_support::future::race;
/// use core::future::{pending, ready};
///
/// let out = race!(pending(), ready(2)).await;
/// assert_eq!(out, 2);
///
/// let out = race!(ready(1), pending()).await;
/// assert_eq!(out, 1);
/// # })
/// ```
///
/// [`race!`]: macro@crate::future::race
/// [`race_biased!`]: macro@crate::future::race_biased
/// [`join!`]: macro@crate::future::join
#[doc(hidden)]
#[macro_export]
macro_rules! __race {
    ( $($future:expr),+ $(,)? ) => {
        $crate::__futures_combinator!(
            call: [ $crate::__race_impl ],
            pos: [ 0 ; ],
            inputs: [ $($future),+ ],
            collect: [],
        )
    };
}

/// Polls multiple futures concurrently, until one of them completes (left-biased).
///
/// [`race_biased!`] works almost identically to [`race!`], but will always poll its futures in the
/// order they were specified.
/// This makes it *left-biased*, prioritizing the earlier futures in the list over later ones.
///
/// While this behavior may lead to starvation, it can be used to deliberately prioritize one job
/// over others.
///
/// # Cancellation Safety
///
/// ⚠️ Like [`race!`], **[`race_biased!`] will cancel all other futures** when one of them
/// completes.
///
/// # Fairness
///
/// [`race_biased!`] is deliberately **not** fair, and will always poll the futures in the order
/// they were specified.
///
/// # Examples
///
/// In this example, [`race_biased!`] is guaranteed to always yield 1.
/// [`race!`] will randomize which future to poll first, and so it might yield 1 or 2.
///
/// ```
/// # async_support::block_on(async {
/// use async_support::future::race_biased;
/// use core::future::{pending, ready};
///
/// let out = race_biased!(ready(1), ready(2)).await;
/// assert_eq!(out, 1);
/// # })
/// ```
///
/// [`race!`]: macro@crate::future::race
/// [`race_biased!`]: macro@crate::future::race_biased
/// [`join!`]: macro@crate::future::join
#[doc(hidden)]
#[macro_export]
macro_rules! __race_biased {
    ( $($future:expr),+ $(,)? ) => {
        $crate::__futures_combinator!(
            call: [ $crate::__race_biased_impl ],
            pos: [ 0 ; ],
            inputs: [ $($future),+ ],
            collect: [],
        )
    };
}

#[doc(hidden)]
#[macro_export]
macro_rules! __futures_combinator {
    (
        call: [ $($macro:tt)+ ],
        pos: [ $pos_int:expr ; $($cur_pos:tt)* ],
        inputs: [ $next:expr $(, $future:expr)* ],
        collect: [ $( ( $fut:expr; $fpos_int:expr; $($fpos:tt)* ) )* ],
    ) => {
        $crate::__futures_combinator!(
            call: [ $($macro)+ ],
            pos: [ $pos_int + 1 ; $($cur_pos)* _ ],
            inputs: [ $($future),* ],
            collect: [ $( ($fut; $fpos_int; $($fpos)*) )* ($next; $pos_int; $($cur_pos)* ) ],
        )
    };
    (
        call: [ $($macro:tt)+ ],
        pos: [ $pos_int:expr ; $($cur_pos:tt)* ],
        inputs: [],
        collect: [ $( ( $fut:expr; $fpos_int:expr; $($fpos:tt)* ) )* ],
    ) => {
        $($macro)+!(
            count: $pos_int,
            futures: [ $(
                {
                    future: $fut,
                    index: $fpos_int,
                    underscores: [ $($fpos)* ],
                }
            ),* ],
        )
    };
}

#[doc(hidden)]
#[macro_export]
macro_rules! __race_impl {
    (
        count: $count:expr,
        futures: [ $( {
            future: $future:expr,
            index: $index:expr,
            underscores: [ $($underscores:tt)* ],
        } ),* ],
    ) => {
        // The actual expansion.
        // We use an `async` block to hide the `PollFn` type; it is not part of the API.
        async {
            const NUM_FUTURES: usize = $count;

            let mut futures = ( $( ::core::pin::pin!($future), )* );
            let start = $crate::__rng::next() as usize % NUM_FUTURES; // (biased, yes, but not by much)

            ::core::future::poll_fn(|cx| {
                // First, poll futures >= start
                $(
                    if $index >= start {
                        let ( $($underscores,)* fut, .. ) = &mut futures;
                        let fut = ::core::pin::Pin::as_mut(fut);
                        if let ::core::task::Poll::Ready(item) = ::core::future::Future::poll(fut, cx) {
                            return ::core::task::Poll::Ready(item);
                        }
                    }
                )*
                // Second, poll futures < start
                $(
                    if $index < start {
                        let ( $($underscores,)* fut, .. ) = &mut futures;
                        let fut = ::core::pin::Pin::as_mut(fut);
                        if let ::core::task::Poll::Ready(item) = ::core::future::Future::poll(fut, cx) {
                            return ::core::task::Poll::Ready(item);
                        }
                    }
                )*

                ::core::task::Poll::Pending
            }).await
        }
    };
}

#[doc(hidden)]
#[macro_export]
macro_rules! __race_biased_impl {
    (
        count: $count:expr,
        futures: [ $( {
            future: $future:expr,
            index: $index:expr,
            underscores: [ $($underscores:tt)* ],
        } ),* ],
    ) => {
        // The actual expansion.
        // We use an `async` block to hide the `PollFn` type; it is not part of the API.
        async {
            let mut futures = ( $( ::core::pin::pin!($future), )* );

            ::core::future::poll_fn(|cx| {
                $(
                    let ( $($underscores,)* fut, .. ) = &mut futures;
                    let fut = ::core::pin::Pin::as_mut(fut);
                    if let ::core::task::Poll::Ready(item) = ::core::future::Future::poll(fut, cx) {
                        return ::core::task::Poll::Ready(item);
                    }
                )*

                ::core::task::Poll::Pending
            }).await
        }
    };
}

#[doc(hidden)]
#[macro_export]
macro_rules! __join_impl {
    (
        count: $count:expr,
        futures: [ $( {
            future: $future:expr,
            index: $index:expr,
            underscores: [ $($underscores:tt)* ],
        } ),* ],
    ) => {
        // The actual expansion.
        // We use an `async` block to hide the `PollFn` type; it is not part of the API.
        async {
            const NUM_FUTURES: usize = $count;

            let mut futures = ( $(
                $crate::future::combinators::JoinFuture::Future(::core::pin::pin!($future)),
            )* );
            let mut start = 0;

            ::core::future::poll_fn(|cx| {
                let mut done = true;

                // First, poll futures >= start
                $(
                    if $index >= start {
                        let ( $($underscores,)* fut, .. ) = &mut futures;
                        done &= fut.poll(cx).is_ready();
                    }
                )*
                // Second, poll futures < start
                $(
                    if $index < start {
                        let ( $($underscores,)* fut, .. ) = &mut futures;
                        done &= fut.poll(cx).is_ready();
                    }
                )*

                if !done {
                    start += 1;
                    if start >= NUM_FUTURES {
                        start = 0;
                    }
                    return ::core::task::Poll::Pending;
                }

                ::core::task::Poll::Ready((
                    $(
                        {
                            let ( $($underscores,)* fut, ..) = &mut futures;
                            fut.take_output()
                        }
                    ),*
                ))
            }).await
        }
    };
}

#[doc(hidden)]
#[macro_export]
macro_rules! __try_join_impl {
    (
        count: $count:expr,
        futures: [ $( {
            future: $future:expr,
            index: $index:expr,
            underscores: [ $($underscores:tt)* ],
        } ),* ],
    ) => {
        // The actual expansion.
        // We use an `async` block to hide the `PollFn` type; it is not part of the API.
        async {
            const NUM_FUTURES: usize = $count;

            let mut futures = ( $(
                $crate::future::combinators::TryJoinFuture::Future(::core::pin::pin!($future)),
            )* );
            let mut start = 0;

            ::core::future::poll_fn(|cx| {
                let mut done = true;

                // First, poll futures >= start
                $(
                    if $index >= start {
                        let ( $($underscores,)* fut, .. ) = &mut futures;
                        match fut.try_poll(cx) {
                            ::core::result::Result::Ok(poll) => done &= poll.is_ready(),
                            ::core::result::Result::Err(e) => return ::core::task::Poll::Ready(::core::result::Result::Err(e)),
                        }
                    }
                )*
                // Second, poll futures < start
                $(
                    if $index < start {
                        let ( $($underscores,)* fut, .. ) = &mut futures;
                        match fut.try_poll(cx) {
                            ::core::result::Result::Ok(poll) => done &= poll.is_ready(),
                            ::core::result::Result::Err(e) => return ::core::task::Poll::Ready(::core::result::Result::Err(e)),
                        }
                    }
                )*

                if !done {
                    start += 1;
                    if start >= NUM_FUTURES {
                        start = 0;
                    }
                    return ::core::task::Poll::Pending;
                }

                ::core::task::Poll::Ready(::core::result::Result::Ok((
                    $(
                        {
                            let ( $($underscores,)* fut, ..) = &mut futures;
                            fut.take_output()
                        }
                    ),*
                )))
            }).await
        }
    };
}

#[allow(missing_debug_implementations)]
pub enum JoinFuture<'a, F: Future> {
    Future(Pin<&'a mut F>),
    Done(F::Output),
    Empty,
}

impl<'a, F: Future> JoinFuture<'a, F> {
    pub fn take_output(&mut self) -> F::Output {
        match mem::replace(self, JoinFuture::Empty) {
            JoinFuture::Done(output) => output,
            _ => unreachable!(),
        }
    }

    pub fn poll(&mut self, cx: &mut Context<'_>) -> Poll<()> {
        match self {
            JoinFuture::Future(pin) => match pin.as_mut().poll(cx) {
                Poll::Ready(output) => {
                    *self = JoinFuture::Done(output);
                    Poll::Ready(())
                }
                Poll::Pending => Poll::Pending,
            },
            JoinFuture::Done(_) => Poll::Ready(()), // ensure we don't panic when polling after `Ready`
            JoinFuture::Empty => unreachable!(),
        }
    }
}

#[allow(missing_debug_implementations)]
pub enum TryJoinFuture<'a, F: Future<Output = Result<T, E>>, T, E> {
    Future(Pin<&'a mut F>),
    Done(T),
    Empty,
}

impl<'a, F: Future<Output = Result<T, E>>, T, E> TryJoinFuture<'a, F, T, E> {
    pub fn take_output(&mut self) -> T {
        match mem::replace(self, TryJoinFuture::Empty) {
            TryJoinFuture::Done(output) => output,
            _ => unreachable!(),
        }
    }

    pub fn try_poll(&mut self, cx: &mut Context<'_>) -> Result<Poll<()>, E> {
        let poll = match self {
            TryJoinFuture::Future(pin) => match pin.as_mut().poll(cx) {
                Poll::Ready(output) => {
                    *self = TryJoinFuture::Done(output?);
                    Poll::Ready(())
                }
                Poll::Pending => Poll::Pending,
            },
            TryJoinFuture::Done(_) => Poll::Ready(()), // ensure we don't panic when polling after `Ready`
            TryJoinFuture::Empty => unreachable!(),
        };
        Ok(poll)
    }
}
