# `async-support`

**A collection of simple, runtime-agnostic, `async`-capable primitives.**

This library is intended to be used, among other things, by libraries that want to provide both blocking and `async` functionality, but want to avoid pulling in a complex async runtime or a large dependency tree when many of their users may only want the blocking functionality.

`async-support` is lightweight, has no mandatory dependencies, and is generally well-behaved (spawns no background threads, modifies no global state, contains no spinlocks), making it much easier to justify.


## Features

- A mostly complete `async`-capable replacement for `std::sync`.
- Future combinators like `race!` and `join!`.
- Scoped tasks for higher-level concurrency.
- Minimal `block_on` executor with support for external cancellation and custom I/O drivers.
- All types support both `async` and blocking operation.
- All constructions are *cancellation-safe* and *fair*, unless otherwise noted.
- *Intrusive waitlist* for zero-allocation task suspension.
- Model-checked with [loom](https://github.com/tokio-rs/loom).
- No mandatory dependencies.
- Minimal use of `unsafe`.

## Non-Features

- **Performance.** The library hasn't seen much optimization and will likely underperform when
  compared to more mature async runtimes.
- **I/O.** Async I/O requires settling on a specific I/O API (IOCP, `poll(2)`, `io_uring`, etc.),
  a reactor implemented on top of that API, and a mechanism for driving that reactor in a
  background or runtime thread.
- **Timeouts and Timers.** Similar to I/O, managing timers requires some background thread managing
  them.
- **Executor.** This library does not come with a fully-featured executor or task spawning
  mechanism. If more than the included `block_on` executor is needed, a more fully-featured async
  runtime should be used.
