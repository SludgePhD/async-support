# Changelog

## v0.1.1

This release fixes a variety of small bugs identified by DeepSeek-V4.1-Flash.

### Bug Fixes

- Fix failure to increment the `Semaphore` permit count when permits are returned to a closed semaphore.
- Fix failure to notify a waiting `Semaphore::acquire` future when its waker changes.
- Fix several failures to signal MPMC receivers that the channel is disconnected.
- Fix the `Barrier::wait` future not re-registering with the new `Waker` on poll.
- Fix `block_on::Executor` panicking on extremely large timeouts (now they are treated as infinite instead).
- Fix `block_on::Executor` not always clearing the cancellation flag properly.
- Fix the `task::ScopedJoinHandle::cancel` future resolving before the task is dropped by the executor.
- Fix instances where `Waker::wake` was invoked with a held lock in scope.
  - It is technically allowed for `wake` to poll its task directly, so these situations could deadlock.

### Enhancements

- Implement `Error` for `TryAcquireError`.

## v0.1.0

Initial release.
