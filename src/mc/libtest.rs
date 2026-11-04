//! The "default" model checking backend is used to run regular unit tests, and doesn't really do
//! any model checking.

use super::Builder;

pub(super) fn run(b: &Builder, f: impl Fn()) {
    for _ in 0..b.libtest_iters {
        f();
    }
}
