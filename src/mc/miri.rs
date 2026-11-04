use super::Builder;

pub(super) fn run(b: &Builder, f: impl Fn()) {
    for _ in 0..b.miri_iters {
        f();
    }
}
