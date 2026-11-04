use super::Builder;

pub(super) fn run(b: &Builder, f: impl Fn() + Send + Sync + 'static) {
    let mut loom = loom::model::Builder::new();
    loom.preemption_bound = b.preemption_bound;
    loom.check(f);
}
