//! Support for model checking.
//!
//! Used by unit tests.

#[cfg(loom)]
mod loom;

#[cfg(miri)]
mod miri;

#[cfg_attr(any(miri, loom), allow(unused))]
mod libtest;

/// Runs a unit test with model checking support.
///
/// Every unit test in this crate has to be wrapped in this function to make it compatible with
/// loom.
/// Alternatively, [`builder()`] can be called to configure the runner.
pub(crate) fn run(f: impl Fn() + Send + Sync + 'static) {
    builder().run(f)
}

pub(crate) fn builder() -> Builder {
    Builder {
        preemption_bound: None,
        libtest_iters: DEFAULT_LIBTEST_ITERS,
        miri_iters: DEFAULT_MIRI_ITERS,
    }
}

const DEFAULT_LIBTEST_ITERS: usize = 1_000;

/// Since miri is very slow, only run tests a handful of times.
const DEFAULT_MIRI_ITERS: usize = 3;

pub(crate) struct Builder {
    preemption_bound: Option<usize>,
    libtest_iters: usize,
    miri_iters: usize,
}

impl Builder {
    /// Configures the loom preemption bound.
    ///
    /// This will configure loom to perform Bounded Model Checking instead of exhaustive model
    /// checking.
    /// Only executions with up to `bound` thread preemptions will be run.
    ///
    /// Does nothing on other backends.
    pub(crate) fn preemption_bound(&mut self, bound: usize) -> &mut Self {
        self.preemption_bound = Some(bound);
        self
    }

    /// Configures the number of test iterations to perform when using the default libtest backend.
    ///
    /// The libtest backend does not perform model checking, but it will run tests multiple times
    /// in an attempt to catch some non-deterministic bugs.
    /// This function can be used to reduce the iteration count for long-running tests.
    pub(crate) fn libtest_iterations(&mut self, iters: usize) -> &mut Self {
        self.libtest_iters = iters;
        self
    }

    pub(crate) fn miri_iterations(&mut self, iters: usize) -> &mut Self {
        self.miri_iters = iters;
        self
    }

    pub(crate) fn run(&self, f: impl Fn() + Send + Sync + 'static) {
        #[cfg(miri)]
        miri::run(self, f);

        #[cfg(loom)]
        loom::run(self, f);

        #[cfg(not(any(miri, loom)))]
        libtest::run(self, f);
    }
}
