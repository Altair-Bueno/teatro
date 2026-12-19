//! The conformance suite on the local pool binding.

use core::future::Future;

use teatro_std::Local;
use teatro_std::LocalPool;

struct Harness;

impl teatro_silo::conformance::Harness for Harness {
    type Binding = Local;

    fn entropy() -> u64 {
        teatro_std::entropy()
    }

    fn run<F, T>(test: F)
    where
        F: FnOnce(Local) -> T,
        T: Future<Output = ()> + 'static,
    {
        let mut pool = LocalPool::new();
        let binding = Local::new(pool.spawner());
        pool.run_until(test(binding));
    }
}

impl teatro_silo::conformance::timers::TimerHarness for Harness {
    type Timers = teatro_std::Timers<
        teatro_silo::conformance::timers::BellApi,
        teatro_silo::conformance::timers::BellMail,
    >;
}

teatro_silo::conformance_tests!(Harness);

teatro_silo::timer_tests!(Harness);
