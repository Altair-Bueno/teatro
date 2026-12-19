//! The conformance suite on the local binding, on a current-thread runtime
//! whose clock only moves when every task waits.

#![expect(clippy::unwrap_used, reason = "test fixtures fail loudly")]

use core::future::Future;

use teatro_tokio::TokioLocal;
use tokio::runtime::Builder;

struct Harness;

impl teatro_silo::conformance::Harness for Harness {
    type Binding = TokioLocal;

    fn entropy() -> u64 {
        teatro_tokio::entropy()
    }

    fn run<F, T>(test: F)
    where
        F: FnOnce(TokioLocal) -> T,
        T: Future<Output = ()> + 'static,
    {
        let runtime = Builder::new_current_thread()
            .enable_all()
            .start_paused(true)
            .build()
            .unwrap();
        let binding = TokioLocal::new(runtime.handle().clone());
        let driver = binding.clone();
        runtime.block_on(driver.run_until(test(binding)));
    }
}

impl teatro_silo::conformance::timers::TimerHarness for Harness {
    type Timers = teatro_tokio::Timers<
        teatro_silo::conformance::timers::BellApi,
        teatro_silo::conformance::timers::BellMail,
    >;
}

teatro_silo::conformance_tests!(Harness);

teatro_silo::timer_tests!(Harness);
