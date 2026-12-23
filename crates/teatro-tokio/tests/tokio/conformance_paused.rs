//! The conformance suite on the local binding, on a current-thread runtime
//! whose clock only moves when every task waits.

#![expect(clippy::unwrap_used, reason = "test fixtures fail loudly")]

use core::future::Future;

use teatro_tokio::TokioLocal;
use tokio::runtime::Builder;

struct Harness;

impl teatro_conformance::Harness for Harness {
    type Binding = TokioLocal;

    fn seed() -> teatro_silo::Seed {
        teatro_silo::Seed::from_bytes([0x7e; 16])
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

impl teatro_conformance::timers::TimerHarness for Harness {
    const EXACT_CLOCK: bool = true;
}

teatro_conformance::conformance_tests!(Harness);

teatro_conformance::timer_tests!(Harness);

teatro_conformance::panic_tests!(Harness);

teatro_conformance::fair_tests!(Harness);
