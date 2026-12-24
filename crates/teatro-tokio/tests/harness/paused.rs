//! The harness of the conformance suite on a current-thread runtime
//! whose clock only moves when every task waits.

#![expect(
    clippy::redundant_pub_crate,
    reason = "rustc's unreachable_pub asks for pub(crate) on crate-internal items"
)]
#![expect(clippy::unwrap_used, reason = "test fixtures fail loudly")]

use core::future::Future;

use teatro_tokio::TokioLocal;
use tokio::runtime::Builder;

pub(crate) struct Harness;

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

impl teatro_conformance::reminders::ReminderHarness for Harness {
    const EXACT_CLOCK: bool = true;
}
