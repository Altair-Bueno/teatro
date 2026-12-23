//! The conformance suite on the local binding, on a current-thread runtime.

#![expect(clippy::unwrap_used, reason = "test fixtures fail loudly")]

use core::future::Future;
use core::time::Duration;

use teatro_conformance::crashes;
use teatro_fixtures::part;
use teatro_fixtures::rerun;
use teatro_fixtures::tell;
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
        let runtime = Builder::new_current_thread().enable_all().build().unwrap();
        let binding = TokioLocal::new(runtime.handle().clone());
        let driver = binding.clone();
        runtime.block_on(driver.run_until(test(binding)));
    }
}

impl teatro_conformance::timers::TimerHarness for Harness {}

teatro_conformance::conformance_tests!(Harness);

teatro_conformance::timer_tests!(Harness);

teatro_conformance::panic_tests!(Harness);

teatro_conformance::fair_tests!(Harness);

/// How long the process may take that a panic is to end, on a busy machine.
const WITHIN: Duration = Duration::from_secs(60);

/// A panic in a write turn ends the process: that turn is neither saved nor
/// answered, and the one before it stays both.
#[test]
fn a_panicking_write_turn_ends_the_process() {
    if part().is_some() {
        return <Harness as teatro_conformance::Harness>::run(|binding| {
            crashes::a_panicking_write_turn::<Harness>(binding, tell)
        });
    }
    let path = concat!(module_path!(), "::a_panicking_write_turn_ends_the_process");
    let ended = rerun(path, "panic", WITHIN);
    assert!(
        ended.aborted() && ended.stderr.contains(crashes::BLOWN),
        "{ended:?}"
    );
    assert_eq!(ended.told(), crashes::TOLD);
}
