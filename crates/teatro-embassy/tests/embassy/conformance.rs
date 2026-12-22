//! The conformance suite on the embassy binding, with the driver polled next
//! to each scenario by a plain pool of futures, on the test [`clock`], which
//! only moves when every task waits.
//!
//! The scenarios send bursts of 20 requests to queues they leave
//! unbounded, and start 20 activations at once, which the binding caps at
//! its channel and task queue capacities, so the suite runs with room for
//! them.

use core::future::Future;
use core::time::Duration;

use teatro_conformance::crashes;
use teatro_embassy::Embassy;
use teatro_fixtures::part;
use teatro_fixtures::rerun;
use teatro_fixtures::tell;

use crate::clock;

/// Channel and task queue capacity above the suite's largest burst.
const SUITE_CAPACITY: usize = 64;

struct Harness;

impl teatro_conformance::Harness for Harness {
    type Binding = Embassy<SUITE_CAPACITY, SUITE_CAPACITY>;

    fn seed() -> teatro_silo::Seed {
        teatro_silo::Seed::from_bytes([0x7e; 16])
    }

    fn run<F, T>(test: F)
    where
        F: FnOnce(Self::Binding) -> T,
        T: Future<Output = ()> + 'static,
    {
        let (binding, tasks) = Embassy::new();
        let binding = binding.with_since_epoch(clock::SINCE_EPOCH);
        clock::run(tasks, test(binding));
    }
}

impl teatro_conformance::timers::TimerHarness for Harness {
    const EXACT_CLOCK: bool = true;
}

teatro_conformance::conformance_tests!(Harness);

teatro_conformance::timer_tests!(Harness);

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
