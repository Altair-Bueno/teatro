//! The conformance suite on the embassy binding, with the driver polled next
//! to each scenario by a plain pool of futures, on the test [`clock`], which
//! only moves when every task waits.
//!
//! The scenarios send bursts of 20 requests to queues they leave
//! unbounded, and start 20 activations at once, which the binding caps at
//! its channel and task queue capacities, so the suite runs with room for
//! them.

use core::future::Future;

use teatro_embassy::Embassy;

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
        clock::run(tasks, test(binding));
    }
}

impl teatro_conformance::timers::TimerHarness for Harness {
    const EXACT_CLOCK: bool = true;
}

teatro_conformance::conformance_tests!(Harness);

teatro_conformance::timer_tests!(Harness);
