//! The harness of the conformance suite with the driver polled next
//! to each scenario by a plain pool of futures, on the test [`clock`], which
//! only moves when every task waits.
//!
//! The scenarios send bursts of 20 requests to queues they leave
//! unbounded, and start 20 activations at once, which the binding caps at
//! its channel and task queue capacities, so the suite runs with room for
//! them.

#![expect(
    clippy::redundant_pub_crate,
    reason = "rustc's unreachable_pub asks for pub(crate) on crate-internal items"
)]

use core::future::Future;

use teatro_embassy::Embassy;

use crate::clock;
use crate::pool;

/// Channel and task queue capacity above the suite's largest burst.
const SUITE_CAPACITY: usize = 96;

pub(crate) struct Harness;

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
        pool::run(tasks, test(binding));
    }
}

impl teatro_conformance::reminders::ReminderHarness for Harness {
    const EXACT_CLOCK: bool = true;
}
