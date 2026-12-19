//! The conformance suite on the embassy binding, with the driver polled by
//! a plain `block_on` next to each scenario.
//!
//! The scenarios send bursts of 20 requests to queues they leave
//! unbounded, and start 20 activations at once, which the binding caps at
//! its channel and task queue capacities, so the suite runs with room for
//! them.

use core::future::Future;
use core::pin::pin;

use futures_executor::block_on;
use futures_util::future::Either;
use futures_util::future::select;
use teatro_embassy::Embassy;
use teatro_embassy::drive;

/// Channel and task queue capacity above the suite's largest burst.
const SUITE_CAPACITY: usize = 48;

struct Harness;

impl teatro_silo::conformance::Harness for Harness {
    type Binding = Embassy<SUITE_CAPACITY, SUITE_CAPACITY>;

    fn entropy() -> u64 {
        getrandom::u64().unwrap_or_default()
    }

    fn run<F, T>(test: F)
    where
        F: FnOnce(Self::Binding) -> T,
        T: Future<Output = ()> + 'static,
    {
        let (binding, tasks) = Embassy::new();
        let test = pin!(test(binding));
        match block_on(select(test, pin!(drive(tasks)))) {
            Either::Left(((), _)) => {}
            Either::Right((never, _)) => match never {},
        }
    }
}

impl teatro_silo::conformance::timers::TimerHarness for Harness {
    type Timers = teatro_embassy::Timers<
        teatro_silo::conformance::timers::BellApi,
        teatro_silo::conformance::timers::BellMail,
    >;
}

teatro_silo::conformance_tests!(Harness);

teatro_silo::timer_tests!(Harness);
