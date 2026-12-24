//! The conformance scenarios on recovery, with its reminders and its panics,
//! on a tokio runtime with a paused clock.

extern crate alloc;

#[path = "../harness/paused.rs"]
mod harness;

mod conformance_paused {
    use crate::harness::Harness;

    teatro_conformance::conformance_tests!(Harness, recovery);

    teatro_conformance::reminder_tests!(Harness);

    teatro_conformance::panic_tests!(Harness);

    teatro_conformance::fair_tests!(Harness);
}
