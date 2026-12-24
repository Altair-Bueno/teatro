//! The conformance scenarios on recovery, with its reminders and its panics,
//! on a real embassy executor.

extern crate alloc;

#[path = "../harness/clock.rs"]
mod clock;
#[path = "../harness/tasked.rs"]
mod harness;

mod conformance_executor {
    use crate::harness::Harness;

    teatro_conformance::conformance_tests!(Harness, recovery);

    teatro_conformance::reminder_tests!(Harness);
}
