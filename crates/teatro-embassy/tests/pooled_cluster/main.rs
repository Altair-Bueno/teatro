//! The conformance scenarios between silos and on an executor out of room,
//! on embassy, polled by a pool of futures.

extern crate alloc;

#[path = "../harness/clock.rs"]
mod clock;
#[path = "../harness/pooled.rs"]
mod harness;
#[path = "../harness/pool.rs"]
mod pool;

mod conformance {
    use crate::harness::Harness;

    teatro_conformance::conformance_tests!(Harness, cluster);

    teatro_conformance::conformance_tests!(Harness, room);
}
