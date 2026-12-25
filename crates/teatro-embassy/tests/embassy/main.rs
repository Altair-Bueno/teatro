//! The integration tests of teatro-embassy's binding. The conformance suite
//! has binaries of its own.

extern crate alloc;

mod blocking;
mod capacity;
mod channels;
#[path = "../harness/clock.rs"]
mod clock;
mod cores;
mod described;
mod ends;
#[path = "../harness/pool.rs"]
mod pool;
mod primitives;
mod sleeps;
mod stopping;
mod waiting;
mod waiting_model;
