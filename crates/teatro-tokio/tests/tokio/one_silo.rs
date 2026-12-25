//! The integration tests of teatro-tokio's grains on one silo. The other
//! programs of this directory hold the rest, and the conformance suite has
//! binaries of its own.

extern crate alloc;

mod blocking;
mod companions;
mod crashes;
mod ends;
mod epoch;
mod keys;
mod reminders;
mod seed;
mod shared;
mod sleeps;
mod stopping;
mod two_executors;
