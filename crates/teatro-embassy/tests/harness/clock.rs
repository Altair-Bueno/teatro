//! The clock of these tests, which moves only when no task can run.
//!
//! `embassy-time` links one time driver into a binary, and here it is its
//! [`MockDriver`]: time stands still until a harness advances it, which it
//! does one [`STEP`] at a time, and only once every task waits. So a wait
//! costs no real time, and a busy machine cannot make one run out.
//!
//! That clock belongs to the process. Two tests at once in one process
//! would move each other's, so these tests count on nextest, which gives
//! each a process of its own.

#![expect(
    clippy::redundant_pub_crate,
    reason = "rustc's unreachable_pub asks for pub(crate) on crate-internal items"
)]

use embassy_time::Duration;
use embassy_time::MockDriver;

/// How far the clock moves at once. The mock driver does not tell when the
/// next timer is due, so timers fire on a multiple of this.
pub(crate) const STEP: Duration = Duration::from_millis(1);

/// The time since the Unix epoch as a suite's silo starts.
pub(crate) const SINCE_EPOCH: core::time::Duration = core::time::Duration::from_hours(500_000);

/// Moves the clock one [`STEP`], waking the timers then due. Call it only
/// when no task can run.
pub(crate) fn advance() {
    MockDriver::get().advance(STEP);
}
