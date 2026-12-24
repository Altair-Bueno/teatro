//! The clock of a silo.

/// Capability: read a clock.
///
/// The one capability outside the grain model, because reading the time is
/// too frequent and too cheap to be worth a message. The silo picks the
/// clock: a wall clock in the cloud, a monotonic tick counter on a
/// microcontroller without a real-time clock. Grains that need a specific one
/// bound `Instant`, for example `C: Clock<Instant = MyTimestamp>`.
pub trait Clock {
    /// A point in time on this clock.
    type Instant: Copy + Ord;

    /// The current time.
    fn now(&self) -> Self::Instant;
}
