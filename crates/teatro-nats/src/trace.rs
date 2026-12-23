//! The NATS errors that end in a bare [`NoReply`](teatro::NoReply), a
//! failed turn or a retry, told where they happen.

use core::fmt::Display;

/// A request for the cluster directory, its upkeep or silo presence failed
/// with `error` while the silo was `doing` something.
#[cfg_attr(
    not(feature = "tracing"),
    expect(unused_variables, reason = "only told with tracing")
)]
pub(crate) fn cluster(doing: &'static str, error: impl Display) {
    #[cfg(feature = "tracing")]
    tracing::warn!(target: "teatro::cluster", doing, %error, "NATS request failed");
}

/// A scan left out a stored grain of the interface `grain`, as it could not
/// be decoded.
#[cfg_attr(
    not(feature = "tracing"),
    expect(unused_variables, reason = "only told with tracing")
)]
pub(crate) fn unreadable(grain: &'static str) {
    #[cfg(feature = "tracing")]
    tracing::error!(
        target: "teatro::grain",
        grain,
        "a stored grain that could not be decoded is left out of a scan"
    );
}

/// A request for grain state or reminders failed with `error` while the
/// silo was `doing` something.
#[cfg_attr(
    not(feature = "tracing"),
    expect(unused_variables, reason = "only told with tracing")
)]
pub(crate) fn grain(doing: &'static str, error: impl Display) {
    #[cfg(feature = "tracing")]
    tracing::warn!(target: "teatro::grain", doing, %error, "NATS request failed");
}
