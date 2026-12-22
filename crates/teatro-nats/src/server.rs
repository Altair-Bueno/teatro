/// The header telling what a message did to its subject, rather than giving
/// it a value.
pub(crate) const OPERATION: &str = "KV-Operation";

/// The [`OPERATION`] that leaves nothing under a subject.
///
/// Where a message expires, servers write a marker of their own, which may
/// erase what was written to the subject meanwhile. They do not after
/// this one.
pub(crate) const PURGE: &str = "PURGE";
