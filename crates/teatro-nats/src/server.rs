use async_nats::jetstream::Context as JetStream;

/// The header telling what a message did to its subject, rather than giving
/// it a value.
pub(crate) const OPERATION: &str = "KV-Operation";

/// The [`OPERATION`] that leaves nothing under a subject.
///
/// Where a message expires, servers write a marker of their own, which may
/// erase what was written to the subject meanwhile. They do not after
/// this one.
pub(crate) const PURGE: &str = "PURGE";

/// Whether the server the client reached is known to be too old for the
/// store and the directory. A client that has not connected yet knows nothing
/// of it.
pub(crate) fn outdated(jetstream: &JetStream) -> bool {
    let client = jetstream.client();
    client.try_server_info().is_some() && !client.is_server_compatible(2, 14, 0)
}
