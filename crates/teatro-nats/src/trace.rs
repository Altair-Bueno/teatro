//! The NATS errors that end in a bare [`NoReply`](teatro::NoReply), a
//! failed turn or a retry, told where they happen.

use core::fmt::Debug;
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

/// The silo does not listen for a grain of `interface`, because of `reason`.
#[cfg_attr(
    not(feature = "tracing"),
    expect(unused_variables, reason = "only told with tracing")
)]
pub(crate) fn unheard(interface: teatro::runtime::Fingerprint, reason: &'static str) {
    #[cfg(feature = "tracing")]
    tracing::debug!(
        target: "teatro::cluster",
        interface = %crate::headers::hex(interface),
        reason,
        "a grain is not listened for by name, and is found through the directory"
    );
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

/// A request for grain state failed with `error` while the
/// silo was `doing` something.
#[cfg_attr(
    not(feature = "tracing"),
    expect(unused_variables, reason = "only told with tracing")
)]
pub(crate) fn grain(doing: &'static str, error: impl Display) {
    #[cfg(feature = "tracing")]
    tracing::warn!(target: "teatro::grain", doing, %error, "NATS request failed");
}

/// A request about the items of a topic for `subscribers`, which names both,
/// failed with `error` while the silo was `doing` something.
#[cfg_attr(
    not(feature = "tracing"),
    expect(unused_variables, reason = "only told with tracing")
)]
pub(crate) fn topic(doing: &'static str, subscribers: &str, error: impl Display) {
    #[cfg(feature = "tracing")]
    tracing::warn!(
        target: "teatro::grain",
        doing,
        subscribers,
        %error,
        "NATS request failed"
    );
}

/// The span an item of the stream `key` of `topic` is handed out in, which
/// goes on with the trace in `headers` it was published from.
#[cfg(feature = "tracing")]
pub(crate) fn item<S: teatro_silo::Silo>(
    silo: &S,
    topic: &'static str,
    key: &impl Debug,
    headers: Option<&async_nats::HeaderMap>,
) -> tracing::Span {
    let span = tracing::debug_span!(
        target: "teatro::message",
        parent: None,
        "item",
        topic,
        ?key,
    );
    let sender = headers
        .and_then(|headers| headers.get(crate::headers::TRACE))
        .and_then(|trace| trace.as_str().parse().ok());
    if let Some(sender) = sender {
        silo.continue_trace(&span, sender);
    }
    span
}

/// The subscribers of the stream `key` of `topic` could not be read, so its
/// item, handed out for the time given by `deliveries`, comes again later.
#[cfg_attr(
    not(feature = "tracing"),
    expect(unused_variables, reason = "only told with tracing")
)]
pub(crate) fn again(topic: &'static str, key: &impl Debug, deliveries: i64) {
    #[cfg(feature = "tracing")]
    tracing::warn!(
        target: "teatro::grain",
        topic,
        ?key,
        deliveries,
        "the subscribers of a stream could not be read, so its item is handed out again"
    );
}

/// The item under `subject`, of `topic`, could not be decoded.
#[cfg_attr(
    not(feature = "tracing"),
    expect(unused_variables, reason = "only told with tracing")
)]
pub(crate) fn undecodable(topic: &'static str, subject: &str, deliveries: i64) {
    #[cfg(feature = "tracing")]
    tracing::error!(
        target: "teatro::grain",
        topic,
        subject,
        deliveries,
        "an item that could not be decoded is left to other silos"
    );
}

/// The servers did not confirm that an item of the stream `key` of `topic`
/// was handed out.
#[cfg_attr(
    not(feature = "tracing"),
    expect(unused_variables, reason = "only told with tracing")
)]
pub(crate) fn unsettled(topic: &'static str, key: &impl Debug) {
    #[cfg(feature = "tracing")]
    tracing::warn!(
        target: "teatro::grain",
        topic,
        ?key,
        "NATS did not confirm that it knows an item was handed out: \
         it may hand the item out again, unless the type of subscriber was retired"
    );
}
