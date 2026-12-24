//! What the engine's spans and events share.
//!
//! With the `tracing` feature the engine records a span at debug level for each
//! turn and warns of failed turns and lost messages, under the targets
//! `teatro::message`, `teatro::grain` and `teatro::cluster`. The application
//! sets up the subscriber.
//!
//! A turn whose sender awaits the reply has the sender's span as parent. A
//! one-way message's sender is not the turn's `tracing` parent, since a
//! subscriber keeps parents open; the turn *follows from* it. With the
//! `opentelemetry` feature spans are also linked across silos: see
//! [`trace::opentelemetry`](crate::trace::opentelemetry).

use core::any::type_name;
use core::fmt;

use teatro::Grain;
use teatro::GrainInterface;
use teatro::system::Header;
use teatro::system::TraceContext;
use teatro::system::Undeliverable;
use tracing::Span;
use tracing::field::Empty;

use crate::binding::Silo;

#[cfg(feature = "opentelemetry")]
pub mod opentelemetry;

/// Messages between grains, and the turns handling them.
pub(crate) const MESSAGE: &str = "teatro::message";
/// Activations and their stored state.
pub(crate) const GRAIN: &str = "teatro::grain";
/// The silo, its peers and its directory.
pub(crate) const CLUSTER: &str = "teatro::cluster";

/// How a turn's span relates to the span its message was sent from.
enum Origin {
    /// The sender awaits the reply, so its span outlives the turn.
    Awaited(Span),
    /// The sender does not wait. Its span is no parent: a subscriber keeps
    /// parents open, so grains messaging each other forever would keep every
    /// span they ever opened.
    Followed(Span),
    /// The sender is on another silo.
    Remote(Option<TraceContext>),
}

/// Why a request was sent, travelling with it to its turn.
pub(crate) struct Cause {
    origin: Origin,
    message: Option<Name>,
    peer: Option<alloc::string::String>,
}

/// A message, by its name or, when only a frame told of it, by its
/// fingerprint.
enum Name {
    Known(&'static str),
    Hashed(u64),
}

impl fmt::Display for Name {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Known(name) => f.write_str(name),
            Self::Hashed(hash) => write!(f, "{hash:#018x}"),
        }
    }
}

impl fmt::Debug for Cause {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        if let Some(message) = &self.message {
            write!(f, "{message}")?;
        }
        Ok(())
    }
}

impl Cause {
    /// A request sent from the current span.
    pub(crate) fn here(awaited: bool, message: Option<&'static str>) -> Self {
        let sender = Span::current();
        Self {
            origin: if awaited {
                Origin::Awaited(sender)
            } else {
                Origin::Followed(sender)
            },
            message: message.map(Name::Known),
            peer: None,
        }
    }

    /// The request of the frame that `header` describes, from `origin`,
    /// whose message is `name` when the interface knows it.
    pub(crate) fn frame(
        header: &Header,
        origin: &impl fmt::Debug,
        name: Option<&'static str>,
    ) -> Self {
        Self {
            origin: Origin::Remote(header.trace),
            message: Some(name.map_or(Name::Hashed(header.message.get()), Name::Known)),
            peer: tracing::enabled!(target: MESSAGE, tracing::Level::DEBUG)
                .then(|| alloc::format!("{origin:?}")),
        }
    }

    /// The span of the turn of the grain `key` of `I` this caused on `silo`.
    pub(crate) fn turn<I: GrainInterface, S: Silo>(self, silo: &S, key: &I::Key) -> Span {
        let parent = match &self.origin {
            Origin::Awaited(sender) => sender.id(),
            Origin::Followed(_) | Origin::Remote(_) => None,
        };
        let turn = tracing::debug_span!(
            target: MESSAGE,
            parent: parent,
            "receive",
            grain = I::NAME,
            ?key,
            request = self.message.map(display),
            from = self.peer,
            outcome = Empty,
        );
        match &self.origin {
            Origin::Followed(sender) => follow(silo, &turn, sender),
            Origin::Remote(Some(sender)) => silo.continue_trace(&turn, *sender),
            Origin::Awaited(_) | Origin::Remote(None) => {}
        }
        turn
    }
}

/// Tell that `span` came of `sender`, which does not wait for it.
fn follow<S: Silo>(silo: &S, span: &Span, sender: &Span) {
    if let Some(context) = silo.trace_context(sender) {
        silo.continue_trace(span, context);
    }
    span.follows_from(sender);
}

/// Tell how the turn of `G` that the current span covers ended.
pub(crate) fn handled<G: Grain>(ok: bool) {
    let turn = Span::current();
    if ok {
        turn.record("outcome", "ok");
        return;
    }
    turn.record("outcome", "failed");
    tracing::warn!(
        target: MESSAGE,
        grain = <G::Interface as GrainInterface>::NAME,
        error = type_name::<G::Error>(),
        "turn failed"
    );
}

/// The message of `I` to `key` could not be handed to its grain.
pub(crate) fn undelivered<I: GrainInterface>(key: &I::Key, request: Option<&'static str>) {
    tracing::warn!(target: MESSAGE, grain = I::NAME, ?key, request, "message undelivered");
}

/// The link to `peer` refused a message of `I` to `key`.
pub(crate) fn peer_refused<I: GrainInterface>(key: &I::Key, peer: &impl fmt::Debug) {
    tracing::trace!(target: CLUSTER, grain = I::NAME, ?key, ?peer, "peer refused the message");
}

/// The message that `given_up` describes was dropped, on its way `to` the grain
/// of this name and key, when known.
pub(crate) fn lost(
    given_up: &Undeliverable<impl fmt::Debug>,
    to: Option<(&'static str, &dyn fmt::Debug)>,
) {
    let Undeliverable {
        header,
        origin,
        loss,
        position,
    } = given_up;
    tracing::warn!(
        target: CLUSTER,
        grain = %format_args!("{:#018x}", header.interface.get()),
        to = to.map(|(name, _)| name),
        key = to.map(|(_, key)| tracing::field::debug(key)),
        request = %format_args!("{:#018x}", header.message.get()),
        trace = header.trace.map(display),
        kind = ?header.kind,
        hops = header.hops,
        from = origin.as_ref().map(tracing::field::debug),
        loss = ?loss,
        position,
        "frame lost"
    );
}

/// The span of work a task does on behalf of the current span, which does
/// not wait for it: `request` going to `key` of `I`.
pub(crate) fn detached<I: GrainInterface, S: Silo>(
    silo: &S,
    key: &I::Key,
    request: &'static str,
) -> Span {
    let sent = tracing::debug_span!(
        target: MESSAGE,
        parent: None,
        "tell",
        to = I::NAME,
        ?key,
        request,
    );
    follow(silo, &sent, &Span::current());
    sent
}

/// [`detached`], for the grain `key` of an interface this silo knows only by
/// its fingerprint, `to`.
pub(crate) fn detached_to<S: Silo>(
    silo: &S,
    to: teatro::runtime::Fingerprint,
    key: &dyn fmt::Debug,
    request: &'static str,
) -> Span {
    let sent = tracing::debug_span!(
        target: MESSAGE,
        parent: None,
        "tell",
        to = %format_args!("{:#018x}", to.get()),
        ?key,
        request,
    );
    follow(silo, &sent, &Span::current());
    sent
}
