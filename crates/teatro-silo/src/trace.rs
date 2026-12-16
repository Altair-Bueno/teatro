//! What the engine's spans and events share: their targets, and how the
//! span of a turn descends from what caused it.

use core::any::type_name;
use core::fmt;
use core::num::NonZeroU64;

use teatro::Grain;
use teatro::GrainInterface;
use teatro::system::Header;
use teatro::system::Loss;
use tracing::Span;
use tracing::field::Empty;
use tracing::field::display;

use crate::binding::Silo;

/// Messages between grains, and the turns handling them.
pub(crate) const MESSAGE: &str = "teatro::message";
/// Activations and their stored state.
pub(crate) const GRAIN: &str = "teatro::grain";
/// The silo, its peers and its directory.
pub(crate) const CLUSTER: &str = "teatro::cluster";
/// Items published on topics.
pub(crate) const TOPIC: &str = "teatro::topic";

/// How a turn's span relates to the span its message was sent from.
enum Origin {
    /// The sender awaits the reply, so its span outlives the turn.
    Awaited(Span),
    /// The sender does not wait. Its span is no parent: a subscriber keeps
    /// parents open, so grains messaging each other forever would keep every
    /// span they ever opened.
    Followed(Span),
    /// The sender is on another silo.
    Remote,
}

/// Why a request was sent, travelling with it to its turn.
pub(crate) struct Cause {
    origin: Origin,
    message: Option<Name>,
    peer: Option<alloc::string::String>,
    id: Option<NonZeroU64>,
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
        if let Some(id) = self.id {
            write!(f, "#{}", Id(id))?;
        }
        Ok(())
    }
}

/// The identity of a message, as spans show it.
pub(crate) struct Id(pub(crate) NonZeroU64);

impl fmt::Display for Id {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{:016x}", self.0)
    }
}

impl Cause {
    /// A request sent from the current span.
    pub(crate) fn here(
        awaited: bool,
        message: Option<&'static str>,
        id: Option<NonZeroU64>,
    ) -> Self {
        let sender = Span::current();
        Self {
            origin: if awaited {
                Origin::Awaited(sender)
            } else {
                Origin::Followed(sender)
            },
            message: message.map(Name::Known),
            peer: None,
            id,
        }
    }

    /// The request of the frame that `header` describes, from `origin`.
    pub(crate) fn frame(header: &Header, origin: &impl fmt::Debug) -> Self {
        Self {
            origin: Origin::Remote,
            message: Some(Name::Hashed(header.message.get())),
            peer: tracing::enabled!(target: MESSAGE, tracing::Level::DEBUG)
                .then(|| alloc::format!("{origin:?}")),
            id: header.trace,
        }
    }

    /// The span of the turn of the grain `key` of `I` this caused.
    pub(crate) fn turn<I: GrainInterface>(self, key: &I::Key) -> Span {
        let parent = match &self.origin {
            Origin::Awaited(sender) => sender.id(),
            Origin::Followed(_) | Origin::Remote => None,
        };
        let turn = tracing::debug_span!(
            target: MESSAGE,
            parent: parent,
            "turn",
            grain = I::NAME,
            ?key,
            request = self.message.map(display),
            msg = self.id.map(|id| display(Id(id))),
            from = self.peer,
            outcome = Empty,
        );
        if let Origin::Followed(sender) = &self.origin {
            turn.follows_from(sender);
        }
        turn
    }
}

/// The identity of a message about to be sent from the current span, shown
/// in its `msg` field; `None` when nobody records it.
pub(crate) fn identify<S: Silo>(silo: &S) -> Option<NonZeroU64> {
    let id = mint(silo);
    if let Some(id) = id {
        Span::current().record("msg", display(Id(id)));
    }
    id
}

/// The identity of a message about to be sent, `None` when nobody records
/// it.
pub(crate) fn mint<S: Silo>(silo: &S) -> Option<NonZeroU64> {
    if tracing::enabled!(target: MESSAGE, tracing::Level::DEBUG) {
        silo.trace_id()
    } else {
        None
    }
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

/// The frame that `header` describes, sent first by `origin`, was dropped.
pub(crate) fn lost(header: &Header, origin: &impl fmt::Debug, loss: Loss) {
    tracing::warn!(
        target: CLUSTER,
        grain = %format_args!("{:#018x}", header.interface.get()),
        request = %format_args!("{:#018x}", header.message.get()),
        msg = header.trace.map(|id| display(Id(id))),
        kind = ?header.kind,
        hops = header.hops,
        from = ?origin,
        loss = ?loss,
        "frame lost"
    );
}

/// The span of work a task does on behalf of the current span, which does
/// not wait for it: `request` going to `key` of `I`.
pub(crate) fn detached<I: GrainInterface>(
    key: &I::Key,
    request: &'static str,
    id: Option<NonZeroU64>,
) -> Span {
    let sent = tracing::debug_span!(
        target: MESSAGE,
        parent: None,
        "send",
        to = I::NAME,
        ?key,
        request,
        msg = id.map(|id| display(Id(id))),
    );
    sent.follows_from(Span::current());
    sent
}
