//! What becomes of a frame: what its sender, the silo and whoever waits for its
//! outcome hear of it.

#[cfg(test)]
mod model;

use alloc::boxed::Box;
use alloc::vec::Vec;
use core::fmt;
use core::time::Duration;

use teatro::CallError;
use teatro::system::CallId;
use teatro::system::Continuation;
use teatro::system::Frame;
use teatro::system::Header;
use teatro::system::Kind;
use teatro::system::OneWayId;
use teatro::system::Receive;
use teatro::system::Respond;
use teatro::system::TraceContext;
use teatro::system::Wanted;

use crate::binding::Binding as _;
use crate::binding::Channels as _;
use crate::binding::Silo;
use crate::cluster::BufferOf;
use crate::cluster::Loss;
use crate::cluster::PeerOf;
use crate::cluster::Undeliverable;
use crate::crash::fatal_call;
use crate::delivery::Need;
use crate::delivery::Turn;
use crate::handle::SiloHandle;
use crate::host::ChannelsOf;
use crate::host::Envelope;
use crate::host::Owed;
use crate::host::Reply;
use crate::host::Sink;

/// How this silo knows the call that `header` describes, made by `origin`, or
/// the one-way message that it `sent`, whoever sent that first.
pub(super) fn call_of<S: Silo>(
    silo: &SiloHandle<S>,
    (header, sent): (&Header, Option<OneWayId>),
    origin: &PeerOf<S>,
) -> Option<CallId<PeerOf<S>>> {
    match header.kind {
        Kind::Call(id) => {
            let own = silo.network().is_some_and(|network| network.me == *origin);
            let origin = (!own).then(|| origin.clone());
            Some(CallId { origin, id })
        }
        Kind::Send => {
            let id = sent?.id;
            let origin = Some(silo.network()?.me.clone());
            Some(CallId { origin, id })
        }
        Kind::Outcome | Kind::NoOutcome(_) | Kind::Reply(_) | Kind::NoReply(..) | Kind::Moved => {
            None
        }
    }
}

/// The turn of what [`call_of`] knows, if it is offered, for a header read
/// just now: later, [`turn_until`] takes the end it had then.
pub(crate) fn turn_of<S: Silo>(
    silo: &SiloHandle<S>,
    (header, sent): (&Header, Option<OneWayId>),
    origin: &PeerOf<S>,
) -> Option<Turn<S>> {
    let ends = silo.binding().now().saturating_add(header.leave?);
    turn_until(silo, (header, sent), origin, Some(ends))
}

/// The turn of what [`call_of`] knows, whose leave ends at `ends` if it is
/// offered.
pub(super) fn turn_until<S: Silo>(
    silo: &SiloHandle<S>,
    (header, sent): (&Header, Option<OneWayId>),
    origin: &PeerOf<S>,
    ends: Option<Duration>,
) -> Option<Turn<S>> {
    let ends = ends?;
    let call = call_of(silo, (header, sent), origin)?;
    Some(Turn::of(silo, call, ends))
}

/// Tell the sender of a frame waiting on `receipt` that the silo took it:
/// its grain's mailbox holds it, or the silo answers for it from now on.
pub(crate) fn took<S: Silo>(receipt: Sink<S>) {
    receipt.complete(Ok(Reply(Box::new(()))));
}

/// Tell the peer waiting on `receipt`, if one is, that the silo answers for
/// its frame from now on, before the silo sends that on: whatever becomes of
/// it, whoever waits hears so from this silo. What is left tells the drains
/// waiting for a reply this silo routed, which ask whether it left, and keeps
/// the place of a peer's request among those that the ingress holds: keep it
/// until the frame left or was given up.
pub(super) fn answers_for<S: Silo>(receipt: Sink<S>) -> Sink<S> {
    let Some(waiter) = receipt.waiter() else {
        return receipt;
    };
    took(Sink::<S>::telling(waiter));
    receipt.heard()
}

/// Tell the sender of a frame waiting on `receipt` that the silo is done
/// with it although it gave it up, and the drains waiting for a reply this
/// silo routed that it was lost.
pub(super) fn gave_up<S: Silo>(receipt: Sink<S>) {
    if receipt.owes() {
        receipt.fail(CallError::NoReply);
    } else {
        took(receipt);
    }
}

/// Tell the sender of a frame waiting on `receipt` why the silo did not
/// take it: the frame certainly reached no grain, and never will. The sender
/// then tells whoever waits for an outcome, and this silo nobody.
pub(crate) fn decline<S: Silo>(receipt: Sink<S>, why: crate::Declined) {
    receipt.complete(Ok(Reply(Box::new(why))));
}

/// Trace that the message `header` describes, sent first by `origin`, was
/// given up for `loss`, and [tell](Silo::undelivered) the silo. It hears
/// nothing of an [attempt](Header::is_attempt), which is made again, nor of the
/// outcome of a reminder's firing, which its grain does without. Nor does it
/// hear of a firing, a one-way message that `need` says is expendable: its
/// reminder grain sends it again, or tells of the reminder it gives up. One
/// that could not be decoded is told of, as nobody else says so.
pub(crate) fn lose<S: Silo>(
    silo: &SiloHandle<S>,
    header: Header,
    origin: Option<PeerOf<S>>,
    (need, loss): (Need, Loss),
    to: Option<(&'static str, &dyn fmt::Debug)>,
) {
    let given_up = Undeliverable {
        header,
        origin,
        loss,
        position: None,
    };
    undelivered(silo, need, &given_up, to);
}

/// [`lose`] `frame`, which came back from the peer `from` and never leaves
/// again. A call made here whose grain had no room is not told of: whoever made
/// it hears that it did not run or has no reply, and nobody else has to.
pub(crate) fn lose_returned<S: Silo>(
    silo: &SiloHandle<S>,
    from: &PeerOf<S>,
    frame: &Frame<BufferOf<S>, PeerOf<S>>,
    loss: Loss,
) {
    let origin = frame.peer.as_ref().unwrap_or(from);
    let own =
        call_of(silo, (&frame.header, frame.id), origin).is_some_and(|call| call.origin.is_none());
    if !own || loss != Loss::Full {
        let need = need_of::<S>(frame);
        lose(silo, frame.header, Some(origin.clone()), (need, loss), None);
    }
}

/// [`lose`], with all that is known of the message.
pub(crate) fn undelivered<S: Silo>(
    silo: &SiloHandle<S>,
    need: Need,
    given_up: &Undeliverable<PeerOf<S>>,
    to: Option<(&'static str, &dyn fmt::Debug)>,
) {
    #[cfg(feature = "tracing")]
    crate::trace::lost(given_up, to);
    #[cfg(not(feature = "tracing"))]
    let _: Option<(&'static str, &dyn fmt::Debug)> = to;
    let header = &given_up.header;
    let firing = header.kind == Kind::Send && need == Need::Expendable;
    if header.is_attempt()
        || crate::reminders::is_fired(header)
        || (firing && given_up.loss != Loss::Undecodable)
    {
        return;
    }
    fatal_call("an undelivered hook", || {
        S::undelivered(silo, given_up);
    });
}

/// Give up as `loss` on the frame described by `header`, sent first by
/// `origin`, which is [needed](need_of) or not: the silo hears of it as
/// [`lose`] says, whoever waits on `sink` for its outcome learns whether it
/// may have run, and its sender, on `receipt`, that the silo is done with it.
pub(super) fn give_up<S: Silo>(
    silo: &SiloHandle<S>,
    (header, origin): (Header, &PeerOf<S>),
    (need, loss): (Need, Loss),
    sink: Sink<S>,
    receipt: Sink<S>,
) {
    lose(silo, header, Some(origin.clone()), (need, loss), None);
    gave_up(receipt);
    sink.fail(loss.into());
}

/// Whether `frame` is needed: not a firing, nor the outcome of one, nor a call
/// of the clock, which are sent again or done without.
pub(crate) fn need_of<S: Silo>(frame: &Frame<BufferOf<S>, PeerOf<S>>) -> Need {
    let header = &frame.header;
    let continuation = frame.continuation.as_ref();
    let expendable = match header.kind {
        Kind::Send | Kind::Outcome | Kind::NoOutcome(_) => {
            continuation.is_some_and(|to| to.wanted == Wanted::Acknowledgement)
        }
        Kind::Call(_) => crate::reminders::is_due(header.message),
        Kind::Reply(_) | Kind::NoReply(..) | Kind::Moved => false,
    };
    match header.kind {
        _ if expendable => Need::Expendable,
        Kind::Outcome | Kind::NoOutcome(_) => Need::Outcome,
        Kind::Send | Kind::Call(_) | Kind::Reply(_) | Kind::NoReply(..) | Kind::Moved => {
            Need::Needed
        }
    }
}

/// The frame carrying the outcome of a call to the grain its
/// `continuation` names: the encoded `reply`, or why there is none. `trace` is
/// where it is traced to have been sent from.
pub(crate) fn outcome_frame<S: Silo>(
    continuation: Continuation<BufferOf<S>>,
    reply: Result<BufferOf<S>, CallError>,
    trace: Option<TraceContext>,
) -> Frame<BufferOf<S>, PeerOf<S>> {
    Frame::outcome(continuation, reply, trace, BufferOf::<S>::from(Vec::new()))
}

/// What frames sent from the current span tell whoever traces them.
#[cfg(feature = "tracing")]
pub(crate) fn sender<S: Silo>(silo: &S) -> Option<TraceContext> {
    silo.trace_context(&tracing::Span::current())
}

/// What frames tell whoever traces them: nothing, as this silo does not.
#[cfg(not(feature = "tracing"))]
pub(crate) const fn sender<S: Silo>(_: &S) -> Option<TraceContext> {
    None
}

/// Hand `frame` to the silo's own ingress, as if this silo had received
/// it, without waiting, whatever its peers queue there: from there it
/// reaches its grain here, or the silo holding it. `false` when the silo has
/// no network, or its binding, which may bound even unbounded channels, no
/// room now.
pub(crate) fn route<S: Silo>(silo: &SiloHandle<S>, frame: Frame<BufferOf<S>, PeerOf<S>>) -> bool {
    route_for(silo, frame, Sink::ignore())
}

/// [`route`], telling `receipt` whether the silo handed the frame on: its
/// grain's mailbox holds it, or the link of the silo holding the grain took
/// it.
pub(super) fn route_for<S: Silo>(
    silo: &SiloHandle<S>,
    frame: Frame<BufferOf<S>, PeerOf<S>>,
    receipt: Sink<S>,
) -> bool {
    let Some(network) = silo.network() else {
        return false;
    };
    let from = network.me.clone();
    let received = Receive { from, frame }.into();
    let envelope = Envelope::new((), received, receipt, None);
    ChannelsOf::<S>::try_send(&network.aside, envelope).is_ok()
}

/// Have the silo's own ingress hand `frame`, the answer to a call from `to`,
/// to its link, without waiting. The silo's drains wait on `owed` until the
/// link took it, and hear that it was lost when the binding, which may bound
/// even unbounded channels, has no room now.
pub(super) fn respond<S: Silo>(
    silo: &SiloHandle<S>,
    to: PeerOf<S>,
    frame: Frame<BufferOf<S>, PeerOf<S>>,
    owed: Owed<S>,
) {
    let Some(network) = silo.network() else {
        return;
    };
    let msg = Respond { to, frame }.into();
    let envelope = Envelope::new((), msg, Sink::owing(owed), None);
    let _ingress_full = ChannelsOf::<S>::try_send(&network.aside, envelope);
}
