//! The reply side: what a turn owes and holds, and the sink its outcome goes
//! to.

use alloc::boxed::Box;
use core::any::Any;
use core::time::Duration;

use derive_where::derive_where;
use teatro::CallError;
use teatro::runtime::Acknowledgement;
use teatro::system::Continuation;
use teatro::system::Wanted;

use crate::binding::Channels as _;
use crate::binding::Silo;
use crate::cluster::Berth;
use crate::cluster::BufferOf;
use crate::cluster::Counted;
use crate::cluster::PeerOf;
use crate::delivery::Need;
use crate::delivery::Turn;
use crate::handle::SiloHandle;
use crate::handle::Waiting;
use crate::host::ChannelsOf;
use crate::host::ReceiptSender;
use crate::host::ReplyReceiver;
use crate::host::ReplySender;
use crate::host::Waiter;

/// A reply on its way back to its caller, before it is downcast to the
/// reply type of its message.
#[derive_where(Debug)]
#[derive_where(skip_inner)]
pub struct Reply(pub(crate) Box<dyn Any + Send>);

/// What becomes of the outcome of a request whose caller does not await
/// it: a message to another grain, or a frame back to another silo.
pub(crate) trait Proceed<S: Silo>: Send {
    /// Hand on `outcome`. Drains wait on `owed` until it left the silo: only
    /// an outcome [encoded for the wire](Sink::wire) is owed to any.
    fn proceed(
        self: Box<Self>,
        silo: &SiloHandle<S>,
        outcome: Result<Reply, CallError>,
        owed: Owed<S>,
    );

    /// [`proceed`](Self::proceed), when the link that brought the request may
    /// carry the outcome back in what it answers, which it waits for on
    /// `answer`.
    fn answer(
        self: Box<Self>,
        silo: &SiloHandle<S>,
        outcome: Result<Reply, CallError>,
        owed: Owed<S>,
        answer: ReceiptSender<S>,
    ) {
        drop(answer);
        self.proceed(silo, outcome, owed);
    }

    /// Where the outcome goes, encoded for a frame, when the request
    /// crosses to another silo; `None` when it cannot.
    fn continuation(&self, silo: &SiloHandle<S>) -> Option<Continuation<BufferOf<S>>>;

    /// What the outcome is to tell of the request.
    fn wanted(&self) -> Wanted {
        Wanted::Reply
    }

    /// Whether the request is [expendable](Sink::expendable).
    fn expendable(&self) -> bool {
        self.wanted() == Wanted::Acknowledgement
    }

    /// The silo whose call this answers, and the call's correlation id,
    /// when the outcome is the reply to a call from another silo.
    fn caller(&self) -> Option<(PeerOf<S>, u64)> {
        None
    }

    /// When that silo's caller stops waiting, if it said so.
    fn ends(&self) -> Option<Duration> {
        None
    }
}

impl<S: Silo, F: FnOnce(&SiloHandle<S>, Result<Reply, CallError>, Owed<S>) + Send> Proceed<S>
    for F
{
    fn proceed(
        self: Box<Self>,
        silo: &SiloHandle<S>,
        outcome: Result<Reply, CallError>,
        owed: Owed<S>,
    ) {
        self(silo, outcome, owed);
    }

    fn continuation(&self, _: &SiloHandle<S>) -> Option<Continuation<BufferOf<S>>> {
        None
    }
}

pub(crate) type Continue<S> = Box<dyn Proceed<S>>;

/// Held by a request the silo's ingress took in, then by its reply, while they
/// are on their way through the silo, for its drains to wait for: an error sent
/// on it tells them that the reply was lost. A channel for replies, as those
/// move between threads wherever a [`Sink`] does.
pub(crate) type Hold<S> = ReplySender<S>;

/// Ends once every holder of its [`Hold`] let go of it.
pub(crate) type Released<S> = ReplyReceiver<S>;

/// A reply to another silo that did not leave yet, which holds up the
/// silo's drains: until it is [settled](Self::settle), or dropped before
/// then, which tells them that the reply was lost, unless its grain does
/// without it.
pub(crate) struct Owed<S: Silo>(Option<Hold<S>>, Need);

impl<S: Silo> Owed<S> {
    /// The reply to a request that holds up drains through `held`, and is
    /// lost if it does not leave, as `need` says.
    pub(crate) const fn to(held: Hold<S>, need: Need) -> Self {
        Self(Some(held), need)
    }

    /// The reply left the silo: let the drains go.
    pub(super) fn settle(mut self) {
        self.0 = None;
    }
}

impl<S: Silo> Drop for Owed<S> {
    fn drop(&mut self) {
        if let Self(Some(held), Need::Needed | Need::Outcome) = self {
            let _told_already = ChannelsOf::<S>::try_send(held, Err(CallError::NoReply));
        }
    }
}

/// How a caller waits for a reply that may come from another silo.
#[derive_where::derive_where(Clone, Copy)]
pub(super) struct Calling<S: Silo> {
    decode: crate::cluster::Decoder<S>,
    /// When it stops waiting.
    ends: Duration,
    /// The place of its call in the order of all calls, once it asked to leave.
    place: Option<u64>,
    /// Whether the request is [expendable](Sink::expendable).
    expendable: bool,
}

/// An outcome that crosses a link.
pub(super) struct Crossing<S: Silo> {
    /// What holds up the silo's drains until the outcome left.
    held: Hold<S>,
    /// Where the link that brought the call waits for the reply, to put it into
    /// its answer.
    answer: Option<ReceiptSender<S>>,
}

pub(super) enum Outcome<S: Silo> {
    Ignore,
    Await(ReplySender<S>, Option<Calling<S>>),
    /// A peer awaits, unless it heard already. The request has its place once
    /// it is one of those that the ingress may hold.
    Counted(Option<Waiter<S>>, Option<Counted<S>>),
    Owe(Owed<S>),
    Board(ReplySender<S>, Waiting<S>, Berth<PeerOf<S>>),
    Offer(ReplySender<S>, Box<Turn<S>>),
    Continue(Waiting<S>, Continue<S>, Option<Crossing<S>>),
}

impl<S: Silo> Outcome<S> {
    /// `need` says whether the outcome is missed, should it cross a link and
    /// never leave.
    fn deliver(self, outcome: Result<Reply, CallError>, need: Need) {
        match self {
            Self::Ignore => {}
            Self::Await(sender, _) => {
                let _gone = ChannelsOf::<S>::try_send(&sender, outcome);
            }
            Self::Counted(waiter, place) => {
                // Whoever hears finds the place free.
                drop(place);
                if let Some(waiter) = waiter {
                    waiter.tell(outcome);
                }
            }
            Self::Owe(reply) => {
                let ingress_took = outcome.as_ref().is_ok_and(|taken| taken.0.is::<()>());
                if ingress_took || crate::delivery::took(&outcome) {
                    reply.settle();
                }
            }
            Self::Board(sender, silo, berth) => {
                if !crate::delivery::took(&outcome)
                    && let Some(silo) = silo.hold()
                {
                    crate::delivery::give_back(&silo, berth, false);
                }
                let _gone = ChannelsOf::<S>::try_send(&sender, outcome);
            }
            Self::Offer(sender, turn) => {
                let refused = crate::delivery::refused(&outcome);
                let taken = crate::delivery::took(&outcome);
                let heard = ChannelsOf::<S>::try_send(&sender, outcome).is_ok();
                // A link that took the call gives its turn back, and whoever
                // hears that it was refused has the turn again.
                if taken || (refused && heard) {
                    turn.hand();
                } else if !refused {
                    turn.lose();
                }
            }
            Self::Continue(silo, next, crossing) => {
                // Without the silo, neither a grain nor a link of it is left to
                // take the outcome.
                let Some(silo) = silo.hold() else {
                    return;
                };
                let (held, answer) = crossing.map_or((None, None), |crossing| {
                    (Some(crossing.held), crossing.answer)
                });
                let owed = Owed(held, need);
                match answer {
                    Some(answer) => next.answer(&silo, outcome, owed, answer),
                    None => next.proceed(&silo, outcome, owed),
                }
            }
        }
    }
}

/// Where the outcome of a request goes once its turn is saved.
///
/// A sink dropped without an outcome answers [`CallError::NoReply`], so a
/// request lost anywhere in the silo, such as in a closed mailbox, still
/// answers its caller. Whoever gives up a request that certainly never ran
/// says so with [`fail`](Self::fail).
pub(crate) struct Sink<S: Silo> {
    outcome: Option<Outcome<S>>,
}

impl<S: Silo> Sink<S> {
    /// A request the engine sends for its own sake, or an acknowledgement:
    /// nobody misses it.
    pub(crate) const fn nobody() -> Self {
        Self { outcome: None }
    }

    /// A one-way message: nobody waits.
    pub(crate) const fn ignore() -> Self {
        Self {
            outcome: Some(Outcome::Ignore),
        }
    }

    /// A caller awaits the reply.
    pub(crate) const fn awaiting(sender: ReplySender<S>) -> Self {
        Self {
            outcome: Some(Outcome::Await(sender, None)),
        }
    }

    /// `waiter` awaits whether the silo takes the frame it brought.
    pub(crate) fn telling(waiter: Waiter<S>) -> Self {
        let outcome = match waiter {
            Waiter::Receipt(sender) => Outcome::Await(sender, None),
            answer @ Waiter::Answer(_) => Outcome::Counted(Some(answer), None),
        };
        Self {
            outcome: Some(outcome),
        }
    }

    /// A caller awaits the reply until `ends`, which `decode` reads back when
    /// it comes from another silo. The caller of an `expendable` request asks
    /// again.
    pub(crate) const fn calling(
        sender: ReplySender<S>,
        decode: crate::cluster::Decoder<S>,
        ends: Duration,
        expendable: bool,
    ) -> Self {
        Self {
            outcome: Some(Outcome::Await(
                sender,
                Some(Calling {
                    decode,
                    ends,
                    place: None,
                    expendable,
                }),
            )),
        }
    }

    /// Nobody awaits whether a link, or the silo's ingress, takes the reply
    /// `owed`, but the silo's drains hear of it.
    pub(crate) const fn owing(owed: Owed<S>) -> Self {
        Self {
            outcome: Some(Outcome::Owe(owed)),
        }
    }

    /// A caller awaits whether a link takes the frame that holds the place
    /// `berth`: unless the link took it, the place comes back.
    pub(crate) fn boarded(
        sender: ReplySender<S>,
        silo: &SiloHandle<S>,
        berth: Berth<PeerOf<S>>,
    ) -> Self {
        Self {
            outcome: Some(Outcome::Board(sender, silo.waiting(), berth)),
        }
    }

    /// A caller awaits whether a link takes the call offered on `turn`: once
    /// the link refused it, the turn comes back, from the caller if it hears
    /// so, and from here if it is gone.
    pub(crate) fn offered(sender: ReplySender<S>, turn: Turn<S>) -> Self {
        Self {
            outcome: Some(Outcome::Offer(sender, Box::new(turn))),
        }
    }

    /// The outcome becomes a message to another grain.
    pub(crate) fn then(silo: &SiloHandle<S>, next: Continue<S>) -> Self {
        Self {
            outcome: Some(Outcome::Continue(silo.waiting(), next, None)),
        }
    }

    /// The reply crosses a link back to a caller on another silo: the turn
    /// encodes it, and `next` sends it. It holds up the silo's drains
    /// through `held` until it left, or until the sink is released.
    pub(crate) fn wire(silo: &SiloHandle<S>, next: Continue<S>, held: Hold<S>) -> Self {
        let crossing = Crossing { held, answer: None };
        Self {
            outcome: Some(Outcome::Continue(silo.waiting(), next, Some(crossing))),
        }
    }

    /// Have the reply that crosses a link go into what the link waiting on
    /// `answer` tells the caller's silo. Without one it goes in a frame of its
    /// own, and a link that waited stops waiting.
    pub(crate) fn answer_on(&mut self, answer: Option<ReceiptSender<S>>) {
        if let Some(Outcome::Continue(_, _, Some(crossing))) = &mut self.outcome {
            crossing.answer = answer;
        }
    }

    /// Have what a peer awaits take `place` among the requests that the
    /// ingress holds, until the outcome is told. It is free again at once when
    /// no peer waits.
    pub(super) fn count(&mut self, place: Counted<S>) {
        self.outcome = match self.outcome.take() {
            Some(Outcome::Await(sender, _)) => {
                Some(Outcome::Counted(Some(Waiter::Receipt(sender)), Some(place)))
            }
            Some(Outcome::Counted(Some(waiter), None)) => {
                Some(Outcome::Counted(Some(waiter), Some(place)))
            }
            other => other,
        };
    }

    /// The caller has its reply: what is left tells nobody, and keeps the place
    /// of the request among those that the ingress holds.
    pub(crate) fn heard(mut self) -> Self {
        let outcome = match self.outcome.take() {
            Some(Outcome::Counted(_, Some(place))) => Outcome::Counted(None, Some(place)),
            Some(
                Outcome::Ignore
                | Outcome::Counted(_, None)
                | Outcome::Await(..)
                | Outcome::Owe(_)
                | Outcome::Board(..)
                | Outcome::Offer(..)
                | Outcome::Continue(..),
            )
            | None => Outcome::Ignore,
        };
        Self {
            outcome: Some(outcome),
        }
    }

    /// Whether the turn encodes its reply for the wire.
    pub(crate) const fn is_wire(&self) -> bool {
        matches!(self.outcome, Some(Outcome::Continue(_, _, Some(_))))
    }

    /// What holds up the silo's drains for a request the ingress gets back, as
    /// made by [`owing`](Self::owing): it goes on holding them.
    pub(crate) fn into_held(mut self) -> Option<Hold<S>> {
        match self.outcome.take() {
            Some(Outcome::Owe(mut owed)) => owed.0.take(),
            Some(
                Outcome::Ignore
                | Outcome::Await(..)
                | Outcome::Counted(..)
                | Outcome::Board(..)
                | Outcome::Offer(..)
                | Outcome::Continue(..),
            )
            | None => None,
        }
    }

    /// Whether the outcome tells if a reply left, as made by
    /// [`owing`](Self::owing).
    pub(crate) const fn owes(&self) -> bool {
        matches!(self.outcome, Some(Outcome::Owe(_)))
    }

    /// Who awaits whether the silo takes a frame, if anybody still does.
    pub(crate) fn waiter(&self) -> Option<Waiter<S>> {
        match &self.outcome {
            Some(Outcome::Await(sender, _)) => Some(Waiter::Receipt(sender.clone())),
            Some(Outcome::Counted(waiter, _)) => waiter.clone(),
            Some(
                Outcome::Ignore
                | Outcome::Owe(_)
                | Outcome::Board(..)
                | Outcome::Offer(..)
                | Outcome::Continue(..),
            )
            | None => None,
        }
    }

    /// Where the link that brought a call waits for the reply too, if it does.
    pub(crate) fn answer(&self) -> Option<ReceiptSender<S>> {
        let Some(Outcome::Counted(Some(Waiter::Answer(sender)), _)) = &self.outcome else {
            return None;
        };
        Some(sender.clone())
    }

    /// The channel a caller awaits the reply on, if one does.
    pub(crate) fn awaited(&self) -> Option<ReplySender<S>> {
        match &self.outcome {
            Some(Outcome::Await(sender, _)) => Some(sender.clone()),
            Some(
                Outcome::Ignore
                | Outcome::Counted(..)
                | Outcome::Owe(_)
                | Outcome::Board(..)
                | Outcome::Offer(..)
                | Outcome::Continue(..),
            )
            | None => None,
        }
    }

    /// Whether nobody waits for the outcome, as for a one-way message.
    pub(crate) const fn ignored(&self) -> bool {
        matches!(self.outcome, Some(Outcome::Ignore))
    }

    /// Whether nobody learns that the request never ran by waiting for it:
    /// a one-way message, or one whose outcome becomes another.
    pub(crate) fn unwatched(&self) -> bool {
        self.ignored() || (self.continues() && self.caller().is_none())
    }

    /// Whether a caller awaits the reply.
    #[cfg(feature = "tracing")]
    pub(super) const fn awaits(&self) -> bool {
        matches!(
            self.outcome,
            Some(
                Outcome::Await(..)
                    | Outcome::Counted(Some(_), _)
                    | Outcome::Board(..)
                    | Outcome::Offer(..)
            )
        )
    }

    /// Whether the outcome becomes a message to another grain.
    pub(crate) const fn continues(&self) -> bool {
        matches!(self.outcome, Some(Outcome::Continue(..)))
    }

    /// Where the outcome goes, encoded for a frame to another silo.
    pub(crate) fn continuation(&self, silo: &SiloHandle<S>) -> Option<Continuation<BufferOf<S>>> {
        match &self.outcome {
            Some(Outcome::Continue(_, next, _)) => next.continuation(silo),
            Some(
                Outcome::Ignore
                | Outcome::Await(..)
                | Outcome::Counted(..)
                | Outcome::Owe(_)
                | Outcome::Board(..)
                | Outcome::Offer(..),
            )
            | None => None,
        }
    }

    /// What the outcome is to tell of the request.
    pub(crate) fn wanted(&self) -> Wanted {
        match &self.outcome {
            Some(Outcome::Continue(_, next, _)) => next.wanted(),
            Some(
                Outcome::Ignore
                | Outcome::Await(..)
                | Outcome::Counted(..)
                | Outcome::Owe(_)
                | Outcome::Board(..)
                | Outcome::Offer(..),
            )
            | None => Wanted::Reply,
        }
    }

    /// Whether giving the request up is no loss, as whoever sent it sends it
    /// again, or does without: a firing, the outcome of one, a
    /// [`Due`](crate::reminders::Due), or what the engine sends for its own sake.
    /// So giving one up does not cut a drain short, unless it is still under
    /// way as the window passes. A firing is given up as soon as no silo can
    /// host its grain, and stays in its table to fire again.
    pub(crate) fn expendable(&self) -> bool {
        match &self.outcome {
            None => true,
            Some(Outcome::Await(_, calling)) => calling.is_some_and(|calling| calling.expendable),
            Some(Outcome::Continue(_, next, _)) => next.expendable(),
            Some(
                Outcome::Ignore
                | Outcome::Counted(..)
                | Outcome::Owe(_)
                | Outcome::Board(..)
                | Outcome::Offer(..),
            ) => false,
        }
    }

    /// How the reply a caller awaits is read back from another silo, when
    /// the caller said.
    pub(crate) fn decoder(&self) -> Option<crate::cluster::Decoder<S>> {
        match &self.outcome {
            Some(Outcome::Await(_, calling)) => calling.map(|calling| calling.decode),
            Some(
                Outcome::Ignore
                | Outcome::Counted(..)
                | Outcome::Owe(_)
                | Outcome::Board(..)
                | Outcome::Offer(..)
                | Outcome::Continue(..),
            )
            | None => None,
        }
    }

    /// The silo whose call the outcome answers, and the call's correlation
    /// id, when it is the reply to a call from another silo.
    pub(crate) fn caller(&self) -> Option<(PeerOf<S>, u64)> {
        match &self.outcome {
            Some(Outcome::Continue(_, next, _)) => next.caller(),
            Some(
                Outcome::Ignore
                | Outcome::Await(..)
                | Outcome::Counted(..)
                | Outcome::Owe(_)
                | Outcome::Board(..)
                | Outcome::Offer(..),
            )
            | None => None,
        }
    }

    /// When whoever awaits the reply, here or on another silo, stops waiting,
    /// if that is known.
    pub(crate) fn ends(&self) -> Option<Duration> {
        match &self.outcome {
            Some(Outcome::Await(_, calling)) => calling.map(|calling| calling.ends),
            Some(Outcome::Continue(_, next, _)) => next.ends(),
            Some(
                Outcome::Ignore
                | Outcome::Counted(..)
                | Outcome::Owe(_)
                | Outcome::Board(..)
                | Outcome::Offer(..),
            )
            | None => None,
        }
    }

    /// The place of the call whose caller awaits the reply, if it asked to
    /// leave before.
    pub(crate) fn place(&self) -> Option<u64> {
        match &self.outcome {
            Some(Outcome::Await(_, calling)) => calling.and_then(|calling| calling.place),
            Some(
                Outcome::Ignore
                | Outcome::Counted(..)
                | Outcome::Owe(_)
                | Outcome::Board(..)
                | Outcome::Offer(..)
                | Outcome::Continue(..),
            )
            | None => None,
        }
    }

    /// The call has `place`, which it keeps when it asks to leave again.
    pub(crate) const fn keep_place(&mut self, place: u64) {
        if let Some(Outcome::Await(_, Some(calling))) = &mut self.outcome {
            calling.place = Some(place);
        }
    }

    /// Drop the sink without answering: someone else answers its caller.
    pub(crate) fn release(mut self) {
        self.outcome = None;
    }

    pub(crate) fn complete(mut self, outcome: Result<Reply, CallError>) {
        self.deliver(outcome);
    }

    /// Answer that the request's turn ended without handling it, as
    /// [`failed`] tells.
    pub(crate) fn turn_failed(self) {
        let outcome = failed(self.wanted());
        self.complete(outcome);
    }

    fn deliver(&mut self, outcome: Result<Reply, CallError>) {
        let need = Need::of(self);
        if let Some(sink) = self.outcome.take() {
            sink.deliver(outcome, need);
        }
    }

    /// Answer that no reply will come, `error` telling whether the request
    /// may have run.
    pub(crate) fn fail(self, error: CallError) {
        self.complete(Err(error));
    }
}

impl<S: Silo> Drop for Sink<S> {
    fn drop(&mut self) {
        self.deliver(Err(CallError::NoReply));
    }
}

/// The outcome of a request whose turn ended without handling it: whoever
/// wants an acknowledgement learns that, and anyone else gets no reply.
pub(crate) fn failed(wanted: Wanted) -> Result<Reply, CallError> {
    match wanted {
        Wanted::Reply => Err(CallError::NoReply),
        Wanted::Acknowledgement => Ok(Reply(Box::new(Acknowledgement::Failed))),
    }
}

#[cfg(test)]
mod tests {
    use super::Calling;
    use super::Sink;
    use crate::activator::model::Node;
    use crate::host::ReplySender;

    /// Every request in a mailbox has a sink.
    #[test]
    fn what_a_reply_in_an_answer_needs_makes_no_sink_bigger() {
        let caller = size_of::<(ReplySender<Node>, Option<Calling<Node>>)>();
        assert_eq!(size_of::<Sink<Node>>(), caller);
    }
}
