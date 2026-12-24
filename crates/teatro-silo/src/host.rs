use alloc::boxed::Box;
use alloc::vec::Vec;
use core::any::Any;
use core::fmt;
use core::future::Future;
use core::hash::Hash;
use core::mem;
use core::pin::Pin;
use core::pin::pin;
use core::time::Duration;

use derive_where::derive_where;
use futures_util::future::Either;
use futures_util::future::join;
use futures_util::future::join_all;
use futures_util::future::select;
use hashbrown::HashMap;
use teatro::CallError;
use teatro::GrainInterface;
use teatro::Message;
use teatro::runtime::Acknowledgement;
use teatro::runtime::Encode;
use teatro::runtime::Fingerprint;
use teatro::runtime::Mailboxes;
use teatro::system::Continuation;
use teatro::system::Eligible;
use teatro::system::Unrunnable;
use teatro::system::Wanted;

use crate::activator::ActivatorApi;
use crate::attempt::Attempted;
use crate::attempt::held;
use crate::backlog::Glance;
use crate::binding::Binding;
use crate::binding::Capacity;
use crate::binding::Channels;
use crate::binding::Route;
use crate::binding::Silo;
use crate::channel::Routed;
use crate::channel::Routing;
use crate::cluster::Berth;
use crate::cluster::BufferOf;
use crate::cluster::CodecOf;
use crate::cluster::Counted;
use crate::cluster::FrameSize;
use crate::cluster::PeerOf;
use crate::cluster::Served;
use crate::cluster::encode;
use crate::config::Deferral;
use crate::config::DrainConfig;
use crate::delivery::Need;
use crate::delivery::Turn;
use crate::spawner::Refused;
#[cfg(feature = "tracing")]
use crate::trace::Cause;

/// A reply on its way back to its caller, before it is downcast to the
/// reply type of its message.
#[derive_where(Debug)]
#[derive_where(skip_inner)]
pub struct Reply(pub(crate) Box<dyn Any + Send>);

pub(crate) type ChannelsOf<S> = <<S as Silo>::Binding as Binding>::Channels;
/// Sending end of the channel carrying a reply back to its caller.
pub type ReplySender<S> = <ChannelsOf<S> as Channels>::Sender<Result<Reply, CallError>>;

/// Receiving end of the channel carrying a reply back to its caller.
pub type ReplyReceiver<S> = <ChannelsOf<S> as Channels>::Receiver<Result<Reply, CallError>>;

/// Sending end of a grain's mailbox, carrying requests `R`.
pub type Mailbox<I, S, R = <I as GrainInterface>::Request> =
    <ChannelsOf<S> as Channels>::Sender<Envelope<I, S, R>>;

/// Receiving end of a grain's mailbox, carrying requests `R`.
pub type Inbox<I, S, R = <I as GrainInterface>::Request> =
    <ChannelsOf<S> as Channels>::Receiver<Envelope<I, S, R>>;

/// What the mailboxes of grains of `I` carry on silo `S`.
pub type Mail<I, S> = <S as Route<I>>::Mail;

/// A request of one of the interfaces whose messages [`Mail`] carries, as
/// grains of `I` take it on any silo.
pub(crate) type Implemented<I, S> = <<S as Route<I>>::Implements as Mailboxes>::Mail;

/// What becomes of the outcome of a request whose caller does not await
/// it: a message to another grain, or a frame back to another silo.
pub(crate) trait Proceed<S: Silo>: Send {
    /// Hand on `outcome`. Drains wait on `owed` until it left the silo: only
    /// an outcome [encoded for the wire](Sink::wire) is owed to any.
    fn proceed(self: Box<Self>, silo: &'static S, outcome: Result<Reply, CallError>, owed: Owed<S>);

    /// Where the outcome goes, encoded for a frame, when the request
    /// crosses to another silo; `None` when it cannot.
    fn continuation(&self, silo: &'static S) -> Option<Continuation<BufferOf<S>>>;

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

impl<S: Silo, F: FnOnce(&'static S, Result<Reply, CallError>, Owed<S>) + Send> Proceed<S> for F {
    fn proceed(
        self: Box<Self>,
        silo: &'static S,
        outcome: Result<Reply, CallError>,
        owed: Owed<S>,
    ) {
        self(silo, outcome, owed);
    }

    fn continuation(&self, _: &'static S) -> Option<Continuation<BufferOf<S>>> {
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
    fn settle(mut self) {
        self.0 = None;
    }
}

impl<S: Silo> Drop for Owed<S> {
    fn drop(&mut self) {
        if let Self(Some(held), Need::Needed) = self {
            let _told_already = ChannelsOf::<S>::try_send(held, Err(CallError::NoReply));
        }
    }
}

/// How a caller waits for a reply that may come from another silo.
#[derive_where::derive_where(Clone, Copy)]
struct Calling<S: Silo> {
    decode: crate::cluster::Decoder<S>,
    /// When it stops waiting.
    ends: Duration,
    /// The place of its call in the order of all calls, once it asked to leave.
    place: Option<u64>,
    /// Whether the request is [expendable](Sink::expendable).
    expendable: bool,
}

enum Outcome<S: Silo> {
    Ignore,
    Await(ReplySender<S>, Option<Calling<S>>),
    /// A peer awaits, unless it heard already, and the request is one of those
    /// that the ingress may hold.
    Counted(Option<ReplySender<S>>, Counted<S>),
    Owe(Owed<S>),
    Board(ReplySender<S>, &'static S, Berth<PeerOf<S>>),
    Offer(ReplySender<S>, Box<Turn<S>>),
    Continue(&'static S, Continue<S>),
}

impl<S: Silo> Outcome<S> {
    fn deliver(self, outcome: Result<Reply, CallError>, owed: Owed<S>) {
        match self {
            Self::Ignore => {}
            Self::Await(sender, _) => {
                let _gone = ChannelsOf::<S>::try_send(&sender, outcome);
            }
            Self::Counted(sender, place) => {
                // Whoever hears finds the place free.
                drop(place);
                if let Some(sender) = sender {
                    let _gone = ChannelsOf::<S>::try_send(&sender, outcome);
                }
            }
            Self::Owe(reply) => {
                let ingress_took = outcome.as_ref().is_ok_and(|taken| taken.0.is::<()>());
                if ingress_took || crate::delivery::took(&outcome) {
                    reply.settle();
                }
            }
            Self::Board(sender, silo, berth) => {
                if !crate::delivery::took(&outcome) {
                    crate::delivery::give_back(silo, berth, false);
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
            Self::Continue(silo, next) => next.proceed(silo, outcome, owed),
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
    /// What holds up the silo's drains until the outcome left, when it
    /// crosses a link.
    wire: Option<Hold<S>>,
}

impl<S: Silo> Sink<S> {
    /// A request the engine sends for its own sake, or an acknowledgement:
    /// nobody misses it.
    pub(crate) const fn nobody() -> Self {
        Self {
            outcome: None,
            wire: None,
        }
    }

    /// A one-way message: nobody waits.
    pub(crate) const fn ignore() -> Self {
        Self {
            outcome: Some(Outcome::Ignore),
            wire: None,
        }
    }

    /// A caller awaits the reply.
    pub(crate) const fn awaiting(sender: ReplySender<S>) -> Self {
        Self {
            outcome: Some(Outcome::Await(sender, None)),
            wire: None,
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
            wire: None,
        }
    }

    /// Nobody awaits whether a link, or the silo's ingress, takes the reply
    /// `owed`, but the silo's drains hear of it.
    pub(crate) const fn owing(owed: Owed<S>) -> Self {
        Self {
            outcome: Some(Outcome::Owe(owed)),
            wire: None,
        }
    }

    /// A caller awaits whether a link takes the frame that holds the place
    /// `berth`: unless the link took it, the place comes back.
    pub(crate) const fn boarded(
        sender: ReplySender<S>,
        silo: &'static S,
        berth: Berth<PeerOf<S>>,
    ) -> Self {
        Self {
            outcome: Some(Outcome::Board(sender, silo, berth)),
            wire: None,
        }
    }

    /// A caller awaits whether a link takes the call offered on `turn`: once
    /// the link refused it, the turn comes back, from the caller if it hears
    /// so, and from here if it is gone.
    pub(crate) fn offered(sender: ReplySender<S>, turn: Turn<S>) -> Self {
        Self {
            outcome: Some(Outcome::Offer(sender, Box::new(turn))),
            wire: None,
        }
    }

    /// The outcome becomes a message to another grain.
    pub(crate) fn then(silo: &'static S, next: Continue<S>) -> Self {
        Self {
            outcome: Some(Outcome::Continue(silo, next)),
            wire: None,
        }
    }

    /// The reply crosses a link back to a caller on another silo: the turn
    /// encodes it, and `next` sends it. It holds up the silo's drains
    /// through `held` until it left, or until the sink is released.
    pub(crate) fn wire(silo: &'static S, next: Continue<S>, held: Hold<S>) -> Self {
        Self {
            outcome: Some(Outcome::Continue(silo, next)),
            wire: Some(held),
        }
    }

    /// Have what a peer awaits take `place` among the requests that the
    /// ingress holds, until the outcome is told. It is free again at once when
    /// no peer waits.
    fn count(&mut self, place: Counted<S>) {
        self.outcome = match self.outcome.take() {
            Some(Outcome::Await(sender, _)) => Some(Outcome::Counted(Some(sender), place)),
            other => other,
        };
    }

    /// The caller has its reply: what is left tells nobody, and keeps the place
    /// of the request among those that the ingress holds.
    pub(crate) fn heard(mut self) -> Self {
        let outcome = match self.outcome.take() {
            Some(Outcome::Counted(_, place)) => Outcome::Counted(None, place),
            Some(
                Outcome::Ignore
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
            wire: None,
        }
    }

    /// Whether the turn encodes its reply for the wire.
    pub(crate) const fn is_wire(&self) -> bool {
        self.wire.is_some()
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

    /// The channel a caller awaits the reply on, if one does.
    pub(crate) fn awaited(&self) -> Option<ReplySender<S>> {
        match &self.outcome {
            Some(Outcome::Await(sender, _)) => Some(sender.clone()),
            Some(Outcome::Counted(sender, _)) => sender.clone(),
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
    const fn awaits(&self) -> bool {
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
    pub(crate) fn continuation(&self) -> Option<Continuation<BufferOf<S>>> {
        match &self.outcome {
            Some(Outcome::Continue(silo, next)) => next.continuation(silo),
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
            Some(Outcome::Continue(_, next)) => next.wanted(),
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
    /// [`Due`](crate::timers::Due), or what the engine sends for its own sake.
    pub(crate) fn expendable(&self) -> bool {
        match &self.outcome {
            None => true,
            Some(Outcome::Await(_, calling)) => calling.is_some_and(|calling| calling.expendable),
            Some(Outcome::Continue(_, next)) => next.expendable(),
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
            Some(Outcome::Continue(_, next)) => next.caller(),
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
            Some(Outcome::Continue(_, next)) => next.ends(),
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
            sink.deliver(outcome, Owed(self.wire.take(), need));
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

/// Until when a turn may begin on an envelope. An attempt never expires,
/// only its entries do, so it shares the room of a deadline.
enum Term<R> {
    Never,
    At(Duration),
    /// The messages of a persistent channel that the request is one of: the
    /// envelope is an attempt to run them.
    Attempt(Box<Attempted<R>>),
}

/// One request queued for a grain.
pub struct Envelope<I: GrainInterface, S: Silo, R = <I as GrainInterface>::Request> {
    pub(crate) key: I::Key,
    pub(crate) request: R,
    pub(crate) sink: Sink<S>,
    term: Term<R>,
    /// Ends once the task ended that this request asks its grain to start,
    /// when the silo's drains wait for that task.
    pub(crate) outlasted: Option<Released<S>>,
    #[cfg(feature = "tracing")]
    cause: Option<Cause>,
}

impl<I: GrainInterface, S: Silo, R> fmt::Debug for Envelope<I, S, R> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Envelope")
            .field("key", &self.key)
            .field("deadline", &self.deadline())
            .finish_non_exhaustive()
    }
}

impl<I: GrainInterface, S: Silo> Envelope<I, S> {
    /// Message `M`, whose turn descends from the span that is current now:
    /// as its child when the sender awaits the reply, and following from it
    /// otherwise.
    pub(crate) fn message<M: Message>(
        key: I::Key,
        msg: M,
        sink: Sink<S>,
        deadline: Option<Duration>,
    ) -> Self
    where
        I::Request: From<M>,
    {
        Self::new(key, msg.into(), sink, deadline).caused(Some(M::NAME))
    }
}

impl<I: GrainInterface, S: Silo, R> Envelope<I, S, R> {
    /// A request the engine sends for its own sake, whose turn no span
    /// records.
    pub(crate) const fn new(
        key: I::Key,
        request: R,
        sink: Sink<S>,
        deadline: Option<Duration>,
    ) -> Self {
        Self {
            key,
            request,
            sink,
            term: match deadline {
                Some(deadline) => Term::At(deadline),
                None => Term::Never,
            },
            outlasted: None,
            #[cfg(feature = "tracing")]
            cause: None,
        }
    }

    /// [`new`](Self::new), for a request the engine sends for its own sake,
    /// which nobody misses, and which never expires.
    pub(crate) const fn internal(key: I::Key, request: R) -> Self {
        Self::new(key, request, Sink::nobody(), None)
    }

    /// This request, which asks its grain to start a task that the silo's
    /// drains wait for until `ended` ends.
    pub(crate) fn outlasted_by(mut self, ended: Released<S>) -> Self {
        self.outlasted = Some(ended);
        self
    }

    /// This request, one of those of `attempt`.
    pub(crate) fn attempting(mut self, attempt: Box<Attempted<R>>) -> Self {
        self.term = Term::Attempt(attempt);
        self
    }

    /// The request with `place` among those that the ingress holds, if it is
    /// counted.
    pub(crate) fn counted(mut self, place: Option<Counted<S>>) -> Self {
        if let Some(place) = place {
            self.sink.count(place);
        }
        self
    }

    /// The request, which expires at `deadline`.
    pub(crate) fn expiring(mut self, deadline: Duration) -> Self {
        self.term = Term::At(deadline);
        self
    }

    /// When this request expires, if it does.
    pub(crate) const fn deadline(&self) -> Option<Duration> {
        match self.term {
            Term::At(deadline) => Some(deadline),
            Term::Never | Term::Attempt(_) => None,
        }
    }

    pub(crate) const fn is_attempt(&self) -> bool {
        matches!(self.term, Term::Attempt(_))
    }

    /// Take the messages out that this is an attempt to run, if it is one.
    pub(crate) fn take_attempt(&mut self) -> Option<Box<Attempted<R>>> {
        match mem::replace(&mut self.term, Term::Never) {
            Term::Attempt(attempt) => Some(attempt),
            term @ (Term::Never | Term::At(_)) => {
                self.term = term;
                None
            }
        }
    }

    /// Answer an attempt that its grain can never run, for `why`. A request
    /// that is none is dropped.
    pub(crate) fn decline_attempt(self, why: Unrunnable) {
        if let Term::Attempt(attempt) = self.term {
            let progress = held(attempt.first, why);
            self.sink.complete(Ok(Reply(Box::new(progress))));
        }
    }

    /// A request already built that nobody awaits, whose turn descends from
    /// the span that is current now, like [`message`](Self::message). `name`
    /// is its message, if known.
    pub(crate) fn request(key: I::Key, request: R, name: Option<&'static str>) -> Self {
        Self::new(key, request, Sink::ignore(), None).caused(name)
    }

    /// This envelope with its request in the mailbox of the grain that
    /// takes it.
    pub(crate) fn into_mailbox<T: From<R>>(self) -> Envelope<I, S, T> {
        Envelope {
            key: self.key,
            request: self.request.into(),
            sink: self.sink,
            term: match self.term {
                Term::Never => Term::Never,
                Term::At(deadline) => Term::At(deadline),
                Term::Attempt(attempt) => Term::Attempt(Box::new(attempt.into_mailbox())),
            },
            outlasted: self.outlasted,
            #[cfg(feature = "tracing")]
            cause: self.cause,
        }
    }

    /// This request, sent for message `message` by the span that is current
    /// now.
    #[cfg(not(feature = "tracing"))]
    pub(crate) const fn caused(self, _: Option<&'static str>) -> Self {
        self
    }

    /// This request, sent for message `message` by the span that is current
    /// now.
    #[cfg(feature = "tracing")]
    pub(crate) fn caused(self, message: Option<&'static str>) -> Self {
        let cause = Cause::here(self.sink.awaits(), message);
        self.because(cause)
    }

    /// This request, sent for `cause`.
    #[cfg(feature = "tracing")]
    pub(crate) fn because(mut self, cause: Cause) -> Self {
        self.cause = Some(cause);
        self
    }

    /// The span of the turn handling this request on `silo`.
    #[cfg(feature = "tracing")]
    pub(crate) fn turn(&mut self, silo: &S) -> tracing::Span {
        self.cause.take().map_or_else(tracing::Span::none, |cause| {
            cause.turn::<I, S>(silo, &self.key)
        })
    }

    pub(crate) fn expired(&self, silo: &S) -> bool {
        let expired = self
            .deadline()
            .is_some_and(|deadline| silo.binding().now() >= deadline);
        #[cfg(feature = "tracing")]
        if expired {
            tracing::warn!(
                target: crate::trace::MESSAGE,
                grain = I::NAME,
                key = ?self.key,
                cause = self.cause.as_ref().map(tracing::field::debug),
                "message expired"
            );
        }
        expired
    }
}

/// Where an activator sends a sender: to the mailbox of an activation on
/// this silo, or to the peer that holds the grain; or nowhere yet, as the
/// silo is fenced, or the only silos that may have hosted the grain drain.
pub enum Resolved<I: GrainInterface, S: Silo, R: 'static = <I as GrainInterface>::Request> {
    /// The mailbox of an activation on this silo, or, while the silo
    /// drains, the one kept for the messages of an activation retiring; and
    /// the binding's time as the activator prepared the activation, or
    /// answered with the kept one. An activation that closed its mailbox
    /// sooner than its idle timeout after that instant did not idle out.
    Local(Mailbox<I, S, R>, Duration),
    /// The silo holding the grain.
    Remote(PeerOf<S>),
    /// The silo is fenced, and claims no grain until it renewed its lease:
    /// another silo may take the grain over once its claims lapse, this
    /// long from now.
    Fenced(Duration),
    /// No silo may host the grain, but one that may have hosted it drains;
    /// or this silo drains, and knows no other that may host the grain, or
    /// too many senders wait for it already. The sender asks again after
    /// the silo's fenced retry, and keeps asking until its message's
    /// deadline, even when no silo drains any more.
    Draining,
    /// [`Draining`](Self::Draining), from a silo that drains and that the
    /// directory just told that no silo may host the grain now.
    Nowhere,
}

impl<I: GrainInterface, S: Silo, R: 'static> fmt::Debug for Resolved<I, S, R> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Local(..) => f.write_str("Local"),
            Self::Remote(peer) => f.debug_tuple("Remote").field(peer).finish(),
            Self::Fenced(lapse_in) => f.debug_tuple("Fenced").field(lapse_in).finish(),
            Self::Draining => f.write_str("Draining"),
            Self::Nowhere => f.write_str("Nowhere"),
        }
    }
}

/// Sending end of the channel on which the activator answers a sender
/// with where its message goes.
pub type Resolver<I, S, R = <I as GrainInterface>::Request> =
    <ChannelsOf<S> as Channels>::Sender<Resolved<I, S, R>>;

/// Receiving end of the channel on which a sender awaits where its message
/// goes.
pub type Resolution<I, S, R = <I as GrainInterface>::Request> =
    <ChannelsOf<S> as Channels>::Receiver<Resolved<I, S, R>>;

/// Held by an activation until it ends.
pub type Done<S> = <ChannelsOf<S> as Channels>::Sender<()>;

/// Ends once the activation holding its [`Done`] ended.
pub type Finished<S> = <ChannelsOf<S> as Channels>::Receiver<()>;

/// Sending end of the channel on which an activator asks an activation to
/// retire, handing it a [`Done`] to hold until it ends.
pub type Stopper<S> = <ChannelsOf<S> as Channels>::Sender<Done<S>>;

/// Receiving end of a [`Stopper`]'s channel, read by the activation.
pub type Stop<S> = <ChannelsOf<S> as Channels>::Receiver<Done<S>>;

/// What a drain asks of a pinned grain or a pool.
pub enum Ask<S: Silo> {
    /// Tell this end of every request that finishes among those the grain
    /// runs and its mailbox holds, and drop it once they all did.
    Wait(Done<S>),
    /// Tell this end of every task that ends among those the grain started,
    /// or its mailbox asks it to start, to carry the outcome of a call, and
    /// drop it once they all did.
    Carried(Done<S>),
    /// The drain is about to return: tell this end what the grain has left.
    Look(Viewer<S>),
    /// What an activator tells itself, not a drain: it started a stateless
    /// activation, which counts among what the activator runs until this
    /// ends.
    Started(Finished<S>),
    /// What an activator, or an activation it started, tells, not a drain: it
    /// gave up a message of a grain at this instant on the binding's clock.
    /// It says so before it lets go of what the drains wait for, so that their
    /// [`Look`](Self::Look), which comes after, tells them.
    GaveUp(Duration),
    /// What an activation tells its activator, not a drain, before the drains
    /// stop waiting for it: it ends without saving the turns it deferred, lost
    /// by this instant on the binding's clock.
    Unsaved(Duration),
}

/// Which of what a pinned grain or a pool has a drain waits for.
pub(crate) type Awaited<S> = fn(Done<S>) -> Ask<S>;

impl<S: Silo> fmt::Debug for Ask<S> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::Wait(_) => "Wait",
            Self::Carried(_) => "Carried",
            Self::Look(_) => "Look",
            Self::Started(_) => "Started",
            Self::GaveUp(_) => "GaveUp",
            Self::Unsaved(_) => "Unsaved",
        })
    }
}

/// What a drain finds at a pinned grain or a pool as it is about to return,
/// and at an activator as it begins too.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Sight {
    /// How many one-way messages the grain runs and its mailbox holds, and
    /// how many outcomes of calls its tasks carry.
    pub unfinished: usize,
    /// When a task last gave up the outcome it carried, or an activator or
    /// one of its activations a message, by the clock of the binding, if any
    /// did.
    pub gave_up: Option<Duration>,
    /// How many activations of an activator ended without saving the turns
    /// they deferred, since the silo started. A drain reports how many more
    /// there are as it returns than there were as it first looked.
    pub unsaved: usize,
    /// When the last of those lost them, by the clock of the binding. A drain
    /// that began by then reports one at least, also when its first look came
    /// after.
    pub turns_lost: Option<Duration>,
}

/// Where a pinned grain tells a drain what it has left.
pub type Viewer<S> = <ChannelsOf<S> as Channels>::Sender<Sight>;

/// Where the grain that counts what is on its way to peers tells a drain how
/// many requests came back.
pub type Teller<S> = <ChannelsOf<S> as Channels>::Sender<usize>;

/// Where a drain asks a pinned grain or a pool.
pub type Asker<S> = <ChannelsOf<S> as Channels>::Sender<Ask<S>>;

/// Where a pinned grain or a pool hears the silo's drains.
pub type Asks<S> = <ChannelsOf<S> as Channels>::Receiver<Ask<S>>;

/// Where an activation stands among the activations of its grain: the one
/// it must wait for, the signal it gives when it ends, its number, where it
/// is asked to retire, and where it learns, before every turn, that its
/// silo was fenced and until when it may still serve, when it holds a
/// claim.
pub(crate) struct Lineage<S: Silo> {
    pub(crate) after: Option<Finished<S>>,
    pub(crate) done: Done<S>,
    pub(crate) generation: u64,
    pub(crate) stop: Stop<S>,
    pub(crate) fence: Option<DeadlineReceiver<S>>,
}

/// Where an activator tells an activation of a fence the instant, on the
/// binding's clock, until which it may still serve.
pub type DeadlineSender<S> = <ChannelsOf<S> as Channels>::Sender<Duration>;

/// Where an activation reads the deadlines of the fences its activator
/// tells it of.
pub type DeadlineReceiver<S> = <ChannelsOf<S> as Channels>::Receiver<Duration>;

/// What an activator hears of its silo's lease, and one of stateless grains
/// of its silo's drains.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Standing {
    /// The silo may no longer hold its claims, which lapse in the
    /// directory at this instant on the binding's clock.
    Fenced(Duration),
    /// The silo renewed its lease since it was fenced: it claims grains
    /// again.
    Renewed,
    /// The silo began to drain.
    Leaving,
}

/// Where an activator hears of its silo's lease.
pub type StandingSender<S> = <ChannelsOf<S> as Channels>::Sender<Standing>;

/// Where an activator reads what it hears of its silo's lease.
pub type StandingReceiver<S> = <ChannelsOf<S> as Channels>::Receiver<Standing>;

/// Wait until every holder of the [`Done`] behind `finished` dropped it.
pub(crate) async fn finished<S: Silo>(mut finished: Finished<S>) {
    while ChannelsOf::<S>::recv(&mut finished).await.is_some() {}
}

pub(crate) fn recv_within<'a, S: Silo, T: 'static>(
    silo: &S,
    receiver: &'a mut <ChannelsOf<S> as Channels>::Receiver<T>,
    wait: Duration,
) -> impl Future<Output = Option<T>> + use<'a, S, T> {
    let timeout = silo.binding().sleep(wait);
    async move {
        match select(ChannelsOf::<S>::recv(receiver), pin!(timeout)).await {
            Either::Left((value, _)) => value,
            Either::Right(((), _)) => None,
        }
    }
}

/// Whether the silo may host the grain `key`, as its placement decides.
pub(crate) type Allows<I, S> = fn(&'static S, &<I as GrainInterface>::Key) -> bool;

/// Which grains of `I` the silo may host, as their placement decides.
#[derive_where(Clone, Copy)]
pub(crate) struct Places<I: GrainInterface, S: Silo> {
    /// Whether it may host one grain.
    pub(crate) allows: Allows<I, S>,
    /// Which it advertises that it may.
    pub(crate) eligible: crate::cluster::Eligibility<S>,
}

/// Builds the task of an activation of the grain `key` reading `inbox`.
pub(crate) type Activate<I, S, F, Q> =
    fn(&'static S, <I as GrainInterface>::Key, Inbox<I, S, Q>, Lineage<S>) -> F;

/// Work deferred until the silo is shared: starting the loops of its pinned
/// grains, activators included, and learning how to drain them.
pub struct Boot<S: Silo> {
    starts: Vec<Start<S>>,
    drains: Vec<DrainHook<S>>,
    retiring: Vec<RetireHook<S>>,
    waits: Waits<S>,
    hooks: Hooks<S>,
    join: Option<Join<S>>,
    routing: Vec<Routing<S>>,
    channels: Vec<Channel<S>>,
}

/// Tells the activator of one interface that the peer given first found
/// that the grain whose encoded key is given lives on the peer given last,
/// from a task, which decodes the key; `false` when the silo's spawner had no
/// room for the task, or there is no activator. The silo's ingress has one for
/// each interface whose grains the silo reaches through an activator, whether
/// it hosts them or not.
pub(crate) type Relocate<S> = fn(&'static S, PeerOf<S>, BufferOf<S>, PeerOf<S>) -> bool;

/// Tells the activator of one interface how the silo's lease stands: the
/// silo may no longer hold its claims, so its activations stop serving
/// before they lapse and it claims nothing, or it renewed its lease since.
pub(crate) type Fence<S> = fn(&'static S, Standing);

/// What a silo's hosts registered for its network, whatever order the silo
/// built them in.
pub(crate) struct Hooks<S: Silo> {
    pub(crate) reached: Vec<(Fingerprint, Relocate<S>)>,
    pub(crate) fences: Vec<Fence<S>>,
    pub(crate) served: Vec<Served<S>>,
}

/// Starts the silo's network once every host registered its hooks.
type Join<S> = Box<dyn FnOnce(&'static S, Hooks<S>) -> Result<(), Refused>>;

/// Starts a persistent channel for the interfaces routed through it.
type Channel<S> = Box<dyn FnOnce(&'static S, Vec<Routed<S>>) -> Result<(), Refused>>;

/// Starts one deferred grain.
type Start<S> = Box<dyn FnOnce(&'static S) -> Result<(), Refused>>;

/// Drains the activations of one interface.
type DrainHook<S> = Box<dyn Fn(&'static S) -> Pin<Box<dyn Future<Output = ()>>>>;

/// Retires the activations of one interface, for a drain that may take
/// until the instant given, and tells how that went.
type RetireHook<S> =
    Box<dyn Fn(&'static S, Option<Duration>) -> Pin<Box<dyn Future<Output = Drained>>>>;

/// What a drain that may take until the instant given waits for once it
/// retired every activation, one after the other, as each may still hand
/// something to those after it. Each tells how that went.
struct Waits<S: Silo> {
    /// The grains with timers that move to other silos.
    moved: Vec<RetireHook<S>>,
    /// The requests the silo's ingress had.
    replied: Vec<RetireHook<S>>,
    /// What activators have queued, and the turns of stateless grains they
    /// started.
    activators: Vec<Asker<S>>,
    /// What the other pinned grains have queued.
    pinned: Vec<Asker<S>>,
    /// What pinned grains go on with that is in no mailbox.
    settled: Vec<RetireHook<S>>,
    /// The one-way requests and outcomes on their way to other silos.
    landed: Vec<RetireHook<S>>,
    /// Where the silo's ingress hears that it takes something from peers no
    /// more, to hold the end given until what it took of that left.
    shutters: Vec<(Shut, Stopper<S>)>,
    /// The end of the silo's lease, as it then holds nothing the cluster
    /// must know about.
    left: Vec<RetireHook<S>>,
    /// What is still to be told once all that is over.
    drained: Vec<RetireHook<S>>,
}

/// What a silo's ingress takes from peers no more, for the pinned, pooled
/// and stateless grains of the silo, once a drain says so.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Shut {
    /// One-way requests.
    Requests,
    /// Outcomes, with an answer or none.
    Outcomes,
}

/// Run every one of `hooks`, and tell how all of them went.
fn call<S: Silo>(
    hooks: &[RetireHook<S>],
    silo: &'static S,
    until: Option<Duration>,
) -> impl Future<Output = Drained> + use<S> {
    let calls: Vec<_> = hooks.iter().map(|hook| hook(silo, until)).collect();
    async move {
        let reports = join_all(calls).await;
        reports.into_iter().fold(Drained::default(), Drained::and)
    }
}

impl<S: Silo> fmt::Debug for Boot<S> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Boot")
            .field("pending", &self.starts.len())
            .field("drains", &self.drains.len())
            .field("retiring", &self.retiring.len())
            .field("drained", &self.waits.left.len())
            .field("reached", &self.hooks.reached.len())
            .field("fences", &self.hooks.fences.len())
            .field("served", &self.hooks.served.len())
            .field("networked", &self.join.is_some())
            .field("routing", &self.routing.len())
            .field("channels", &self.channels.len())
            .finish()
    }
}

impl<S: Silo> Default for Boot<S> {
    fn default() -> Self {
        Self::new()
    }
}

impl<S: Silo> Boot<S> {
    /// Nothing to start yet.
    #[must_use]
    pub const fn new() -> Self {
        Self {
            starts: Vec::new(),
            drains: Vec::new(),
            retiring: Vec::new(),
            waits: Waits {
                moved: Vec::new(),
                replied: Vec::new(),
                activators: Vec::new(),
                pinned: Vec::new(),
                settled: Vec::new(),
                landed: Vec::new(),
                shutters: Vec::new(),
                left: Vec::new(),
                drained: Vec::new(),
            },
            hooks: Hooks {
                reached: Vec::new(),
                fences: Vec::new(),
                served: Vec::new(),
            },
            join: None,
            routing: Vec::new(),
            channels: Vec::new(),
        }
    }

    /// Reach grains of `interface` as `reached` says.
    pub(crate) fn reach(&mut self, interface: Fingerprint, relocate: Relocate<S>) {
        self.hooks.reached.push((interface, relocate));
    }

    /// Tell `fence` how the silo's lease stands when it is fenced, and when
    /// it renewed its lease since.
    pub(crate) fn on_fence(&mut self, fence: Fence<S>) {
        self.hooks.fences.push(fence);
    }

    /// Serve an interface to other silos once the silo joins a cluster,
    /// unless a host of it was registered already.
    pub(crate) fn serve(&mut self, served: Served<S>) {
        let served_already = self
            .hooks
            .served
            .iter()
            .any(|other| other.interface == served.interface);
        if !served_already {
            self.hooks.served.push(served);
        }
    }

    /// Start the silo's network with `join`, after every grain started.
    pub(crate) fn join(
        &mut self,
        join: impl FnOnce(&'static S, Hooks<S>) -> Result<(), Refused> + 'static,
    ) {
        self.join = Some(Box::new(join));
    }

    /// Ask `routing`, as the silo starts, how the attempts of one interface
    /// reach their grains.
    pub(crate) fn route(&mut self, routing: Routing<S>) {
        self.routing.push(routing);
    }

    /// Start the persistent channel with `start`, once the silo joined its
    /// cluster.
    pub(crate) fn channel(
        &mut self,
        start: impl FnOnce(&'static S, Vec<Routed<S>>) -> Result<(), Refused> + 'static,
    ) {
        self.channels.push(Box::new(start));
    }

    /// The interfaces the silo sends to through its persistent channel, each
    /// once, unless it cannot have one as it is.
    fn routed(&self, silo: &'static S) -> Result<Vec<Routed<S>>, NotStarted> {
        let mut routed: Vec<Routed<S>> = Vec::new();
        for routing in &self.routing {
            if let Some(route) = routing(silo)?
                && routed.iter().all(|it| it.interface != route.interface)
            {
                routed.push(route);
            }
        }
        match self.channels.len() {
            1 if silo.network().is_none() => Err(NotStarted::NoNetwork),
            0 | 1 => Ok(routed),
            _ => Err(NotStarted::SecondChannel),
        }
    }

    pub(crate) fn defer(
        &mut self,
        start: impl FnOnce(&'static S) -> Result<(), Refused> + 'static,
    ) {
        self.starts.push(Box::new(start));
    }

    /// Run `drain` whenever the silo drains, alongside its activations
    /// retiring: [`Running::drain`] resolves once every such future did.
    pub fn on_drain<F>(&mut self, drain: impl Fn(&'static S) -> F + 'static)
    where
        F: Future<Output = ()> + 'static,
    {
        self.drains
            .push(Box::new(move |silo| Box::pin(drain(silo))));
    }

    /// Run `retire` whenever the silo drains, to retire the activations of
    /// one interface by the instant it is given, if any, and report how
    /// that went.
    pub(crate) fn on_retire<F>(
        &mut self,
        retire: impl Fn(&'static S, Option<Duration>) -> F + 'static,
    ) where
        F: Future<Output = Drained> + 'static,
    {
        self.retiring
            .push(Box::new(move |silo, until| Box::pin(retire(silo, until))));
    }

    /// Call `replied` as a drain begins, that may take until the instant
    /// given, if any, and run its future once the drain retired every
    /// activation, to wait for the requests the silo's ingress had by then.
    pub(crate) fn on_replied<F>(
        &mut self,
        replied: impl Fn(&'static S, Option<Duration>) -> F + 'static,
    ) where
        F: Future<Output = Drained> + 'static,
    {
        self.waits
            .replied
            .push(Box::new(move |silo, until| Box::pin(replied(silo, until))));
    }

    /// [`on_replied`](Self::on_replied), before the drain waits for anything
    /// else, to wait for the grains with timers to move to other silos.
    pub(crate) fn on_moved<F>(
        &mut self,
        moved: impl Fn(&'static S, Option<Duration>) -> F + 'static,
    ) where
        F: Future<Output = Drained> + 'static,
    {
        self.waits
            .moved
            .push(Box::new(move |silo, until| Box::pin(moved(silo, until))));
    }

    /// [`on_replied`](Self::on_replied), once pinned grains finished what
    /// they had, to wait for the one-way requests and outcomes on their way to
    /// other silos.
    pub(crate) fn on_landed<F>(
        &mut self,
        landed: impl Fn(&'static S, Option<Duration>) -> F + 'static,
    ) where
        F: Future<Output = Drained> + 'static,
    {
        self.waits
            .landed
            .push(Box::new(move |silo, until| Box::pin(landed(silo, until))));
    }

    /// [`on_landed`](Self::on_landed), before that and once the mailboxes of
    /// pinned grains are empty, to wait for what such a grain goes on with.
    pub(crate) fn on_settled<F>(
        &mut self,
        settled: impl Fn(&'static S, Option<Duration>) -> F + 'static,
    ) where
        F: Future<Output = Drained> + 'static,
    {
        self.waits
            .settled
            .push(Box::new(move |silo, until| Box::pin(settled(silo, until))));
    }

    /// [`on_landed`](Self::on_landed), at the very end of the drain, to tell
    /// what is left.
    pub(crate) fn on_drained<F>(
        &mut self,
        drained: impl Fn(&'static S, Option<Duration>) -> F + 'static,
    ) where
        F: Future<Output = Drained> + 'static,
    {
        self.waits
            .drained
            .push(Box::new(move |silo, until| Box::pin(drained(silo, until))));
    }

    /// Where the silo's ingress hears that it takes no more of what `what`
    /// says from peers.
    pub(crate) fn on_shut(&mut self, what: Shut, shutter: Stopper<S>) {
        self.waits.shutters.push((what, shutter));
    }

    /// Where a pinned grain or a pool hears the drains, which wait for what
    /// it has queued once the turns of stateless grains ended.
    pub(crate) fn asks(&mut self) -> Asks<S> {
        let (asker, asks) = ChannelsOf::<S>::channel(Capacity::Unbounded);
        self.waits.pinned.push(asker);
        asks
    }

    /// [`asks`](Self::asks), for an activator, which drains wait for before
    /// any other pinned grain, and where it tells itself what it started.
    pub(crate) fn activator_asks(&mut self) -> (Asker<S>, Asks<S>) {
        let (asker, asks) = ChannelsOf::<S>::channel(Capacity::Unbounded);
        self.waits.activators.push(asker.clone());
        (asker, asks)
    }

    /// [`on_replied`](Self::on_replied), once the drain waits for nothing
    /// more, as the silo then holds nothing the cluster must know about.
    pub(crate) fn on_left<F>(&mut self, left: impl Fn(&'static S, Option<Duration>) -> F + 'static)
    where
        F: Future<Output = Drained> + 'static,
    {
        self.waits
            .left
            .push(Box::new(move |silo, until| Box::pin(left(silo, until))));
    }

    /// Start every grain registered while building `silo`, and hand back
    /// the handle that drains it.
    ///
    /// # When a grain panics
    ///
    /// **A panic in any grain ends the process**, on every binding, whether it
    /// comes in a turn or outside of one, such as from the grain's `Default`
    /// or from a wake-up the silo's clock hands on while the silo drains.
    /// Other silos in the process, and everything else in it, end with it. The
    /// panic hook runs first, then the process aborts: what the panicking turn
    /// itself held is dropped on the way, and nothing outside of it. Where
    /// panics do not unwind, as on a microcontroller, the panic handler
    /// decides instead.
    ///
    /// Nothing of the turn that panicked is saved or answered, and turns that
    /// were answered but [deferred](teatro::Persistence::Defer) their save are
    /// lost. Other silos see a crash: they may claim this silo's grains once
    /// the directory let its claims go, a [`lease`](crate::ClusterConfig::lease) and a
    /// [`renew_every`](crate::ClusterConfig::renew_every) after the last
    /// renewal. So whoever runs a silo needs:
    ///
    /// - Something that starts the process again, such as systemd, Kubernetes
    ///   or a watchdog.
    /// - A [`name`](crate::ClusterConfig::name), with which the grains are free
    ///   as soon as the silo is back.
    /// - An eye on what is delivered again, as a message that always panics
    ///   ends each silo that runs it. No setting stops one that a periodic
    ///   timer delivers; stopping or replacing that does.
    ///   [`attempts`](crate::FiringConfig::attempts) limits one-shot timers
    ///   only, and counts such a firing if the store of their reminder grains
    ///   outlives the silo.
    ///
    /// A panic that the grain catches itself, or a future dropped halfway
    /// through a turn, is no such panic. Neither is one in a task beside the
    /// grains, such as those that decode what a peer sent, or one the
    /// application spawned: on tokio it ends only that task. A panic in
    /// [`Silo::undelivered`] is the exception, as is a
    /// loop that runs under [`fatal`](crate::fatal), such as the listener,
    /// the upkeep and the presence publisher of teatro-nats, and the lease
    /// watch and the presence publisher of teatro-etcd. The last message of
    /// the process names what panicked.
    ///
    /// # Errors
    ///
    /// [`NotStarted::Refused`] when the binding could not take one of their
    /// tasks; the grains started before it keep running. Any other
    /// [`NotStarted`] says what a [persistent channel](crate::local::channel)
    /// of the silo lacks, and then nothing was started.
    pub fn start(self, silo: &'static S) -> Result<Running<S>, NotStarted> {
        let routed = self.routed(silo)?;
        for start in self.starts {
            start(silo)?;
        }
        let fences = self.hooks.fences.clone();
        if let Some(join) = self.join {
            join(silo, self.hooks)?;
        }
        if let Some(channel) = self.channels.into_iter().next() {
            channel(silo, routed)?;
        }
        #[cfg(feature = "tracing")]
        tracing::info!(
            target: crate::trace::CLUSTER,
            me = silo.network().map(|network| tracing::field::debug(network.me())),
            "silo started"
        );
        Ok(Running {
            silo,
            drains: self.drains,
            retiring: self.retiring,
            waits: self.waits,
            fences,
        })
    }
}

/// Why a silo did not [start](Boot::start).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[non_exhaustive]
pub enum NotStarted {
    /// The binding could not take a task.
    Refused,
    /// The silo sends the one-way messages for `interface` through a persistent
    /// channel, and hosts a grain of it that does not keep which of them it
    /// settled: it is no virtual grain, or its
    /// [`Virtual::settled`](teatro::Virtual::settled) hands out nothing.
    Unsettled {
        /// The name of the interface.
        interface: &'static str,
    },
    /// The silo hosts a persistent channel but has no network, whose codec
    /// encodes what the channel keeps.
    NoNetwork,
    /// The silo hosts a second persistent channel, though it has one log.
    SecondChannel,
}

impl From<Refused> for NotStarted {
    fn from(_: Refused) -> Self {
        Self::Refused
    }
}

impl fmt::Display for NotStarted {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Refused => f.write_str("the executor refused a task of the silo"),
            Self::Unsettled { interface } => write!(
                f,
                "a grain of {interface} does not keep what it settled of its persistent channel"
            ),
            Self::NoNetwork => f.write_str("a persistent channel needs a network"),
            Self::SecondChannel => f.write_str("a silo has one persistent channel at most"),
        }
    }
}

impl core::error::Error for NotStarted {}

/// A started silo, which [`drain`](Self::drain) shuts down gracefully.
pub struct Running<S: Silo> {
    silo: &'static S,
    drains: Vec<DrainHook<S>>,
    retiring: Vec<RetireHook<S>>,
    waits: Waits<S>,
    fences: Vec<Fence<S>>,
}

/// How a [drain](Running::drain) ended.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
#[must_use = "a drain cut short gave messages up"]
pub struct Drained {
    /// Whether the drain's [window](DrainConfig::window) passed first: it
    /// gave up what still waited for a retiring grain, unless another drain
    /// waited for that too, and left the activations still running, the
    /// requests still on their way through the silo's ingress with their
    /// replies, those waiting to be sent again included, of which no hook
    /// hears, and the futures of [`Boot::on_drain`] still pending, to the
    /// executor. Also set, with or without a window, when a response timeout
    /// after the activations ended some of those requests, from other silos or
    /// the silo's own that wait to be sent again, had not left, or when a reply
    /// to another silo, of any grain, was lost since the drain began: a link
    /// refused it, or the silo's spawner or ingress had no room for it. Also
    /// set when pinned grains, pools or stateless grains had not
    /// [finished](Self::unfinished) what the drain waits for by the window,
    /// or, without one, when none of it finished for a response timeout, and
    /// when one-way messages, or outcomes of a
    /// [`CallInto`](teatro::CallInto), were still on their way to other silos.
    /// Also when the silo gave up, since the drain began, such an outcome
    /// that a task of it carried, as no grain here took it in time. And when
    /// a message for a virtual grain, one way or a call, was given up since the
    /// drain began, whatever its deadline: one taken in for a retiring grain or
    /// left in its queue that no other silo took in time, as when none hosts
    /// the grain, or whose link never told whether it did, or one queued for a
    /// grain that could not be loaded or whose `Activated` turn failed. And
    /// when the silo's clock was gone, or said nothing by the window, before it
    /// told how many grains it left [unwoken](Self::unwoken). And when the
    /// silo's [persistent channel](crate::local::channel) did not say how many
    /// messages it keeps, or had not read yet what its log holds, so that
    /// [`kept`](Self::kept) is only what is known of.
    ///
    /// Giving up a timer's firing, the [acknowledgement] of one, or what the
    /// clock tells a reminder grain does not set it by itself, as the timer
    /// stays in its table and fires again. Such a message still under way as
    /// the window passes does, like any other.
    ///
    /// [acknowledgement]: teatro::system::Wanted::Acknowledgement
    ///
    /// Activations of virtual grains may still run then, which this does not
    /// tell apart: their silo is fenced and keeps their claims until its lease
    /// lapses. Whoever ends that lease sooner, as by revoking it in the
    /// directory while the process goes on, lets other silos run those grains
    /// beside them.
    pub cut_short: bool,
    /// How many activations ended during the drain without saving the
    /// turns they deferred, because the store refused or did not answer
    /// the save, or a save or clear that would have covered them, or
    /// answered it only after a fence's claims lapsed: those turns are
    /// lost, or may be, although their callers saw them succeed. Those lost as
    /// the drain begins, before its future first runs, may be counted as one
    /// activation, however many there were.
    pub unsaved: usize,
    /// How many one-way messages, calls whose outcome becomes a message
    /// included, pinned grains, pools and stateless grains had accepted and
    /// not finished as the drain returned: they came after the drain counted
    /// what it waits for, or it was cut short. A stateless grain counts from
    /// when its activation started, whatever message it waits for. An outcome
    /// of such a call counts too while a task of the silo carries it to its
    /// grain.
    ///
    /// They still run while the process goes on, and are lost if it stops
    /// first; the [silo](Silo::undelivered) does not hear
    /// of them. To have them run, keep the process up, or drain again, which
    /// waits for them anew. A message accepted after the drain looked is not
    /// counted. Only this silo's own grains can still send one by then: it
    /// [takes none](Running::drain) from its peers any more.
    ///
    /// A pinned grain that always has a message on its way to itself never
    /// lets a drain end cleanly, and grains that keep sending to each other
    /// may not. The messages of a grain this silo [shares](Host::share) count,
    /// whichever silo they came from.
    pub unfinished: usize,
    /// How many grains with [timers](crate::Reminders) were given up, losing
    /// every timer of each: for a whole response timeout the directory named
    /// no silo that could host the grain that keeps them, and their table is
    /// in a store that [ends with this silo](crate::Stores::outlives_silo). A
    /// silo without a network, which no other silo can stand in for, gives
    /// them up at once. It counts grains, not timers.
    ///
    /// Not counted are those whose table outlives the silo, as nothing is
    /// lost: they fire once a silo that hosts them
    /// [finds](crate::Lookout) them there. Nor are those that another silo
    /// took over without the table, which stayed in this silo's store,
    /// although their timers are lost: a clean drain does not say that such
    /// timers live on.
    ///
    /// A drain [cut short](Self::cut_short) by its window while grains were
    /// still being told of their timers leaves out those given up until then.
    /// The next drain waits for the others, and counts both. Of drains that run
    /// at once, only those that wait for the grains as the last is given up
    /// count them.
    pub unwoken: usize,
    /// How many messages the silo's [persistent channel](crate::local::channel)
    /// still kept in its log as the drain returned, at most: a grain may have
    /// settled some of them already without the channel having heard of it.
    /// They are not lost, but they run only while this silo's process goes on,
    /// or once this silo starts again on its log: no other silo runs them
    /// meanwhile. Until then a drain with some of them is
    /// [clean](Self::is_clean) all the same.
    ///
    /// Those that are held for their grain count, until they are
    /// [deleted](crate::Client::delete_entry). Not counted are those a sender
    /// did not hear `Ok` for yet that wait to be stored.
    ///
    /// Nor are those that the channel did not tell of, as it had not read all
    /// of its log yet or did not answer: the drain is then
    /// [cut short](Self::cut_short). So a count of zero means that none is left
    /// only in a drain that is not cut short.
    pub kept: usize,
}

impl Drained {
    /// Whether the drain did all it had to, lost no deferred turn, left no
    /// one-way message it saw [unfinished](Self::unfinished), and gave up no
    /// timers that [end with the silo](Self::unwoken). A clean drain may still
    /// have [kept](Self::kept) messages that run only once this silo starts
    /// again on its log.
    #[must_use]
    pub const fn is_clean(&self) -> bool {
        !self.cut_short && self.unsaved == 0 && self.unfinished == 0 && self.unwoken == 0
    }

    /// What two parts of one drain tell together.
    const fn and(self, other: Self) -> Self {
        Self {
            cut_short: self.cut_short || other.cut_short,
            unsaved: self.unsaved.saturating_add(other.unsaved),
            unfinished: self.unfinished.saturating_add(other.unfinished),
            unwoken: self.unwoken.saturating_add(other.unwoken),
            kept: self.kept.saturating_add(other.kept),
        }
    }
}

impl<S: Silo> fmt::Debug for Running<S> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Running")
            .field("drains", &self.drains.len())
            .field("retiring", &self.retiring.len())
            .field("drained", &self.waits.left.len())
            .field("fences", &self.fences.len())
            .finish_non_exhaustive()
    }
}

impl<S: Silo> Running<S> {
    /// Retire every activation of the silo's virtual grains, as an idle
    /// timeout does: each closes its mailbox, handles the requests already
    /// queued, saves its deferred turns and ends. From then on the silo
    /// starts no activation of them. [What is promised](crate#what-is-promised)
    /// says what callers can count on.
    ///
    /// A silo in a cluster sends messages to them, from its own grains and
    /// from other silos, to the silo holding the grain, asking the
    /// directory where that is without claiming the grain. A message for an
    /// activation still retiring, its own last turns' messages to its grain
    /// included, is taken in at once, as many as the grain's mailbox holds
    /// (the senders of the others wait for room, as for a full mailbox);
    /// once the activation ended, its task sends them on, one after the
    /// other in the order they came, to the grain's next activation on
    /// another silo; a message sent once the activation ended may overtake
    /// them. A message that cannot cross to another silo, such as an
    /// outcome or a request only the grain's own silo may send, is not
    /// taken in: its sender waits for the activation to end and is told
    /// where the grain lives next, as for any grain another silo holds, so
    /// that a [`Client::deliver_local`](crate::Client::deliver_local) hands
    /// it back. While no other silo may host the grain,
    /// its senders ask again until their message's deadline, then fail as
    /// for a fenced silo. Callers thus see a pause, not an error. A
    /// standalone silo has nowhere to send them, and hands them back
    /// undelivered.
    ///
    /// Resolves once every such activation ended, every message taken in
    /// for them was handed to the link of the silo holding the grain next,
    /// or given up, at the latest a response timeout after its activation
    /// ended or the message before it left, which has the drain
    /// [cut short](Drained::cut_short), every activation that had ended before, as when its
    /// store refused a save or the silo was fenced, was done handing on or
    /// giving up the requests it never ran, no sender waits for the directory
    /// to say where a grain lives, and every request that the silo's ingress
    /// had by the time the activations ended was handed on or answered, its
    /// reply taken by the link: replies of reads, failures and outcomes of a
    /// [`CallInto`](teatro::CallInto) included, and those of pinned and
    /// stateless grains too, as a drain should lose no reply. Those are the
    /// requests from other silos, one-way ones that found the ingress's
    /// [mailbox](crate::ClusterConfig::ingress_mailbox) full, or
    /// [as many held](crate::ClusterConfig::ingress_requests) as may be,
    /// included, and
    /// those that another silo refused or never received, the silo's own or
    /// sent on for another, which wait to be sent again.
    /// It waits for them for the response timeout at most once the
    /// activations ended, and reports that it was
    /// [cut short](Drained::cut_short) when one did not leave by then, or
    /// was lost since the drain began.
    ///
    /// Before it waits for those requests, the silo's [clock](crate::Clock)
    /// has handed the grains with timers over to the silos that host them
    /// next. The drain waits for that as long as some silo may take such a
    /// grain, and gives the grain up once every answer of the directory during
    /// a whole response timeout named none. So the last silo of a cluster
    /// drains too, while a directory that never answers holds up a drain
    /// without a window. A silo without a network gives them up at once. Those
    /// whose timers end with the silo are reported as
    /// [`unwoken`](Drained::unwoken).
    ///
    /// The drain then waits for the turns that stateless grains run for
    /// one-way messages, and after them for what pinned grains and pools run
    /// or hold in their mailboxes, the silo's system grains included, and then
    /// for the tasks that carry the outcomes of a
    /// [`CallInto`](teatro::CallInto) answered on this silo to their grains,
    /// those of the last turns it waited for included. It counts each of the
    /// three as it gets there, and does not wait for what comes later, such as
    /// a message one of those turns sends to another pinned grain, but reports
    /// what is [unfinished](Drained::unfinished) as it returns. Without a
    /// window, it waits for each of the three as long as something it counted
    /// there, of any grain, finishes within each response timeout, and is cut
    /// short otherwise: so ends a drain that a turn of a pinned or stateless
    /// grain itself awaits. When the requests before took the whole response
    /// timeout, it does not wait for any of this.
    ///
    /// While stateless grains keep running, requests of peers for them go to
    /// another silo that hosts the grain, from the start of the drain on and
    /// for as long as this silo runs, and the peer hears of that silo. They run
    /// here when the directory names none, or gave no answer by half of the
    /// time the request had left, as those of this silo itself always do.
    ///
    /// Before it waits for these three, the silo stops taking one-way messages,
    /// a [`CallInto`](teatro::CallInto) included, from peers for its pinned,
    /// pooled and stateless grains, also those a peer only sent on, so that a
    /// peer that never stops sending them keeps no drain from ending cleanly.
    /// It waits first until the mailboxes of their grains hold those it took.
    /// The peer then looks for another silo that hosts the grain, every
    /// [`fenced_retry`](crate::ClusterConfig::fenced_retry), and its silo
    /// [hears](Silo::undelivered) of the message as lost when none did by its
    /// deadline. Outcomes of calls are taken until just before the drain
    /// returns, and then refused in the same way. Calls go on being served, as
    /// their callers learn of a loss. **A silo that goes on running after
    /// a drain keeps refusing those messages for good**, also when the window
    /// passed, and when the future was dropped once the silo had begun to.
    ///
    /// After these three, it waits for what the silo's
    /// [persistent channel](crate::local::channel) had stored by then, as the
    /// grains that messages are for may live on other silos: as long as grains
    /// settle some of that within each response timeout, and for at most half
    /// of what is left of the window. The rest stays in the log and is counted
    /// as [`kept`](Drained::kept), which does not cut the drain short,
    /// unless the channel cannot tell how much it is. So the last silo of a
    /// cluster, with messages for grains that no silo hosts any more, waits one
    /// response timeout for them.
    ///
    /// Last, it waits until the peers took the one-way messages and the
    /// outcomes that the silo's links carry to them, and until what came back
    /// was sent again or reported lost. That takes until no message is on its
    /// way to any of these peers for a moment, within the window, or one
    /// response timeout without one, and is skipped when the wait before was
    /// cut short. Without a window it is skipped too, along with the waits for
    /// stateless and pinned grains, when the requests before took the whole
    /// response timeout, and the drain is then cut short.
    ///
    /// Pinned and stateless grains keep running, so that the last saves
    /// reach their stores. A silo in a cluster tells its directory as the
    /// drain starts that it [drains](teatro::system::Hosting::Draining), so
    /// that it gets no more grains and their senders wait for another silo. It
    /// keeps renewing its lease while activations retire, replies leave and
    /// pinned grains catch up, and ends the lease after that, so other silos
    /// may take its grains at once. Draining again waits for the same
    /// activations, those still handing on what they never ran or what was
    /// taken in for them included, and anew for pinned and stateless grains.
    ///
    /// The report tells whether a message was given up that an activation had
    /// queued or that was taken in for it, and counts, as
    /// [`unsaved`](Drained::unsaved), the activations that ended without saving
    /// the turns they deferred, from the beginning of the drain until it looks
    /// for the last time. Drains that run at once each tell of all that was
    /// lost so while they ran, whichever of them caused it. One whose window
    /// passed may count too few, but it is [cut short](Drained::cut_short)
    /// anyway.
    ///
    /// The drain takes at most `config`'s
    /// [window](DrainConfig::window), when it has one: once that passed,
    /// it gives up what still waits for a retiring grain, unless another
    /// drain waits for that too, stops waiting for what ended activations still
    /// hand on, for the futures of [`Boot::on_drain`], for the requests waiting
    /// to be sent again, for the replies to other silos and for pinned and
    /// stateless grains, leaving them to the executor, ends the lease, and
    /// returns [cut short](Drained::cut_short). When activations still run by then,
    /// it does not end the lease, as other silos could run their grains
    /// beside them. It fences the silo instead, as
    /// [`Fencer::fence_within`] does, and stops renewing the lease, which
    /// lapses with their claims as told below, also when the process stops.
    /// Until then their grains are served nowhere else and their senders on
    /// other silos wait, while a grain whose activation ended is free at
    /// once. Senders on this silo wait until the activation ended, or until
    /// their deadline: they cannot reach a grain that moved to another silo
    /// after the lapse while its old turn still runs here. A write
    /// turn that ends after the claims lapsed gets no reply. The silo claims
    /// nothing any more, and draining it again waits for those activations
    /// but does not end the lease.
    ///
    /// Otherwise it waits for the directory's answer
    /// to its first request to end the lease, but no longer past the
    /// window while the directory does not answer: the silo keeps asking,
    /// while the executor runs, for at most a lease
    /// ([`ClusterConfig::lease`](crate::ClusterConfig::lease)). A lease the
    /// directory never heard end, as while it does not answer, lapses on
    /// its own, with the claims and advertisements it holds, a lease and a
    /// renewal period ([`ClusterConfig::renew_every`](crate::ClusterConfig::renew_every))
    /// after the directory last confirmed it.
    ///
    /// Dropping the future instead leaves the activations retiring, and the
    /// lease not ended. While the executor runs, they go on handing on what
    /// was taken in for them: the drop itself gives no message up.
    ///
    /// Several drains may run at once, and the window of one ends only its own
    /// wait: what waits for activations still retiring, or for the directory,
    /// is given up then only when no other drain waits for these any more.
    /// What was taken in for an activation that has ended by then is handed on
    /// until the last window of the drains that waited as that began, or
    /// without a window if one of them has none; the requests it never ran are
    /// handed on whatever the windows. Either is given up at the latest as told
    /// above.
    ///
    /// The future is not `Send`: await it where the silo was built, or in
    /// the program's main task.
    pub fn drain(&self, config: DrainConfig) -> impl Future<Output = Drained> + use<S> {
        let silo = self.silo;
        let began = silo.binding().now();
        let until = config.window.map(|window| began.saturating_add(window));
        let retiring: Vec<_> = self
            .retiring
            .iter()
            .map(|retire| retire(silo, until))
            .collect();
        let draining: Vec<_> = self.drains.iter().map(|drain| drain(silo)).collect();
        let moved = call(&self.waits.moved, silo, until);
        let replied = call(&self.waits.replied, silo, until);
        let activators = self.waits.activators.clone();
        let pinned = self.waits.pinned.clone();
        let shutters = self.waits.shutters.clone();
        let pinned_settled = call(&self.waits.settled, silo, until);
        let drained = call(&self.waits.drained, silo, until);
        let landed = call(&self.waits.landed, silo, until);
        let left = call(&self.waits.left, silo, until);
        async move {
            #[cfg(feature = "tracing")]
            tracing::info!(target: crate::trace::CLUSTER, "silo draining");
            let hooks = async move {
                let draining = pin!(join_all(draining));
                let Some(until) = until else {
                    draining.await;
                    return Drained::default();
                };
                let left = until.saturating_sub(silo.binding().now());
                let lapsed = pin!(silo.binding().sleep(left));
                Drained {
                    cut_short: matches!(select(draining, lapsed).await, Either::Right(_)),
                    ..Drained::default()
                }
            };
            let retired = async {
                let firsts = activators.iter().map(|asked| Glance::at(silo, asked));
                let firsts = join_all(firsts).await;
                (firsts, join_all(retiring).await)
            };
            let ((firsts, retired), hooked) = join(retired, hooks).await;
            let report = retired.into_iter().fold(hooked, Drained::and);
            let report = report.and(moved.await);
            let retired = silo.binding().now();
            let mut report = report.and(replied.await);
            let replied = silo.binding().now();
            let in_time = replied.saturating_sub(retired) < silo.config().response_timeout;
            let shut = if until.is_some() || in_time {
                until
            } else {
                Some(replied)
            };
            let shut = crate::backlog::shut(silo, &shutters, Shut::Requests, shut).await;
            if until.is_some() || in_time {
                let mut settled = shut;
                let waits: [(_, Awaited<S>); 3] = [
                    (&activators, Ask::Wait),
                    (&pinned, Ask::Wait),
                    (&pinned, Ask::Carried),
                ];
                for (asked, ask) in waits {
                    settled = settled.and(crate::backlog::settle(silo, asked, ask, until).await);
                }
                settled = settled.and(pinned_settled.await);
                if until.is_some() || !settled.cut_short {
                    settled = settled.and(landed.await);
                }
                report = report.and(settled);
            } else {
                report.cut_short = true;
            }
            let report = report.and(left.await);
            let shut = until.or_else(|| report.cut_short.then(|| silo.binding().now()));
            let shut = crate::backlog::shut(silo, &shutters, Shut::Outcomes, shut).await;
            let report = report.and(shut);
            let activators = activators.into_iter().zip(firsts.into_iter().map(Some));
            let looks = activators.chain(pinned.into_iter().map(|asked| (asked, None)));
            let looks = looks.map(|(asked, first)| crate::backlog::look(silo, asked, first, began));
            let (looks, drained) = join(join_all(looks), drained).await;
            let report = looks.into_iter().fold(report.and(drained), Drained::and);
            #[cfg(feature = "tracing")]
            if report.is_clean() {
                tracing::info!(target: crate::trace::CLUSTER, "silo drained");
            } else {
                tracing::warn!(target: crate::trace::CLUSTER, ?report, "silo drained, cut short");
            }
            report
        }
    }

    /// A handle that fences the silo from wherever its directory learns
    /// that the silo's lease ended, sooner than the next renewal would.
    #[must_use]
    pub fn fencer(&self) -> Fencer<S> {
        Fencer {
            silo: self.silo,
            fences: self.fences.clone(),
        }
    }
}

/// Fences a started silo, from [`Running::fencer`].
#[derive_where(Clone)]
pub struct Fencer<S: Silo> {
    silo: &'static S,
    fences: Vec<Fence<S>>,
}

impl<S: Silo> fmt::Debug for Fencer<S> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Fencer")
            .field("fences", &self.fences.len())
            .finish_non_exhaustive()
    }
}

impl<S: Silo> Fencer<S> {
    /// Fence the silo, whose claims lapsed already, as the silo does when
    /// its lease ended: another silo may claim its grains now. Every
    /// activation of its virtual grains stops serving at once: it finishes
    /// the write turn it is running, which cannot be interrupted and, if it
    /// is saved or cleared, gets no reply, and the reads it is running, whose
    /// requests went to the grain already, saves the turns it deferred,
    /// and hands
    /// every request and one-way message still queued for it back to the
    /// silo, which sends each to the grain's next activation once the
    /// directory names it: on the silo that took the grain over, or here
    /// once this silo claimed it again. A message whose own deadline, or
    /// the response timeout, passes first is given up: its caller gets no
    /// reply, and the [silo](Silo::undelivered)
    /// hears of a one-way message.
    /// [What is promised](crate#what-is-promised) says what a fence may still
    /// let through.
    ///
    /// Until the silo's next confirmed renewal lifts the fence, it claims
    /// no grain: what it is sent meanwhile waits, and silos sending to it
    /// are told to try again once its claims lapsed. While the silo drains,
    /// this goes only for grains whose activation still runs on it.
    pub fn fence(&self) {
        self.fence_until(self.silo.binding().now());
    }

    /// [`fence`](Self::fence), for a silo whose claims lapse `window` from
    /// now: its activations keep serving what they queued, and let the
    /// reads they run finish, until
    /// [`fence_margin`](crate::ClusterConfig::fence_margin) before then.
    pub fn fence_within(&self, window: Duration) {
        self.fence_until(self.silo.binding().now().saturating_add(window));
    }

    /// Fence the silo, whose claims lapse at `lapse` on the binding's
    /// clock.
    fn fence_until(&self, lapse: Duration) {
        #[cfg(feature = "tracing")]
        tracing::warn!(target: crate::trace::CLUSTER, "silo fenced: its lease ended");
        for fence in &self.fences {
            fence(self.silo, Standing::Fenced(lapse));
        }
    }
}

/// The [lanes](GrainInterface::LANE) of pinned grains, beside their mailboxes.
#[derive_where(Clone; I::Key)]
#[derive_where(Default)]
pub(crate) struct Lanes<I: GrainInterface, S: Silo, R: 'static> {
    pub(crate) keys: HashMap<I::Key, Mailbox<I, S, R>>,
    /// That of a grain serving every key.
    pub(crate) any: Option<Mailbox<I, S, R>>,
}

enum Hosting<I: GrainInterface, S: Silo, R: 'static> {
    Nothing,
    Pinned {
        keys: HashMap<I::Key, Mailbox<I, S, R>>,
        any: Option<Mailbox<I, S, R>>,
        lanes: Lanes<I, S, R>,
        /// The activator that finds the grains of other keys on other silos,
        /// and starts none.
        elsewhere: Option<Mailbox<ActivatorApi<I, S, R>, S>>,
    },
    Activated {
        activator: Mailbox<ActivatorApi<I, S, R>, S>,
        fencing: StandingSender<S>,
        asker: Asker<S>,
        places: Places<I, S>,
        handover: Option<crate::cluster::Handover<I, S, R>>,
        idle: Option<Duration>,
        deferral: Deferral,
        /// Whether the grains are stateless.
        stateless: bool,
    },
}

/// How silo `S` serves grains of interface `I`: through the fixed mailboxes
/// of pinned grains, or through the activator grain that starts activations
/// on demand. A host never changes once built.
pub struct Host<I: GrainInterface, S: Silo, R: 'static = <I as GrainInterface>::Request> {
    hosting: Hosting<I, S, R>,
    store_outlives_silo: bool,
}

impl<I: GrainInterface, S: Silo, R: 'static> fmt::Debug for Host<I, S, R> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let kind = match &self.hosting {
            Hosting::Nothing => "nothing",
            Hosting::Pinned { .. } => "pinned",
            Hosting::Activated { .. } => "activated",
        };
        f.debug_struct("Host")
            .field("interface", &I::NAME)
            .field("hosting", &kind)
            .field("store_outlives_silo", &self.store_outlives_silo)
            .finish()
    }
}

impl<I: GrainInterface, S: Silo, R: 'static> Default for Host<I, S, R> {
    fn default() -> Self {
        Self::nothing()
    }
}

impl<I: GrainInterface, S: Silo, R: 'static> Host<I, S, R> {
    /// A host serving no grain: every message is handed back.
    #[must_use]
    pub const fn nothing() -> Self {
        Self {
            hosting: Hosting::Nothing,
            store_outlives_silo: true,
        }
    }

    pub(crate) fn pinned(
        keys: HashMap<I::Key, Mailbox<I, S, R>>,
        any: Option<Mailbox<I, S, R>>,
    ) -> Self {
        Self {
            hosting: Hosting::Pinned {
                keys,
                any,
                lanes: Lanes::default(),
                elsewhere: None,
            },
            store_outlives_silo: true,
        }
    }

    /// Pinned grains serving `keys`, and `elsewhere`, when given, finding
    /// those of other keys that other silos pin.
    pub(crate) fn pinned_beside(
        keys: HashMap<I::Key, Mailbox<I, S, R>>,
        elsewhere: Option<Mailbox<ActivatorApi<I, S, R>, S>>,
    ) -> Self {
        Self {
            hosting: Hosting::Pinned {
                keys,
                any: None,
                lanes: Lanes::default(),
                elsewhere,
            },
            store_outlives_silo: true,
        }
    }

    /// This host, whose pinned grains have `beside` their mailboxes these
    /// lanes.
    pub(crate) fn with_lanes(mut self, beside: Lanes<I, S, R>) -> Self {
        if let Hosting::Pinned { lanes, .. } = &mut self.hosting {
            *lanes = beside;
        }
        self
    }

    pub(crate) fn activated(
        activator: Mailbox<ActivatorApi<I, S, R>, S>,
        (fencing, asker): (StandingSender<S>, Asker<S>),
        places: Places<I, S>,
        handover: Option<crate::cluster::Handover<I, S, R>>,
        (idle, deferral): (Option<Duration>, Deferral),
        stateless: bool,
    ) -> Self {
        Self {
            hosting: Hosting::Activated {
                activator,
                fencing,
                asker,
                places,
                handover,
                idle,
                deferral,
                stateless,
            },
            store_outlives_silo: true,
        }
    }

    /// This host, of grains whose store outlives the silo or does not.
    pub(crate) fn stored(self, outlives_silo: bool) -> Self {
        Self {
            store_outlives_silo: outlives_silo,
            ..self
        }
    }

    /// Whether what the grains hosted here save outlives this silo, as the
    /// [`Stores`](crate::Stores) they were hosted with says: `true` for
    /// grains hosted without one.
    ///
    /// When it does not, a grain may defer a save it would otherwise wait
    /// for, as [`Reminders`](crate::Reminders) does when a timer starts. A
    /// crash of the silo, which any grain that panics causes, or a later save
    /// the store refuses or does not answer, then loses what was deferred.
    #[must_use]
    pub const fn store_outlives_silo(&self) -> bool {
        self.store_outlives_silo
    }

    /// A host reaching the same pinned grains, for another silo of the same
    /// type in this process, such as a store or directory backend that two
    /// silos share. `None` for hosts that start activations, which belong
    /// to their own silo.
    ///
    /// Only the pinned grains are shared. The other silo hands back messages
    /// for a key that none of them serves, even when a third silo pins it,
    /// as what finds it there belongs to the silo that called
    /// [`pin`](crate::shared::pin) or [`pool`](crate::shared::pool). Nor does
    /// it advertise the grains, or serve them to other silos.
    ///
    /// Sharing a store does not change what the grains saved in it were told
    /// of it: host them with [`Stores`](crate::Stores) that answer `true` to
    /// [`outlives_silo`](crate::Stores::outlives_silo), which
    /// [`MemoryStores`](crate::MemoryStores) do not.
    #[must_use]
    pub fn share(&self) -> Option<Self> {
        match &self.hosting {
            Hosting::Nothing => Some(Self::nothing()),
            Hosting::Pinned {
                keys, any, lanes, ..
            } => Some(Self::pinned(keys.clone(), any.clone()).with_lanes(lanes.clone())),
            Hosting::Activated { .. } => None,
        }
    }

    pub(crate) const fn idle(&self) -> Option<Duration> {
        match &self.hosting {
            Hosting::Activated { idle, .. } => *idle,
            Hosting::Nothing | Hosting::Pinned { .. } => None,
        }
    }

    pub(crate) const fn deferral(&self) -> Deferral {
        match &self.hosting {
            Hosting::Activated { deferral, .. } => *deferral,
            Hosting::Nothing | Hosting::Pinned { .. } => Deferral::NEVER,
        }
    }

    /// The activator that knows where grains live: the one that starts them
    /// here, or, beside pinned grains, the one that only finds others on
    /// other silos.
    pub(crate) const fn activator(&self) -> Option<&Mailbox<ActivatorApi<I, S, R>, S>> {
        match &self.hosting {
            Hosting::Activated { activator, .. } => Some(activator),
            Hosting::Pinned { elsewhere, .. } => elsewhere.as_ref(),
            Hosting::Nothing => None,
        }
    }

    /// How a request a fenced activation hands back crosses to the silo
    /// that took its grain over, when it can.
    pub(crate) const fn handover(&self) -> Option<crate::cluster::Handover<I, S, R>> {
        match &self.hosting {
            Hosting::Activated { handover, .. } => *handover,
            Hosting::Nothing | Hosting::Pinned { .. } => None,
        }
    }

    /// Where the activator hears how the silo's lease stands, which it
    /// reads before every turn.
    pub(crate) const fn fencing(&self) -> Option<&StandingSender<S>> {
        match &self.hosting {
            Hosting::Activated { fencing, .. } => Some(fencing),
            Hosting::Nothing | Hosting::Pinned { .. } => None,
        }
    }

    /// Where the activations tell their activator what they lost, for the
    /// drains.
    pub(crate) const fn asker(&self) -> Option<&Asker<S>> {
        match &self.hosting {
            Hosting::Activated { asker, .. } => Some(asker),
            Hosting::Nothing | Hosting::Pinned { .. } => None,
        }
    }
}

impl<I: GrainInterface<Key: Hash>, S: Silo, R: From<I::Request> + 'static> Host<I, S, R> {
    /// Which grains the silo advertises it may host: those its pinned grains
    /// serve, or those the placement allows here, and none when the silo only
    /// reaches them. Keys are encoded by `codec` in at most `size.limit` bytes.
    pub(crate) fn eligible(
        &self,
        silo: &'static S,
        codec: &CodecOf<S>,
        size: FrameSize,
    ) -> Vec<Eligible<BufferOf<S>>>
    where
        CodecOf<S>: Encode<I::Key>,
    {
        match &self.hosting {
            Hosting::Nothing => Vec::new(),
            Hosting::Pinned { any: Some(_), .. } => alloc::vec![Eligible::AnyKey],
            Hosting::Pinned {
                keys, any: None, ..
            } => keys
                .keys()
                .filter_map(|key| encode(codec, key, size))
                .map(Eligible::Key)
                .collect(),
            Hosting::Activated { places, .. } => (places.eligible)(silo, codec, size),
        }
    }

    /// Whether the grain `key` may live here, rather than only be reached.
    pub(crate) fn may_host(&self, silo: &'static S, key: &I::Key) -> bool {
        match &self.hosting {
            Hosting::Nothing => false,
            Hosting::Pinned { keys, any, .. } => any.is_some() || keys.contains_key(key),
            Hosting::Activated { places, .. } => (places.allows)(silo, key),
        }
    }

    /// Whether the grain `key` runs on this silo whatever becomes of its
    /// drains, as pinned, pooled and stateless grains do.
    pub(crate) fn keeps(&self, silo: &'static S, key: &I::Key) -> bool {
        let keeps = match &self.hosting {
            Hosting::Nothing => false,
            Hosting::Pinned { .. } => true,
            Hosting::Activated { stateless, .. } => *stateless,
        };
        keeps && self.may_host(silo, key)
    }

    /// The mailbox of the pinned grain that serves every key, if there is one.
    pub(crate) const fn pinned_everywhere(&self) -> Option<&Mailbox<I, S, R>> {
        match &self.hosting {
            Hosting::Pinned { any, .. } => any.as_ref(),
            Hosting::Nothing | Hosting::Activated { .. } => None,
        }
    }

    /// Where a request for the grain `key` goes, as decided without
    /// waiting.
    pub(crate) fn target(&self, silo: &'static S, key: &I::Key) -> Target<'_, I, S, R> {
        match &self.hosting {
            Hosting::Nothing => Target::Refused,
            Hosting::Pinned {
                keys,
                any,
                elsewhere,
                ..
            } => match (keys.get(key).or(any.as_ref()), elsewhere) {
                (Some(mailbox), _) => Target::Grain(mailbox),
                (None, Some(activator)) if silo.network().is_some() => Target::Activator(activator),
                (None, _) => Target::Refused,
            },
            Hosting::Activated {
                activator, places, ..
            } => {
                if (places.allows)(silo, key) || silo.network().is_some() {
                    Target::Activator(activator)
                } else {
                    Target::Refused
                }
            }
        }
    }

    /// Queue `value`, wrapped into an envelope, for the pinned grain `key`
    /// without waiting. Hands `value` back when the silo cannot take it now:
    /// no pinned grain serves the key, or its mailbox is full or closed.
    pub(crate) fn try_deliver<T>(
        &self,
        silo: &'static S,
        key: I::Key,
        value: T,
        wrap: impl FnOnce(I::Key, T) -> Envelope<I, S>,
    ) -> Result<(), T> {
        deliver_first([self.mailbox(silo, &key)], key, value, wrap)
    }

    /// The mailbox of the pinned grain `key`.
    fn mailbox(&self, silo: &'static S, key: &I::Key) -> Option<&Mailbox<I, S, R>> {
        match self.target(silo, key) {
            Target::Refused | Target::Activator(_) => None,
            Target::Grain(mailbox) => Some(mailbox),
        }
    }

    /// [`try_deliver`](Self::try_deliver) for what nobody could be told to
    /// send again, which goes into the [lane](GrainInterface::LANE) of the
    /// pinned grain `key` while its mailbox is full. Hands `value` back when
    /// that has no room either: the grain is gone or has no lane, or the
    /// binding bounds that too.
    pub(crate) fn try_deliver_beside<T>(
        &self,
        silo: &'static S,
        key: I::Key,
        value: T,
        wrap: impl FnOnce(I::Key, T) -> Envelope<I, S>,
    ) -> Result<(), T> {
        let lane = match &self.hosting {
            Hosting::Pinned { lanes, .. } => lanes.keys.get(&key).or(lanes.any.as_ref()),
            Hosting::Nothing | Hosting::Activated { .. } => None,
        };
        deliver_first([self.mailbox(silo, &key), lane], key, value, wrap)
    }
}

/// Queue `value`, wrapped into an envelope, in the first of `ways` that has
/// room, or hand it back.
fn deliver_first<const N: usize, I, S, R, T>(
    ways: [Option<&Mailbox<I, S, R>>; N],
    key: I::Key,
    value: T,
    wrap: impl FnOnce(I::Key, T) -> Envelope<I, S>,
) -> Result<(), T>
where
    I: GrainInterface,
    S: Silo,
    R: From<I::Request> + 'static,
{
    let permit = ways
        .into_iter()
        .flatten()
        .find_map(ChannelsOf::<S>::try_reserve);
    let Some(permit) = permit else {
        return Err(value);
    };
    ChannelsOf::<S>::send(permit, wrap(key, value).into_mailbox());
    Ok(())
}

/// Where a request goes: nowhere, straight into a grain's mailbox, or
/// through the activator of its interface.
pub(crate) enum Target<'a, I: GrainInterface, S: Silo, R: 'static> {
    Refused,
    Grain(&'a Mailbox<I, S, R>),
    Activator(&'a Mailbox<ActivatorApi<I, S, R>, S>),
}
