//! The calls grain's interface and the messages it takes.

use core::fmt;
use core::time::Duration;

use teatro::CallError;
use teatro::Message;
use teatro::SiloOnly;
use teatro::system::CallId;

use super::Callee;
use super::Toward;
use crate::binding::Silo;
use crate::cluster::BufferOf;
use crate::cluster::Decoder;
use crate::cluster::PeerOf;
use crate::host::ReplySender;
use crate::host::Teller;

/// The calls a silo awaits from other silos, and the requests on their way
/// to each peer: callers register each call before its frame leaves, and
/// the silo's ingress files each reply here; senders of one-way messages and
/// of outcomes, and of the calls that this silo sends on for another, take a
/// place among the requests in flight to a peer before their frame leaves, and
/// links give it back once the peer took the frame or did not. A one-way
/// message gets its id with its place.
///
/// Places come back through three channels, one for those of requests, one for
/// those of outcomes and one for those of calls sent on, so that none takes
/// room from another. The grain
/// reads all three before every turn, and each holds every place of its kind
/// the grain hands out, so that no full mailbox drops one; a [`Landed`] wakes
/// the grain to read them.
///
/// It also owns the queue of each grain on another silo that had no room for
/// a call or a one-way message: whose turn it is to be offered to it, and for
/// each call whether it is waiting, when nothing but this silo has it, or
/// away, when it may run.
/// It marks a call away before each attempt, and waiting again only once that
/// came back for certain, so that it alone can tell how a call ended. While a
/// queue exists, a call or one-way message to its grain waits for a turn before
/// it leaves, and what has a turn takes no place. The ingress keeps those that
/// came back, and hears from this grain, over a channel of its own, when each
/// leaves again. Nobody awaits a one-way message once its link took it, so
/// from then on it is like a call this silo sent on for another.
///
/// Calls and their replies go through the same mailbox, so a call is always
/// registered before its reply arrives. A peer wrote the reply, so a task of
/// its own decodes it: a codec that panics there costs one caller its reply,
/// not the silo this grain. Only when neither the executor nor the silo's
/// spawner has room for that task does the grain decode it in its turn.
#[teatro::interface(name = "_teatro.calls", version = 1, key = (), placement = SiloOnly)]
pub trait CallsApi<S: Silo> {
    #[accepts]
    #[silo_only]
    fn expect(_: Expect<S>);
    #[accepts]
    #[silo_only]
    fn answer(_: Answer<BufferOf<S>>);
    #[accepts]
    #[silo_only]
    fn forget(_: Forget);
    #[accepts]
    #[silo_only]
    fn given_back(_: GivenBack<S>);
    #[accepts]
    #[silo_only]
    fn time_out(_: TimeOut);
    #[accepts]
    #[silo_only]
    fn board(_: Board<S>);
    #[accepts]
    #[silo_only]
    fn landed(_: Landed);
    #[accepts]
    #[silo_only]
    fn sound(_: Sound<S>);
    #[accepts]
    #[silo_only]
    fn abandoned(_: Abandoned<S>);
}

/// A call or a one-way message is about to leave, as `sort` says. `grant` hears
/// its id once it may; or, of a call, that the silo awaits too many calls
/// already: that call must not leave. While it has to wait, `grant` hears that
/// first: for a turn, while the grain `to` has a queue, or, for a one-way
/// message without a turn, for a place among the requests on their way to its
/// peer, and then again if it goes on to wait for a turn. One that is to go by
/// name does not wait for a place, but hears that there is none. A sender gives
/// back the turn or the place it does not use, and closes `grant` as it stops
/// waiting. The silo's own calls take no place, and those it sends on for
/// another silo ask for theirs with a [`Board`].
///
/// The id of a call is the next value of the silo's counter that no awaited
/// call has. It is unique among the calls its silo awaits, and only there:
/// peers echo it back to the incarnation of the silo that sent the call, and
/// links never hand a frame for an earlier incarnation to a later one. The id
/// of a one-way message is its place in the order of all, so that it is
/// known wherever the message comes back from. It never leaves the silo.
#[derive(Message)]
#[message(name = "_teatro.calls.expect", reply = ())]
pub struct Expect<S: Silo> {
    /// The grain it is for.
    pub to: Callee<BufferOf<S>>,
    /// Whether it waits for a turn while that grain has a queue, rather than
    /// leave at once.
    pub queues: bool,
    /// Its place in the order of all, if it asked to leave before.
    pub place: Option<u64>,
    /// What leaves.
    pub sort: Sort<S>,
    /// When its sender stops waiting.
    pub until: Duration,
    /// Where it hears that it may leave: room for three answers.
    pub grant: ReplySender<S>,
}

/// What an [`Expect`] asks for.
pub enum Sort<S: Silo> {
    /// A call, whose reply is awaited until its caller stops waiting.
    Call {
        /// Where the reply goes.
        reply: ReplySender<S>,
        /// Reads the reply.
        decode: Decoder<S>,
    },
    /// A one-way message, which takes a place among the requests on their way
    /// to a peer unless it has a turn.
    OneWay {
        /// Where it goes.
        toward: Toward<PeerOf<S>>,
    },
}

impl<S: Silo> fmt::Debug for Sort<S> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::Call { .. } => "Call",
            Self::OneWay { .. } => "OneWay",
        })
    }
}

impl<S: Silo> fmt::Debug for Expect<S> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Expect")
            .field("until", &self.until)
            .finish_non_exhaustive()
    }
}

/// What became of call `id`: the encoding of its reply, or why it has
/// none.
#[derive(Debug, Message)]
#[message(name = "_teatro.calls.answer", reply = (), bounds(B: 'static))]
pub struct Answer<B> {
    /// Correlation id of the call.
    pub id: u64,
    /// The encoded reply, or why there is none.
    pub reply: Result<B, CallError>,
}

/// Call `id` never left: stop waiting for it.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Message)]
#[message(name = "_teatro.calls.forget", reply = ())]
pub struct Forget {
    /// Correlation id of the call.
    pub id: u64,
}

/// The call or one-way message `call` certainly reached no mailbox, and the
/// ingress keeps its frame: its peer gave it back or was never reached, or it
/// found no room here. It waits until this grain lets it leave again, wherever
/// the grain `to` lives then, or gives it up.
#[derive(Message)]
#[message(name = "_teatro.calls.given_back", reply = ())]
pub struct GivenBack<S: Silo> {
    /// The call.
    pub call: CallId<PeerOf<S>>,
    /// The grain it is for.
    pub to: Callee<BufferOf<S>>,
    /// When it is given up.
    pub until: Duration,
    /// When it may leave again at the earliest.
    pub rests: Duration,
    /// Whether its grain had no room: then it waits in the queue of that
    /// grain, which begins with it if there is none.
    pub full: bool,
    /// Whether it was offered with leave to wait, which it is not again
    /// once that leave ended.
    pub offered: bool,
}

impl<S: Silo> fmt::Debug for GivenBack<S> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("GivenBack")
            .field("call", &self.call)
            .field("until", &self.until)
            .field("full", &self.full)
            .field("offered", &self.offered)
            .finish_non_exhaustive()
    }
}

/// A caller stops waiting at `at`, the end of its call's response timeout.
/// Before this is answered, every call given up by then heard how it ended: as
/// refused while it was waiting, and with nothing while it was away. The silo
/// awaits none of them any more, and sends none again.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Message)]
#[message(name = "_teatro.calls.time_out", reply = ())]
pub struct TimeOut {
    /// When it stops waiting, on the silo's clock.
    pub at: Duration,
}

/// The outcome of a request, or a call sent on for another silo, asks for a
/// place among those on their way `toward` a peer, as `load` says, which it
/// keeps until that is given back: `grant` hears once it has it. A sender that
/// stops waiting closes `grant`, and one that was granted a place it does not
/// use gives it back. Outcomes and calls sent on count apart from requests and
/// from each other, and wait only while as many places of their kind are out as
/// can come back.
#[derive(Message)]
#[message(name = "_teatro.calls.board", reply = ())]
pub struct Board<S: Silo> {
    /// Where it goes to, or came from.
    pub toward: Toward<PeerOf<S>>,
    /// How it takes the place.
    pub load: Load,
    /// Where the place is granted.
    pub grant: ReplySender<S>,
}

/// How an outcome or a call sent on takes its place.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum Load {
    /// A new one, to go to the peer.
    Outcome,
    /// The peer's answer to a request brought the outcome. It takes over the
    /// place of that request, which then counts as an outcome's. While it
    /// waits, the request keeps its place.
    Brought,
    /// A new one, for a call that this silo sends on to the peer for whoever
    /// made it.
    SentOn,
}

impl<S: Silo> fmt::Debug for Board<S> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Board")
            .field("toward", &self.toward)
            .field("load", &self.load)
            .finish_non_exhaustive()
    }
}

/// Places came back: requests that took them arrived at their peer, or
/// never will. Wakes the grain, which reads every place given back before
/// each turn, and gives each to the next request waiting for its peer; or
/// turns of its queues did, or it is time to go on with them.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Message)]
#[message(name = "_teatro.calls.landed", reply = ())]
pub struct Landed;

/// Whoever sent `call`, which was offered to a full grain, went away before its
/// link answered: no drain waits for it any more, and it is let go if it comes
/// back. Its turn is still the link's to give back.
#[derive(Message)]
#[message(name = "_teatro.calls.abandoned", reply = ())]
pub struct Abandoned<S: Silo> {
    /// The call.
    pub call: CallId<PeerOf<S>>,
}

impl<S: Silo> fmt::Debug for Abandoned<S> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Abandoned")
            .field("call", &self.call)
            .finish()
    }
}

/// A drain asks what is still on its way: once every peer that requests are
/// on their way to now had none for a moment, and every call that is offered to
/// a full grain now came back or arrived, `told` hears how many requests
/// ever came back to the silo, to be sent again through its ingress or to be
/// told as lost.
/// When that is no more than before, and the ingress has handed on what it
/// had in between, nothing the drain asked about is on its way any more.
///
/// `told` is dropped without an answer when the time of one of those calls ran
/// out before anybody heard how it fared, so that the drain does not end clean.
#[derive(Message)]
#[message(name = "_teatro.calls.sound", reply = ())]
pub struct Sound<S: Silo> {
    /// Where the count goes.
    pub told: Teller<S>,
}

impl<S: Silo> fmt::Debug for Sound<S> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("Sound")
    }
}
