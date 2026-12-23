//! The calls grain's interface and the messages it takes.

use core::fmt;
use core::time::Duration;

use teatro::CallError;
use teatro::Message;
use teatro::SiloOnly;
use teatro::system::CallId;

use super::Callee;
use crate::binding::Silo;
use crate::cluster::BufferOf;
use crate::cluster::Decoder;
use crate::cluster::PeerOf;
use crate::host::ReplySender;
use crate::host::Teller;

/// The calls a silo awaits from other silos, and the requests on their way
/// to each peer: callers register each call before its frame leaves, and
/// the silo's ingress files each reply here; senders of one-way requests and
/// of outcomes take a place among the requests in flight to a peer before
/// their frame leaves, and links give it back once the peer took the frame or
/// did not.
///
/// Places come back through two channels, one for those of requests and one for
/// those of outcomes, so that neither takes room from the other. The grain
/// reads both before every turn, and each holds every place of its kind the
/// grain hands out, so that no full mailbox drops one; a [`Landed`] wakes the
/// grain to read them.
///
/// It also owns the queue of each grain on another silo that had no room for
/// a call: whose turn it is to be offered to it, and for each call whether it
/// is waiting, when nothing but this silo has it, or away, when it may run.
/// It marks a call away before each attempt, and waiting again only once that
/// came back for certain, so that it alone can tell how a call ended. While a
/// queue exists, a call to its grain waits for a turn before it leaves. The
/// ingress keeps the calls that came back, and hears from this grain, over a
/// channel of its own, when each leaves again.
///
/// Calls and their replies go through the same mailbox, so a call is always
/// registered before its reply arrives. A peer wrote the reply, so a task of
/// its own decodes it: a codec that panics there costs one caller its reply,
/// not the silo this grain. Only when neither the executor nor the silo's
/// spawner has room for that task does the grain decode it in its turn.
#[teatro::interface(name = "_teatro.calls", version = 1, key = (), placement = SiloOnly)]
pub trait CallsApi<S: Silo> {
    #[accepts]
    #[local]
    fn expect(_: Expect<S>);
    #[accepts]
    #[local]
    fn answer(_: Answer<BufferOf<S>>);
    #[accepts]
    #[local]
    fn forget(_: Forget);
    #[accepts]
    #[local]
    fn given_back(_: GivenBack<S>);
    #[accepts]
    #[local]
    fn time_out(_: TimeOut);
    #[accepts]
    #[local]
    fn board(_: Board<S>);
    #[accepts]
    #[local]
    fn landed(_: Landed);
    #[accepts]
    #[local]
    fn sound(_: Sound<S>);
}

/// A call is about to leave: its reply, decoded with `decode`, goes to
/// `reply`, unless it arrives after `until`. `grant` hears the call's
/// correlation id, the next value of the silo's counter that no awaited
/// call has, once the silo awaits the call; or that the silo
/// awaits too many calls already: that call must not leave. While the grain
/// `to` has a queue, `grant` hears first that the call waits, and hears its id
/// once it has a turn, which it gives back if it does not use it. A sender that
/// stops waiting closes `grant`. Calls take no
/// place among the requests on their way to their peer.
///
/// A correlation id is unique among the calls its silo awaits, and only
/// there: peers echo it back to the incarnation of the silo that sent the
/// call, and links never hand a frame for an earlier incarnation to a
/// later one.
#[derive(Message)]
#[message(name = "_teatro.calls.expect", reply = ())]
pub struct Expect<S: Silo> {
    /// The grain it is for.
    pub to: Callee<BufferOf<S>>,
    /// Whether it waits for a turn while that grain has a queue, rather than
    /// leave at once.
    pub queues: bool,
    /// Its place in the order of all calls, if it asked to leave before.
    pub place: Option<u64>,
    /// Where the reply goes.
    pub reply: ReplySender<S>,
    /// Reads the reply.
    pub decode: Decoder<S>,
    /// When the caller stops waiting.
    pub until: Duration,
    /// Where the call hears that it may leave: room for two answers.
    pub grant: ReplySender<S>,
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

/// The call `call` certainly reached no mailbox, and the ingress keeps its
/// frame: its peer gave it back or was never reached, or it found no room
/// here. It waits until this grain lets it leave again, wherever the grain
/// `to` lives then, or gives it up.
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

/// A request, or the outcome of one, asks for a place among those on their
/// way to `peer`, as `load` says, which it keeps until that is given back:
/// `grant` hears once it has it. A sender that stops waiting closes `grant`,
/// and one that was granted a place it does not use gives it back.
#[derive(Message)]
#[message(name = "_teatro.calls.board", reply = ())]
pub struct Board<S: Silo> {
    /// The peer it goes to.
    pub peer: PeerOf<S>,
    /// What takes the place.
    pub load: Load,
    /// Where the place is granted.
    pub grant: ReplySender<S>,
}

/// What takes a place on the way to a peer.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum Load {
    /// A one-way request, which waits until fewer than the silo allows are on
    /// their way to its peer.
    Request,
    /// The outcome of a request, which counts apart from requests. It waits
    /// only while as many places of outcomes are out as can come back.
    Outcome,
    /// The outcome that the peer's answer to a request brought. It takes over
    /// the place of that request, which then counts as an outcome's. While it
    /// waits as any [`Outcome`](Self::Outcome) does, the request keeps its
    /// place.
    Brought,
}

impl<S: Silo> fmt::Debug for Board<S> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Board")
            .field("peer", &self.peer)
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
