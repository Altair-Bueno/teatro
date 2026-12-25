//! What an [`ActivatorApi`](super::ActivatorApi) is told and asked.

use alloc::vec::Vec;
use core::fmt;
use core::hash::Hash;
use core::time::Duration;

use derive_where::derive_where;
use teatro::GrainInterface;
use teatro::Message;
use teatro::system::ClaimNumber;

use crate::binding::Silo;
use crate::cluster::PeerOf;
use crate::delivery::Need;
use crate::host::ChannelsOf;
use crate::host::Done;
use crate::host::Inbox;
use crate::host::Resolver;
use crate::host::Stop;
use crate::host::Stopper;

/// What a sender lets the activator answer from when the grain is not here.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Trust {
    /// Where the activator remembers the grain to live, before it asks the
    /// directory.
    Remembered,
    /// The same, but the interface's grain link is to find a grain that nothing
    /// is known of [by its name](crate::host::Resolved::ByName).
    ByName,
    /// The directory alone, as what the activator remembers failed the sender.
    Fresh,
}

impl Trust {
    /// The directory alone when `fresh`, and what is remembered otherwise.
    #[must_use]
    pub const fn unless(fresh: bool) -> Self {
        if fresh { Self::Fresh } else { Self::Remembered }
    }
}

/// Send `reply` where messages to `key` go: the mailbox of its activation,
/// started if there is none or its mailbox closed, or the silo holding it, or
/// one drawn for the message among the silos that serve it, which is the silo
/// it came from only if no other does; or, while the silo is fenced, how long
/// until its claims lapse, as it claims nothing then. While the silo drains,
/// `reply` gets the mailbox that takes messages in for an activation still
/// retiring, when its message can cross to another silo, or else waits for
/// that activation to end; it waits for the directory to say where the grain
/// lives, and is told to ask again while no other silo may host it. It is also
/// told so while the only silos that may have hosted the grain are other ones
/// that drain. `reply` is
/// dropped unanswered when the message can go nowhere, as on a drained
/// standalone silo, or when the directory names no silo that may host the
/// grain, nor one that drains, or does not answer: a sender told of a drain
/// before keeps asking even then, until its message's deadline, and any other
/// fails at once. The outcome of a call is an exception: when the directory
/// answers that no silo but draining ones may host the grain, this silo claims
/// the grain and starts it, until a drain gave up waiting or the
/// [last](Drain::last) one began.
#[derive(Message)]
#[message(name = "_teatro.activator.resolve", reply = ())]
pub struct Resolve<I: GrainInterface, S: Silo, Q: 'static = <I as GrainInterface>::Request> {
    /// The grain to reach.
    pub key: I::Key,
    /// Where the answer goes.
    pub reply: Resolver<I, S, Q>,
    /// What the answer may rest on.
    pub trust: Trust,
    /// Whether the message may be taken in for an activation retiring from
    /// a draining silo, to be handed on to the grain's next activation,
    /// which lives on another silo: only one that can cross to another silo
    /// may. The sender of any other waits for the activation to end, and is
    /// told where the grain lives next, so that it decides what becomes of
    /// its message itself.
    pub crosses: bool,
    /// When a peer sent the message, and no other silo sent it on, until when
    /// it can wait: one for a stateless grain goes to another silo that hosts
    /// it once this silo drains. Until then this changes nothing.
    pub foreign: Option<Duration>,
    /// The silo to leave out while another serves the grain: the peer that sent
    /// the message here, whether or not it was the first to send it, or, for
    /// one that this silo sent and that came back, the peer that refused it.
    /// If the message is also `fresh`, this silo, unless it drains, claims a
    /// virtual grain that it may run, instead of asking the directory where to
    /// place it.
    pub from: Option<PeerOf<S>>,
    /// What the message is to its grain. Giving an
    /// [expendable](Need::Expendable) one up is no loss, so no drain hears of
    /// its sender when that is dropped. For the [outcome](Need::Outcome) of a
    /// call, a silo starts an activation while it drains too, if the grain can
    /// live nowhere else.
    pub(crate) need: Need,
}

impl<I: GrainInterface, S: Silo, Q: 'static> fmt::Debug for Resolve<I, S, Q> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Resolve")
            .field("key", &self.key)
            .field("trust", &self.trust)
            .field("crosses", &self.crosses)
            .field("foreign", &self.foreign)
            .field("from", &self.from)
            .field("need", &self.need)
            .finish_non_exhaustive()
    }
}

/// The activation `generation` of `key` ended: the activator forgets it
/// unless a newer one replaced it, and hands it back what it took in for the
/// grain meanwhile, as the silo drained. The activation, whose task still
/// runs, sends that on.
#[derive(Message)]
#[message(name = "_teatro.activator.retired", reply = ())]
pub struct Retired<I: GrainInterface, S: Silo, Q: 'static = <I as GrainInterface>::Request> {
    /// The grain of the activation.
    pub key: I::Key,
    /// Which of its activations ended.
    pub generation: u64,
    /// Where the activation, before its task ends, takes what was kept for
    /// the grain: one [`Parked`], or dropped when there is nothing.
    pub offer: Offer<I, S, Q>,
}

impl<I: GrainInterface, S: Silo, Q: 'static> fmt::Debug for Retired<I, S, Q> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Retired")
            .field("key", &self.key)
            .field("generation", &self.generation)
            .finish_non_exhaustive()
    }
}

/// The messages that reached a grain while its activation retired from a
/// draining silo, for that activation to send on to the grain's next one now
/// that it ended.
pub struct Parked<I: GrainInterface, S: Silo, Q: 'static = <I as GrainInterface>::Request> {
    /// The grain they are for.
    pub key: I::Key,
    /// Where they are queued, and nothing sends to any more.
    pub inbox: Inbox<I, S, Q>,
    /// Where every drain sends a [`Done`], held until the last message was
    /// handed on or given up.
    pub stop: Stop<S>,
    /// When the last window of the drains that run passes, and what was not
    /// handed on is given up: `None` when one of them has no window, or none
    /// runs any more.
    pub until: Option<Duration>,
}

impl<I: GrainInterface, S: Silo, Q: 'static> fmt::Debug for Parked<I, S, Q> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Parked")
            .field("until", &self.until)
            .finish_non_exhaustive()
    }
}

/// Where an activator hands an activation that ended its [`Parked`] messages.
pub type Offer<I, S, Q = <I as GrainInterface>::Request> =
    <ChannelsOf<S> as crate::binding::Channels>::Sender<Parked<I, S, Q>>;

/// An activation that ends hands the requests it never ran on to its
/// grain's next activation, which goes on once the activator forgot it: a
/// drain waits for that too.
#[derive(Message)]
#[message(name = "_teatro.activator.handing", reply = ())]
pub struct Handing<S: Silo> {
    /// Where every drain sends a [`Done`], held until the last request was
    /// handed on or given up.
    pub stopper: Stopper<S>,
}

impl<S: Silo> fmt::Debug for Handing<S> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("Handing")
    }
}

/// Retire every activation and start no more: each activation holds a
/// clone of `done` until it ends. Every later [`Resolve`] goes to the silo
/// holding the grain, without claiming the grain; on a standalone silo it
/// is dropped unanswered. That for the outcome of a call still activates its
/// grain, on a standalone silo or when no other silo may host the grain, which
/// this one then claims. The activation is left to the next `Drain`, and the
/// activator [tells](crate::host::Sight::woken) that there is one, until the
/// [last](Self::last) `Drain`. Messages for an
/// activation still retiring that can cross to another silo are taken into a
/// mailbox kept for them, and [handed](Parked) to that activation once it
/// ended, to send them to the grain's next one; the senders of others wait for
/// it to end. Several drains may run at once, and each waits for all of this.
#[derive(Message)]
#[message(name = "_teatro.activator.drain", reply = ())]
pub struct Drain<S: Silo> {
    /// Dropped by the activator once no activation runs that was started by
    /// now and no sender waits for the directory, and by every activation once
    /// it ended and handed on what it never ran and what was kept for its
    /// grain.
    pub done: Done<S>,
    /// When the drain's window passes, if it has one.
    pub until: Option<Duration>,
    /// Whether the silo's lease ends once `done` is dropped: from now on, no
    /// outcome activates a grain any more, whatever drain comes later, and
    /// only the activations hold `done`, not the senders that wait.
    pub last: bool,
}

impl<S: Silo> fmt::Debug for Drain<S> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Drain")
            .field("until", &self.until)
            .field("last", &self.last)
            .finish_non_exhaustive()
    }
}

/// The window of one of the silo's drains passed, and that drain waits no
/// more. While another one still waits for the activator, nothing else changes.
/// Otherwise, give up the messages taken in for activations still retiring,
/// drop every sender still waiting for the directory, and from then on drop
/// every sender to a grain whose activation still retires, until a drain begins
/// or the silo is fenced for that activation: they are told to wait then. A
/// drain that began and did not reach the activator yet, or that waits for
/// something else by then, tells of what this gave up too.
#[derive(Message)]
#[message(name = "_teatro.activator.overdue", reply = ())]
pub struct Overdue<S: Silo> {
    /// Dropped once the activator did, and once every activation that sends
    /// [`Parked`] messages on until `until` or before gave up the rest.
    pub done: Done<S>,
    /// When the window passed.
    pub until: Duration,
}

impl<S: Silo> fmt::Debug for Overdue<S> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("Overdue")
    }
}

/// What the directory answered about a grain.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Settlement<P> {
    /// This silo now holds the grain.
    Claimed,
    /// The directory chose this silo for the grain, which it must claim.
    Placed,
    /// The silo `P` holds the grain, or the directory chose it.
    Held(P),
    /// Each of these silos serves the grain, and any of them may take a
    /// message for it. There is at least one, and this silo may be among them.
    Among(Vec<P>),
    /// The directory named no silo that may host the grain.
    Nowhere,
    /// The directory named no silo that may host the grain, but one that
    /// may have hosted it is draining, and did not leave the directory yet.
    Draining,
    /// The directory did not answer.
    Failed,
}

/// What an activator asked the directory about a grain, by the count it keeps
/// of its questions.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Question {
    /// To claim the grain under this number.
    Claim(ClaimNumber),
    /// Where the grain lives.
    Lookup(u64),
    /// Where the grain lives, once the directory was asked to release what
    /// this silo claimed of it.
    Handed(u64),
}

/// The directory answered a claim or a lookup of `key`.
#[derive_where(Debug)]
#[derive(Message)]
#[message(name = "_teatro.activator.settled", reply = ())]
pub struct Settled<I: GrainInterface, S: Silo> {
    /// The grain asked about.
    pub key: I::Key,
    /// The answer.
    pub settlement: Settlement<PeerOf<S>>,
    /// The question it answers.
    pub question: Question,
}

/// The link to `peer` refused a message to `key`, or never confirmed taking
/// it: send there no more what is for `key`, until the directory names `peer`
/// again. Other silos remembered to serve the grain stay remembered. With this
/// silo as `peer`, the message went by the grain's name, and nobody knows to
/// which silo.
#[derive_where(Debug)]
#[derive(Message)]
#[message(name = "_teatro.activator.evict", reply = ())]
pub struct Evict<I: GrainInterface, S: Silo> {
    /// The grain.
    pub key: I::Key,
    /// The silo thought to serve it.
    pub peer: PeerOf<S>,
}

/// Silo `from` found that `peers`, a single one, holds `key`: remember it, when
/// this silo knows `key` to live on `from`, and forget where it lives when that
/// one is this silo. The new location is trusted no longer than the one it
/// replaces. When this silo knows several silos to serve `key`, only `from`
/// is forgotten: it tells nothing of the others. A notice from any other silo
/// is ignored, as is one for a grain that runs or is being placed here.
///
/// One from this silo itself is about a message that went by the grain's name.
/// With this silo among `peers`, it may have been lost. Otherwise nobody
/// listened, and the directory told the silo's ingress that `peers` serve the
/// grain: remember them, when nothing is known of it.
#[derive_where(Debug)]
#[derive(Message)]
#[message(name = "_teatro.activator.relocated", reply = ())]
pub struct Relocated<I: GrainInterface, S: Silo> {
    /// The grain.
    pub key: I::Key,
    /// The silo holding it, or all that serve it.
    pub peers: Vec<PeerOf<S>>,
    /// The silo that sent the notice.
    pub from: PeerOf<S>,
}

/// Wakes the activator for a fence. The silo could not renew its lease, so
/// another silo may claim its grains once its claims lapse: before every
/// turn, the activator reads how the silo's lease stands. Once fenced, it
/// tells every activation until when it may serve, forgets where other
/// silos hold grains, and claims nothing until the silo renewed its lease:
/// it answers every request with how long until the silo's claims lapse.
/// Once renewed, the next request claims its grain again.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Message)]
#[message(name = "_teatro.activator.fence", reply = ())]
pub struct Fence;
