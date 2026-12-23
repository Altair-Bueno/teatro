use alloc::boxed::Box;
use alloc::vec;
use alloc::vec::Vec;
use core::convert::Infallible;
use core::fmt;
use core::future::Future;
use core::hash::Hash;
use core::mem;
use core::task::Poll;
use core::time::Duration;

use derive_where::derive_where;
use hashbrown::HashMap;
use teatro::CallError;
use teatro::Dispatch;
use teatro::Grain;
use teatro::GrainInterface;
use teatro::Handle;
use teatro::InterfaceId;
use teatro::LocalDispatch;
use teatro::LocalHandle;
use teatro::Message;
use teatro::NoReply;
use teatro::Pinned;
use teatro::SiloOnly;
use teatro::runtime::Encode;
use teatro::runtime::Fingerprint;
use teatro::system::Claim;
use teatro::system::ClaimNumber;
use teatro::system::Claimed;
use teatro::system::Locate;
use teatro::system::Located;
use teatro::system::Release;
use teatro::system::Spawn as Run;
use teatro::system::SpawnApi;

use crate::binding::Binding as _;
use crate::binding::Capacity;
use crate::binding::Channels as _;
use crate::binding::LocalTask;
use crate::binding::Route;
use crate::binding::SendTask;
use crate::binding::Silo;
use crate::cluster::BufferOf;
use crate::cluster::CodecOf;
use crate::cluster::PeerOf;
use crate::cluster::encode;
use crate::config::Locating;
use crate::context::Cx;
use crate::context::downcast;
use crate::host::Activate;
use crate::host::Allows;
use crate::host::Ask;
use crate::host::Asker;
use crate::host::ChannelsOf;
use crate::host::DeadlineSender;
use crate::host::Done;
use crate::host::Envelope;
use crate::host::Finished;
use crate::host::Inbox;
use crate::host::Lineage;
use crate::host::Mail;
use crate::host::Mailbox;
use crate::host::Reply;
use crate::host::Resolved;
use crate::host::Resolver;
use crate::host::Sink;
use crate::host::Standing;
use crate::host::StandingReceiver;
use crate::host::Stop;
use crate::host::Stopper;

#[cfg(test)]
pub(crate) mod model;

/// The activator of interface `I` on silo `S`: the pinned grain that owns
/// the silo's activations of `I`, starting them on demand and telling
/// senders where each message goes.
///
/// Senders wait for room in that mailbox themselves, so a busy activation
/// only slows the senders of its own grain. An idle activation closes its
/// mailbox, handles what was already queued and ends; the next sender
/// finds the mailbox closed and asks again, and the activation started
/// then waits for its predecessor to end before loading its grain.
///
/// On a silo in a cluster, the activator is also where the silo learns
/// where grains live. Before it starts the first activation of a virtual
/// grain it claims the grain in the directory, and releases it once the
/// activation ends; when another silo holds the grain, or the grain cannot
/// live here, it sends senders to that silo and remembers it.
#[teatro::interface(
    name = "_teatro.activator",
    version = 1,
    key = (),
    placement = SiloOnly,
    params = &[InterfaceId::of::<I>()],
)]
pub trait ActivatorApi<I: GrainInterface, S: Silo, Q: 'static = <I as GrainInterface>::Request> {
    #[accepts]
    #[local]
    fn resolve(_: Resolve<I, S, Q>);
    #[accepts]
    #[local]
    fn retired(_: Retired<I, S, Q>);
    #[accepts]
    #[local]
    fn handing(_: Handing<S>);
    #[accepts]
    #[local]
    fn drain(_: Drain<S>);
    #[accepts]
    #[local]
    fn overdue(_: Overdue<S>);
    #[accepts]
    #[local]
    fn settled(_: Settled<I, S>);
    #[accepts]
    #[local]
    fn evict(_: Evict<I, S>);
    #[accepts]
    #[local]
    fn relocated(_: Relocated<I, S>);
    #[accepts]
    #[local]
    fn fence(_: Fence);
}

/// Send `reply` where messages to `key` go: the mailbox of its activation,
/// started if there is none or its mailbox closed, or the silo holding it;
/// or, while the silo is fenced, how long until its claims lapse, as it
/// claims nothing then. While the silo drains, `reply` gets the mailbox
/// that takes messages in for an activation still retiring, when its
/// message can cross to another silo, or else waits for that activation to
/// end; it waits for the directory to say where the grain lives, and is
/// told to ask again while no other silo may host it. It is also told so
/// while the only silos that may have hosted the grain are other ones that
/// drain. `reply` is dropped unanswered when the message can go nowhere, as
/// on a drained standalone silo, or when the directory names no silo that
/// may host the grain, nor one that drains, or does not answer: a sender
/// told of a drain before keeps asking even then, until its message's
/// deadline, and any other fails at once.
#[derive(Message)]
#[message(name = "_teatro.activator.resolve", reply = ())]
pub struct Resolve<I: GrainInterface, S: Silo, Q: 'static = <I as GrainInterface>::Request> {
    /// The grain to reach.
    pub key: I::Key,
    /// Where the answer goes.
    pub reply: Resolver<I, S, Q>,
    /// Whether to distrust where the activator remembers the grain lives,
    /// as for a request another silo forwarded here because its directory
    /// named this silo.
    pub fresh: bool,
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
    /// Whether giving the message up is no loss, so that no drain hears of its
    /// sender when it is dropped.
    pub expendable: bool,
}

impl<I: GrainInterface, S: Silo, Q: 'static> fmt::Debug for Resolve<I, S, Q> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Resolve")
            .field("key", &self.key)
            .field("fresh", &self.fresh)
            .field("crosses", &self.crosses)
            .field("foreign", &self.foreign)
            .field("expendable", &self.expendable)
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
/// is dropped unanswered. Messages for an activation still retiring that
/// can cross to another silo are taken into a mailbox kept for them, and
/// [handed](Parked) to that activation once it ended, to send them to the
/// grain's next one; the senders of others wait for it to end. Several
/// drains may run at once, and each waits for all of this.
#[derive(Message)]
#[message(name = "_teatro.activator.drain", reply = ())]
pub struct Drain<S: Silo> {
    /// Dropped by the activator once no activation runs and no sender waits
    /// for the directory, and by every activation once it ended and handed
    /// on what it never ran and what was kept for its grain.
    pub done: Done<S>,
    /// When the drain's window passes, if it has one.
    pub until: Option<Duration>,
}

impl<S: Silo> fmt::Debug for Drain<S> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Drain")
            .field("until", &self.until)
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
/// it: forget that `peer` holds it.
#[derive_where(Debug)]
#[derive(Message)]
#[message(name = "_teatro.activator.evict", reply = ())]
pub struct Evict<I: GrainInterface, S: Silo> {
    /// The grain.
    pub key: I::Key,
    /// The silo it was thought to live on.
    pub peer: PeerOf<S>,
}

/// Silo `from` found that `peer` holds `key`: remember it, when this silo
/// knows `key` to live on `from`, and forget where it lives when `peer` is
/// this silo. The new location is trusted no longer than the one it
/// replaces. A notice from any other silo is ignored, as is one for a
/// grain that runs or is being placed here.
#[derive_where(Debug)]
#[derive(Message)]
#[message(name = "_teatro.activator.relocated", reply = ())]
pub struct Relocated<I: GrainInterface, S: Silo> {
    /// The grain.
    pub key: I::Key,
    /// The silo holding it.
    pub peer: PeerOf<S>,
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

#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum Mode {
    /// One activation per key, kept until it retires.
    PerKey,
    /// A fresh activation for every request.
    PerRequest,
    /// No activation here: every grain it is asked for lives on another silo.
    Remote,
}

/// The mailbox that takes messages in for an activation retiring while its
/// silo drains, and the end that reads them.
type Parking<I, S, Q> = (Mailbox<I, S, Q>, Inbox<I, S, Q>);

/// The latest activation of a key: its mailbox, the channel that ends when
/// it does, the one that asks it to retire, when it was prepared, which is
/// before it could begin to idle, and whether a fence retired it:
/// the silo may no longer hold the grain, so nothing more is handed to it
/// nor to an activation following it. A fence's deadline reaches it
/// through `fence`, and the activation it follows through `before`: one
/// that closed its mailbox may still take a request a sender had room
/// reserved for. While the silo drains, senders queue their messages in
/// `parking`, made for the first of them, as many as the grain's mailbox
/// holds, until the activation ended, which then sends them to where the
/// grain lives next, or until the window of the last drain that waits here
/// passed, which gives them up.
/// Senders whose messages cannot cross to another silo wait in `waiting`
/// instead, as many as the grain's mailbox holds, until the activation
/// ended, to be told where the grain lives next. The list of senders a
/// retiring slot keeps has no time limit of its own but that window.
/// `claim` is the highest number the activator asked to claim the grain
/// under, to be released once the activation ended: none for a grain that is
/// never claimed.
struct Active<I: GrainInterface, S: Silo, Q: 'static> {
    mailbox: Mailbox<I, S, Q>,
    /// Ends with it; taken out of the activation of a stateless grain, which
    /// no other follows.
    finished: Option<Finished<S>>,
    generation: u64,
    stopper: Stopper<S>,
    prepared: Duration,
    fenced: bool,
    fence: Option<DeadlineSender<S>>,
    before: Option<DeadlineSender<S>>,
    parking: Option<Parking<I, S, Q>>,
    waiting: Vec<Asking<I, S, Q>>,
    claim: Option<ClaimNumber>,
}

impl<I: GrainInterface, S: Silo, Q: 'static> Active<I, S, Q> {
    /// What an activation following this one waits on, and what is kept
    /// of this one meanwhile.
    fn lineage(self) -> (Option<Finished<S>>, Predecessor<S>) {
        let predecessor = Predecessor {
            generation: self.generation,
            stopper: self.stopper,
            fenced: self.fenced,
            fence: self.fence,
        };
        (self.finished, predecessor)
    }

    /// The answer that sends a sender to it.
    fn resolved(&self) -> Resolved<I, S, Q> {
        Resolved::Local(self.mailbox.clone(), self.prepared)
    }

    /// Tell it, and the activation it follows, that the silo was fenced,
    /// and that it may serve until `deadline`.
    fn fence(&mut self, deadline: Duration) {
        for fence in [&self.fence, &self.before].into_iter().flatten() {
            let _ended = ChannelsOf::<S>::try_send(fence, deadline);
        }
        self.fenced = true;
    }
}

/// What an activator keeps of an activation that another follows, while it
/// may still be ending: its number, where it is asked to retire, whether a
/// fence retired it, and where it is fenced.
struct Predecessor<S: Silo> {
    generation: u64,
    stopper: Stopper<S>,
    fenced: bool,
    fence: Option<DeadlineSender<S>>,
}

/// What the activations that hand requests on must be sent for the drains
/// to wait for them.
type Holds<S> = Vec<(Stopper<S>, Done<S>)>;

/// What an activator still has of a grain while it asks the directory about
/// it: the fenced activation that may still be ending, and the highest number
/// it asked to claim the grain under and did not release.
type Held<I, S, Q> = (Option<Active<I, S, Q>>, Option<ClaimNumber>);

/// What the activator knows about a key.
enum Slot<I: GrainInterface, S: Silo, Q: 'static> {
    /// An activation runs here.
    Active(Active<I, S, Q>),
    /// The directory was asked `question` about the key at `since`, and
    /// nothing later: only the answer to that settles the slot. `parked`
    /// senders wait for it. An activation the directory gives the grain to
    /// follows `previous`, the fenced activation that may still be ending,
    /// which keeps its slot again if none starts. A claim answered after
    /// a fence, `fenced`, may predate it and is made again. `claim` is the
    /// highest number the activator asked to claim the grain under and did
    /// not release yet, for `previous` or since. Whatever became of those
    /// claims, it is released once nothing runs or starts for the key. Until
    /// `sought` the directory may name another silo for messages that peers
    /// sent to a stateless grain while this silo drains or after it: from
    /// then on they run here.
    Pending {
        question: Question,
        parked: Vec<Asking<I, S, Q>>,
        since: Duration,
        previous: Option<Active<I, S, Q>>,
        fenced: bool,
        claim: Option<ClaimNumber>,
        sought: Option<Duration>,
    },
    /// The silo `peer` holds the grain, as learnt from the directory at
    /// `since`, or from the silo then remembered to hold it.
    Elsewhere { peer: PeerOf<S>, since: Duration },
}

/// A sender that asked where its message goes.
struct Asking<I: GrainInterface, S: Silo, Q: 'static> {
    reply: Resolver<I, S, Q>,
    /// Whether giving its message up is no loss, as in [`Resolve`].
    expendable: bool,
}

impl<I: GrainInterface, S: Silo, Q: 'static> Asking<I, S, Q> {
    fn answer(&self, resolved: Resolved<I, S, Q>) {
        let _caller_gone = ChannelsOf::<S>::try_send(&self.reply, resolved);
    }

    /// Whether the sender still waits for the answer.
    fn waits(&self) -> bool {
        ChannelsOf::<S>::room(&self.reply).is_some()
    }
}

/// What an activation is started from, handed back when the spawner grain
/// could not take it.
struct Seed<I: GrainInterface, S: Silo, Q: 'static> {
    key: I::Key,
    inbox: Inbox<I, S, Q>,
    lineage: Lineage<S>,
    /// The activation it follows, kept while that one may still be running.
    previous: Option<Predecessor<S>>,
}

/// The grain behind [`ActivatorApi`], starting activations as tasks of type
/// `F` through the silo's spawner grain.
#[derive(LocalDispatch, Dispatch)]
pub struct Activator<I: GrainInterface, S: Silo, F, Q: 'static = <I as GrainInterface>::Request> {
    slots: HashMap<I::Key, Slot<I, S, Q>>,
    activate: Activate<I, S, F, Q>,
    allows: Allows<I, S>,
    mode: Mode,
    mailbox: Capacity,
    locating: Locating,
    remembered: usize,
    generations: u64,
    /// The number of the last question to the directory.
    questions: u64,
    /// The highest number the activator ever asked to claim a grain under.
    claimed: Option<ClaimNumber>,
    draining: bool,
    /// Whether the silo began to drain, for an activator of stateless
    /// grains, which no drain retires: those of peers go to other silos.
    leaving: bool,
    /// Whether the window of a drain passed while no other one waited here,
    /// and none began since: senders to grains still retiring are dropped,
    /// until the silo is fenced, and wait from then on.
    overdue: bool,
    /// The drains that wait and when their windows pass, held until every
    /// activation ended and its claim's release reached the directory, and
    /// no sender waits for the directory to say where a grain lives.
    drains: Vec<(Done<S>, Option<Duration>)>,
    /// Reaches the activations that ended but may still hand requests on,
    /// with the instant by which one gives up what was [`Parked`] for it.
    handing: Vec<(Stopper<S>, Option<Duration>)>,
    /// What those must still be sent by the end of the turn, for a drain to
    /// wait for them.
    asking: Holds<S>,
    /// Mailboxes kept for the messages of retiring grains that no activation
    /// sends on, given up by the end of the turn.
    abandoned: Vec<Inbox<I, S, Q>>,
    /// Senders to drop by the end of the turn because the window of a drain
    /// passed. They then give their message up, and may be the silo's ingress,
    /// which tells no drain. Those of [expendable](Resolve::expendable)
    /// messages are not among them.
    turned_away: Vec<Asking<I, S, Q>>,
    /// A drain whose window passed, let go at the end of the turn, once the
    /// loss of `abandoned` and `turned_away` was told.
    letting_go: Option<Done<S>>,
    /// Where the silo's fences, and the renewals that lift them, arrive,
    /// read before every turn.
    fences: StandingReceiver<S>,
    /// While the silo is fenced, the instant its claims lapse.
    lapse: Option<Duration>,
    /// Where it tells its own loop of the stateless activations it starts,
    /// which the silo's drains wait for.
    starting: Asker<S>,
}

impl<I: GrainInterface, S: Silo, F, Q: 'static> fmt::Debug for Activator<I, S, F, Q> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Activator")
            .field("interface", &I::NAME)
            .field("known", &self.slots.len())
            .field("remembered", &self.remembered)
            .field("draining", &self.draining)
            .finish_non_exhaustive()
    }
}

impl<I: GrainInterface, S: Silo, F: 'static, Q: 'static> Grain for Activator<I, S, F, Q> {
    type Interface = ActivatorApi<I, S, Q>;
    type Error = Infallible;
}

impl<I: GrainInterface, S: Silo, F: 'static, Q: 'static> Pinned for Activator<I, S, F, Q> {}

/// What a turn does once it decided, without waiting.
enum Plan<I: GrainInterface, S: Silo, Q: 'static> {
    Done,
    Start(Seed<I, S, Q>, Active<I, S, Q>, Vec<Asking<I, S, Q>>),
    /// Start an activation of a stateless grain for each of the senders.
    StartEach(I::Key, Vec<Asking<I, S, Q>>),
    Claim(I::Key, ClaimNumber),
    Locate(I::Key, Question),
    /// Like [`Locate`](Self::Locate), giving the directory until then, once
    /// each of the senders has an [activation](Self::StartEach).
    Seek(I::Key, Question, Duration, Vec<Asking<I, S, Q>>),
    Release(I::Key, ClaimNumber),
    Hand(I::Key, ClaimNumber, Question),
}

impl<I: GrainInterface<Key: Hash>, S: Silo, F, Q: 'static> Activator<I, S, F, Q> {
    pub(crate) fn new(
        activate: Activate<I, S, F, Q>,
        allows: Allows<I, S>,
        mode: Mode,
        mailbox: Capacity,
        locating: Locating,
        (fences, starting): (StandingReceiver<S>, Asker<S>),
    ) -> Self {
        Self {
            slots: HashMap::new(),
            activate,
            allows,
            mode,
            mailbox,
            locating,
            remembered: 0,
            generations: 0,
            questions: 0,
            claimed: None,
            draining: false,
            leaving: false,
            overdue: false,
            drains: Vec::new(),
            handing: Vec::new(),
            asking: Vec::new(),
            abandoned: Vec::new(),
            turned_away: Vec::new(),
            letting_go: None,
            fences,
            lapse: None,
            starting,
        }
    }

    /// Act on how the silo's lease stands, as heard since the last turn.
    fn absorb(&mut self, silo: &'static S) {
        while let Some(standing) = ChannelsOf::<S>::try_recv(&mut self.fences) {
            self.stand(silo, standing);
        }
    }

    /// Act on how the silo's lease stands.
    fn stand(&mut self, silo: &'static S, standing: Standing) {
        match standing {
            Standing::Fenced(lapse) => self.fence(silo, lapse),
            Standing::Renewed => self.lapse = None,
            Standing::Leaving => self.leaving = true,
        }
    }

    /// Until when an activation fenced with claims that lapse at `lapse`
    /// may serve.
    fn deadline(silo: &'static S, lapse: Duration) -> Duration {
        let margin = silo
            .network()
            .map_or(Duration::ZERO, |network| network.fence_margin);
        lapse.saturating_sub(margin)
    }

    /// Answer `reply` that the silo is fenced, with how long until its
    /// claims lapse at `lapse`.
    fn refuse(silo: &'static S, reply: &Asking<I, S, Q>, lapse: Duration) {
        let lapse_in = lapse.saturating_sub(silo.binding().now());
        reply.answer(Resolved::Fenced(lapse_in));
    }

    /// Whether this silo may run the grain `key`.
    fn local(&self, silo: &'static S, key: &I::Key) -> bool {
        self.mode != Mode::Remote && (self.allows)(silo, key)
    }

    /// Answer from what is known about `key`, or plan how to learn more.
    fn plan(
        &mut self,
        silo: &'static S,
        Resolve {
            key,
            reply,
            fresh,
            crosses,
            foreign,
            expendable,
        }: Resolve<I, S, Q>,
    ) -> Plan<I, S, Q> {
        let reply = Asking { reply, expendable };
        if self.draining {
            return self.redirect(silo, key, reply, (fresh, crosses));
        }
        if self.leaving && self.local(silo, &key) {
            return match foreign {
                Some(until) if silo.network().is_some() => self.send_away(silo, key, reply, until),
                Some(_) | None => self.prepare(silo, key, None, None, vec![reply]),
            };
        }
        let now = silo.binding().now();
        let patience = silo.config().response_timeout;
        let ttl = self.locating.ttl;
        match self.slots.get_mut(&key) {
            Some(Slot::Active(active))
                if !active.fenced && ChannelsOf::<S>::room(&active.mailbox).is_some() =>
            {
                reply.answer(active.resolved());
                return Plan::Done;
            }
            Some(Slot::Pending { parked, since, .. })
                if self.lapse.is_none() && now < since.saturating_add(patience) =>
            {
                parked.push(reply);
                return Plan::Done;
            }
            Some(Slot::Elsewhere { peer, since })
                if !fresh && ttl.is_none_or(|ttl| now < since.saturating_add(ttl)) =>
            {
                reply.answer(Resolved::Remote(peer.clone()));
                return Plan::Done;
            }
            Some(_) | None => {}
        }
        if let Some(lapse) = self.lapse {
            Self::refuse(silo, &reply, lapse);
            return Plan::Done;
        }
        match self.slots.remove(&key) {
            Some(Slot::Active(active)) if active.fenced => {
                let claim = active.claim;
                self.place(silo, key, reply, (Some(active), claim))
            }
            Some(Slot::Active(active)) => {
                let claim = active.claim;
                self.prepare(silo, key, claim, Some(active.lineage()), vec![reply])
            }
            Some(Slot::Elsewhere { .. }) => {
                self.remembered = self.remembered.saturating_sub(1);
                self.place(silo, key, reply, (None, None))
            }
            Some(Slot::Pending {
                previous, claim, ..
            }) => self.place(silo, key, reply, (previous, claim)),
            None => self.place(silo, key, reply, (None, None)),
        }
    }

    /// On a silo that drains or did: answer `reply`, for a message that a peer
    /// sent to the stateless grain `key` and that can wait until `until`, with
    /// another silo that hosts the grain, as the directory says or said not
    /// long ago, or start an activation here when no other does.
    ///
    /// The directory has half of the time left to say so, as the message may
    /// still have to run here. When that is over before the time an earlier
    /// message gave it, it is asked again for all that wait. Those whose time
    /// for it passed get an activation here instead, as when it
    /// [did not answer](Self::keep).
    fn send_away(
        &mut self,
        silo: &'static S,
        key: I::Key,
        reply: Asking<I, S, Q>,
        until: Duration,
    ) -> Plan<I, S, Q> {
        let now = silo.binding().now();
        let by = now.saturating_add(until.saturating_sub(now) / 2);
        let ttl = self.locating.ttl;
        let (mut parked, mut late) = (Vec::new(), Vec::new());
        match self.slots.get_mut(&key) {
            Some(Slot::Elsewhere { peer, since })
                if ttl.is_none_or(|ttl| now < since.saturating_add(ttl)) =>
            {
                if is_me(silo, peer) {
                    return self.prepare(silo, key, None, None, vec![reply]);
                }
                reply.answer(Resolved::Remote(peer.clone()));
                return Plan::Done;
            }
            Some(Slot::Pending {
                parked: waiting,
                sought,
                ..
            }) => {
                let in_time = sought.filter(|sought| now < *sought);
                if in_time.is_some_and(|sought| sought <= by) {
                    waiting.push(reply);
                    return Plan::Done;
                }
                let waited = mem::take(waiting);
                if in_time.is_some() {
                    parked = waited;
                } else {
                    late = waited;
                }
            }
            Some(Slot::Elsewhere { .. }) => {
                self.remembered = self.remembered.saturating_sub(1);
            }
            Some(Slot::Active(_)) | None => {}
        }
        parked.push(reply);
        let question = Question::Lookup(self.number());
        self.ask(silo, &key, question, parked, (None, None));
        if let Some(Slot::Pending { sought, .. }) = self.slots.get_mut(&key) {
            *sought = Some(by);
        }
        Plan::Seek(key, question, by, late)
    }

    /// Act on the directory's answer about the stateless grain `key`, other
    /// than that another silo hosts it, once this silo began to drain: each
    /// message of those `parked` gets an activation here. That no silo takes
    /// the grain, be it that only silos that drain hosted it, is remembered
    /// like any location, while an answer that names this silo may precede
    /// the advertisement that tells of its drain.
    fn keep(
        &mut self,
        silo: &'static S,
        key: I::Key,
        parked: Vec<Asking<I, S, Q>>,
        settlement: &Settlement<PeerOf<S>>,
    ) -> Plan<I, S, Q> {
        if matches!(settlement, Settlement::Nowhere | Settlement::Draining)
            && let Some(network) = silo.network()
        {
            self.remember(key.clone(), network.me.clone(), silo.binding().now());
        }
        Plan::StartEach(key, parked)
    }

    /// While the silo drains: answer `reply` with the silo known to hold
    /// `key`, with the mailbox kept for the messages of an activation still
    /// retiring when its message `crosses` to another silo, or park it with
    /// that activation, or with a question to the directory; or else ask
    /// the directory where the grain lives, claiming nothing. Unless
    /// `fresh`, the silo remembered to hold the grain is trusted. A
    /// standalone silo has nowhere to send it. While the silo is fenced, only
    /// the senders to a grain whose activation still runs here wait for the
    /// claims to lapse: a draining silo claims nothing, and may stay fenced
    /// for good.
    fn redirect(
        &mut self,
        silo: &'static S,
        key: I::Key,
        reply: Asking<I, S, Q>,
        (fresh, crosses): (bool, bool),
    ) -> Plan<I, S, Q> {
        if silo.network().is_none() {
            return Plan::Done;
        }
        let now = silo.binding().now();
        let patience = silo.config().response_timeout;
        let ttl = self.locating.ttl;
        let most = self.mailbox;
        let overdue = self.overdue;
        match self.slots.get_mut(&key) {
            Some(
                Slot::Active(_)
                | Slot::Pending {
                    previous: Some(_), ..
                },
            ) if let Some(lapse) = self.lapse => {
                Self::refuse(silo, &reply, lapse);
                return Plan::Done;
            }
            Some(Slot::Active(_)) if overdue => {
                if !reply.expendable {
                    self.turned_away.push(reply);
                }
                return Plan::Done;
            }
            Some(Slot::Active(active)) if crosses => {
                Self::take_in(active, &reply, most, now);
                return Plan::Done;
            }
            Some(Slot::Active(active)) => {
                Self::park(&mut active.waiting, reply, most);
                return Plan::Done;
            }
            Some(Slot::Pending { parked, since, .. }) if now < since.saturating_add(patience) => {
                Self::park(parked, reply, most);
                return Plan::Done;
            }
            Some(Slot::Elsewhere { peer, since })
                if !fresh && ttl.is_none_or(|ttl| now < since.saturating_add(ttl)) =>
            {
                reply.answer(Resolved::Remote(peer.clone()));
                return Plan::Done;
            }
            Some(_) | None => {}
        }
        let (mut parked, held) = match self.slots.remove(&key) {
            Some(Slot::Pending {
                parked,
                previous,
                claim,
                ..
            }) => (parked, (previous, claim)),
            Some(Slot::Elsewhere { .. }) => {
                self.remembered = self.remembered.saturating_sub(1);
                (Vec::new(), (None, None))
            }
            Some(Slot::Active(_)) | None => (Vec::new(), (None, None)),
        };
        Self::park(&mut parked, reply, most);
        let question = self.look_up(silo, &key, parked, held);
        Plan::Locate(key, question)
    }

    /// Answer `reply` with the mailbox kept for the messages of `active`,
    /// retiring while the silo drains, made with room for `most` of them:
    /// once it is full, a sender waits for room as it does for a full
    /// mailbox, until its deadline.
    fn take_in(
        active: &mut Active<I, S, Q>,
        reply: &Asking<I, S, Q>,
        most: Capacity,
        now: Duration,
    ) {
        let (parking, _) = active
            .parking
            .get_or_insert_with(|| ChannelsOf::<S>::channel(most));
        reply.answer(Resolved::Local(parking.clone(), now));
    }

    /// Add `reply` to the senders `parked`, at most `most` of them still
    /// waiting; past that, tell it to ask again.
    fn park(parked: &mut Vec<Asking<I, S, Q>>, reply: Asking<I, S, Q>, most: Capacity) {
        if let Capacity::Bounded(most) = most
            && parked.len() >= most.get()
        {
            parked.retain(Asking::waits);
            if parked.len() >= most.get() {
                Self::ask_again(&reply);
                return;
            }
        }
        parked.push(reply);
    }

    /// Tell `reply` that no silo takes its message yet because of a drain,
    /// so that it asks again until its deadline.
    fn ask_again(reply: &Asking<I, S, Q>) {
        reply.answer(Resolved::Draining);
    }

    /// [`ask_again`](Self::ask_again), the directory having answered that no
    /// silo may host the grain.
    fn nowhere(reply: &Asking<I, S, Q>) {
        reply.answer(Resolved::Nowhere);
    }

    /// The number of the next question to the directory.
    const fn number(&mut self) -> u64 {
        self.questions += 1;
        self.questions
    }

    /// Note that the directory is asked where `key` lives, as [`ask`](Self::ask)
    /// does. Returns the question.
    fn look_up(
        &mut self,
        silo: &'static S,
        key: &I::Key,
        parked: Vec<Asking<I, S, Q>>,
        held: Held<I, S, Q>,
    ) -> Question {
        let question = Question::Lookup(self.number());
        self.ask(silo, key, question, parked, held);
        question
    }

    /// Note that the directory is asked `question` about `key` for the senders
    /// `parked`, after the fenced activation `previous`, if one is still
    /// ending, and the claims up to `claim`.
    fn ask(
        &mut self,
        silo: &'static S,
        key: &I::Key,
        question: Question,
        parked: Vec<Asking<I, S, Q>>,
        (previous, claim): Held<I, S, Q>,
    ) {
        let pending = Slot::Pending {
            question,
            parked,
            since: silo.binding().now(),
            previous,
            fenced: false,
            claim,
            sought: None,
        };
        self.slots.insert(key.clone(), pending);
    }

    /// Decide where the grain `key`, known nowhere, goes. An activation
    /// started for it follows `previous`; the claims up to `claim` were asked
    /// for before.
    fn place(
        &mut self,
        silo: &'static S,
        key: I::Key,
        reply: Asking<I, S, Q>,
        (previous, claim): Held<I, S, Q>,
    ) -> Plan<I, S, Q> {
        let local = self.local(silo, &key);
        if silo.network().is_none() || (local && self.mode == Mode::PerRequest) {
            return if local {
                self.prepare(silo, key, claim, previous.map(Active::lineage), vec![reply])
            } else {
                Plan::Done
            };
        }
        if local && self.locating.prefer_local {
            self.claim(silo, key, vec![reply], previous)
        } else {
            let question = self.look_up(silo, &key, vec![reply], (previous, claim));
            Plan::Locate(key, question)
        }
    }

    /// Prepare an activation of `key`, held under `claim`, following the one
    /// `previous` ends with, answering `replies` once it starts.
    fn prepare(
        &mut self,
        silo: &'static S,
        key: I::Key,
        claim: Option<ClaimNumber>,
        previous: Option<(Option<Finished<S>>, Predecessor<S>)>,
        replies: Vec<Asking<I, S, Q>>,
    ) -> Plan<I, S, Q> {
        let (seed, active) = self.seed(silo, key, claim, previous);
        Plan::Start(seed, active, replies)
    }

    /// What an activation of `key` starts from, held under `claim` and
    /// following the one `previous` ends with, and what is kept of it.
    fn seed(
        &mut self,
        silo: &'static S,
        key: I::Key,
        claim: Option<ClaimNumber>,
        previous: Option<(Option<Finished<S>>, Predecessor<S>)>,
    ) -> (Seed<I, S, Q>, Active<I, S, Q>) {
        let (after, previous) = previous.unzip();
        let (mailbox, inbox) = ChannelsOf::<S>::channel(self.mailbox);
        let (done, finished): (Done<S>, Finished<S>) = ChannelsOf::<S>::channel(Capacity::ONE);
        let (stopper, stop) = ChannelsOf::<S>::channel(Capacity::Unbounded);
        let (fence, fenced) = if self.mode == Mode::PerKey {
            let (fence, fenced) = ChannelsOf::<S>::channel(Capacity::Unbounded);
            (Some(fence), Some(fenced))
        } else {
            (None, None)
        };
        self.generations += 1;
        let lineage = Lineage {
            after: after.flatten(),
            done,
            generation: self.generations,
            stop,
            fence: fenced,
        };
        let active = Active {
            mailbox,
            finished: Some(finished),
            generation: self.generations,
            stopper,
            prepared: silo.binding().now(),
            fenced: false,
            fence,
            before: previous
                .as_ref()
                .and_then(|previous| previous.fence.clone()),
            parking: None,
            waiting: Vec::new(),
            claim,
        };
        let seed = Seed {
            key,
            inbox,
            lineage,
            previous,
        };
        (seed, active)
    }

    /// Record the activation `active` started, and answer its mailbox
    /// unless the silo was fenced while it started, with claims that lapse
    /// at `fenced`: the activation may serve nothing past that fence's
    /// deadline, and its senders learn when the claims lapse.
    fn started(
        &mut self,
        silo: &'static S,
        key: I::Key,
        mut active: Active<I, S, Q>,
        replies: &[Asking<I, S, Q>],
        fenced: Option<Duration>,
    ) {
        if self.mode == Mode::PerRequest
            && let Some(ending) = active.finished.take()
        {
            let _read_before_the_next_turn =
                ChannelsOf::<S>::try_send(&self.starting, Ask::Started(ending));
        }
        match fenced {
            Some(lapse) => {
                active.fence(Self::deadline(silo, lapse));
                for reply in replies {
                    Self::refuse(silo, reply, lapse);
                }
            }
            None => {
                for reply in replies {
                    reply.answer(active.resolved());
                }
            }
        }
        if self.mode == Mode::PerKey {
            self.slots.insert(key, Slot::Active(active));
        }
    }

    /// The activation in `seed`, held under `claim`, was never started: keep
    /// waiting on the one it would have followed, which now holds that claim.
    /// That one was in no slot when the silo was fenced meanwhile, with claims
    /// that lapse at `fenced`, so it learns of that fence now, even when the
    /// fence was lifted since. Returns the key and the claim to release when
    /// nothing runs for it.
    fn unstarted(
        &mut self,
        silo: &'static S,
        seed: Seed<I, S, Q>,
        claim: Option<ClaimNumber>,
        fenced: Option<Duration>,
    ) -> Option<(I::Key, ClaimNumber)> {
        let Seed {
            key,
            lineage,
            previous,
            ..
        } = seed;
        if let (Some(after), Some(previous)) = (lineage.after, previous) {
            let (mailbox, _closed) = ChannelsOf::<S>::channel(Capacity::ONE);
            let mut active = Active {
                mailbox,
                finished: Some(after),
                generation: previous.generation,
                stopper: previous.stopper,
                prepared: silo.binding().now(),
                fenced: previous.fenced,
                fence: previous.fence,
                before: None,
                parking: None,
                waiting: Vec::new(),
                claim,
            };
            if let Some(lapse) = fenced {
                active.fence(Self::deadline(silo, lapse));
            }
            self.slots.insert(key, Slot::Active(active));
            return None;
        }
        claim.map(|claim| (key, claim))
    }

    /// Remember that `peer` holds `key`, as the directory told at `since`,
    /// forgetting another location when the activator remembers as many as
    /// it may.
    fn remember(&mut self, key: I::Key, peer: PeerOf<S>, since: Duration) {
        if let Capacity::Bounded(most) = self.locating.locations
            && self.remembered >= most.get()
        {
            let evicted = self
                .slots
                .iter()
                .find(|(_, slot)| matches!(slot, Slot::Elsewhere { .. }))
                .map(|(key, _)| key.clone());
            if let Some(evicted) = evicted {
                self.slots.remove(&evicted);
                self.remembered -= 1;
            }
        }
        self.remembered += 1;
        self.slots.insert(key, Slot::Elsewhere { peer, since });
    }

    /// Act on the directory's answer about `key`, if it answers what the slot
    /// asked last. Any other answer leaves the slot alone, and the claim it
    /// may have granted is given back unless the slot does so later.
    ///
    /// A silo that may run the
    /// grain takes it when the directory names this silo or none, as before
    /// its advertisements arrived there. Otherwise, while it names no silo
    /// that may host the grain, but one that drains, the senders waiting
    /// for it are told to ask again, so that they wait for a host until
    /// their message's deadline, even once that silo left the directory.
    /// They are dropped when it names none that drains either, names this
    /// silo, which may not run the grain, or did not answer: those not told
    /// of a drain before fail at once.
    fn settle(
        &mut self,
        silo: &'static S,
        Settled {
            key,
            settlement,
            question: answered,
        }: Settled<I, S>,
    ) -> Plan<I, S, Q> {
        let elsewhere = matches!(settlement, Settlement::Held(_));
        let covered = match self.slots.get(&key) {
            Some(Slot::Pending { question, .. }) if *question == answered => None,
            Some(Slot::Pending { claim, .. } | Slot::Active(Active { claim, .. })) => Some(*claim),
            Some(Slot::Elsewhere { .. }) | None => Some(None),
        };
        if let Some(covered) = covered {
            return match answered {
                Question::Claim(claim) if !elsewhere && covered < Some(claim) => {
                    Plan::Release(key, claim)
                }
                Question::Claim(_) | Question::Lookup(_) | Question::Handed(_) => Plan::Done,
            };
        }
        let Some(Slot::Pending {
            parked,
            previous,
            fenced,
            claim,
            sought,
            ..
        }) = self.slots.remove(&key)
        else {
            return Plan::Done;
        };
        if self.draining && !elsewhere {
            let answer = (answered, settlement);
            return self.settle_draining(silo, key, parked, (previous, claim), answer);
        }
        if sought.is_some() && !elsewhere {
            return self.keep(silo, key, parked, &settlement);
        }
        if let Some(lapse) = self.lapse
            && !elsewhere
        {
            for reply in &parked {
                Self::refuse(silo, reply, lapse);
            }
            return self.leave(key, (previous, claim));
        }
        match settlement {
            Settlement::Claimed if !fenced => {
                self.prepare(silo, key, claim, previous.map(Active::lineage), parked)
            }
            Settlement::Claimed => self.claim(silo, key, parked, previous),
            Settlement::Placed | Settlement::Nowhere | Settlement::Draining
                if self.local(silo, &key) =>
            {
                match self.mode {
                    Mode::PerKey => self.claim(silo, key, parked, previous),
                    Mode::PerRequest | Mode::Remote => {
                        self.prepare(silo, key, claim, previous.map(Active::lineage), parked)
                    }
                }
            }
            Settlement::Draining => {
                for reply in &parked {
                    Self::ask_again(reply);
                }
                self.leave(key, (previous, claim))
            }
            Settlement::Placed | Settlement::Nowhere | Settlement::Failed => {
                self.leave(key, (previous, claim))
            }
            Settlement::Held(peer) => {
                for reply in &parked {
                    reply.answer(Resolved::Remote(peer.clone()));
                }
                self.held(silo, key, peer, (previous, claim))
            }
        }
    }

    /// The silo `peer` holds `key`: remember it, unless `previous` is still
    /// ending here. The claims up to `claim` are released even when `peer`
    /// was named in answer to the last of them: an earlier one, served after
    /// it, may stand.
    fn held(
        &mut self,
        silo: &'static S,
        key: I::Key,
        peer: PeerOf<S>,
        (previous, claim): Held<I, S, Q>,
    ) -> Plan<I, S, Q> {
        if previous.is_none() {
            self.remember(key.clone(), peer, silo.binding().now());
        }
        self.leave(key, (previous, claim))
    }

    /// Act on the directory's answer about `key`, other than that another silo
    /// holds it, while this silo drains: let go of what this silo may have
    /// claimed and ask again where the grain lives, or tell the senders
    /// `parked` to ask again while no other silo may host it, which only an
    /// answer that named none says for certain, whatever became of this
    /// silo's lease. That one [drains](Settlement::Draining) says as much, and
    /// it may be this silo. They are told to ask again too while `previous` is
    /// still ending, which keeps the claim until then: they wait for that when
    /// they ask again, or for the claims to lapse if the silo is fenced.
    /// Without it, a fence tells them nothing: this silo holds nothing of the
    /// grain whose lapse they could wait for.
    ///
    /// When the directory names this silo although nothing of the grain runs
    /// or is claimed here, a release may have been lost, or a claim served
    /// after it, and other silos would send the grain's messages here until
    /// this one left. So it releases the grain again, up to the highest number
    /// it ever asked any claim under. That number stands since the drain
    /// began, as a draining silo claims nothing, so no newer claim exists that
    /// the release could remove; and a release removes only claims of the
    /// silo that asks, never another's. It does so once per lookup, since the
    /// directory may also name this silo for an advertisement made before the
    /// drain, which the one that says that it drains did not replace yet.
    /// Outside a drain a lost release needs nothing: the silo is
    /// sent the grain's messages and claims it again.
    fn settle_draining(
        &mut self,
        silo: &'static S,
        key: I::Key,
        parked: Vec<Asking<I, S, Q>>,
        (previous, claim): Held<I, S, Q>,
        (question, settlement): (Question, Settlement<PeerOf<S>>),
    ) -> Plan<I, S, Q> {
        let left = settlement == Settlement::Placed && !matches!(question, Question::Handed(_));
        let stale = claim.or_else(|| self.claimed.filter(|_| left));
        if let Some(claim) = stale
            && previous.is_none()
            && !parked.is_empty()
        {
            return self.hand(silo, key, claim, parked);
        }
        let nowhere = matches!(settlement, Settlement::Nowhere | Settlement::Draining);
        for reply in &parked {
            match self.lapse.filter(|_| previous.is_some()) {
                Some(lapse) => Self::refuse(silo, reply, lapse),
                None if nowhere && previous.is_none() => Self::nowhere(reply),
                None => Self::ask_again(reply),
            }
        }
        self.leave(key, (previous, claim))
    }

    /// Release the claims of `key` up to `claim`, and then ask where it lives,
    /// for the senders `parked`.
    fn hand(
        &mut self,
        silo: &'static S,
        key: I::Key,
        claim: ClaimNumber,
        parked: Vec<Asking<I, S, Q>>,
    ) -> Plan<I, S, Q> {
        let question = Question::Handed(self.number());
        self.ask(silo, &key, question, parked, (None, None));
        Plan::Hand(key, claim, question)
    }

    /// Claim `key` for the senders `parked`, its activation following
    /// `previous`.
    fn claim(
        &mut self,
        silo: &'static S,
        key: I::Key,
        parked: Vec<Asking<I, S, Q>>,
        previous: Option<Active<I, S, Q>>,
    ) -> Plan<I, S, Q> {
        let claim = ClaimNumber(self.number());
        self.claimed = Some(claim);
        let question = Question::Claim(claim);
        self.ask(silo, &key, question, parked, (previous, Some(claim)));
        Plan::Claim(key, claim)
    }

    /// Start nothing for `key`. The fenced activation `previous`, still
    /// ending, gets its slot back, so its end is awaited and reported as
    /// before, and the claims up to `claim` are released only then, one just
    /// granted included: they keep other silos from running the grain beside
    /// it. Without one they are released now, whatever the directory answered
    /// to them: a claim may stand although its answer was lost.
    fn leave(&mut self, key: I::Key, (previous, claim): Held<I, S, Q>) -> Plan<I, S, Q> {
        if let Some(previous) = previous {
            self.slots
                .insert(key, Slot::Active(Active { claim, ..previous }));
            return Plan::Done;
        }
        claim.map_or(Plan::Done, |claim| Plan::Release(key, claim))
    }

    /// Hand every activation a clone of `done` to hold until it ends, and
    /// start no more. That goes for a fenced one too while the directory is
    /// asked about its grain.
    fn drain(&mut self, Drain { done, until }: Drain<S>) {
        self.draining = true;
        self.overdue = false;
        for slot in self.slots.values() {
            if let Slot::Active(active)
            | Slot::Pending {
                previous: Some(active),
                ..
            } = slot
            {
                let _ended = ChannelsOf::<S>::try_send(&active.stopper, done.clone());
            }
        }
        self.forget_gone();
        let handing = self.handing.iter();
        self.asking
            .extend(handing.map(|(stopper, _)| (stopper.clone(), done.clone())));
        self.drains.push((done, until));
    }

    /// Forget the drains that no longer wait, and the activations that
    /// handed everything on.
    fn forget_gone(&mut self) {
        self.drains
            .retain(|(done, _)| ChannelsOf::<S>::room(done).is_some());
        self.handing
            .retain(|(stopper, _)| ChannelsOf::<S>::room(stopper).is_some());
    }

    /// Have the drains, those already running too, wait for the activation
    /// behind `stopper`, which hands requests on, until `window` if it gives
    /// them up then.
    fn handing(&mut self, stopper: Stopper<S>, window: Option<Duration>) {
        self.forget_gone();
        let drains = self.drains.iter();
        self.asking
            .extend(drains.map(|(done, _)| (stopper.clone(), done.clone())));
        self.handing.push((stopper, window));
    }

    /// Whether an activation runs here, as far as the activator heard.
    fn runs(&self) -> bool {
        self.slots.values().any(|slot| {
            matches!(
                slot,
                Slot::Active(_)
                    | Slot::Pending {
                        previous: Some(_),
                        ..
                    }
            )
        })
    }

    /// Let the drains finish once no activation runs here any more, and no
    /// sender waits for the directory to say where a grain lives. One whose
    /// window passed goes now.
    fn settle_drain(&mut self) {
        self.letting_go = None;
        if self.drains.is_empty() {
            return;
        }
        let asked = self.slots.values().any(|slot| match slot {
            Slot::Pending { parked, .. } => parked.iter().any(Asking::waits),
            Slot::Active(_) | Slot::Elsewhere { .. } => false,
        });
        if !asked && !self.runs() {
            self.drains.clear();
        }
    }

    /// Hand the activation behind `offer`, which ended, the mailbox
    /// `parking` kept for the messages of its grain `key` as it retired, and
    /// have the drains wait until it sent them on. Its last cutoff is the end
    /// of the last window among the drains that still wait. When its task is
    /// gone, they are given up by the end of the turn.
    fn hand_parked(
        &mut self,
        key: &I::Key,
        parking: Option<Parking<I, S, Q>>,
        offer: &Offer<I, S, Q>,
    ) {
        let Some((_, inbox)) = parking else {
            return;
        };
        self.forget_gone();
        let windows = self.drains.iter().map(|(_, until)| *until);
        let until = windows.max_by_key(|until| (until.is_none(), *until));
        let until = until.flatten();
        let (stopper, stop) = ChannelsOf::<S>::channel(Capacity::Unbounded);
        let parked = Parked {
            key: key.clone(),
            inbox,
            stop,
            until,
        };
        match ChannelsOf::<S>::try_send(offer, parked) {
            Ok(()) => self.handing(stopper, until),
            Err(Parked { inbox, .. }) => self.abandoned.push(inbox),
        }
    }

    /// The window of a drain passed at `until`: let the drain go once the
    /// activations that send messages of their grains on until then gave up
    /// the rest. When an activation still runs, the silo's membership hears of
    /// it before the drain does, so that it keeps the claims. Unless another
    /// drain still waits here, give up the messages taken in for the
    /// activations still retiring, and drop every sender waiting for such an
    /// activation or for the directory.
    fn overdue(&mut self, silo: &'static S, Overdue { done, until }: Overdue<S>) {
        if self.runs()
            && let Some(network) = silo.network()
        {
            let _membership_gone = ChannelsOf::<S>::try_send(&network.outlasted, ());
        }
        self.forget_gone();
        if self.drains.is_empty() {
            self.overdue = true;
            for slot in self.slots.values_mut() {
                let waiting = match slot {
                    Slot::Active(active) => {
                        let parking = active.parking.take();
                        self.abandoned.extend(parking.map(|(_, inbox)| inbox));
                        &mut active.waiting
                    }
                    Slot::Pending { parked, .. } => parked,
                    Slot::Elsewhere { .. } => continue,
                };
                let lost = |asking: &Asking<I, S, Q>| asking.waits() && !asking.expendable;
                self.turned_away.extend(waiting.drain(..).filter(lost));
            }
        }
        let lapsing = self
            .handing
            .iter()
            .filter(|(_, window)| window.is_some_and(|window| window <= until));
        self.asking
            .extend(lapsing.map(|(stopper, _)| (stopper.clone(), done.clone())));
        self.letting_go = Some(done);
    }

    fn retired(
        &mut self,
        silo: &'static S,
        Retired {
            key,
            generation,
            offer,
        }: Retired<I, S, Q>,
    ) -> Plan<I, S, Q> {
        if let Some(Slot::Pending { previous, .. }) = self.slots.get_mut(&key)
            && let Some(ended) = previous.take_if(|previous| previous.generation == generation)
        {
            self.hand_parked(&key, ended.parking, &offer);
            return Plan::Done;
        }
        let ended = matches!(
            self.slots.get(&key),
            Some(Slot::Active(active)) if active.generation == generation
        );
        if !ended {
            return Plan::Done;
        }
        let (parking, waiting, claim) = match self.slots.remove(&key) {
            Some(Slot::Active(active)) => (active.parking, active.waiting, active.claim),
            Some(_) | None => (None, Vec::new(), None),
        };
        let nothing_kept = parking.is_none() && waiting.is_empty();
        self.hand_parked(&key, parking, &offer);
        match claim {
            Some(claim) if nothing_kept => Plan::Release(key, claim),
            Some(claim) => self.hand(silo, key, claim, waiting),
            None => Plan::Done,
        }
    }

    fn relocated(&mut self, silo: &'static S, Relocated { key, peer, from }: Relocated<I, S>) {
        // Only the holder is believed, and for no longer than what this silo
        // learnt itself: the holder may only remember where the grain is.
        let since = match self.slots.get(&key) {
            Some(Slot::Elsewhere { peer: at, since }) if *at == from => *since,
            Some(_) | None => return,
        };
        self.slots.remove(&key);
        self.remembered = self.remembered.saturating_sub(1);
        if !is_me(silo, &peer) {
            self.remember(key, peer, since);
        }
    }

    /// Fence the silo, whose claims lapse at `lapse`: every activation
    /// serves nothing past the fence's deadline, nothing is handed to it
    /// any more, and every remembered location is forgotten. Until the
    /// silo renewed its lease, every sender, those already waiting for the
    /// directory too, learns how long until the claims lapse. On a draining
    /// silo, that goes only for senders to a grain whose activation still runs
    /// here, as in [`redirect`](Self::redirect): the others wait for the
    /// directory's answer, which may name another silo, and
    /// [`settle_draining`](Self::settle_draining) tells them of any other.
    fn fence(&mut self, silo: &'static S, lapse: Duration) {
        let lapse = self.lapse.map_or(lapse, |before| before.min(lapse));
        self.lapse = Some(lapse);
        let deadline = Self::deadline(silo, lapse);
        let draining = self.draining;
        self.slots.retain(|_, slot| match slot {
            Slot::Active(active) => {
                active.fence(deadline);
                for reply in active.waiting.drain(..) {
                    Self::refuse(silo, &reply, lapse);
                }
                true
            }
            Slot::Pending {
                parked,
                fenced,
                previous,
                ..
            } => {
                if previous.is_some() || !draining {
                    for reply in parked.drain(..) {
                        Self::refuse(silo, &reply, lapse);
                    }
                }
                *fenced = true;
                true
            }
            Slot::Elsewhere { .. } => false,
        });
        self.remembered = 0;
    }

    fn evict(&mut self, Evict { key, peer }: Evict<I, S>) {
        let held = matches!(
            self.slots.get(&key),
            Some(Slot::Elsewhere { peer: at, .. }) if *at == peer
        );
        if held {
            self.slots.remove(&key);
            self.remembered = self.remembered.saturating_sub(1);
        }
    }
}

trait Decide<M, I: GrainInterface, S: Silo, Q: 'static> {
    fn decide(&mut self, silo: &'static S, msg: M) -> Plan<I, S, Q>;
}

impl<I: GrainInterface<Key: Hash>, S: Silo, F, Q: 'static> Decide<Resolve<I, S, Q>, I, S, Q>
    for Activator<I, S, F, Q>
{
    fn decide(&mut self, silo: &'static S, resolve: Resolve<I, S, Q>) -> Plan<I, S, Q> {
        self.plan(silo, resolve)
    }
}

impl<I: GrainInterface<Key: Hash>, S: Silo, F, Q: 'static> Decide<Retired<I, S, Q>, I, S, Q>
    for Activator<I, S, F, Q>
{
    fn decide(&mut self, silo: &'static S, retired: Retired<I, S, Q>) -> Plan<I, S, Q> {
        self.retired(silo, retired)
    }
}

impl<I: GrainInterface<Key: Hash>, S: Silo, F, Q: 'static> Decide<Handing<S>, I, S, Q>
    for Activator<I, S, F, Q>
{
    fn decide(&mut self, _: &'static S, Handing { stopper }: Handing<S>) -> Plan<I, S, Q> {
        self.handing(stopper, None);
        Plan::Done
    }
}

impl<I: GrainInterface<Key: Hash>, S: Silo, F, Q: 'static> Decide<Drain<S>, I, S, Q>
    for Activator<I, S, F, Q>
{
    fn decide(&mut self, _: &'static S, drain: Drain<S>) -> Plan<I, S, Q> {
        self.drain(drain);
        Plan::Done
    }
}

impl<I: GrainInterface<Key: Hash>, S: Silo, F, Q: 'static> Decide<Settled<I, S>, I, S, Q>
    for Activator<I, S, F, Q>
{
    fn decide(&mut self, silo: &'static S, settled: Settled<I, S>) -> Plan<I, S, Q> {
        self.settle(silo, settled)
    }
}

impl<I: GrainInterface<Key: Hash>, S: Silo, F, Q: 'static> Decide<Evict<I, S>, I, S, Q>
    for Activator<I, S, F, Q>
{
    fn decide(&mut self, _: &'static S, evict: Evict<I, S>) -> Plan<I, S, Q> {
        self.evict(evict);
        Plan::Done
    }
}

impl<I: GrainInterface<Key: Hash>, S: Silo, F, Q: 'static> Decide<Relocated<I, S>, I, S, Q>
    for Activator<I, S, F, Q>
{
    fn decide(&mut self, silo: &'static S, moved: Relocated<I, S>) -> Plan<I, S, Q> {
        self.relocated(silo, moved);
        Plan::Done
    }
}

impl<I: GrainInterface<Key: Hash>, S: Silo, F, Q: 'static> Decide<Fence, I, S, Q>
    for Activator<I, S, F, Q>
{
    fn decide(&mut self, _: &'static S, Fence: Fence) -> Plan<I, S, Q> {
        Plan::Done
    }
}

impl<I: GrainInterface<Key: Hash>, S: Silo, F, Q: 'static> Decide<Overdue<S>, I, S, Q>
    for Activator<I, S, F, Q>
{
    fn decide(&mut self, silo: &'static S, overdue: Overdue<S>) -> Plan<I, S, Q> {
        self.overdue(silo, overdue);
        Plan::Done
    }
}

/// Whether `peer` is this silo.
fn is_me<S: Silo>(silo: &'static S, peer: &PeerOf<S>) -> bool {
    silo.network().is_some_and(|network| network.me == *peer)
}

/// What the directory's reply to a claim of this silo's means. A directory
/// that names this silo as the holder means a former run of it.
fn claimed<S: Silo>(silo: &'static S, outcome: Result<Reply, NoReply>) -> Settlement<PeerOf<S>> {
    match outcome.and_then(downcast::<Result<(), Claimed<PeerOf<S>>>>) {
        Ok(Ok(())) => Settlement::Claimed,
        Ok(Err(Claimed(peer))) if is_me(silo, &peer) => Settlement::Failed,
        Ok(Err(Claimed(peer))) => Settlement::Held(peer),
        Err(NoReply) => Settlement::Failed,
    }
}

/// What the directory's reply to a lookup means for this silo.
fn located<S: Silo>(silo: &'static S, outcome: Result<Reply, NoReply>) -> Settlement<PeerOf<S>> {
    match outcome.and_then(downcast::<Located<PeerOf<S>>>) {
        Ok(Located::At(peer)) if is_me(silo, &peer) => Settlement::Placed,
        Ok(Located::At(peer)) => Settlement::Held(peer),
        Ok(Located::Draining) => Settlement::Draining,
        Ok(Located::Nowhere) => Settlement::Nowhere,
        Err(NoReply) => Settlement::Failed,
    }
}

/// What `received` from the directory holds: no reply when it was gone, or
/// did not take the question.
fn answered(received: Option<Result<Reply, CallError>>) -> Result<Reply, NoReply> {
    received.map_or(Err(NoReply), |outcome| outcome.map_err(NoReply::from))
}

/// Asks the directory where the grain of `I` under the encoded `key` lives.
const fn lookup<I: GrainInterface, S: Silo>(key: BufferOf<S>) -> Locate<BufferOf<S>, PeerOf<S>> {
    Locate::new(Fingerprint::interface::<I>(), I::VERSION, key)
}

/// The encoded key of `key`, as the directory knows it.
fn encoded_key<I, S>(silo: &'static S, key: &I::Key) -> Option<BufferOf<S>>
where
    I: GrainInterface,
    S: Silo,
    CodecOf<S>: Encode<I::Key>,
{
    let network = silo.network()?;
    encode(&network.codec, key, network.frame(silo))
}

macro_rules! dispatch {
    ($handle:ident, $task:ty, $delivery:ident, [$($send:tt)*], [$($bounds:tt)*], [$($key:tt)*], [$($mail:tt)*]) => {
        /// `future` as a task of this flavor.
        fn boxed<W: Future<Output = ()> $($send)* + 'static>(future: core::pin::Pin<Box<W>>) -> $task {
            future
        }

        /// Hand `task` to the silo's spawner grain, waiting for room in its
        /// mailbox for as long as that takes. The spawner waits on no
        /// grain, only for the executor to have room, which needs no task
        /// to end, so room comes once it read the tasks queued before; no
        /// activator holds it up. `task` is dropped only when the spawner
        /// or the executor is gone.
        async fn spawn_waiting<S>(silo: &'static S, task: $task)
        where
            S: Route<SpawnApi<$task>>,
            $($bounds)*
        {
            let mut task = task;
            loop {
                let until = crate::delivery::$delivery::until(silo, None);
                let spawning = crate::delivery::$delivery::forward::<SpawnApi<$task>, S, _>(
                    silo,
                    (),
                    task,
                    None,
                    |key, task| Envelope::internal(key, Run(task).into()),
                );
                match spawning.await {
                    Ok(()) => return,
                    Err(waited) if crate::binding::Binding::now(silo.binding()) >= until => {
                        task = waited;
                    }
                    Err(_spawner_gone) => return,
                }
            }
        }

        /// Send `msg` to the directory, waiting for room in its mailbox,
        /// and hand back where its reply comes: [`NoReply`] when it did not
        /// take `msg` by `by`, or within the response timeout.
        async fn to_directory<S, M>(silo: &'static S, msg: M, by: Option<Duration>) -> crate::host::ReplyReceiver<S>
        where
            S: Route<SpawnApi<$task>>,
            M: Message $($send)*,
            <teatro::system::DirectoryApi<BufferOf<S>, PeerOf<S>> as GrainInterface>::Request: From<M>,
            $($bounds)*
        {
            let (sender, answer) = ChannelsOf::<S>::channel(crate::binding::Capacity::ONE);
            let _answered_on_drop = crate::delivery::$delivery::to_pinned(
                silo,
                crate::cluster::directory::<S>,
                (),
                (msg, Sink::awaiting(sender)),
                by,
                |key, (msg, sink)| Envelope::message(key, msg, sink, None),
            )
            .await;
            answer
        }

        /// Wait for the directory's reply on `answer`, and tell the
        /// activator of `I` what it means for `key`, as `settle` reads it,
        /// in a [`Settled`] message, naming the `question` it answers. A reply
        /// that is not there by `by`, if given, is waited for no more.
        async fn settle_answer<I, S, Q>(
            silo: &'static S,
            key: I::Key,
            mut answer: crate::host::ReplyReceiver<S>,
            settle: fn(&'static S, Result<Reply, NoReply>) -> Settlement<PeerOf<S>>,
            (question, by): (Question, Option<Duration>),
        ) where
            I: GrainInterface<Key: Hash>,
            Q: 'static,
            S: Route<I, Mail = Q> + Route<SpawnApi<$task>>,
            $($bounds)*
            $($key)*
            $($mail)*
        {
            let reply = match by {
                Some(by) => {
                    let wait = by.saturating_sub(crate::binding::Binding::now(silo.binding()));
                    crate::host::recv_within(silo, &mut answer, wait).await
                }
                None => ChannelsOf::<S>::recv(&mut answer).await,
            };
            let settlement = settle(silo, answered(reply));
            let settled = Settled::<I, S> { key, settlement, question };
            let Some(activator) = Route::<I>::host(silo).activator().cloned() else {
                return;
            };
            let until = crate::delivery::$delivery::until(silo, None);
            let _activator_gone = crate::delivery::$delivery::offer(
                silo,
                activator,
                until,
                settled,
                |settled| Envelope::internal((), settled.into()),
            )
            .await;
        }

        /// Ask the directory with `msg`, its reply becoming a [`Settled`]
        /// message to the activator of `I` through `settle`, from a task
        /// handed to the silo's spawner once it has room for it.
        #[cfg_attr(feature = "tracing", tracing::instrument(
            target = "teatro::cluster",
            level = "debug",
            name = "directory",
            skip_all,
            fields(grain = I::NAME, key = ?key, request = M::NAME),
        ))]
        async fn ask_directory<I, S, Q, M>(
            silo: &'static S,
            key: I::Key,
            msg: M,
            settle: fn(&'static S, Result<Reply, NoReply>) -> Settlement<PeerOf<S>>,
            (question, by): (Question, Option<Duration>),
        ) where
            I: GrainInterface<Key: Hash>,
            Q: 'static,
            S: Route<I, Mail = Q> + Route<SpawnApi<$task>>,
            M: Message $($send)*,
            <teatro::system::DirectoryApi<BufferOf<S>, PeerOf<S>> as GrainInterface>::Request: From<M>,
            $($bounds)*
            $($key)*
            $($mail)*
        {
            if silo.network().is_none() {
                return;
            }
            let answer = to_directory::<S, M>(silo, msg, by).await;
            let settling = settle_answer::<I, S, Q>(silo, key, answer, settle, (question, by));
            spawn_waiting::<S>(silo, boxed(Box::pin(settling))).await;
        }

        /// Tell the directory this silo no longer holds `key` under any claim
        /// up to `claim`.
        #[cfg_attr(feature = "tracing", tracing::instrument(
            target = "teatro::cluster",
            level = "debug",
            name = "directory",
            skip_all,
            fields(grain = I::NAME, key = ?key, request = <Release<BufferOf<S>> as Message>::NAME),
        ))]
        async fn release<I, S>(silo: &'static S, key: I::Key, claim: ClaimNumber)
        where
            I: GrainInterface<Key: Hash>,
            S: Route<SpawnApi<$task>>,
            CodecOf<S>: Encode<I::Key>,
            $($bounds)*
            $($key)*
        {
            let Some(key) = encoded_key::<I, S>(silo, &key) else {
                return;
            };
            let msg = Release { interface: Fingerprint::interface::<I>(), key, number: claim };
            let _directory_gone = crate::delivery::$delivery::to_pinned(
                silo,
                crate::cluster::directory::<S>,
                (),
                msg,
                None,
                |key, msg| Envelope::message(key, msg, Sink::nobody(), None),
            )
            .await;
        }

        /// Tell the directory this silo no longer holds `key`, encoded as
        /// `encoded`, under `claim`, and once it answered, ask it where the grain lives
        /// now, its reply becoming a [`Settled`] message to the activator
        /// of `I`, from a task handed to the silo's spawner once it has
        /// room for it.
        #[cfg_attr(feature = "tracing", tracing::instrument(
            target = "teatro::cluster",
            level = "debug",
            name = "directory",
            skip_all,
            fields(grain = I::NAME, key = ?key, request = <Release<BufferOf<S>> as Message>::NAME),
        ))]
        async fn hand_over<I, S, Q>(
            silo: &'static S,
            key: I::Key,
            encoded: BufferOf<S>,
            (claim, question): (ClaimNumber, Question),
        ) where
            I: GrainInterface<Key: Hash>,
            Q: 'static,
            S: Route<I, Mail = Q> + Route<SpawnApi<$task>>,
            $($bounds)*
            $($key)*
            $($mail)*
        {
            let interface = Fingerprint::interface::<I>();
            let locate = lookup::<I, S>(encoded.clone());
            let msg = Release { interface, key: encoded, number: claim };
            let mut released = to_directory::<S, _>(silo, msg, None).await;
            let handing = async move {
                let _answered = ChannelsOf::<S>::recv(&mut released).await;
                let answer = to_directory::<S, _>(silo, locate, None).await;
                settle_answer::<I, S, Q>(silo, key, answer, located::<S>, (question, None)).await;
            };
            spawn_waiting::<S>(silo, boxed(Box::pin(handing))).await;
        }

        /// Await `work`, fencing every activation as soon as a fence
        /// arrives meanwhile rather than at the next turn, and tell when
        /// the claims of the earliest such fence lapse.
        fn fencing<'a, I, S, Q, W>(
            this: &'a mut Activator<I, S, $task, Q>,
            silo: &'static S,
            work: W,
        ) -> impl Future<Output = (W::Output, Option<Duration>)> $($send)* + use<'a, I, S, Q, W>
        where
            I: GrainInterface<Key: Hash>,
            Q: 'static,
            S: Route<I, Mail = Q> + Route<SpawnApi<$task>>,
            W: Future $($send)* + 'a,
            $($bounds)*
            $($key)*
            $($mail)*
        {
            async move {
                let mut work = core::pin::pin!(work);
                let mut fenced = None::<Duration>;
                let mut listening = true;
                loop {
                    let fences = &mut this.fences;
                    let next = core::future::poll_fn(|cx| {
                        if listening
                            && let Poll::Ready(fence) = ChannelsOf::<S>::poll_recv(fences, cx)
                        {
                            return Poll::Ready(Err(fence));
                        }
                        work.as_mut().poll(cx).map(Ok)
                    })
                    .await;
                    match next {
                        Ok(output) => return (output, fenced),
                        Err(Some(standing)) => {
                            if let Standing::Fenced(lapse) = standing {
                                fenced = Some(fenced.map_or(lapse, |before| before.min(lapse)));
                            }
                            this.stand(silo, standing);
                        }
                        Err(None) => listening = false,
                    }
                }
            }
        }

        /// Have the activations that still hand requests on hold each drain
        /// of `asking`.
        async fn ask_to_hold<S>(silo: &'static S, asking: Holds<S>)
        where
            S: Route<SpawnApi<$task>>,
            $($bounds)*
        {
            for (stopper, done) in asking {
                let sending = crate::delivery::$delivery::offer_for(silo, stopper, None, done, |done| done);
                let _ended = sending.await;
            }
        }

        /// Drop the senders `turned_away`, give up every message queued in
        /// `abandoned`, and tell `asker`, the activator's own, which hears it
        /// as this turn runs, unless every message was
        /// [expendable](crate::host::Sink::expendable). An attempt among the
        /// messages goes unanswered, as whoever keeps its messages tries again.
        ///
        /// Of the senders it is told before they are dropped, for a drain that
        /// waits for the activator no more and may look at any time, and again
        /// after, for one that begins meanwhile.
        fn give_up_abandoned<I, S, Q>(
            silo: &'static S,
            turned_away: Vec<Asking<I, S, Q>>,
            abandoned: Vec<crate::host::Inbox<I, S, Q>>,
            asker: Asker<S>,
        ) -> impl Future<Output = ()> $($send)* + use<I, S, Q>
        where
            I: GrainInterface<Key: Hash>,
            Q: 'static,
            S: Route<I, Mail = Q> + Route<SpawnApi<$task>>,
            CodecOf<S>: Encode<I::Key>,
            $($bounds)*
            $($key)*
            $($mail)*
        {
            async move {
                let now = || crate::binding::Binding::now(silo.binding());
                let mut gave_up = None;
                if !turned_away.is_empty() {
                    let (asker, at) = (asker.clone(), now());
                    let telling = crate::delivery::$delivery::offer_for(silo, asker, None, at, Ask::GaveUp);
                    let _activator_gone = telling.await;
                    drop(turned_away);
                    gave_up = Some(now());
                }
                for mut inbox in abandoned {
                    ChannelsOf::<S>::close(&mut inbox);
                    while let Some(envelope) = ChannelsOf::<S>::recv(&mut inbox).await {
                        if envelope.is_attempt() {
                            continue;
                        }
                        let loss = crate::cluster::Loss::Refused;
                        let expendable = envelope.sink.expendable();
                        crate::delivery::$delivery::give_up::<I, S>(silo, envelope, None, loss);
                        if !expendable {
                            gave_up = Some(now());
                        }
                    }
                }
                if let Some(at) = gave_up {
                    let telling = crate::delivery::$delivery::offer_for(silo, asker, None, at, Ask::GaveUp);
                    let _activator_gone = telling.await;
                }
            }
        }

        /// Hand the activation that starts from `seed` to the silo's spawner,
        /// or `seed` back when that did not take it.
        fn spawning<I, S, Q>(
            this: &Activator<I, S, $task, Q>,
            silo: &'static S,
            seed: Seed<I, S, Q>,
        ) -> impl Future<Output = Result<(), Seed<I, S, Q>>> $($send)* + use<I, S, Q>
        where
            I: GrainInterface<Key: Hash>,
            Q: 'static,
            S: Route<I, Mail = Q> + Route<SpawnApi<$task>>,
            CodecOf<S>: Encode<I::Key>,
            $($bounds)*
            $($key)*
            $($mail)*
        {
            let activate = this.activate;
            crate::delivery::$delivery::forward::<SpawnApi<$task>, S, _>(
                silo,
                (),
                seed,
                None,
                move |key, seed: Seed<I, S, Q>| {
                    let Seed { key: of, inbox, lineage, .. } = seed;
                    Envelope::internal(key, Run(activate(silo, of, inbox, lineage)).into())
                },
            )
        }

        /// Wait until the spawner took the activation `active` of `key`, and
        /// answer `replies` with it.
        fn start<'a, I, S, Q>(
            this: &'a mut Activator<I, S, $task, Q>,
            silo: &'static S,
            spawning: impl Future<Output = Result<(), Seed<I, S, Q>>> $($send)* + 'a,
            (key, active, replies): (I::Key, Active<I, S, Q>, Vec<Asking<I, S, Q>>),
        ) -> impl Future<Output = ()> $($send)* + 'a
        where
            I: GrainInterface<Key: Hash>,
            Q: 'static,
            S: Route<I, Mail = Q> + Route<SpawnApi<$task>>,
            CodecOf<S>: Encode<I::Key>,
            $($bounds)*
            $($key)*
            $($mail)*
        {
            async move {
                match fencing(this, silo, spawning).await {
                    (Ok(()), fenced) => {
                        this.absorb(silo);
                        let fenced = match (fenced, this.lapse) {
                            (Some(during), Some(now)) => Some(during.min(now)),
                            (during, now) => during.or(now),
                        };
                        this.started(silo, key, active, &replies, fenced);
                    }
                    (Err(seed), fenced) => {
                        let unclaimed = this.unstarted(silo, seed, active.claim, fenced);
                        if let Some((key, claim)) = unclaimed {
                            let releasing = release::<I, S>(silo, key, claim);
                            let ((), _fenced) = fencing(this, silo, releasing).await;
                        }
                    }
                }
            }
        }

        /// Start an activation of the stateless grain `key` for each of
        /// `replies` still waited for.
        fn start_each<'a, I, S, Q>(
            this: &'a mut Activator<I, S, $task, Q>,
            silo: &'static S,
            key: I::Key,
            replies: Vec<Asking<I, S, Q>>,
        ) -> impl Future<Output = ()> $($send)* + 'a
        where
            I: GrainInterface<Key: Hash>,
            Q: 'static,
            S: Route<I, Mail = Q> + Route<SpawnApi<$task>>,
            CodecOf<S>: Encode<I::Key>,
            $($bounds)*
            $($key)*
            $($mail)*
        {
            async move {
                for reply in replies {
                    if !reply.waits() {
                        continue;
                    }
                    let (seed, active) = this.seed(silo, key.clone(), None, None);
                    let spawning = spawning(this, silo, seed);
                    start(this, silo, spawning, (key.clone(), active, vec![reply])).await;
                }
            }
        }

        fn turn<I, S, Q>(
            this: &mut Activator<I, S, $task, Q>,
            silo: &'static S,
            plan: Plan<I, S, Q>,
        ) -> impl Future<Output = Result<(), Infallible>> $($send)*
        where
            I: GrainInterface<Key: Hash>,
            Q: 'static,
            S: Route<I, Mail = Q> + Route<SpawnApi<$task>>,
            CodecOf<S>: Encode<I::Key>,
            $($bounds)*
            $($key)*
            $($mail)*
        {
            let step: Step<I, S, Q, _, $task> = match plan {
                Plan::Done => Step::Done,
                Plan::Start(seed, active, replies) => {
                    let key = seed.key.clone();
                    Step::Start(spawning(this, silo, seed), key, active, replies)
                }
                Plan::StartEach(key, replies) => Step::StartEach(key, replies, None),
                Plan::Claim(key, claim) => match encoded_key::<I, S>(silo, &key) {
                    Some(encoded) => Step::Ask(boxed(Box::pin(ask_directory::<I, S, Q, _>(
                        silo,
                        key,
                        Claim::<BufferOf<S>, PeerOf<S>>::new(
                            Fingerprint::interface::<I>(),
                            encoded,
                            claim,
                        ),
                        claimed::<S>,
                        (Question::Claim(claim), None),
                    )))),
                    None => {
                        this.slots.remove(&key);
                        Step::Done
                    }
                },
                Plan::Locate(key, question) => match encoded_key::<I, S>(silo, &key) {
                    Some(encoded) => Step::Ask(boxed(Box::pin(ask_directory::<I, S, Q, _>(
                        silo,
                        key,
                        lookup::<I, S>(encoded),
                        located::<S>,
                        (question, None),
                    )))),
                    None => {
                        this.slots.remove(&key);
                        Step::Done
                    }
                },
                Plan::Seek(key, question, by, late) => {
                    let asking = encoded_key::<I, S>(silo, &key).map(|encoded| {
                        boxed(Box::pin(ask_directory::<I, S, Q, _>(
                            silo,
                            key.clone(),
                            lookup::<I, S>(encoded),
                            located::<S>,
                            (question, Some(by)),
                        )))
                    });
                    if asking.is_none() {
                        this.slots.remove(&key);
                    }
                    Step::StartEach(key, late, asking)
                }
                Plan::Release(key, claim) => {
                    Step::Ask(boxed(Box::pin(release::<I, S>(silo, key, claim))))
                }
                Plan::Hand(key, claim, question) => match encoded_key::<I, S>(silo, &key) {
                    Some(encoded) => {
                        let handing = hand_over::<I, S, Q>(silo, key, encoded, (claim, question));
                        Step::Ask(boxed(Box::pin(handing)))
                    }
                    None => {
                        this.slots.remove(&key);
                        Step::Done
                    }
                },
            };
            async move {
                if !this.abandoned.is_empty() || !this.turned_away.is_empty() {
                    let turned_away = core::mem::take(&mut this.turned_away);
                    let abandoned = core::mem::take(&mut this.abandoned);
                    let asker = this.starting.clone();
                    let giving_up = Box::pin(give_up_abandoned::<I, S, Q>(silo, turned_away, abandoned, asker));
                    let ((), _fenced) = fencing(this, silo, giving_up).await;
                }
                match step {
                    Step::Done => {}
                    Step::Ask(asking) => {
                        let ((), _fenced) = fencing(this, silo, asking).await;
                    }
                    Step::Start(spawning, key, active, replies) => {
                        start(this, silo, spawning, (key, active, replies)).await;
                    }
                    Step::StartEach(key, replies, asking) => {
                        start_each(this, silo, key, replies).await;
                        if let Some(asking) = asking {
                            let ((), _fenced) = fencing(this, silo, asking).await;
                        }
                    }
                }
                let asking = core::mem::take(&mut this.asking);
                let ((), _fenced) = fencing(this, silo, ask_to_hold::<S>(silo, asking)).await;
                this.settle_drain();
                Ok(())
            }
        }

        impl<I, S, Q, M> $handle<M, Cx<S, ActivatorApi<I, S, Q>>> for Activator<I, S, $task, Q>
        where
            I: GrainInterface<Key: Hash>,
            Q: 'static,
            S: Route<I, Mail = Q> + Route<SpawnApi<$task>>,
            CodecOf<S>: Encode<I::Key>,
            M: Message<Reply = ()>,
            Self: Decide<M, I, S, Q>,
            $($bounds)*
            $($key)*
            $($mail)*
        {
            fn handle(
                &mut self,
                msg: M,
                cx: &mut Cx<S, ActivatorApi<I, S, Q>>,
            ) -> impl Future<Output = Result<(), Infallible>> $($send)* {
                let silo = cx.silo();
                self.absorb(silo);
                let plan = self.decide(silo, msg);
                turn(self, silo, plan)
            }
        }
    };
}

/// What a turn awaits once it planned.
enum Step<I: GrainInterface, S: Silo, Q: 'static, W, A> {
    Done,
    Start(W, I::Key, Active<I, S, Q>, Vec<Asking<I, S, Q>>),
    StartEach(I::Key, Vec<Asking<I, S, Q>>, Option<A>),
    Ask(A),
}

mod local_flavor {
    use super::Activator;
    use super::ActivatorApi;
    use super::Active;
    use super::Ask;
    use super::Asker;
    use super::Asking;
    use super::Box;
    use super::BufferOf;
    use super::ChannelsOf;
    use super::Claim;
    use super::ClaimNumber;
    use super::CodecOf;
    use super::Cx;
    use super::Decide;
    use super::Duration;
    use super::Encode;
    use super::Envelope;
    use super::Fingerprint;
    use super::Future;
    use super::GrainInterface;
    use super::Hash;
    use super::Holds;
    use super::Infallible;
    use super::LocalHandle;
    use super::LocalTask;
    use super::Message;
    use super::NoReply;
    use super::PeerOf;
    use super::Plan;
    use super::Poll;
    use super::Question;
    use super::Release;
    use super::Reply;
    use super::Route;
    use super::Run;
    use super::Seed;
    use super::Settled;
    use super::Settlement;
    use super::Sink;
    use super::SpawnApi;
    use super::Standing;
    use super::Step;
    use super::Vec;
    use super::answered;
    use super::claimed;
    use super::encoded_key;
    use super::located;
    use super::lookup;
    use super::vec;
    use crate::binding::Channels as _;

    dispatch!(LocalHandle, LocalTask, local, [], [], [], []);
}

mod shared_flavor {
    use super::Activator;
    use super::ActivatorApi;
    use super::Active;
    use super::Ask;
    use super::Asker;
    use super::Asking;
    use super::Box;
    use super::BufferOf;
    use super::ChannelsOf;
    use super::Claim;
    use super::ClaimNumber;
    use super::CodecOf;
    use super::Cx;
    use super::Decide;
    use super::Done;
    use super::Duration;
    use super::Encode;
    use super::Envelope;
    use super::Fingerprint;
    use super::Finished;
    use super::Future;
    use super::GrainInterface;
    use super::Handle;
    use super::Hash;
    use super::Holds;
    use super::Infallible;
    use super::Mail;
    use super::Mailbox;
    use super::Message;
    use super::NoReply;
    use super::PeerOf;
    use super::Plan;
    use super::Poll;
    use super::Question;
    use super::Release;
    use super::Reply;
    use super::Resolver;
    use super::Route;
    use super::Run;
    use super::Seed;
    use super::SendTask;
    use super::Settled;
    use super::Settlement;
    use super::Sink;
    use super::SpawnApi;
    use super::Standing;
    use super::Step;
    use super::Stopper;
    use super::Vec;
    use super::answered;
    use super::claimed;
    use super::encoded_key;
    use super::located;
    use super::lookup;
    use super::vec;
    use crate::binding::Channels as _;

    dispatch!(
        Handle,
        SendTask,
        shared,
        [+ Send],
        [
            S: Sync,
            Done<S>: Send,
            crate::host::Stop<S>: Send,
            Stopper<S>: Send,
            Finished<S>: Send,
            crate::host::DeadlineSender<S>: Send,
            crate::host::DeadlineReceiver<S>: Send,
            crate::host::StandingReceiver<S>: Send,
            Ask<S>: Send,
            Asker<S>: Send,
            ChannelsOf<S>: crate::binding::SendChannels,
            <S::Binding as crate::binding::Binding>::Sleep: Send,
            Envelope<SpawnApi<SendTask>, S, Mail<SpawnApi<SendTask>, S>>: Send,
            Envelope<ActivatorApi<SpawnApi<SendTask>, S, Mail<SpawnApi<SendTask>, S>>, S>: Send,
            Mailbox<SpawnApi<SendTask>, S, Mail<SpawnApi<SendTask>, S>>: Send,
            Mailbox<ActivatorApi<SpawnApi<SendTask>, S, Mail<SpawnApi<SendTask>, S>>, S>: Send,
            crate::host::Resolution<SpawnApi<SendTask>, S, Mail<SpawnApi<SendTask>, S>>: Send,
            Resolver<SpawnApi<SendTask>, S, Mail<SpawnApi<SendTask>, S>>: Send,
            crate::host::ReplySender<S>: Send,
            crate::host::ReplyReceiver<S>: Send,
            Envelope<teatro::system::DirectoryApi<BufferOf<S>, PeerOf<S>>, S>: Send,
            Mailbox<teatro::system::DirectoryApi<BufferOf<S>, PeerOf<S>>, S>: Send,
        ],
        [I::Key: Send,],
        [
            Activator<I, S, SendTask, Q>: Send + Sync,
            <ActivatorApi<I, S, Q> as GrainInterface>::Request: Send,
            crate::host::Inbox<I, S, Q>: Send,
            Mailbox<I, S, Q>: Send,
            Resolver<I, S, Q>: Send,
            Envelope<ActivatorApi<I, S, Q>, S>: Send,
            Mailbox<ActivatorApi<I, S, Q>, S>: Send,
        ]
    );
}
