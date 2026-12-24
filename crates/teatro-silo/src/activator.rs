use alloc::vec::Vec;
use core::convert::Infallible;
use core::fmt;
use core::hash::Hash;
use core::time::Duration;

use teatro::Dispatch;
use teatro::Grain;
use teatro::GrainInterface;
use teatro::InterfaceId;
use teatro::LocalDispatch;
use teatro::Pinned;
use teatro::SiloOnly;
use teatro::system::ClaimNumber;

use crate::binding::Binding as _;
use crate::binding::Capacity;
use crate::binding::Channels as _;
use crate::binding::Silo;
use crate::cluster::PeerOf;
use crate::config::Locating;
use crate::host::Activate;
use crate::host::Allows;
use crate::host::Asker;
use crate::host::ChannelsOf;
use crate::host::DeadlineSender;
use crate::host::Done;
use crate::host::Finished;
use crate::host::Inbox;
use crate::host::Lineage;
use crate::host::Mailbox;
use crate::host::Resolved;
use crate::host::Resolver;
use crate::host::Standing;
use crate::host::StandingReceiver;
use crate::host::Stopper;

/// Hands `$stamp` the parameters of each flavor, once for `local` and once
/// for `shared`: the children of this module stamp out their flavors with it.
macro_rules! each_flavor {
    ($stamp:ident) => {
        $stamp!(
            LocalHandle, LocalTask, local, crate::flavor::Local, [], [], [], []
        );

        $stamp!(
            Handle,
            SendTask,
            shared,
            crate::flavor::Shared,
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
    };
}

/// What the lists of `each_flavor` name, for the flavor modules of the
/// children.
mod prelude {
    pub(super) use teatro::GrainInterface;
    pub(super) use teatro::Handle;
    pub(super) use teatro::LocalHandle;
    pub(super) use teatro::system::SpawnApi;

    pub(super) use super::Activator;
    pub(super) use super::ActivatorApi;
    pub(super) use crate::binding::LocalTask;
    pub(super) use crate::binding::SendTask;
    pub(super) use crate::cluster::BufferOf;
    pub(super) use crate::cluster::PeerOf;
    pub(super) use crate::host::Ask;
    pub(super) use crate::host::Asker;
    pub(super) use crate::host::ChannelsOf;
    pub(super) use crate::host::Done;
    pub(super) use crate::host::Envelope;
    pub(super) use crate::host::Finished;
    pub(super) use crate::host::Mail;
    pub(super) use crate::host::Mailbox;
    pub(super) use crate::host::Resolver;
    pub(super) use crate::host::Stopper;
}

mod directory;
mod draining;
mod messages;
#[cfg(test)]
pub(crate) mod model;
mod routing;
mod settling;
mod slots;
mod starting;
mod turn;

pub use messages::Drain;
pub use messages::Evict;
pub use messages::Fence;
pub use messages::Handing;
pub use messages::Offer;
pub use messages::Overdue;
pub use messages::Parked;
pub use messages::Question;
pub use messages::Relocated;
pub use messages::Resolve;
pub use messages::Retired;
pub use messages::Settled;
pub use messages::Settlement;
use slots::Slots;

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
    #[silo_only]
    fn resolve(_: Resolve<I, S, Q>);
    #[accepts]
    #[silo_only]
    fn retired(_: Retired<I, S, Q>);
    #[accepts]
    #[silo_only]
    fn handing(_: Handing<S>);
    #[accepts]
    #[silo_only]
    fn drain(_: Drain<S>);
    #[accepts]
    #[silo_only]
    fn overdue(_: Overdue<S>);
    #[accepts]
    #[silo_only]
    fn settled(_: Settled<I, S>);
    #[accepts]
    #[silo_only]
    fn evict(_: Evict<I, S>);
    #[accepts]
    #[silo_only]
    fn relocated(_: Relocated<I, S>);
    #[accepts]
    #[silo_only]
    fn fence(_: Fence);
}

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
        Resolved::OnSilo(self.mailbox.clone(), self.prepared)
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

impl<I: GrainInterface, S: Silo, Q: 'static> Slot<I, S, Q> {
    const fn is_elsewhere(&self) -> bool {
        matches!(self, Self::Elsewhere { .. })
    }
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

/// How far the drains of the silo got, as the activator heard. A drain retires
/// the activations of virtual grains alone, so an activator goes either to
/// `Leaving` or to `Draining`.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
enum Stage {
    /// None began.
    Serving,
    /// One began, for an activator of stateless grains: those of peers go to
    /// other silos.
    Leaving,
    /// One began, for an activator of virtual grains: it starts none.
    Draining,
    /// The window of a drain passed while no other one waited here, and none
    /// began since: senders to grains still retiring are dropped, until the
    /// silo is fenced, and wait from then on.
    Overdue,
}

impl Stage {
    /// Whether a drain retires the activations.
    const fn draining(self) -> bool {
        matches!(self, Self::Draining | Self::Overdue)
    }
}

/// The grain behind [`ActivatorApi`], starting activations as tasks of type
/// `F` through the silo's spawner grain.
#[derive(LocalDispatch, Dispatch)]
pub struct Activator<I: GrainInterface, S: Silo, F, Q: 'static = <I as GrainInterface>::Request> {
    slots: Slots<I, S, Q>,
    activate: Activate<I, S, F, Q>,
    allows: Allows<I, S>,
    mode: Mode,
    mailbox: Capacity,
    locating: Locating,
    generations: u64,
    /// The number of the last question to the directory.
    questions: u64,
    /// The highest number the activator ever asked to claim a grain under.
    claimed: Option<ClaimNumber>,
    stage: Stage,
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
    /// Reaches the activator itself, as the silo's drains do.
    asker: Asker<S>,
    /// Where it tells its own loop of the stateless activations it starts,
    /// which the silo's drains wait for: `None` when it starts no such.
    starting: Option<Asker<S>>,
}

impl<I: GrainInterface, S: Silo, F, Q: 'static> fmt::Debug for Activator<I, S, F, Q> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Activator")
            .field("interface", &I::NAME)
            .field("known", &self.slots.len())
            .field("remembered", &self.slots.remembered())
            .field("draining", &self.stage.draining())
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
        (fences, asker, starting): (StandingReceiver<S>, Asker<S>, Option<Asker<S>>),
    ) -> Self {
        Self {
            slots: Slots::new(),
            activate,
            allows,
            mode,
            mailbox,
            locating,
            generations: 0,
            questions: 0,
            claimed: None,
            stage: Stage::Serving,
            drains: Vec::new(),
            handing: Vec::new(),
            asking: Vec::new(),
            abandoned: Vec::new(),
            turned_away: Vec::new(),
            letting_go: None,
            fences,
            lapse: None,
            asker,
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
            Standing::Leaving => self.stage = Stage::Leaving,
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
    fn on_silo(&self, silo: &'static S, key: &I::Key) -> bool {
        self.mode != Mode::Remote && (self.allows)(silo, key)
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
