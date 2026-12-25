//! Scenarios for a cluster whose silos each pin or pool other keys of the
//! same interfaces: where a grain lives does not show to a silo that pins
//! others.

use alloc::boxed::Box;
use alloc::vec::Vec;
use core::fmt;
use core::future::Future;
use core::future::pending;
use core::future::ready;
use core::mem;
use core::pin::pin;
use core::time::Duration;

use duplicate::duplicate;
use futures_util::FutureExt as _;
use futures_util::future::Either;
use futures_util::future::join;
use futures_util::future::join_all;
use futures_util::future::select;
use teatro::Activation as _;
use teatro::Anywhere;
use teatro::CallError;
use teatro::CallInto;
use teatro::Grain;
use teatro::GrainId;
use teatro::GrainInterface;
use teatro::Handle;
use teatro::Message;
use teatro::NoReply;
use teatro::Outcome;
use teatro::Pinned;
use teatro::Query;
use teatro::Receives;
use teatro::Refusal;
use teatro::SiloOnly;
use teatro::Stateless;
use teatro::Virtual;
use teatro::Worker;
use teatro::runtime::Fingerprint;
use teatro::system::Advertise;
use teatro::system::Claim;
use teatro::system::ClaimNumber;
use teatro::system::Claimed;
use teatro::system::Delivery;
use teatro::system::DirectoryApi;
use teatro::system::Leave;
use teatro::system::Locate;
use teatro::system::Located;
use teatro::system::Publish;
use teatro::system::Receive;
use teatro::system::Release;
use teatro::system::ReminderName;
use teatro::system::Renew;
use teatro::system::Schedule;
use teatro::system::SetReminderApi;
use teatro::system::Spawn;
use teatro::system::SpawnApi;
use teatro::system::Start;
use teatro::system::StoreApi;
use teatro::system::Subscribe;
use teatro::system::SubscribersApi;
use teatro::system::Superseded;
use teatro::system::Term;
use teatro::system::TopicApi;
use teatro_silo::Binding;
use teatro_silo::Boot;
use teatro_silo::Capacity;
use teatro_silo::Channels;
use teatro_silo::Client;
use teatro_silo::ClockApi;
use teatro_silo::ClockConfig;
use teatro_silo::ClusterConfig;
use teatro_silo::Cx;
use teatro_silo::DrainConfig;
use teatro_silo::Drained;
use teatro_silo::Host;
use teatro_silo::HostConfig;
use teatro_silo::Joining;
use teatro_silo::Local;
use teatro_silo::LocalTask;
use teatro_silo::Loss;
use teatro_silo::MemoryStore;
use teatro_silo::MemoryStores;
use teatro_silo::Network;
use teatro_silo::NotStarted;
use teatro_silo::PoolConfig;
use teatro_silo::ReminderHosts;
use teatro_silo::RemindersConfig;
use teatro_silo::Running;
use teatro_silo::Seed;
use teatro_silo::Silo;
use teatro_silo::SiloConfig;
use teatro_silo::SiloHandle;
use teatro_silo::SpawnLocal;
use teatro_silo::Stored;
use teatro_silo::StoredConfig;
use teatro_silo::Subscribers;
use teatro_silo::TopicConfig;
use teatro_silo::TopicHosts;
use teatro_silo::Undeliverable;
use teatro_silo::local;

use super::Harness;
use super::HeldSpawner;
use super::KitClaims;
use super::KitClaimsApi;
use super::KitCluster;
use super::KitCodec;
use super::KitDirectory;
use super::KitFrames;
use super::KitHold;
use super::KitInbox;
use super::KitLink;
use super::KitPeer;
use super::KitWire;
use super::MEMBERS;
use super::SpawnGate;
use super::Ticks;
use super::counter_key;
use super::ended_within;
use super::read_pair;
use super::reminders::Withheld;
use super::spawn_gate;
use super::started;
use super::write_pair;

/// Suite message `kit.elsewhere.stow`: tell the test, and answer the item.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Message)]
#[message(name = "kit.elsewhere.stow", reply = u32)]
pub struct Stow(pub u32);

/// Suite message `kit.elsewhere.stowed`: what became of a [`Stow`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Message)]
#[message(name = "kit.elsewhere.stowed", reply = ())]
pub struct Stowed(Result<u32, CallError>);

/// Suite message `kit.elsewhere.arrived`: an item of [`Ticks`], and the
/// context its grain subscribed with.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Message)]
#[message(name = "kit.elsewhere.arrived", reply = ())]
pub struct Arrived(u32, u32);

/// Suite message `kit.elsewhere.occupy`: keep the grain busy until the test
/// lets it go.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Message)]
#[message(name = "kit.elsewhere.occupy", reply = ())]
pub struct Occupy;

/// Suite message `kit.elsewhere.hurry`: a [`Stow`] that soon expires.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Message)]
#[message(name = "kit.elsewhere.hurry", reply = (), ttl = HURRY)]
pub struct Hurry(pub u32);

const HURRY: Duration = Duration::from_millis(200);

/// Suite message `kit.elsewhere.linger`: a [`Stow`] that expires within
/// seconds.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Message)]
#[message(name = "kit.elsewhere.linger", reply = (), ttl = LINGER)]
pub struct Linger(pub u32);

const LINGER: Duration = Duration::from_secs(4);

impl Outcome<Stow> for Stowed {
    type Context = u32;
}

impl From<(u32, Result<u32, CallError>)> for Stowed {
    fn from((_, stowed): (u32, Result<u32, CallError>)) -> Self {
        Self(stowed)
    }
}

impl Delivery<Ticks> for Arrived {
    type Context = u32;
}

impl From<(u32, u32)> for Arrived {
    fn from((context, item): (u32, u32)) -> Self {
        Self(context, item)
    }
}

impl KitWire for Stow {
    fn write(&self, out: &mut [u8]) -> Option<usize> {
        self.0.write(out)
    }

    fn read(bytes: &[u8]) -> Option<Self> {
        u32::read(bytes).map(Self)
    }
}

impl KitWire for Hurry {
    fn write(&self, out: &mut [u8]) -> Option<usize> {
        self.0.write(out)
    }

    fn read(bytes: &[u8]) -> Option<Self> {
        u32::read(bytes).map(Self)
    }
}

impl KitWire for Linger {
    fn write(&self, out: &mut [u8]) -> Option<usize> {
        self.0.write(out)
    }

    fn read(bytes: &[u8]) -> Option<Self> {
        u32::read(bytes).map(Self)
    }
}

impl KitWire for Occupy {
    fn write(&self, _: &mut [u8]) -> Option<usize> {
        Some(0)
    }

    fn read(bytes: &[u8]) -> Option<Self> {
        bytes.is_empty().then_some(Self)
    }
}

impl KitWire for Arrived {
    fn write(&self, out: &mut [u8]) -> Option<usize> {
        write_pair(self.0, self.1, out)
    }

    fn read(bytes: &[u8]) -> Option<Self> {
        read_pair(bytes).map(|(context, item)| Self(context, item))
    }
}

/// Grains pinned per key.
#[teatro::interface(
    name = "kit.elsewhere.shelf",
    version = 1,
    key = u32,
    placement = Anywhere,
    mailbox(derive(Debug, Clone)),
)]
pub trait ShelfApi {
    #[accepts]
    fn stow(_: Stow);
    #[accepts]
    #[outcome(Stow)]
    fn stowed(_: Stowed);
    #[accepts]
    #[callback]
    fn arrived(_: Arrived);
    #[accepts]
    fn occupy(_: Occupy);
    #[accepts]
    fn hurry(_: Hurry);
}

/// Grains pooled per key.
#[teatro::interface(
    name = "kit.elsewhere.bin",
    version = 1,
    key = u32,
    placement = Anywhere,
    mailbox(derive(Debug, Clone)),
)]
pub trait BinApi {
    #[accepts]
    fn stow(_: Stow);
    #[accepts]
    #[outcome(Stow)]
    fn stowed(_: Stowed);
    #[accepts]
    #[callback]
    fn arrived(_: Arrived);
    #[accepts]
    fn occupy(_: Occupy);
    #[accepts]
    fn hurry(_: Hurry);
}

/// Stateless grains.
#[teatro::interface(
    name = "kit.elsewhere.kiosk",
    version = 1,
    key = u32,
    placement = Worker,
    mailbox(derive(Debug, Clone)),
)]
pub trait KioskApi {
    #[accepts]
    #[query]
    fn stow(_: Stow);
    #[accepts]
    #[query]
    #[outcome(Stow)]
    fn stowed(_: Stowed);
    #[accepts]
    #[query]
    fn occupy(_: Occupy);
    #[accepts]
    #[query]
    fn hurry(_: Hurry);
    #[accepts]
    #[query]
    fn linger(_: Linger);
}

/// Grains pinned per key that never leave their silo.
#[teatro::interface(name = "kit.elsewhere.safe", version = 1, key = u32, placement = SiloOnly)]
pub trait SafeApi {
    #[accepts]
    fn stow(_: Stow);
}

/// What a grain of a [`Depot`] ran.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Ran {
    Stow(u32),
    Stowed(Result<u32, CallError>),
    Arrived(u32, u32),
}

/// A turn: the silo and the key of its grain, and what it ran.
type Turn = (KitPeer, u32, Ran);

duplicate! {
    [
        Keeper  Api;
        [Shelf] [ShelfApi];
        [Bin]   [BinApi];
    ]
    /// A grain that tells the test of its turns.
    #[derive(Debug, Default, teatro::Dispatch)]
    pub struct Keeper;

    impl Grain for Keeper {
        type Interface = Api;
        type Error = NoReply;
    }

    impl Pinned for Keeper {}

    impl<B: Binding> Handle<Arrived, Cx<Depot<B>, Api>> for Keeper {
        fn handle(
            &mut self,
            Arrived(context, item): Arrived,
            cx: &mut Cx<Depot<B>, Api>,
        ) -> impl Future<Output = Result<(), NoReply>> {
            cx.silo().ran(*cx.id().key(), Ran::Arrived(context, item));
            ready(Ok(()))
        }
    }
}

duplicate! {
    [
        Keeper  Api;
        [Shelf] [ShelfApi];
        [Bin]   [BinApi];
        [Stall] [StallApi];
    ]
    impl<B: Binding> Handle<Stow, Cx<Depot<B>, Api>> for Keeper {
        fn handle(
            &mut self,
            Stow(item): Stow,
            cx: &mut Cx<Depot<B>, Api>,
        ) -> impl Future<Output = Result<u32, NoReply>> {
            cx.silo().ran(*cx.id().key(), Ran::Stow(item));
            ready(Ok(item))
        }
    }

    impl<B: Binding> Handle<Stowed, Cx<Depot<B>, Api>> for Keeper {
        fn handle(
            &mut self,
            Stowed(stowed): Stowed,
            cx: &mut Cx<Depot<B>, Api>,
        ) -> impl Future<Output = Result<(), NoReply>> {
            cx.silo().ran(*cx.id().key(), Ran::Stowed(stowed));
            ready(Ok(()))
        }
    }

    impl<B: Binding> Handle<Hurry, Cx<Depot<B>, Api>> for Keeper {
        fn handle(
            &mut self,
            Hurry(item): Hurry,
            cx: &mut Cx<Depot<B>, Api>,
        ) -> impl Future<Output = Result<(), NoReply>> {
            cx.silo().ran(*cx.id().key(), Ran::Stow(item));
            ready(Ok(()))
        }
    }

    impl<B: Binding> Handle<Occupy, Cx<Depot<B>, Api>> for Keeper {
        async fn handle(
            &mut self,
            Occupy: Occupy,
            cx: &mut Cx<Depot<B>, Api>,
        ) -> Result<(), NoReply> {
            cx.silo().occupied().await;
            Ok(())
        }
    }
}

/// A stateless grain that tells the test of its turns.
#[derive(Debug, Default, teatro::Dispatch)]
pub struct Kiosk;

impl Grain for Kiosk {
    type Interface = KioskApi;
    type Error = NoReply;
}

impl Stateless for Kiosk {}

impl<B: Binding> Query<Stow, Cx<Depot<B>, KioskApi>> for Kiosk {
    fn query(
        &self,
        Stow(item): Stow,
        cx: &mut Cx<Depot<B>, KioskApi>,
    ) -> impl Future<Output = Result<u32, NoReply>> {
        cx.silo().ran(*cx.id().key(), Ran::Stow(item));
        ready(Ok(item))
    }
}

impl<B: Binding> Query<Stowed, Cx<Depot<B>, KioskApi>> for Kiosk {
    fn query(
        &self,
        Stowed(stowed): Stowed,
        cx: &mut Cx<Depot<B>, KioskApi>,
    ) -> impl Future<Output = Result<(), NoReply>> {
        cx.silo().ran(*cx.id().key(), Ran::Stowed(stowed));
        ready(Ok(()))
    }
}

impl<B: Binding> Query<Hurry, Cx<Depot<B>, KioskApi>> for Kiosk {
    fn query(
        &self,
        Hurry(item): Hurry,
        cx: &mut Cx<Depot<B>, KioskApi>,
    ) -> impl Future<Output = Result<(), NoReply>> {
        cx.silo().ran(*cx.id().key(), Ran::Stow(item));
        ready(Ok(()))
    }
}

impl<B: Binding> Query<Linger, Cx<Depot<B>, KioskApi>> for Kiosk {
    fn query(
        &self,
        Linger(item): Linger,
        cx: &mut Cx<Depot<B>, KioskApi>,
    ) -> impl Future<Output = Result<(), NoReply>> {
        cx.silo().ran(*cx.id().key(), Ran::Stow(item));
        ready(Ok(()))
    }
}

impl<B: Binding> Query<Occupy, Cx<Depot<B>, KioskApi>> for Kiosk {
    async fn query(&self, Occupy: Occupy, cx: &mut Cx<Depot<B>, KioskApi>) -> Result<(), NoReply> {
        cx.silo().occupied().await;
        Ok(())
    }
}

/// A grain that never leaves its silo.
#[derive(Debug, teatro::Dispatch)]
pub struct Safe;

impl Grain for Safe {
    type Interface = SafeApi;
    type Error = NoReply;
}

impl Pinned for Safe {}

impl<C> Handle<Stow, C> for Safe {
    fn handle(
        &mut self,
        Stow(item): Stow,
        _: &mut C,
    ) -> impl Future<Output = Result<u32, NoReply>> {
        ready(Ok(item))
    }
}

type Sender<B, T> = <<B as Binding>::Channels as Channels>::Sender<T>;
type Receiver<B, T> = <<B as Binding>::Channels as Channels>::Receiver<T>;

/// Lets an [occupied](Occupy) grain go.
type Relief<B> = Sender<B, ()>;

/// A question a silo asked the directory: which silo asked, and where which
/// grain lives.
type Question = (KitPeer, Fingerprint, Vec<u8>);

/// A silo that asks where a grain lives, and where it waits for the answer.
type Seeking<B> = (KitPeer, Sender<B, Located<KitPeer>>);

/// A silo's view of the directory, which tells the test where the silo asks
/// that a grain lives, and names a silo of the test's choice for the grains
/// of one key that nobody pins, or has the test answer for that key while it
/// listens. That of the first silo stops at a question about one key.
#[derive(teatro::Dispatch)]
#[dispatch(writes, reads(Renew, Advertise<Vec<u8>>))]
pub struct Signpost<B: Binding> {
    me: KitPeer,
    directory: KitDirectory,
    asked: Sender<B, Question>,
    astray: Option<KitPeer>,
    seeks: Option<Sender<B, Seeking<B>>>,
}

impl<B: Binding> fmt::Debug for Signpost<B> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Signpost")
            .field("me", &self.me)
            .field("astray", &self.astray)
            .finish_non_exhaustive()
    }
}

impl<B: Binding> Grain for Signpost<B> {
    type Interface = DirectoryApi<Vec<u8>, KitPeer>;
    type Error = NoReply;
}

impl<B: Binding> Pinned for Signpost<B> {}

impl<B, C> Handle<Locate<Vec<u8>, KitPeer>, C> for Signpost<B>
where
    B: Binding,
    KitDirectory: Handle<Locate<Vec<u8>, KitPeer>, C>,
{
    async fn handle(
        &mut self,
        locate: Locate<Vec<u8>, KitPeer>,
        cx: &mut C,
    ) -> Result<Located<KitPeer>, NoReply> {
        let question = (self.me, locate.interface, locate.key.clone());
        let _test_gone = B::Channels::try_send(&self.asked, question);
        if self.me == ONE && locate.key == counter_key(UNHEARD) {
            return pending().await;
        }
        if let Some(seeks) = &self.seeks
            && locate.key == counter_key(ASTRAY)
        {
            let (answer, mut answered) = B::Channels::channel(Capacity::ONE);
            let _test_gone = B::Channels::try_send(seeks, (self.me, answer));
            if let Some(located) = B::Channels::recv(&mut answered).await {
                return Ok(located);
            }
        }
        if let Some(astray) = self.astray
            && locate.key == counter_key(ASTRAY)
        {
            return Ok(Located::At(astray));
        }
        Handle::handle(&mut self.directory, locate, cx).await
    }
}

duplicate! {
    [
        message                      answer;
        [Leave]                      [()];
        [Claim<Vec<u8>, KitPeer>]    [Result<(), Claimed<KitPeer>>];
        [Release<Vec<u8>>]           [()];
    ]
    impl<B, C> Handle<message, C> for Signpost<B>
    where
        B: Binding,
        KitDirectory: Handle<message, C>,
    {
        fn handle(
            &mut self,
            msg: message,
            cx: &mut C,
        ) -> impl Future<Output = Result<answer, NoReply>> {
            Handle::handle(&mut self.directory, msg, cx)
        }
    }
}

duplicate! {
    [
        message                 answer;
        [Renew]                 [Result<Term, Superseded>];
        [Advertise<Vec<u8>>]    [()];
    ]
    impl<B, C> Query<message, C> for Signpost<B>
    where
        B: Binding,
        KitDirectory: Query<message, C>,
    {
        fn query(
            &self,
            msg: message,
            cx: &mut C,
        ) -> impl Future<Output = Result<answer, NoReply>> {
            Query::query(&self.directory, msg, cx)
        }
    }
}

type Listening<S, J> = Stored<Subscribers<Ticks, J, Arrived>, S>;

/// A silo that pins some shelves and pools some bins, or only reaches them.
pub struct Depot<B: Binding> {
    me: KitPeer,
    binding: B,
    config: SiloConfig,
    spawner: Host<SpawnApi<LocalTask>, Self>,
    clock: Host<ClockApi<Local>, Self>,
    shelves: Host<ShelfApi, Self>,
    bins: Host<BinApi, Self>,
    safes: Host<SafeApi, Self>,
    kiosks: Host<KioskApi, Self>,
    stalls: Host<StallApi, Self>,
    stall_store: Host<StoreApi<Stall>, Self>,
    shelf_reminders: ReminderHosts<ShelfApi, Self>,
    bin_reminders: ReminderHosts<BinApi, Self>,
    ticks: TopicHosts<Ticks, Self>,
    shelf_listeners: Listening<Self, ShelfApi>,
    bin_listeners: Listening<Self, BinApi>,
    claims: Host<KitClaimsApi, Self>,
    network: Option<Network<Self>>,
    ran: Sender<B, Turn>,
    lost: Sender<B, Loss>,
    busy: Sender<B, Relief<B>>,
}

impl<B: Binding> fmt::Debug for Depot<B> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Depot")
            .field("me", &self.me)
            .finish_non_exhaustive()
    }
}

impl<B: Binding> Depot<B> {
    fn ran(&self, key: u32, ran: Ran) {
        let _test_gone = B::Channels::try_send(&self.ran, (self.me, key, ran));
    }

    /// Wait until the test lets the grain go.
    async fn occupied(&self) {
        let (release, mut released) = B::Channels::channel(Capacity::ONE);
        let _test_gone = B::Channels::try_send(&self.busy, release);
        let _released_or_gone: Option<()> = B::Channels::recv(&mut released).await;
    }
}

impl<B: Binding> Silo for Depot<B> {
    type Binding = B;
    type Flavor = Local;
    type Cluster = KitCluster;

    fn binding(&self) -> &B {
        &self.binding
    }

    fn config(&self) -> &SiloConfig {
        &self.config
    }

    fn network(&self) -> Option<&Network<Self>> {
        self.network.as_ref()
    }

    fn undelivered(silo: &SiloHandle<Self>, lost: &Undeliverable<KitPeer>) {
        let _test_gone = B::Channels::try_send(&silo.lost, lost.loss);
    }
}

teatro_silo::routes!(impl<B: Binding> Depot<B> {
    SpawnApi<LocalTask> => spawner,
    ClockApi<Local> => clock,
    ShelfApi => shelves,
    BinApi => bins,
    SafeApi => safes,
    KioskApi => kiosks,
    StallApi => stalls,
    StoreApi<Stall> => stall_store,
    SetReminderApi<ShelfApi, _> => shelf_reminders,
    SetReminderApi<BinApi, _> => bin_reminders,
    topic Ticks => ticks,
    stored SubscribersApi<Ticks, ShelfApi, Arrived> = Subscribers<Ticks, ShelfApi, Arrived>
        => shelf_listeners,
    stored SubscribersApi<Ticks, BinApi, Arrived> = Subscribers<Ticks, BinApi, Arrived>
        => bin_listeners,
    KitClaimsApi => claims,
});

/// The silos of a [`Yard`]. [`ONE`] pins and pools key 1, [`TWO`] key 2, and
/// [`NONE`] no key.
const ONE: KitPeer = 1;
const TWO: KitPeer = 2;
const NONE: KitPeer = 3;
/// The silo a scenario starts later.
const LATER: KitPeer = 4;

/// The key that [`ONE`] pins and pools, and the one that [`TWO`] does.
const HERE: u32 = 1;
const THERE: u32 = 2;
/// A key that [`LATER`] pins and pools, when it runs.
const MOVED: u32 = 5;
/// A key nobody pins, for which the silos of an [astray](Yard::astray) yard
/// name each other.
const ASTRAY: u32 = 8;
/// A key for which the directory never answers [`ONE`], nor anything after.
const UNHEARD: u32 = 6;
/// A key nobody pins.
const NOBODYS: u32 = 9;

/// How long a message or its reply may take: no scenario waits for it to
/// pass, on a busy machine either.
const PATIENCE: Duration = Duration::from_secs(10);

/// How long a sender told that a grain's silo drains waits before it asks
/// again.
const RETRY: Duration = Duration::from_millis(20);

/// How the keys of a silo are hosted.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Hosting {
    Pinned,
    Pooled,
    /// As stateless grains, of which a silo that hosts any hosts every key.
    Hired,
}

const BOTH: [Hosting; 2] = [Hosting::Pinned, Hosting::Pooled];

/// Evaluate `$do` with `$api` naming the interface of the grains hosted as
/// `$hosting` says.
macro_rules! on {
    ($hosting:expr, $api:ident => $do:expr) => {
        match $hosting {
            Hosting::Pinned => {
                type $api = ShelfApi;
                $do
            }
            Hosting::Pooled => {
                type $api = BinApi;
                $do
            }
            Hosting::Hired => {
                type $api = KioskApi;
                $do
            }
        }
    };
}

pub mod changing;
pub mod leaving;
pub mod overtaken;
pub mod passed_back;
pub mod pools;
pub mod sent_on;

use changing::Stall;
use changing::StallApi;

/// What the silos of a [`Yard`] do with stateless grains.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Kiosks {
    /// Neither host nor reach them.
    Nowhere,
    /// Reach those of other silos.
    Elsewhere,
    Here,
    /// Host them as virtual ones, as after an update.
    Virtual,
}

/// The spawner of a silo of a [`Yard`].
enum Spawning<B: Binding> {
    Free,
    /// Its mailbox has room for one task, and the gate holds those it takes.
    Held(SpawnGate<B>),
    /// The silo has none.
    Nowhere,
    /// Its mailbox and lane are closed, so it takes no task.
    Gone,
}

/// A silo of a [`Yard`].
struct Site<B: Binding> {
    client: Client<Depot<B>>,
    running: Running<Depot<B>>,
}

/// A cluster of depots, and what the test hears of them.
struct Yard<B: Binding> {
    binding: B,
    seed: Seed,
    wires: Vec<(KitPeer, KitFrames<B>)>,
    frames: Vec<(KitPeer, KitInbox<B>)>,
    first: Option<SiloHandle<Depot<B>>>,
    /// What the next silos do with stateless grains.
    kiosks: Kiosks,
    /// Whether the next silos claim the virtual ones they send to.
    prefers_own: bool,
    /// What the next silo runs its tasks with.
    spawning: Spawning<B>,
    /// How often the next silos let a frame be sent on.
    forwards: u8,
    /// How long the next silos keep where a shelf or a bin lives.
    located_for: Option<Duration>,
    /// How many messages each key of the next silos' pools queues.
    mailbox: Capacity,
    /// How long the next silos wait for a message or its reply.
    patience: Duration,
    /// What the next silo to join reaches the named silos by, in place of
    /// their wires.
    taps: Vec<(KitPeer, KitFrames<B>)>,
    /// Where the test decides on each frame that the next silo to join sends,
    /// before its link takes it.
    hold: Option<KitHold<B>>,
    /// Who answers the next silos where [`ASTRAY`] lives, in place of the
    /// directory.
    seeks: Option<Sender<B, Seeking<B>>>,
    tells: (Sender<B, Turn>, Sender<B, Question>, Sender<B, Loss>),
    /// Where a grain that is [occupied](Occupy) hands what lets it go.
    busy: (Sender<B, Relief<B>>, Receiver<B, Relief<B>>),
    turns: Receiver<B, Turn>,
    asked: Receiver<B, Question>,
    losses: Receiver<B, Loss>,
}

impl<B: Binding + SpawnLocal + Clone> Yard<B> {
    fn new<H: Harness<Binding = B>>(binding: B) -> Self {
        Self::seeded(binding, H::seed())
    }

    fn seeded(binding: B, seed: Seed) -> Self {
        let (wires, frames) = [ONE, TWO, NONE, LATER]
            .into_iter()
            .map(|peer| {
                let (wire, frames) = B::Channels::channel(Capacity::Unbounded);
                ((peer, wire), (peer, frames))
            })
            .unzip();
        let (ran, turns) = B::Channels::channel(Capacity::Unbounded);
        let (asks, asked) = B::Channels::channel(Capacity::Unbounded);
        let (lost, losses) = B::Channels::channel(Capacity::Unbounded);
        Self {
            binding,
            seed,
            wires,
            frames,
            first: None,
            kiosks: Kiosks::Nowhere,
            prefers_own: true,
            spawning: Spawning::Free,
            forwards: 2,
            located_for: HostConfig::default().location_ttl,
            mailbox: Capacity::Unbounded,
            patience: PATIENCE,
            taps: Vec::new(),
            hold: None,
            seeks: None,
            tells: (ran, asks, lost),
            busy: B::Channels::channel(Capacity::Unbounded),
            turns,
            asked,
            losses,
        }
    }

    /// The silos [`ONE`], [`TWO`] and [`NONE`], once the directory knows who
    /// hosts what.
    async fn open<H: Harness<Binding = B>>(binding: B) -> (Self, [Site<B>; 3]) {
        let mut yard = Self::new::<H>(binding);
        let sites = [
            yard.start(ONE, &[HERE], None).await,
            yard.start(TWO, &[THERE], None).await,
            yard.start(NONE, &[], None).await,
        ];
        yard.finds(&sites[2], HERE, Located::At(ONE)).await;
        yard.finds(&sites[2], THERE, Located::At(TWO)).await;
        yard.forget_questions();
        (yard, sites)
    }

    /// The silos [`ONE`] and [`TWO`], which pin `keys`, let a frame be sent on
    /// `forwards` times, and whose directories each name the other for
    /// [`ASTRAY`].
    async fn astray<H: Harness<Binding = B>>(
        binding: B,
        [ones, twos]: [&'static [u32]; 2],
        forwards: u8,
    ) -> (Self, [Site<B>; 2]) {
        let mut yard = Self::new::<H>(binding);
        yard.forwards = forwards;
        let sites = [
            yard.start(ONE, ones, Some(TWO)).await,
            yard.start(TWO, twos, Some(ONE)).await,
        ];
        (yard, sites)
    }

    /// Start the silo `me`, pinning and pooling `keys`, or reaching both
    /// kinds of grain on other silos without any, and wait until the executor
    /// took all it runs, so that the next silo finds room for its own.
    async fn start(
        &mut self,
        me: KitPeer,
        keys: &'static [u32],
        astray: Option<KitPeer>,
    ) -> Site<B> {
        let running = started(self.join(me, keys, astray));
        let silo = running.handle();
        self.first.get_or_insert_with(|| silo.clone());
        let at = self.frames.iter().position(|(peer, _)| *peer == me);
        let Some((_, frames)) = at.map(|at| self.frames.remove(at)) else {
            unreachable!("no silo starts twice");
        };
        read(&silo, frames);
        let (last, mut taken) = B::Channels::channel(Capacity::ONE);
        let telling: LocalTask = Box::pin(async move {
            let _test_gone = B::Channels::try_send(&last, ());
        });
        let _executor_gone = silo.binding().offer_local(telling).await;
        heard(&self.binding, &mut taken).await;
        Site {
            client: running.client(),
            running,
        }
    }

    /// [Build](Self::build) the silo `me` as a member of the cluster.
    fn join(
        &mut self,
        me: KitPeer,
        keys: &'static [u32],
        astray: Option<KitPeer>,
    ) -> Result<Running<Depot<B>>, NotStarted> {
        let mut boot = Boot::new();
        let config = ClusterConfig::builder()
            .fenced_retry(RETRY)
            .max_forwards(self.forwards)
            .build();
        let claims = self
            .first
            .as_ref()
            .and_then(|first| first.claims.share())
            .unwrap_or_else(|| {
                let claims = KitClaims::new(config.renew_every);
                local::pin_all(&mut boot, HostConfig::default(), claims)
            });
        let mut wires = self.wires.clone();
        for (peer, tap) in mem::take(&mut self.taps) {
            for wire in wires.iter_mut().filter(|(at, _)| *at == peer) {
                wire.1 = tap.clone();
            }
        }
        let link = KitLink::<B>::new(me, wires);
        let link = match self.hold.take() {
            Some(hold) => link.severing(hold, true),
            None => link,
        };
        let signpost = Signpost::<B> {
            me,
            directory: KitDirectory::new(me),
            asked: self.tells.1.clone(),
            astray,
            seeks: self.seeks.clone(),
        };
        let joining = Joining {
            me,
            codec: KitCodec::default(),
            seed: self.seed.child(u64::from(me)),
            config,
            links: local::pin_all(&mut boot, HostConfig::default(), link),
            directory: local::pin_all(&mut boot, HostConfig::default(), signpost),
        };
        let network = local::network(&mut boot, joining);
        self.build(boot, me, keys, claims, Some(network))
    }

    /// Start the silo `me`, which reaches others through `network`.
    fn build(
        &mut self,
        mut boot: Boot<Depot<B>>,
        me: KitPeer,
        keys: &'static [u32],
        claims: Host<KitClaimsApi, Depot<B>>,
        network: Option<Network<Depot<B>>>,
    ) -> Result<Running<Depot<B>>, NotStarted> {
        let config = HostConfig::default;
        let found = HostConfig {
            location_ttl: self.located_for,
            ..config()
        };
        let pool = PoolConfig {
            location_ttl: self.located_for,
            mailbox: self.mailbox,
            ..PoolConfig::builder().members(MEMBERS).build()
        };
        let (shelves, bins) = if keys.is_empty() {
            (
                local::host_remote(&mut boot, found),
                local::host_remote(&mut boot, found),
            )
        } else {
            (
                local::pin(&mut boot, found, keys.iter().map(|key| (*key, Shelf))),
                local::pool::<Bin, _>(&mut boot, pool, keys.iter().copied()),
            )
        };
        let (ticks, shelf_listeners, bin_listeners) =
            local::topic(&mut boot, TopicConfig::default(), MemoryStores)
                .subscriber::<ShelfApi, Arrived>(StoredConfig::default())
                .subscriber::<BinApi, Arrived>(StoredConfig::default())
                .finish();
        let virtual_kiosks = self.kiosks == Kiosks::Virtual;
        let silo = Depot {
            me,
            binding: self.binding.clone(),
            config: SiloConfig::builder()
                .response_timeout(self.patience)
                .build(),
            spawner: match mem::replace(&mut self.spawning, Spawning::Free) {
                Spawning::Free => local::spawner(&mut boot, config()),
                Spawning::Held(gate) => {
                    let tight = HostConfig::builder().mailbox(Capacity::ONE).build();
                    local::pin_all(&mut boot, tight, HeldSpawner::new(Some(gate)))
                }
                Spawning::Nowhere => Host::nothing(),
                // Its loop is never started, as the boot it was hosted on
                // is dropped.
                Spawning::Gone => local::spawner(&mut Boot::new(), config()),
            },
            clock: local::clock(&mut boot, ClockConfig::default()),
            shelves,
            bins,
            safes: local::pin(&mut boot, config(), keys.iter().map(|key| (*key, Safe))),
            kiosks: match self.kiosks {
                Kiosks::Nowhere | Kiosks::Virtual => Host::nothing(),
                Kiosks::Elsewhere => local::host_remote(&mut boot, found),
                Kiosks::Here => local::host_stateless::<Kiosk, _>(&mut boot, config()),
            },
            stalls: if virtual_kiosks {
                let placed = HostConfig {
                    prefer_own_silo: self.prefers_own,
                    ..config()
                };
                local::host_virtual::<Stall, _>(&mut boot, placed)
            } else {
                Host::nothing()
            },
            stall_store: if virtual_kiosks {
                local::pin_all(&mut boot, config(), MemoryStore::default())
            } else {
                Host::nothing()
            },
            shelf_reminders: local::host_reminders(
                &mut boot,
                RemindersConfig::default(),
                MemoryStores,
            ),
            bin_reminders: local::host_reminders(
                &mut boot,
                RemindersConfig::default(),
                MemoryStores,
            ),
            ticks,
            shelf_listeners,
            bin_listeners,
            claims,
            network,
            ran: self.tells.0.clone(),
            lost: self.tells.2.clone(),
            busy: self.busy.0.clone(),
        };
        boot.start(silo)
    }

    /// Wait until the directory answers `located` for the shelf and the bin
    /// `key`.
    async fn finds(&self, site: &Site<B>, key: u32, located: Located<KitPeer>) {
        for interface in [
            Fingerprint::interface::<ShelfApi>(),
            Fingerprint::interface::<BinApi>(),
        ] {
            loop {
                let locate = Locate::new(interface, 1, counter_key(key));
                if says(&claims(site, ONE, locate).await, &located) {
                    break;
                }
                self.binding.sleep(Duration::from_millis(1)).await;
            }
        }
    }

    /// The next turn of a grain.
    async fn turn(&mut self) -> Turn {
        heard(&self.binding, &mut self.turns).await
    }

    /// Why the next message given up was lost.
    async fn loss(&mut self) -> Loss {
        heard(&self.binding, &mut self.losses).await
    }

    /// Whether no grain ran a turn, and no message was given up, that the
    /// test did not hear of yet.
    fn is_quiet(&mut self) -> bool {
        B::Channels::try_recv(&mut self.turns).is_none()
            && B::Channels::try_recv(&mut self.losses).is_none()
    }

    /// Whether it [is quiet](Self::is_quiet), no grain keeping busy either,
    /// once a message sent again would have arrived.
    async fn stays_quiet(&mut self) -> bool {
        self.binding.sleep(RETRY * 5).await;
        self.is_quiet() && B::Channels::try_recv(&mut self.busy.1).is_none()
    }

    fn forget_questions(&mut self) {
        while B::Channels::try_recv(&mut self.asked).is_some() {}
    }

    /// What the silos asked the directory since they last were
    /// [forgotten](Self::forget_questions).
    fn questions(&mut self) -> Vec<Question> {
        core::iter::from_fn(|| B::Channels::try_recv(&mut self.asked)).collect()
    }

    /// Wait until each of `silos` asked the directory `times` times where
    /// `key` lives.
    async fn questioned(&mut self, silos: [KitPeer; 2], key: u32, times: usize) {
        let mut asked = [0; 2];
        while asked.iter().any(|asked| *asked < times) {
            let (by, _, at) = heard(&self.binding, &mut self.asked).await;
            for (silo, asked) in silos.iter().zip(&mut asked) {
                if by == *silo && at == counter_key(key) {
                    *asked += 1;
                }
            }
        }
    }
}

/// What comes next on `receiver`, whose sender the test holds.
async fn heard<B: Binding, T: 'static>(binding: &B, receiver: &mut Receiver<B, T>) -> T {
    let next = ended_within(binding, PATIENCE * 2, B::Channels::recv(receiver)).await;
    assert!(matches!(next, Some(Some(_))), "the scenario waited in vain");
    let Some(next) = next.flatten() else {
        unreachable!("asserted above");
    };
    next
}

/// What `work` gives within `most`, while `locate` answers each silo that asks
/// where a grain lives.
async fn answering<B: Binding, F: Future>(
    binding: &B,
    most: Duration,
    seeking: &mut Receiver<B, Seeking<B>>,
    mut locate: impl FnMut(KitPeer) -> Located<KitPeer>,
    work: F,
) -> Option<F::Output> {
    let answers = async {
        while let Some((by, answer)) = B::Channels::recv(seeking).await {
            let _asker_gone = B::Channels::try_send(&answer, locate(by));
        }
    };
    match select(pin!(ended_within(binding, most, work)), pin!(answers)).await {
        Either::Left((ended, _)) => ended,
        Either::Right(_) => None,
    }
}

/// Hand every frame arriving on `frames` to `silo`, each in a task of its
/// own that tells its sender whether the silo took it.
fn read<B: Binding + SpawnLocal>(silo: &SiloHandle<Depot<B>>, mut frames: KitInbox<B>) {
    let reader = silo.clone();
    let reading: LocalTask = Box::pin(async move {
        while let Some((Receive { from, frame }, receipt)) = B::Channels::recv(&mut frames).await {
            let client = Client::new(&reader);
            let taking: LocalTask = Box::pin(async move {
                let taken = client.receive_local(from, frame).await;
                let _sender_gone = B::Channels::try_send(&receipt, taken.map(|()| None));
            });
            let _executor_gone = reader.binding().offer_local(taking).await;
        }
    });
    assert!(
        silo.binding().spawn_local(reading).is_ok(),
        "the binding refused a link reader"
    );
}

/// Whether `answer` says that a grain is `located` so; a set of one silo says
/// that it is at that one.
fn says(answer: &Located<KitPeer>, located: &Located<KitPeer>) -> bool {
    answer == located
        || matches!(
            (answer, located),
            (Located::Among(silos), Located::At(silo)) if *silos == [*silo]
        )
}

/// Ask the directory `msg`, as the silo `peer`.
async fn claims<B, M>(site: &Site<B>, peer: KitPeer, msg: M) -> M::Reply
where
    B: Binding,
    M: Message<Reply: Send + fmt::Debug>,
    KitClaimsApi: Receives<M>,
{
    let directory = GrainId::<KitClaimsApi>::new(peer);
    let Ok(asked) = site.client.request_local(&directory, msg).await else {
        unreachable!("the directory's mailbox is unbounded");
    };
    let answer = asked.reply().await;
    assert!(answer.is_ok(), "the directory did not answer");
    let Ok(answer) = answer else {
        unreachable!("asserted above");
    };
    answer
}

/// What a caller learns of a call.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Learnt {
    /// The message came back, as its error says.
    HandedBack(CallError),
    Told(Result<u32, CallError>),
}

impl<B: Binding + SpawnLocal> Site<B> {
    async fn call(&self, hosting: Hosting, key: u32, item: u32) -> Learnt {
        on!(hosting, Api => {
            match self.client.request_local(&GrainId::<Api>::new(key), Stow(item)).await {
                Ok(asked) => Learnt::Told(asked.reply().await),
                Err(undelivered) => Learnt::HandedBack(undelivered.error()),
            }
        })
    }

    async fn post(&self, hosting: Hosting, key: u32, item: u32) -> Result<(), CallError> {
        on!(hosting, Api => {
            let posted = self.client.post_local(&GrainId::<Api>::new(key), Stow(item)).await;
            posted.map_err(|undelivered| undelivered.error())
        })
    }

    /// Call the grain `to`, the outcome going to the grain `reply_to`.
    async fn call_into(&self, hosting: Hosting, to: u32, reply_to: u32, item: u32) -> bool {
        let mut client = self.client.clone();
        on!(hosting, Api => {
            let (to, reply_to) = (GrainId::<Api>::new(to), GrainId::<Api>::new(reply_to));
            CallInto::<Api, Stow, Api, Stowed>::call_into(
                &mut client, &to, Stow(item), &reply_to, 0,
            )
            .await
            .is_ok()
        })
    }

    /// Have a reminder of this silo send `item` to the pinned or pooled grain
    /// `key`.
    async fn arm(&self, hosting: Hosting, key: u32, item: u32) {
        duplicate! {
            [
                kind     Api;
                [Pinned] [ShelfApi];
                [Pooled] [BinApi];
            ]
            if hosting == Hosting::kind {
                let reminder = GrainId::<SetReminderApi<Api>>::new((GrainId::new(key), ReminderName::new("stow")));
                let start = Start::new(Schedule::once(Duration::from_millis(1)), Stow(item).into());
                self.asks(&reminder, start).await;
            }
        }
    }

    /// Have the pinned or pooled grain `key` hear `stream`.
    async fn listen(&self, hosting: Hosting, stream: u32, key: u32) {
        duplicate! {
            [
                kind     Api;
                [Pinned] [ShelfApi];
                [Pooled] [BinApi];
            ]
            if hosting == Hosting::kind {
                let listeners = GrainId::<SubscribersApi<Ticks, Api, Arrived>>::new(stream);
                let subscribe = Subscribe { subscriber: key, context: key };
                self.asks(&listeners, subscribe).await;
            }
        }
    }

    /// Have `grain` run `msg`.
    async fn asks<J, M>(&self, grain: &GrainId<J>, msg: M)
    where
        J: Receives<M>
            + GrainInterface<
                Key: core::hash::Hash,
                Placement: teatro_silo::Sends<Depot<B>, J, M> + teatro_silo::Awaits<Depot<B>, J, M>,
            >,
        M: Message<Reply = ()>,
        Depot<B>: teatro_silo::Route<J>,
    {
        let Ok(asked) = self.client.request_local(grain, msg).await else {
            unreachable!("every silo hosts the grain");
        };
        assert_eq!(asked.reply().await, Ok(()));
    }
}

/// Calls and one-way messages from a silo that pins or pools a key of an
/// interface reach the key only another silo does, as those of a silo that
/// pins none do.
pub async fn silos_pinning_a_grain_reach_those_pinned_elsewhere<H: Harness>(binding: H::Binding) {
    let (mut yard, [one, two, none]) = Yard::open::<H>(binding).await;
    for hosting in BOTH {
        for (site, key, at) in [(&one, THERE, TWO), (&two, HERE, ONE), (&none, THERE, TWO)] {
            let called = site.call(hosting, key, 7).await;
            assert_eq!(called, Learnt::Told(Ok(7)), "{hosting:?} {key}");
            assert_eq!(yard.turn().await, (at, key, Ran::Stow(7)));
            let posted = site.post(hosting, key, 8).await;
            assert_eq!(posted, Ok(()), "{hosting:?} {key}");
            assert_eq!(yard.turn().await, (at, key, Ran::Stow(8)));
        }
    }
    assert!(yard.is_quiet());
}

/// A call made with `call_into` reaches a grain that only another silo pins,
/// and an outcome does, from a silo that pins others.
pub async fn outcomes_reach_grains_pinned_elsewhere<H: Harness>(binding: H::Binding) {
    let (mut yard, [one, ..]) = Yard::open::<H>(binding).await;
    let at = |key| if key == HERE { ONE } else { TWO };
    for hosting in BOTH {
        for (to, reply_to) in [(THERE, HERE), (HERE, THERE), (THERE, THERE)] {
            let called = one.call_into(hosting, to, reply_to, 7).await;
            assert!(called, "{hosting:?}: the call to {to} was handed back");
            assert_eq!(yard.turn().await, (at(to), to, Ran::Stow(7)));
            let outcome = (at(reply_to), reply_to, Ran::Stowed(Ok(7)));
            assert_eq!(yard.turn().await, outcome, "{hosting:?}");
        }
    }
    assert!(yard.is_quiet());
}

/// A silo that joins a cluster without a spawner does not start, and nothing
/// of it does; one with a spawner starts.
pub async fn silos_in_a_cluster_need_a_spawner<H: Harness>(binding: H::Binding) {
    let (first, mut withheld) = <H::Binding as Binding>::Channels::channel(Capacity::ONE);
    let withholding = Withheld {
        inner: binding.clone(),
        first,
    };
    let mut yard = Yard::seeded(withholding, H::seed());
    yard.spawning = Spawning::Nowhere;
    let running = yard.join(ONE, &[HERE], None);
    assert_eq!(running.err(), Some(NotStarted::NoSpawner));
    let task = <H::Binding as Binding>::Channels::try_recv(&mut withheld);
    assert!(task.is_none(), "a grain started");

    let mut yard = Yard::new::<H>(binding);
    let site = yard.start(ONE, &[HERE], None).await;
    for hosting in BOTH {
        assert_eq!(site.call(hosting, HERE, 7).await, Learnt::Told(Ok(7)));
    }
}

/// The outcome of a call that a grain of a silo whose spawner is gone answered
/// reaches a grain of another silo, of an interface the first hosts none of.
pub async fn outcomes_leave_a_silo_whose_spawner_is_gone<H: Harness>(binding: H::Binding) {
    let mut yard = Yard::new::<H>(binding);
    yard.spawning = Spawning::Gone;
    let one = yard.start(ONE, &[HERE], None).await;
    yard.kiosks = Kiosks::Here;
    let two = yard.start(TWO, &[THERE], None).await;
    let interface = Fingerprint::interface::<KioskApi>();
    let locate = || Locate::new(interface, 1, counter_key(THERE));
    while !says(&claims(&two, ONE, locate()).await, &Located::At(TWO)) {
        yard.binding.sleep(Duration::from_millis(1)).await;
    }
    let mut client = one.client.clone();
    let (shelf, kiosk) = (GrainId::new(HERE), GrainId::new(THERE));
    let called = CallInto::<ShelfApi, Stow, KioskApi, Stowed>::call_into(
        &mut client,
        &shelf,
        Stow(7),
        &kiosk,
        0,
    );
    assert!(called.await.is_ok(), "the call was handed back");
    assert_eq!(yard.turn().await, (ONE, HERE, Ran::Stow(7)));
    assert_eq!(yard.turn().await, (TWO, THERE, Ran::Stowed(Ok(7))));
    assert!(yard.is_quiet());
}

/// A reminder kept on a silo that pins others fires at a grain that only
/// another silo pins.
pub async fn reminders_reach_grains_pinned_elsewhere<H: Harness>(binding: H::Binding) {
    let (mut yard, [one, ..]) = Yard::open::<H>(binding).await;
    for hosting in BOTH {
        one.arm(hosting, THERE, 7).await;
        assert_eq!(yard.turn().await, (TWO, THERE, Ran::Stow(7)), "{hosting:?}");
    }
    assert!(yard.is_quiet());
}

/// An item published on a silo that pins others is delivered to a subscriber
/// that only another silo pins.
pub async fn items_reach_grains_pinned_elsewhere<H: Harness>(binding: H::Binding) {
    let (mut yard, [one, ..]) = Yard::open::<H>(binding).await;
    for (stream, hosting) in (1..).zip(BOTH) {
        one.listen(hosting, stream, THERE).await;
        let topic = GrainId::<TopicApi<Ticks>>::new(stream);
        one.asks(&topic, Publish(7)).await;
        let heard = (TWO, THERE, Ran::Arrived(THERE, 7));
        assert_eq!(yard.turn().await, heard, "{hosting:?}");
    }
    assert!(yard.is_quiet());
}

/// Messages for a key nobody pins come back from a silo that pins others as
/// they do from one that pins none: with the same error, after the same
/// questions to the directory.
pub async fn grains_nobody_pins_are_refused_alike<H: Harness>(binding: H::Binding) {
    let (mut yard, [one, _, none]) = Yard::open::<H>(binding).await;
    let refused = CallError::Refused(Refusal::Other);
    for hosting in BOTH {
        let mut asked = Vec::new();
        for site in [&one, &none] {
            let called = site.call(hosting, NOBODYS, 7).await;
            assert_eq!(called, Learnt::HandedBack(refused), "{hosting:?}");
            assert_eq!(site.post(hosting, NOBODYS, 8).await, Err(refused));
            let questions = yard.questions().into_iter();
            asked.push(
                questions
                    .map(|(_, interface, _)| interface)
                    .collect::<Vec<_>>(),
            );
        }
        assert_eq!(asked[0], asked[1], "{hosting:?}");
        assert!(!asked[0].is_empty(), "{hosting:?}: nobody was asked");
    }
    assert!(yard.is_quiet());
}

/// A silo that pins others asks the directory again where a grain lives once
/// the time its host configured for that passed, not the default one.
pub async fn silos_that_pin_grains_forget_where_others_live_as_configured<H: Harness>(
    binding: H::Binding,
) {
    let mut yard = Yard::new::<H>(binding);
    yard.located_for = Some(RETRY);
    let one = yard.start(ONE, &[HERE], None).await;
    let two = yard.start(TWO, &[THERE], None).await;
    yard.finds(&two, THERE, Located::At(TWO)).await;
    for hosting in BOTH {
        for item in [7, 8] {
            yard.forget_questions();
            assert_eq!(one.call(hosting, THERE, item).await, Learnt::Told(Ok(item)));
            let questions = yard.questions().into_iter();
            let asked = questions.filter(|(by, _, _)| *by == ONE).count();
            assert_ne!(asked, 0, "{hosting:?}: no question before item {item}");
            yard.binding.sleep(RETRY * 2).await;
        }
    }
}

/// A message to a grain that never leaves its silo, pinned under this key on
/// another one, comes back at once, and nobody is asked where it lives.
pub async fn capabilities_pinned_elsewhere_are_not_looked_for<H: Harness>(binding: H::Binding) {
    let (mut yard, [one, ..]) = Yard::open::<H>(binding).await;
    let safe = GrainId::<SafeApi>::new(THERE);
    let posted = one.client.post_local(&safe, Stow(7)).now_or_never();
    let refused = posted.map(|posted| posted.map_err(|undelivered| undelivered.error()));
    assert_eq!(refused, Some(Err(CallError::Refused(Refusal::Other))));
    assert_eq!(yard.questions(), []);
}

/// A silo without a network hands back messages for keys it does not pin at
/// once, and drains cleanly.
pub async fn lone_silos_refuse_grains_they_do_not_pin_at_once<H: Harness>(binding: H::Binding) {
    let mut yard = Yard::new::<H>(binding);
    let running = started(yard.build(Boot::new(), ONE, &[HERE], Host::nothing(), None));
    let site = Site {
        client: running.client(),
        running,
    };
    for hosting in BOTH {
        assert_eq!(site.call(hosting, HERE, 7).await, Learnt::Told(Ok(7)));
        let posted = site.post(hosting, THERE, 8).now_or_never();
        assert_eq!(
            posted,
            Some(Err(CallError::Refused(Refusal::Other))),
            "{hosting:?}"
        );
        let called = site.call(hosting, THERE, 9).now_or_never();
        let refused = Learnt::HandedBack(CallError::Refused(Refusal::Other));
        assert_eq!(called, Some(refused), "{hosting:?}");
    }
    let drained = site.running.drain(DrainConfig::default()).await;
    assert_eq!(drained, Drained::default());
}

/// Two silos whose directories each name the other for a grain nobody pins do
/// not send its messages round for ever. A one-way message is lost once it
/// comes back, whether the silos pin other such grains or none, and however
/// often a frame may be sent on. Where none may be, it never comes back, and is
/// known not to have run. A call is refused: as forwarded too often, or by a
/// silo that pins none, which sends no call on.
pub async fn silos_naming_each_other_for_a_grain_end_its_messages<H: Harness>(binding: H::Binding) {
    for (forwards, astray) in [(0, Loss::Forwarded), (1, Loss::Lost), (2, Loss::Lost)] {
        let pinning = ([&[HERE][..], &[THERE][..]], Loss::Forwarded);
        for (keys, refusal) in [pinning, ([&[][..], &[][..]], Loss::Unserved)] {
            let (mut yard, sites) = Yard::astray::<H>(binding.clone(), keys, forwards).await;
            for hosting in BOTH {
                let case = (forwards, keys, hosting);
                for site in &sites {
                    let called = site.call(hosting, ASTRAY, 7).await;
                    let refused = Learnt::Told(Err(CallError::Refused(Refusal::Other)));
                    assert_eq!(called, refused, "{case:?}");
                    assert_eq!(yard.loss().await, refusal, "{case:?}");
                    assert_eq!(site.post(hosting, ASTRAY, 8).await, Ok(()), "{case:?}");
                    assert_eq!(yard.loss().await, astray, "{case:?}");
                }
            }
            assert!(yard.is_quiet());
        }
    }
}

/// A silo that is sent a message for a grain it does not pin, by one that
/// the directory misled, refuses it while the directory names no other silo,
/// and sends it on once it does, although the first silo may still remember
/// the wrong one.
pub async fn grains_remembered_on_a_silo_that_pins_others_are_found<H: Harness>(
    binding: H::Binding,
) {
    let (mut yard, [one, _two, _none]) = Yard::open::<H>(binding).await;
    let number = ClaimNumber(1);
    for hosting in BOTH {
        let interface = on!(hosting, Api => Fingerprint::interface::<Api>());
        let claim = Claim::new(interface, counter_key(MOVED), number);
        assert_eq!(claims(&one, TWO, claim).await, Ok(()));
        let called = one.call(hosting, MOVED, 7).await;
        let refused = Learnt::Told(Err(CallError::Refused(Refusal::Other)));
        assert_eq!(called, refused, "{hosting:?}");
        let release = Release {
            interface,
            key: counter_key(MOVED),
            number,
        };
        claims(&one, TWO, release).await;
    }
    let _later = yard.start(LATER, &[MOVED], None).await;
    yard.finds(&one, MOVED, Located::At(LATER)).await;
    for hosting in BOTH {
        let called = one.call(hosting, MOVED, 7).await;
        assert_eq!(called, Learnt::Told(Ok(7)), "{hosting:?}");
        assert_eq!(yard.turn().await, (LATER, MOVED, Ran::Stow(7)));
    }
}

/// While the only silo that pins a grain drains, senders on a silo that pins
/// others wait for another to pin it, as those on a silo that pins none do.
pub async fn senders_wait_for_a_grain_whose_silo_drains<H: Harness>(binding: H::Binding) {
    for hosting in BOTH {
        let (mut yard, [one, two, none]) = Yard::open::<H>(binding.clone()).await;
        let occupied = on!(hosting, Api => {
            two.client.post_local(&GrainId::<Api>::new(THERE), Occupy).await
        });
        assert_eq!(occupied.map_err(|undelivered| undelivered.error()), Ok(()));
        let release = heard(&binding, &mut yard.busy.1).await;
        let senders = async {
            yard.finds(&none, THERE, Located::Draining).await;
            yard.forget_questions();
            let calls = join_all([&one, &none].map(|site| site.call(hosting, THERE, 7)));
            let moving = async {
                yard.questioned([ONE, NONE], THERE, 3).await;
                yard.start(LATER, &[THERE], None).await
            };
            let (told, later) = join(calls, moving).await;
            let _turn_gone = <H::Binding as Binding>::Channels::try_send(&release, ());
            (told, later)
        };
        let (drained, (told, _later)) =
            join(two.running.drain(DrainConfig::default()), senders).await;
        assert_eq!(told, [Learnt::Told(Ok(7)); 2], "{hosting:?}");
        assert_eq!(drained, Drained::default(), "{hosting:?}");
        for _ in 0..2 {
            assert_eq!(yard.turn().await, (LATER, THERE, Ran::Stow(7)));
        }
    }
}

/// A silo that pins some grains and reached others elsewhere drains cleanly.
pub async fn silos_that_reached_grains_pinned_elsewhere_drain_cleanly<H: Harness>(
    binding: H::Binding,
) {
    let (_yard, [one, two, _none]) = Yard::open::<H>(binding).await;
    for hosting in BOTH {
        assert_eq!(one.call(hosting, THERE, 7).await, Learnt::Told(Ok(7)));
        let refused = Learnt::HandedBack(CallError::Refused(Refusal::Other));
        assert_eq!(one.call(hosting, NOBODYS, 7).await, refused);
    }
    for site in [&one, &two] {
        let drained = site.running.drain(DrainConfig::default()).await;
        assert_eq!(drained, Drained::default());
    }
}
