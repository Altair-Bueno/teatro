//! Scenarios for the messages that a persistent channel keeps, which a grain
//! runs together as an attempt: once and in order, and settled by the save
//! that holds what they did.

pub mod channel;

use alloc::boxed::Box;
use alloc::vec::Vec;
use core::fmt;
use core::future::Future;
use core::future::ready;
use core::pin::pin;
use core::time::Duration;

use derive_where::derive_where;
use duplicate::duplicate;
use futures_util::future::Either;
use futures_util::future::join;
use futures_util::future::select;
use teatro::Activation;
use teatro::Anywhere;
use teatro::CallError;
use teatro::ChannelId;
use teatro::Grain;
use teatro::GrainId;
use teatro::Handle;
use teatro::Message;
use teatro::NoReply;
use teatro::Persist as _;
use teatro::Persistence;
use teatro::Pinned;
use teatro::Query;
use teatro::Refusal;
use teatro::Settled;
use teatro::Stateless;
use teatro::Virtual;
use teatro::Worker;
use teatro::runtime::Fingerprint;
use teatro::system::ATTEMPT;
use teatro::system::Attempt;
use teatro::system::Claim;
use teatro::system::ClaimNumber;
use teatro::system::Clear;
use teatro::system::Conflict;
use teatro::system::DEFAULT_FRAME_LIMIT;
use teatro::system::ETag;
use teatro::system::Entry;
use teatro::system::Frame;
use teatro::system::Header;
use teatro::system::Kind;
use teatro::system::Load;
use teatro::system::Progress;
use teatro::system::Receive;
use teatro::system::Release;
use teatro::system::Save;
use teatro::system::Saved;
use teatro::system::SpawnApi;
use teatro::system::StoreApi;
use teatro::system::Unrunnable;
use teatro_silo::Binding;
use teatro_silo::Boot;
use teatro_silo::Capacity;
use teatro_silo::Channels;
use teatro_silo::Client;
use teatro_silo::ClusterConfig;
use teatro_silo::Cx;
use teatro_silo::Declined;
use teatro_silo::DrainConfig;
use teatro_silo::Drained;
use teatro_silo::Host;
use teatro_silo::HostConfig;
use teatro_silo::Joining;
use teatro_silo::LocalTask;
use teatro_silo::Loss;
use teatro_silo::MemoryStores;
use teatro_silo::Network;
use teatro_silo::PoolConfig;
use teatro_silo::Running;
use teatro_silo::Silo;
use teatro_silo::SiloConfig;
use teatro_silo::SiloHandle;
use teatro_silo::SpawnLocal;
use teatro_silo::Stored;
use teatro_silo::StoredConfig;
use teatro_silo::Undeliverable;
use teatro_silo::local;

use super::Harness;
use super::Holder;
use super::KitClaims;
use super::KitClaimsApi;
use super::KitCluster;
use super::KitCodec;
use super::KitDecision;
use super::KitDirectory;
use super::KitFrame;
use super::KitFrames;
use super::KitInbox;
use super::KitLink;
use super::KitPeer;
use super::KitStore;
use super::KitWire;
use super::LEFT;
use super::MEMBERS;
use super::RESPONSE_TIMEOUT;
use super::RIGHT;
use super::SETTLE;
use super::THIRD;
use super::UNREADABLE;
use super::Version;
use super::executor::Shuttable;
use super::executor::Shutting;
use super::fenced_config;
use super::read_pair;
use super::started;
use super::write_pair;

/// What a turn does besides noting its number.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum How {
    /// Nothing: the grain is saved.
    Save,
    /// It defers its save.
    Defer,
    /// It skips its save.
    Skip,
    /// It has the grain cleared.
    Clear,
    /// It sets the grain back to its default before it notes the number.
    Reset,
    /// It fails.
    Fail,
    /// It waits until the test lets it go, and defers its save.
    Pause,
}

const HOWS: [How; 7] = [
    How::Save,
    How::Defer,
    How::Skip,
    How::Clear,
    How::Reset,
    How::Fail,
    How::Pause,
];

/// Suite message `kit.replay.enter`: note a number.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Message)]
#[message(name = "kit.replay.enter", reply = ())]
pub struct Enter(pub u32, pub How);

/// Suite message `kit.replay.glance`: a read that tells the test its number.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Message)]
#[message(name = "kit.replay.glance", reply = ())]
pub struct Glance(pub u32);

/// Suite message `kit.replay.fleeting`: note a number, unless that comes too
/// late.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Message)]
#[message(name = "kit.replay.fleeting", reply = (), ttl = FLEETING)]
pub struct Fleeting(pub u32);

/// How long a [`Fleeting`] is worth running.
const FLEETING: Duration = Duration::from_millis(500);

impl KitWire for Fleeting {
    fn write(&self, out: &mut [u8]) -> Option<usize> {
        self.0.write(out)
    }

    fn read(bytes: &[u8]) -> Option<Self> {
        u32::read(bytes).map(Self)
    }
}

impl KitWire for Enter {
    fn write(&self, out: &mut [u8]) -> Option<usize> {
        let how = HOWS.iter().position(|known| *known == self.1)?;
        write_pair(self.0, u32::try_from(how).ok()?, out)
    }

    fn read(bytes: &[u8]) -> Option<Self> {
        let (n, how) = read_pair(bytes)?;
        let how = HOWS.get(usize::try_from(how).ok()?)?;
        Some(Self(n, *how))
    }
}

impl KitWire for Glance {
    const RECENT: bool = true;

    fn write(&self, out: &mut [u8]) -> Option<usize> {
        self.0.write(out)
    }

    fn read(bytes: &[u8]) -> Option<Self> {
        u32::read(bytes).map(Self)
    }
}

impl KitWire for List {
    fn write(&self, _: &mut [u8]) -> Option<usize> {
        Some(0)
    }

    fn read(bytes: &[u8]) -> Option<Self> {
        bytes.is_empty().then_some(Self)
    }
}

impl KitWire for Vec<u32> {
    fn write(&self, out: &mut [u8]) -> Option<usize> {
        self.iter()
            .try_fold(0, |at, n| Some(at + n.write(out.get_mut(at..)?)?))
    }

    fn read(bytes: &[u8]) -> Option<Self> {
        bytes.chunks(4).map(u32::read).collect()
    }
}

/// Grains that keep what they settled.
#[teatro::interface(
    name = "kit.replay.ledger",
    version = 1,
    key = u32,
    placement = Anywhere,
    derive(Debug, Clone, Copy, PartialEq, Eq),
    mailbox(derive(Debug, Clone)),
)]
pub trait LedgerApi {
    #[accepts]
    fn enter(_: Enter);
    #[accepts]
    #[query]
    fn glance(_: Glance);
    #[accepts]
    fn fleeting(_: Fleeting);
    /// Suite message `kit.replay.list`: every number noted.
    #[query]
    fn list() -> Vec<u32>;
}

/// Virtual grains that keep nothing they settled.
#[teatro::interface(
    name = "kit.replay.slate",
    version = 1,
    key = u32,
    placement = Anywhere,
    mailbox(derive(Debug, Clone)),
)]
pub trait SlateApi {
    #[accepts]
    fn enter(_: Enter);
}

/// Pinned grains that keep nothing they settled.
#[teatro::interface(
    name = "kit.replay.desk",
    version = 1,
    key = u32,
    placement = Anywhere,
    mailbox(derive(Debug, Clone)),
)]
pub trait DeskApi {
    #[accepts]
    fn enter(_: Enter);
}

/// Pooled grains that keep nothing they settled.
#[teatro::interface(
    name = "kit.replay.bench",
    version = 1,
    key = u32,
    placement = Anywhere,
    mailbox(derive(Debug, Clone)),
)]
pub trait BenchApi {
    #[accepts]
    fn enter(_: Enter);
}

/// Stateless grains.
#[teatro::interface(name = "kit.replay.clerk", version = 1, key = u32, placement = Worker)]
pub trait ClerkApi {
    #[accepts]
    #[query]
    fn glance(_: Glance);
}

/// Every number its turns noted, and what it settled.
#[derive(Debug, Default, Clone, PartialEq, Eq, teatro::Dispatch)]
pub struct Ledger {
    numbers: Vec<u32>,
    settled: Settled,
}

impl Grain for Ledger {
    type Interface = LedgerApi;
    type Error = NoReply;
}

impl Virtual for Ledger {
    fn settled(&mut self) -> Option<&mut Settled> {
        Some(&mut self.settled)
    }
}

/// A silo whose ledgers tell the test of their turns.
pub trait Witness: Silo {
    /// Tell the test what happened to the grain `key`.
    fn tell(&self, key: u32, event: Event);

    /// Wait until the test lets the turn go.
    fn pause(&self) -> impl Future<Output = ()>;
}

impl<S: Witness> Handle<Enter, Cx<S, LedgerApi>> for Ledger {
    async fn handle(
        &mut self,
        Enter(n, how): Enter,
        cx: &mut Cx<S, LedgerApi>,
    ) -> Result<(), NoReply> {
        cx.silo().tell(*cx.id().key(), Event::Ran(n));
        if how == How::Reset {
            *self = Self::default();
        }
        self.numbers.push(n);
        match how {
            How::Save | How::Reset => {}
            How::Defer => cx.persist(Persistence::Defer),
            How::Skip => cx.persist(Persistence::Skip),
            How::Clear => cx.persist(Persistence::Clear),
            How::Fail => return Err(NoReply),
            How::Pause => {
                cx.silo().pause().await;
                cx.persist(Persistence::Defer);
            }
        }
        Ok(())
    }
}

impl<S: Witness> Handle<Fleeting, Cx<S, LedgerApi>> for Ledger {
    fn handle(
        &mut self,
        Fleeting(n): Fleeting,
        cx: &mut Cx<S, LedgerApi>,
    ) -> impl Future<Output = Result<(), NoReply>> {
        cx.silo().tell(*cx.id().key(), Event::Ran(n));
        self.numbers.push(n);
        ready(Ok(()))
    }
}

impl<S: Witness> Query<Glance, Cx<S, LedgerApi>> for Ledger {
    async fn query(&self, Glance(n): Glance, cx: &mut Cx<S, LedgerApi>) -> Result<(), NoReply> {
        cx.silo().tell(*cx.id().key(), Event::Ran(n));
        if n == LINGERING {
            cx.silo().pause().await;
        }
        Ok(())
    }
}

impl<C> Query<List, C> for Ledger {
    fn query(&self, List: List, _: &mut C) -> impl Future<Output = Result<Vec<u32>, NoReply>> {
        ready(Ok(self.numbers.clone()))
    }
}

duplicate! {
    [
        Keeper  Api;
        [Slate] [SlateApi];
        [Desk]  [DeskApi];
        [Bench] [BenchApi];
    ]
    /// A grain that only tells the test of its turns.
    #[derive(Debug, Default, Clone, teatro::Dispatch)]
    pub struct Keeper;

    impl Grain for Keeper {
        type Interface = Api;
        type Error = NoReply;
    }

    impl<S: Witness> Handle<Enter, Cx<S, Api>> for Keeper {
        fn handle(
            &mut self,
            Enter(n, _): Enter,
            cx: &mut Cx<S, Api>,
        ) -> impl Future<Output = Result<(), NoReply>> {
            cx.silo().tell(*cx.id().key(), Event::Ran(n));
            ready(Ok(()))
        }
    }
}

impl Virtual for Slate {}
impl Pinned for Desk {}
impl Pinned for Bench {}

/// A stateless grain that tells the test of its turns.
#[derive(Debug, Default, teatro::Dispatch)]
pub struct Clerk;

impl Grain for Clerk {
    type Interface = ClerkApi;
    type Error = NoReply;
}

impl Stateless for Clerk {}

impl<B: Binding> Query<Glance, Cx<Archive<B>, ClerkApi>> for Clerk {
    fn query(
        &self,
        Glance(n): Glance,
        cx: &mut Cx<Archive<B>, ClerkApi>,
    ) -> impl Future<Output = Result<(), NoReply>> {
        cx.silo().tell(*cx.id().key(), Event::Ran(n));
        ready(Ok(()))
    }
}

/// What the test hears of, in the order it happened.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Event {
    /// The turn of this number began.
    Ran(u32),
    /// The store handed the grain out, or that it has none.
    Loaded,
    /// The store took the grain with these numbers.
    Saved(Vec<u32>),
    /// The store deleted the grain.
    Cleared,
    /// The store refused a save.
    Refused,
    /// The store waits for the test before it answers a save.
    Waiting,
    /// The silo gave up a message, which a channel kept at this position.
    Lost(Loss, Option<u64>),
}

/// What the store does with the next save. Without an order, it takes it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Order {
    Take,
    Refuse,
    /// Wait for the next order, and follow that.
    Wait,
}

type Sender<B, T> = <<B as Binding>::Channels as Channels>::Sender<T>;
type Receiver<B, T> = <<B as Binding>::Channels as Channels>::Receiver<T>;

/// Lets a [paused](How::Pause) turn go.
type Relief<B> = Sender<B, ()>;

/// Tell the test `value` over `test`. A test that has gone hears nothing, but a
/// full channel fails it, as it would lose what it was to hear.
fn tell_test<B: Binding, T: 'static>(test: &Sender<B, T>, value: T) {
    if B::Channels::try_send(test, value).is_err() {
        assert_ne!(
            B::Channels::room(test),
            Some(0),
            "the channel to the test is full, so an event of the fixture is lost"
        );
    }
}

/// The ledgers' store, which every silo of a scenario shares: it tells the test
/// what it is asked, and refuses the saves the test tells it to.
#[derive(teatro::Dispatch)]
#[derive_where(Debug)]
#[derive_where(skip_inner)]
pub struct Vault<B: Binding> {
    store: KitStore<Ledger>,
    events: Sender<B, (u32, Event)>,
    orders: Receiver<B, Order>,
}

impl<B: Binding> Grain for Vault<B> {
    type Interface = StoreApi<Ledger>;
    type Error = ();
}

impl<B: Binding> Pinned for Vault<B> {}

impl<B: Binding> Vault<B> {
    fn tell(&self, key: u32, event: Event) {
        tell_test::<B, _>(&self.events, (key, event));
    }
}

impl<B, C> Handle<Load<Ledger>, C> for Vault<B>
where
    B: Binding,
    C: Activation<Interface = StoreApi<Ledger>>,
{
    async fn handle(
        &mut self,
        load: Load<Ledger>,
        cx: &mut C,
    ) -> Result<Option<(Ledger, ETag)>, ()> {
        self.tell(*cx.id().key().key(), Event::Loaded);
        self.store.handle(load, cx).await
    }
}

impl<B, C> Handle<Save<Ledger>, C> for Vault<B>
where
    B: Binding,
    C: Activation<Interface = StoreApi<Ledger>>,
{
    async fn handle(&mut self, save: Save<Ledger>, cx: &mut C) -> Result<Saved<Ledger>, ()> {
        let key = *cx.id().key().key();
        let mut order = B::Channels::try_recv(&mut self.orders);
        while order == Some(Order::Wait) {
            self.tell(key, Event::Waiting);
            order = B::Channels::recv(&mut self.orders).await;
        }
        if order == Some(Order::Refuse) {
            self.tell(key, Event::Refused);
            return Ok(Saved {
                grain: save.grain,
                outcome: Err(Conflict),
            });
        }
        let saved = self.store.handle(save, cx).await?;
        self.tell(
            key,
            match saved.outcome {
                Ok(_) => Event::Saved(saved.grain.numbers.clone()),
                Err(Conflict) => Event::Refused,
            },
        );
        Ok(saved)
    }
}

impl<B, C> Handle<Clear<Ledger>, C> for Vault<B>
where
    B: Binding,
    C: Activation<Interface = StoreApi<Ledger>>,
{
    async fn handle(
        &mut self,
        clear: Clear<Ledger>,
        cx: &mut C,
    ) -> Result<Result<(), Conflict>, ()> {
        let cleared = self.store.handle(clear, cx).await?;
        if cleared.is_ok() {
            self.tell(*cx.id().key().key(), Event::Cleared);
        }
        Ok(cleared)
    }
}

/// A silo that hosts ledgers and one grain of every kind that settles
/// nothing.
pub struct Archive<B: Binding> {
    binding: B,
    config: SiloConfig,
    spawner: Host<SpawnApi<LocalTask>, Self>,
    ledgers: Host<LedgerApi, Self>,
    vault: Host<StoreApi<Ledger>, Self>,
    slates: Stored<Slate, Self>,
    desks: Host<DeskApi, Self>,
    benches: Host<BenchApi, Self>,
    clerks: Host<ClerkApi, Self>,
    claims: Host<KitClaimsApi, Self>,
    network: Option<Network<Self>>,
    codec: KitCodec,
    events: Sender<B, (u32, Event)>,
    paused: Sender<B, Relief<B>>,
}

impl<B: Binding> fmt::Debug for Archive<B> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("Archive")
    }
}

impl<B: Binding> Witness for Archive<B> {
    fn tell(&self, key: u32, event: Event) {
        tell_test::<B, _>(&self.events, (key, event));
    }

    async fn pause(&self) {
        let (release, mut released) = B::Channels::channel(Capacity::ONE);
        tell_test::<B, _>(&self.paused, release);
        let _released_or_gone: Option<()> = B::Channels::recv(&mut released).await;
    }
}

impl<B: Binding> Silo for Archive<B> {
    type Binding = B;
    type Flavor = teatro_silo::binding::Local;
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

    fn codec(&self) -> Option<&KitCodec> {
        Some(&self.codec)
    }

    fn undelivered(silo: &SiloHandle<Self>, lost: &Undeliverable<KitPeer>) {
        silo.tell(KEY, Event::Lost(lost.loss, lost.position));
    }
}

teatro_silo::routes!(impl<B: Binding> Archive<B> {
    SpawnApi<LocalTask> => spawner,
    LedgerApi => ledgers,
    StoreApi<Ledger> => vault,
    stored SlateApi = Slate => slates,
    DeskApi => desks,
    BenchApi => benches,
    ClerkApi => clerks,
    KitClaimsApi => claims,
});

/// The grain of a scenario, and another whose saves tell when both have heard
/// of a fence.
const KEY: u32 = 1;
const OTHER: u32 = 2;

/// The number a read notes that waits until the test lets it go.
const LINGERING: u32 = 100;

/// The channel of a scenario, and another one.
const LOG: ChannelId = ChannelId::from_bytes([7; 16]);
const OTHER_LOG: ChannelId = ChannelId::from_bytes([8; 16]);

/// How long a reply may take: no scenario waits for it to pass, on a busy
/// machine either, but the one whose grain moves away.
const PATIENCE: Duration = Duration::from_secs(10);

/// A silo of a scenario besides [`LEFT`] and [`RIGHT`].
const FIFTH: KitPeer = 5;

/// How long a grain that is to retire waits for messages.
const IDLE: Duration = Duration::from_millis(10);

/// Long enough for every attempt that is not to run into its limit.
const UNLIMITED: Duration = Duration::MAX;

/// An entry at position `n` that has its grain note `n`.
fn enter(n: u32, how: How) -> Entry<Vec<u8>> {
    let mut payload = alloc::vec![0; 8];
    assert_eq!(Enter(n, how).write(&mut payload), Some(8));
    Entry {
        position: n.into(),
        message: Fingerprint::message::<Enter>(),
        payload,
        ttl: None,
    }
}

/// An entry at position `n` that only reads.
fn glance(n: u32) -> Entry<Vec<u8>> {
    Entry {
        position: n.into(),
        message: Fingerprint::message::<Glance>(),
        payload: n.to_le_bytes().to_vec(),
        ttl: None,
    }
}

/// The entry at position `n` whose message no interface here knows.
fn unknown(n: u32) -> Entry<Vec<u8>> {
    Entry {
        message: Fingerprint::message::<super::Add>(),
        ..enter(n, How::Save)
    }
}

/// The entry at position `n`, whose time to live ran out.
fn expired(n: u32) -> Entry<Vec<u8>> {
    Entry {
        ttl: Some(Duration::ZERO),
        ..enter(n, How::Save)
    }
}

/// The attempt to run `entries` of [`LOG`].
fn attempt(entries: impl IntoIterator<Item = Entry<Vec<u8>>>) -> Attempt<Vec<u8>> {
    Attempt {
        channel: LOG,
        limit: UNLIMITED,
        entries: entries.into_iter().collect(),
    }
}

/// What a grain answers that settled everything up to `position`.
fn settled(position: u32) -> Progress {
    Progress {
        settled: Some(position.into()),
        ..Progress::default()
    }
}

/// What a grain answers that settled everything up to `settled`, and ran the
/// entry `position` without a save that counts.
fn unsaved(settled: Option<u32>, position: u32) -> Progress {
    Progress {
        settled: settled.map(u64::from),
        unsaved: Some(position.into()),
        held: None,
    }
}

/// What a grain answers that settled everything up to `settled`, and can never
/// run the entry `position`.
fn held(settled: Option<u32>, position: u32, why: Unrunnable) -> Progress {
    Progress {
        settled: settled.map(u64::from),
        unsaved: None,
        held: Some(teatro::system::Held {
            position: position.into(),
            why,
        }),
    }
}

/// The call `id` that brings `payload` from another silo to the ledger that
/// `key` encodes.
fn asking(id: u64, key: &[u8], payload: Vec<u8>) -> KitFrame {
    Frame {
        header: Header {
            interface: Fingerprint::interface::<LedgerApi>(),
            version: 1,
            message: ATTEMPT,
            kind: Kind::Call(id),
            ttl: None,
            waits: None,
            leave: None,
            hops: 0,
            trace: None,
        },
        key: key.to_vec(),
        payload,
        continuation: None,
        peer: None,
        id: None,
    }
}

/// How the silos of a scenario host ledgers.
#[derive(Debug, Clone, Copy)]
struct Terms {
    idle: Option<Duration>,
    defer_turns: Capacity,
    /// How long a reply may take.
    patience: Duration,
    /// How many messages may wait for a ledger, or as many as by default.
    mailbox: Option<Capacity>,
    /// Whether each frame waits at its link until the test decides on it.
    gated: bool,
    /// Whether the first silo is of an older version, which cannot read
    /// [`Glance`].
    older: bool,
    /// Whether the silos have a network, and not only a codec.
    networked: bool,
}

impl Terms {
    /// Grains stay, and every turn that defers its save is saved at once.
    const PLAIN: Self = Self {
        idle: None,
        defer_turns: Capacity::Unbounded,
        patience: PATIENCE,
        mailbox: None,
        gated: false,
        older: false,
        networked: true,
    };

    /// Ordinary turns may defer their save for long.
    const DEFERRING: Self = Self {
        defer_turns: Capacity::from_const(100),
        ..Self::PLAIN
    };

    /// Grains retire soon.
    const RETIRING: Self = Self {
        idle: Some(IDLE),
        ..Self::PLAIN
    };

    /// These terms, for a silo with a network and for one without.
    fn single(self) -> [Self; 2] {
        [true, false].map(|networked| Self { networked, ..self })
    }

    /// The codec of a silo, which is the `first` or not.
    fn codec(self, first: bool) -> KitCodec {
        KitCodec(if self.older && first {
            Version::Older
        } else {
            Version::Current
        })
    }
}

/// A silo's way to another one.
type Wire<B> = (KitPeer, KitFrames<B>);

/// A silo of a [`Reading`].
struct Site<B: Binding> {
    silo: SiloHandle<Archive<B>>,
    client: Client<Archive<B>>,
    running: Running<Archive<B>>,
}

/// The silos of a scenario, and what the test hears of them.
struct Reading<B: Binding> {
    /// What the silos send to [`THIRD`], which the test plays.
    asker: KitInbox<B>,
    /// The frames that wait at a link.
    leaving: Receiver<B, KitDecision<B>>,
    binding: B,
    events: Receiver<B, (u32, Event)>,
    paused: Receiver<B, Relief<B>>,
    orders: Sender<B, Order>,
}

impl<B: Binding + SpawnLocal + Clone> Reading<B> {
    /// A silo that is a cluster of its own, or in none as `terms` say.
    fn alone<H: Harness<Binding = B>>(binding: B, terms: Terms) -> (Self, Site<B>) {
        let (reading, [site]) = Self::open::<H, 1>(binding, [LEFT], terms);
        (reading, site)
    }

    /// A cluster of the silos `peers`, which share the ledgers' store.
    fn open<H: Harness<Binding = B>, const N: usize>(
        binding: B,
        peers: [KitPeer; N],
        terms: Terms,
    ) -> (Self, [Site<B>; N]) {
        let (events, heard) = B::Channels::channel(Capacity::Unbounded);
        let (pausing, paused) = B::Channels::channel(Capacity::Unbounded);
        let (orders, ordered) = B::Channels::channel(Capacity::Unbounded);
        let (wires, frames): (Vec<Wire<B>>, Vec<KitInbox<B>>) = peers
            .into_iter()
            .map(|peer| {
                let (wire, frames) = B::Channels::channel(Capacity::Unbounded);
                ((peer, wire), frames)
            })
            .unzip();
        let mut frames = frames.into_iter();
        let (wire, asker) = B::Channels::channel(Capacity::Unbounded);
        let (gate, leaving) = B::Channels::channel(Capacity::Unbounded);
        let wires: Vec<_> = wires.into_iter().chain([(THIRD, wire)]).collect();
        let mut vault = Some(Vault::<B> {
            store: KitStore::default(),
            events: events.clone(),
            orders: ordered,
        });
        let mut first: Option<SiloHandle<Archive<B>>> = None;
        let sites = peers.map(|me| {
            let mut boot = Boot::new();
            let config = claiming();
            let shared = first
                .as_ref()
                .and_then(|first| Some((first.claims.share()?, first.vault.share()?)));
            let (claims, vault) = shared.unwrap_or_else(|| {
                let claims = KitClaims::new(config.renew_every);
                let Some(vault) = vault.take() else {
                    unreachable!("the first silo starts once");
                };
                (
                    local::pin_all(&mut boot, HostConfig::default(), claims),
                    local::pin_all(&mut boot, HostConfig::default(), vault),
                )
            });
            let mut link = KitLink::<B>::new(me, wires.clone());
            if terms.gated {
                link = link.severing(gate.clone(), true);
            }
            let codec = terms.codec(first.is_none());
            let network = terms.networked.then(|| {
                let joining = Joining {
                    me,
                    codec,
                    seed: H::seed().child(u64::from(me)),
                    config,
                    links: local::pin_all(&mut boot, HostConfig::default(), link),
                    directory: local::pin_all(
                        &mut boot,
                        HostConfig::default(),
                        KitDirectory::new(me),
                    ),
                };
                local::network(&mut boot, joining)
            });
            let ledgers = HostConfig::builder()
                .idle(terms.idle)
                .defer_turns(terms.defer_turns)
                .mailbox(terms.mailbox.unwrap_or(HostConfig::default().mailbox))
                .build();
            let pool = PoolConfig::builder().members(MEMBERS).build();
            let silo = Archive {
                binding: binding.clone(),
                config: SiloConfig::builder()
                    .response_timeout(terms.patience)
                    .build(),
                network,
                codec,
                spawner: local::spawner(&mut boot, HostConfig::default()),
                ledgers: local::host_virtual::<Ledger, _>(&mut boot, ledgers),
                vault,
                slates: local::host_stored(&mut boot, StoredConfig::default(), MemoryStores),
                desks: local::pin(&mut boot, HostConfig::default(), [(KEY, Desk)]),
                benches: local::pool::<Bench, _>(&mut boot, pool, [KEY]),
                clerks: local::host_stateless::<Clerk, _>(&mut boot, HostConfig::default()),
                claims,
                events: events.clone(),
                paused: pausing.clone(),
            };
            let running = started(boot.start(silo));
            first.get_or_insert_with(|| running.handle());
            if let Some(frames) = frames.next() {
                read::<B, _>(&running.handle(), frames, |_| false);
            }
            Site {
                client: running.client(),
                silo: running.handle(),
                running,
            }
        });
        let reading = Self {
            asker,
            leaving,
            binding,
            events: heard,
            paused,
            orders,
        };
        (reading, sites)
    }

    /// What happened to the grain `key` next.
    async fn next(&mut self, key: u32) -> Event {
        loop {
            let next = B::Channels::recv(&mut self.events);
            let next = in_time_for(&self.binding, "the next event", next).await;
            assert!(next.is_some(), "the silos are gone");
            if let Some((_, event)) = next.filter(|(at, _)| *at == key) {
                return event;
            }
        }
    }

    /// The next frame for [`THIRD`], which takes it.
    async fn told(&mut self) -> KitFrame {
        self.taking(async |_| Ok(())).await
    }

    /// The next frame for [`THIRD`], which does with it as `take` says.
    async fn taking(
        &mut self,
        take: impl AsyncFnOnce(&KitFrame) -> Result<(), Declined>,
    ) -> KitFrame {
        let told = B::Channels::recv(&mut self.asker);
        let Some((received, receipt)) = in_time_for(&self.binding, "the frame", told).await else {
            unreachable!("the silos live as long as the process");
        };
        let taken = take(&received.frame).await;
        let _sender_gone = B::Channels::try_send(&receipt, taken.map(|()| None));
        received.frame
    }

    /// Decide whether the next frame that a [gated](Terms::gated) link holds
    /// may leave.
    async fn gate(&mut self, leaves: bool) {
        let decide = self.leaving().await;
        let _link_gone = B::Channels::try_send(&decide, leaves);
    }

    /// The numbers of the turns of [`KEY`] that began since the test last heard
    /// of it, none of whose messages may have been lost.
    fn ran(&mut self) -> Vec<u32> {
        core::iter::from_fn(|| B::Channels::try_recv(&mut self.events))
            .filter(|(at, _)| *at == KEY)
            .filter_map(|(_, event)| match event {
                Event::Ran(n) => Some(n),
                Event::Lost(loss, _) => unreachable!("a message was lost: {loss:?}"),
                Event::Loaded
                | Event::Saved(_)
                | Event::Cleared
                | Event::Refused
                | Event::Waiting => None,
            })
            .collect()
    }

    /// Where to decide whether the next frame that a [gated](Terms::gated) link
    /// holds may leave.
    async fn leaving(&mut self) -> KitDecision<B> {
        let leaving = B::Channels::recv(&mut self.leaving);
        let Some(decide) = in_time_for(&self.binding, "a frame to leave", leaving).await else {
            unreachable!("the silos live as long as the process");
        };
        decide
    }

    /// What [`THIRD`] hears next of its attempt `id`: how far the grain got.
    async fn answer(&mut self, id: u64) -> Option<Progress> {
        let Frame {
            header, payload, ..
        } = self.told().await;
        assert_eq!((header.message, header.kind), (ATTEMPT, Kind::Reply(id)));
        Progress::from_bytes(&payload)
    }

    /// Wait until the grain [`KEY`] did `events`, one after the other and
    /// nothing else.
    async fn expect(&mut self, events: impl IntoIterator<Item = Event>) {
        for event in events {
            assert_eq!(self.next(KEY).await, event);
        }
    }

    /// Whether nothing happened to the grain [`KEY`] that the test did not hear
    /// of yet.
    fn is_quiet(&mut self) -> bool {
        core::iter::from_fn(|| B::Channels::try_recv(&mut self.events)).all(|(at, _)| at != KEY)
    }

    /// Whether the grains were at most loaded again since the test last heard
    /// of them.
    fn only_loaded(&mut self) -> bool {
        core::iter::from_fn(|| B::Channels::try_recv(&mut self.events))
            .all(|(_, event)| event == Event::Loaded)
    }

    /// Have the store follow `orders` for the next saves.
    fn order(&self, orders: impl IntoIterator<Item = Order>) {
        for order in orders {
            assert!(B::Channels::try_send(&self.orders, order).is_ok());
        }
    }

    /// What lets the turn go that pauses next.
    async fn pausing(&mut self) -> Relief<B> {
        let paused = B::Channels::recv(&mut self.paused);
        let Some(relief) = in_time_for(&self.binding, "the pause", paused).await else {
            unreachable!("the silos live as long as the process");
        };
        relief
    }

    /// Wait until the grain [`KEY`], which nothing else asks meanwhile, retired
    /// and was loaded again.
    async fn reloaded(&mut self, site: &Site<B>) {
        let reloading = async {
            loop {
                self.binding.sleep(IDLE * 2).await;
                let _numbers = site.numbers(KEY).await;
                while let Some((at, event)) = B::Channels::try_recv(&mut self.events) {
                    if at == KEY && event == Event::Loaded {
                        return;
                    }
                }
            }
        };
        in_time_for(&self.binding, "the reload", reloading).await;
    }

    /// Fence `site`, whose claims lapse `window` from now, and wait until the
    /// grain [`KEY`] heard of it. [`OTHER`], which must hold a deferred turn,
    /// hears it from the same turn of their activator, and saves.
    async fn fence(&mut self, site: &Site<B>, window: Duration) {
        site.running.fencer().fence_within(window);
        while !matches!(self.next(OTHER).await, Event::Saved(_)) {}
    }
}

/// What `future` resolves to, for what no scenario waits for on a busy machine
/// either.
async fn in_time_for<B: Binding, T>(binding: &B, what: &str, future: impl Future<Output = T>) -> T {
    match select(pin!(future), pin!(binding.sleep(PATIENCE * 2))).await {
        Either::Left((done, _)) => done,
        Either::Right(((), _)) => unreachable!("{what} took too long"),
    }
}

/// How the silos hold their claims.
fn claiming() -> ClusterConfig {
    ClusterConfig {
        renew_every: Duration::from_millis(50),
        ..fenced_config(Duration::from_millis(1))
    }
}

/// Hand every frame arriving on `frames` to `silo`, each in a task of its own
/// that tells its sender whether the silo took it. The silo misses those that
/// `misses` names, whose sender is told that it took them.
fn read<B, S>(
    silo: &SiloHandle<S>,
    mut frames: KitInbox<B>,
    mut misses: impl FnMut(&KitFrame) -> bool + 'static,
) where
    B: Binding,
    S: Silo<Binding: SpawnLocal, Cluster = KitCluster>,
{
    let reader = silo.clone();
    let reading: LocalTask = Box::pin(async move {
        while let Some((Receive { from, frame }, receipt)) = B::Channels::recv(&mut frames).await {
            if misses(&frame) {
                let _sender_gone = B::Channels::try_send(&receipt, Ok(None));
                continue;
            }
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

impl<B: Binding + SpawnLocal> Site<B> {
    /// Hand `attempt` to the ledger [`KEY`].
    async fn attempt(&self, attempt: Attempt<Vec<u8>>) -> Option<Progress> {
        let ledger = GrainId::<LedgerApi>::new(KEY);
        let attempting = self.client.attempt_local(&ledger, attempt);
        in_time_for(self.silo.binding(), "the attempt", attempting).await
    }

    /// Ask the directory as [`THIRD`].
    async fn directory<M>(&self, msg: M) -> M::Reply
    where
        M: Message<Reply: Send>,
        KitClaimsApi: teatro::Accepts<M>,
    {
        let claims = GrainId::<KitClaimsApi>::new(THIRD);
        let Ok(asked) = self.client.request_local(&claims, msg).await else {
            unreachable!("the directory has room");
        };
        let Ok(reply) = asked.reply().await else {
            unreachable!("the directory answers");
        };
        reply
    }

    /// Have [`THIRD`] hold the ledger `key`.
    async fn lend(&self, key: u32) {
        let ledger = Fingerprint::interface::<LedgerApi>();
        let claim = Claim::new(ledger, key.to_le_bytes().to_vec(), ClaimNumber(1));
        assert_eq!(self.directory(claim).await, Ok(()));
    }

    /// Have [`THIRD`] give up what [`lend`](Self::lend) gave it of [`KEY`].
    async fn reclaim(&self) {
        let release = Release {
            interface: Fingerprint::interface::<LedgerApi>(),
            key: KEY.to_le_bytes().to_vec(),
            number: ClaimNumber(1),
        };
        self.directory(release).await;
    }

    /// Hand `frame` to the silo as the link to [`THIRD`] does, and return
    /// whether the silo took it.
    async fn receive(&self, frame: KitFrame) -> Result<(), Declined> {
        let receiving = self.client.receive_local(THIRD, frame);
        in_time_for(self.silo.binding(), "the receipt", receiving).await
    }

    /// Hand `attempt` to the ledger [`KEY`] as the call `id` of [`THIRD`].
    async fn asked(&self, id: u64, attempt: &Attempt<Vec<u8>>) {
        let Some(payload) = attempt.to_bytes() else {
            unreachable!("attempts of scenarios are small");
        };
        let taken = self.receive(asking(id, &KEY.to_le_bytes(), payload)).await;
        assert_eq!(taken, Ok(()));
    }

    /// Send the ledger `key` an ordinary message.
    async fn post(&self, key: u32, n: u32, how: How) {
        let ledger = GrainId::<LedgerApi>::new(key);
        assert!(self.client.post_local(&ledger, Enter(n, how)).await.is_ok());
    }

    /// What the ledger `key` noted.
    async fn numbers(&self, key: u32) -> Option<Vec<u32>> {
        let ledger = GrainId::<LedgerApi>::new(key);
        let asked = self.client.request_local(&ledger, List).await.ok()?;
        asked.reply().await.ok()
    }
}

/// The entries of an attempt run once and in order. Those that defer or skip
/// their save share the one at its end, whatever the host sets for ordinary
/// turns, and one that asks for a save gets its own.
pub async fn entries_run_in_order_and_share_saves<H: Harness>(binding: H::Binding) {
    let hosts = [
        Terms::PLAIN,
        Terms {
            defer_turns: Capacity::ONE,
            ..Terms::PLAIN
        },
        Terms {
            networked: false,
            ..Terms::DEFERRING
        },
    ];
    for terms in hosts {
        let (mut reading, site) = Reading::alone::<H>(binding.clone(), terms);
        let entries = [
            enter(1, How::Defer),
            enter(2, How::Defer),
            enter(3, How::Save),
            enter(4, How::Defer),
            glance(5),
            enter(6, How::Skip),
        ];
        assert_eq!(site.attempt(attempt(entries)).await, Some(settled(6)));
        reading
            .expect([
                Event::Loaded,
                Event::Ran(1),
                Event::Ran(2),
                Event::Ran(3),
                Event::Saved(alloc::vec![1, 2, 3]),
                Event::Ran(4),
                Event::Ran(5),
                Event::Ran(6),
                Event::Saved(alloc::vec![1, 2, 3, 4, 6]),
            ])
            .await;
        assert!(reading.is_quiet());
    }
}

/// An attempt handed over again after its save runs nothing and saves nothing,
/// and is answered as settled: also once the grain was `reset` by an ordinary
/// message, or cleared, and loaded again.
async fn settled_entries_stay_settled<H: Harness>(binding: H::Binding, reset: How) {
    for terms in Terms::RETIRING.single() {
        let (mut reading, site) = Reading::alone::<H>(binding.clone(), terms);
        let entries = || attempt([enter(1, How::Save), enter(2, How::Defer)]);
        assert_eq!(site.attempt(entries()).await, Some(settled(2)));
        assert_eq!(site.attempt(entries()).await, Some(settled(2)));
        site.post(KEY, 9, reset).await;
        while reading.next(KEY).await != Event::Ran(9) {}
        let kept = if reset == How::Clear {
            Vec::new()
        } else {
            alloc::vec![9]
        };
        reading.expect([Event::Saved(kept.clone())]).await;
        assert_eq!(site.attempt(entries()).await, Some(settled(2)));
        reading.reloaded(&site).await;
        assert_eq!(site.numbers(KEY).await, Some(kept));
        assert_eq!(site.attempt(entries()).await, Some(settled(2)));
        assert!(reading.only_loaded(), "a settled entry ran again");
    }
}

/// An ordinary message that sets the whole grain back leaves what it settled.
pub async fn entries_stay_settled_after_a_reset<H: Harness>(binding: H::Binding) {
    settled_entries_stay_settled::<H>(binding, How::Reset).await;
}

/// So does one that has the grain cleared: its default is stored instead.
pub async fn entries_stay_settled_after_a_clear<H: Harness>(binding: H::Binding) {
    settled_entries_stay_settled::<H>(binding, How::Clear).await;
}

/// A grain that settled nothing yet is deleted by a clear as any other is.
pub async fn grains_that_settled_nothing_are_cleared<H: Harness>(binding: H::Binding) {
    for terms in Terms::PLAIN.single() {
        let (mut reading, site) = Reading::alone::<H>(binding.clone(), terms);
        site.post(KEY, 1, How::Save).await;
        site.post(KEY, 2, How::Clear).await;
        reading
            .expect([
                Event::Loaded,
                Event::Ran(1),
                Event::Saved(alloc::vec![1]),
                Event::Ran(2),
                Event::Cleared,
            ])
            .await;
    }
}

/// An entry that clears its grain, or sets it back, settles those before it
/// and itself, and the entries behind it go on from the grain it left.
pub async fn entries_that_clear_their_grain_are_settled<H: Harness>(binding: H::Binding) {
    for terms in Terms::PLAIN.single() {
        let (mut reading, site) = Reading::alone::<H>(binding.clone(), terms);
        let entries = || {
            attempt([
                enter(1, How::Defer),
                enter(2, How::Clear),
                enter(3, How::Save),
                enter(4, How::Reset),
            ])
        };
        assert_eq!(site.attempt(entries()).await, Some(settled(4)));
        reading
            .expect([
                Event::Loaded,
                Event::Ran(1),
                Event::Ran(2),
                Event::Saved(Vec::new()),
                Event::Ran(3),
                Event::Saved(alloc::vec![1, 2, 3]),
                Event::Ran(4),
                Event::Saved(alloc::vec![4]),
            ])
            .await;
        assert_eq!(site.attempt(entries()).await, Some(settled(4)));
        assert!(reading.is_quiet());
    }
}

/// Entries that only read, or skip their save, are settled by the one at the
/// end of their attempt, and so do not run again.
pub async fn entries_that_change_nothing_are_settled<H: Harness>(binding: H::Binding) {
    for terms in Terms::RETIRING.single() {
        for (at, entry) in [glance(1), enter(2, How::Skip)].into_iter().enumerate() {
            let (mut reading, site) = Reading::alone::<H>(binding.clone(), terms);
            let position = u32::try_from(entry.position).ok();
            let Some(position) = position else {
                unreachable!("positions are small");
            };
            let entry = || attempt([entry.clone()]);
            assert_eq!(site.attempt(entry()).await, Some(settled(position)));
            let numbers = if at == 0 { Vec::new() } else { alloc::vec![2] };
            let once = [Event::Loaded, Event::Ran(position), Event::Saved(numbers)];
            reading.expect(once).await;
            reading.reloaded(&site).await;
            assert_eq!(site.attempt(entry()).await, Some(settled(position)));
            assert!(reading.only_loaded(), "a settled entry ran again");
        }
    }
}

/// An attempt that begins with a read does not join the reads that run
/// already: it waits for them, and what comes behind it waits for all of it.
pub async fn attempts_run_beside_no_other_read<H: Harness>(binding: H::Binding) {
    for terms in Terms::PLAIN.single() {
        let (mut reading, site) = Reading::alone::<H>(binding.clone(), terms);
        let ledger = GrainId::<LedgerApi>::new(KEY);
        let lingering = site.client.post_local(&ledger, Glance(LINGERING)).await;
        assert!(lingering.is_ok());
        let relief = reading.pausing().await;
        let relieving = async {
            assert!(site.client.post_local(&ledger, Glance(9)).await.is_ok());
            reading.expect([Event::Loaded, Event::Ran(LINGERING)]).await;
            reading.binding.sleep(SETTLE).await;
            assert!(reading.is_quiet());
            drop(relief);
        };
        let entries = attempt([glance(1), glance(2), enter(3, How::Defer)]);
        let (progress, ()) = join(site.attempt(entries), relieving).await;
        assert_eq!(progress, Some(settled(3)));
        reading
            .expect([
                Event::Ran(1),
                Event::Ran(2),
                Event::Ran(3),
                Event::Saved(alloc::vec![3]),
                Event::Ran(9),
            ])
            .await;
    }
}

/// What a channel settled says nothing of another one's positions.
pub async fn channels_settle_apart<H: Harness>(binding: H::Binding) {
    for terms in Terms::PLAIN.single() {
        let (mut reading, site) = Reading::alone::<H>(binding.clone(), terms);
        assert_eq!(
            site.attempt(attempt([enter(5, How::Save)])).await,
            Some(settled(5))
        );
        let other = Attempt {
            channel: OTHER_LOG,
            ..attempt([enter(3, How::Save)])
        };
        assert_eq!(site.attempt(other).await, Some(settled(3)));
        assert_eq!(site.attempt(attempt([])).await, Some(Progress::default()));
        reading
            .expect([
                Event::Loaded,
                Event::Ran(5),
                Event::Saved(alloc::vec![5]),
                Event::Ran(3),
                Event::Saved(alloc::vec![5, 3]),
            ])
            .await;
        assert!(reading.is_quiet());
    }
}

/// Ordinary turns deferred before an attempt are saved with it, and are not
/// lost by the drain that follows.
pub async fn attempts_save_what_was_deferred_before<H: Harness>(binding: H::Binding) {
    for terms in Terms::DEFERRING.single() {
        let (mut reading, site) = Reading::alone::<H>(binding.clone(), terms);
        site.post(KEY, 1, How::Defer).await;
        let entries = attempt([enter(2, How::Defer)]);
        assert_eq!(site.attempt(entries).await, Some(settled(2)));
        assert_eq!(
            site.running.drain(DrainConfig::default()).await,
            Drained::default()
        );
        reading
            .expect([
                Event::Loaded,
                Event::Ran(1),
                Event::Ran(2),
                Event::Saved(alloc::vec![1, 2]),
            ])
            .await;
        assert!(reading.is_quiet());
    }
}

/// Behind a save that the store refuses, nothing is settled, and the next
/// attempt runs what is left from the state saved last.
pub async fn entries_behind_a_refused_save_run_again<H: Harness>(binding: H::Binding) {
    for terms in Terms::PLAIN.single() {
        let (mut reading, site) = Reading::alone::<H>(binding.clone(), terms);
        let entries = || {
            attempt([
                enter(1, How::Save),
                enter(2, How::Defer),
                enter(3, How::Save),
                enter(4, How::Defer),
            ])
        };
        reading.order([Order::Take, Order::Refuse]);
        assert_eq!(site.attempt(entries()).await, Some(unsaved(Some(1), 3)));
        reading
            .expect([
                Event::Loaded,
                Event::Ran(1),
                Event::Saved(alloc::vec![1]),
                Event::Ran(2),
                Event::Ran(3),
                Event::Refused,
            ])
            .await;
        reading.order([Order::Take, Order::Refuse]);
        assert_eq!(site.attempt(entries()).await, Some(unsaved(Some(3), 4)));
        reading
            .expect([
                Event::Loaded,
                Event::Ran(2),
                Event::Ran(3),
                Event::Saved(alloc::vec![1, 2, 3]),
                Event::Ran(4),
                Event::Refused,
            ])
            .await;
        assert_eq!(site.attempt(entries()).await, Some(settled(4)));
        reading
            .expect([
                Event::Loaded,
                Event::Ran(4),
                Event::Saved(alloc::vec![1, 2, 3, 4]),
            ])
            .await;
        assert!(reading.is_quiet());
    }
}

/// A handler that fails is saved at once and settled like any other, and the
/// next entry runs.
pub async fn entries_that_fail_are_settled<H: Harness>(binding: H::Binding) {
    for terms in Terms::PLAIN.single() {
        let (mut reading, site) = Reading::alone::<H>(binding.clone(), terms);
        let entries = || attempt([enter(1, How::Fail), enter(2, How::Defer)]);
        assert_eq!(site.attempt(entries()).await, Some(settled(2)));
        assert_eq!(site.attempt(entries()).await, Some(settled(2)));
        reading
            .expect([
                Event::Loaded,
                Event::Ran(1),
                Event::Saved(alloc::vec![1]),
                Event::Ran(2),
                Event::Saved(alloc::vec![1, 2]),
            ])
            .await;
        assert!(reading.is_quiet());
    }
}

/// An entry whose time ran out does not run, and ends its attempt after those
/// before it settled: what the answer tells as settled does not pass it. Once
/// it is handed over no more, those behind it run.
pub async fn expired_entries_end_their_attempt<H: Harness>(binding: H::Binding) {
    for terms in Terms::PLAIN.single() {
        let (mut reading, site) = Reading::alone::<H>(binding.clone(), terms);
        let entries = [enter(1, How::Defer), expired(2), enter(3, How::Defer)];
        assert_eq!(site.attempt(attempt(entries)).await, Some(settled(1)));
        assert_eq!(site.attempt(attempt([expired(2)])).await, Some(settled(1)));
        reading
            .expect([Event::Loaded, Event::Ran(1), Event::Saved(alloc::vec![1])])
            .await;
        assert!(reading.is_quiet());
        let entries = attempt([enter(3, How::Defer)]);
        assert_eq!(site.attempt(entries).await, Some(settled(3)));
        reading
            .expect([Event::Ran(3), Event::Saved(alloc::vec![1, 3])])
            .await;
    }
}

/// An entry that expired in an attempt its channel gave up is passed over by
/// no answer, so the channel that hears only the one to a later attempt still
/// finds it.
pub async fn attempts_given_up_pass_no_expired_entry<H: Harness>(binding: H::Binding) {
    for terms in Terms::PLAIN.single() {
        let (mut reading, site) = Reading::alone::<H>(binding.clone(), terms);
        site.post(KEY, 9, How::Pause).await;
        let relief = reading.pausing().await;
        let entries = [enter(1, How::Defer), expired(2), enter(3, How::Defer)];
        let later = async {
            let relieving = async { drop(relief) };
            join(site.attempt(attempt([enter(1, How::Defer)])), relieving)
                .await
                .0
        };
        let (given_up, later) = join(site.attempt(attempt(entries)), later).await;
        assert_eq!(given_up, Some(settled(1)));
        assert_eq!(later, Some(settled(1)));
        reading
            .expect([
                Event::Loaded,
                Event::Ran(9),
                Event::Saved(alloc::vec![9]),
                Event::Ran(1),
                Event::Saved(alloc::vec![9, 1]),
            ])
            .await;
        assert!(reading.is_quiet());
    }
}

/// An entry the silo cannot decode ends its attempt after those before it
/// settled, whether its message is unknown or its payload is not one, and says
/// so alone as well.
pub async fn undecodable_entries_hold_up_only_those_behind<H: Harness>(binding: H::Binding) {
    for terms in Terms::PLAIN.single() {
        let (mut reading, site) = Reading::alone::<H>(binding.clone(), terms);
        let garbled = Entry {
            payload: alloc::vec![1],
            ..enter(2, How::Save)
        };
        let entries = [enter(1, How::Defer), garbled, enter(3, How::Save)];
        assert_eq!(
            site.attempt(attempt(entries)).await,
            Some(held(Some(1), 2, Unrunnable::Undecodable))
        );
        let entries = [unknown(2), enter(3, How::Save)];
        assert_eq!(
            site.attempt(attempt(entries)).await,
            Some(held(Some(1), 2, Unrunnable::Undecodable))
        );
        assert_eq!(
            site.attempt(attempt([unknown(2)])).await,
            Some(held(None, 2, Unrunnable::Undecodable))
        );
        reading
            .expect([Event::Loaded, Event::Ran(1), Event::Saved(alloc::vec![1])])
            .await;
        assert!(reading.is_quiet());
    }
}

/// A fence ends an attempt between two entries: those that ran are saved and
/// settled, and those behind them do not run.
pub async fn fences_end_attempts_between_entries<H: Harness>(binding: H::Binding) {
    let (mut reading, site) = Reading::alone::<H>(binding, Terms::DEFERRING);
    site.post(OTHER, 1, How::Defer).await;
    while reading.next(OTHER).await != Event::Ran(1) {}
    let entries = attempt([
        enter(1, How::Defer),
        enter(2, How::Pause),
        enter(3, How::Defer),
    ]);
    let fencing = async {
        let relief = reading.pausing().await;
        reading.fence(&site, PATIENCE).await;
        drop(relief);
    };
    let (progress, ()) = join(site.attempt(entries), fencing).await;
    assert_eq!(progress, Some(settled(2)));
    reading.expect([Event::Saved(alloc::vec![1, 2])]).await;
    assert!(reading.is_quiet());
}

/// Entries saved only after the claims of their silo lapsed are not answered as
/// settled, as another silo may have loaded the grain without them. The next
/// attempt finds out.
pub async fn entries_saved_late_are_not_claimed_as_settled<H: Harness>(binding: H::Binding) {
    let (mut reading, site) = Reading::alone::<H>(binding, Terms::DEFERRING);
    site.post(OTHER, 1, How::Defer).await;
    while reading.next(OTHER).await != Event::Ran(1) {}
    let entries = || attempt([enter(1, How::Pause), enter(2, How::Defer)]);
    let fencing = async {
        let relief = reading.pausing().await;
        reading.fence(&site, Duration::ZERO).await;
        drop(relief);
    };
    let (progress, ()) = join(site.attempt(entries()), fencing).await;
    assert_eq!(progress, Some(unsaved(None, 1)));
    reading.expect([Event::Saved(alloc::vec![1])]).await;
    assert_eq!(site.attempt(entries()).await, Some(settled(2)));
    reading
        .expect([
            Event::Loaded,
            Event::Ran(2),
            Event::Saved(alloc::vec![1, 2]),
        ])
        .await;
}

/// Nor are entries answered as settled whose save the store was asked for in
/// time, but took only after the claims of their silo lapsed.
pub async fn entries_whose_save_is_answered_late_are_not_claimed_as_settled<H: Harness>(
    binding: H::Binding,
) {
    let (mut reading, site) = Reading::alone::<H>(binding, Terms::PLAIN);
    site.lend(OTHER).await;
    reading.order([Order::Wait]);
    let entries = || attempt([enter(1, How::Save), enter(2, How::Save)]);
    let fencing = async {
        reading
            .expect([Event::Loaded, Event::Ran(1), Event::Waiting])
            .await;
        site.running.fencer().fence_within(Duration::ZERO);
        // The activator tells where this grain lives only after it told the
        // other one of the fence.
        site.post(OTHER, 1, How::Save).await;
        assert_eq!(reading.told().await.header.kind, Kind::Send);
        reading.order([Order::Take]);
    };
    let (progress, ()) = join(site.attempt(entries()), fencing).await;
    assert_eq!(progress, Some(unsaved(None, 1)));
    reading.expect([Event::Saved(alloc::vec![1])]).await;
    assert_eq!(site.attempt(entries()).await, Some(settled(2)));
    reading
        .expect([
            Event::Loaded,
            Event::Ran(2),
            Event::Saved(alloc::vec![1, 2]),
        ])
        .await;
}

/// An attempt that ran for as long as it may ends before its next entry, and
/// says how far it got. What is settled already takes none of its time.
pub async fn attempts_end_at_their_limit<H: Harness>(binding: H::Binding) {
    for terms in Terms::PLAIN.single() {
        let (mut reading, site) = Reading::alone::<H>(binding.clone(), terms);
        let entries = || Attempt {
            limit: Duration::ZERO,
            ..attempt([enter(1, How::Defer), enter(2, How::Defer)])
        };
        assert_eq!(site.attempt(entries()).await, Some(settled(1)));
        assert_eq!(site.attempt(entries()).await, Some(settled(2)));
        reading
            .expect([
                Event::Loaded,
                Event::Ran(1),
                Event::Saved(alloc::vec![1]),
                Event::Ran(2),
                Event::Saved(alloc::vec![1, 2]),
            ])
            .await;
    }
}

/// An attempt that waits behind a turn whose save the store refuses is not
/// handed on with the ordinary message behind it, nor told as lost.
pub async fn attempts_behind_a_refused_save_are_not_handed_on<H: Harness>(binding: H::Binding) {
    for terms in Terms::PLAIN.single() {
        let (mut reading, site) = Reading::alone::<H>(binding.clone(), terms);
        reading.order([Order::Wait]);
        site.post(KEY, 1, How::Save).await;
        reading
            .expect([Event::Loaded, Event::Ran(1), Event::Waiting])
            .await;
        let refusing = async {
            site.post(KEY, 2, How::Save).await;
            reading.order([Order::Refuse]);
            reading
                .expect([
                    Event::Refused,
                    Event::Loaded,
                    Event::Ran(2),
                    Event::Saved(alloc::vec![2]),
                ])
                .await;
        };
        let entries = attempt([enter(3, How::Save)]);
        let (progress, ()) = join(site.attempt(entries), refusing).await;
        assert_eq!(progress, None);
        assert_eq!(site.numbers(KEY).await, Some(alloc::vec![2]));
        assert!(reading.is_quiet());
    }
}

/// Whoever hands over an attempt for a grain that the store cannot load does
/// not wait for ever: they hear that nobody can tell.
pub async fn attempts_for_a_grain_that_cannot_be_loaded_end<H: Harness>(binding: H::Binding) {
    for terms in Terms::PLAIN.single() {
        let (mut reading, site) = Reading::alone::<H>(binding.clone(), terms);
        let ledger = GrainId::<LedgerApi>::new(UNREADABLE);
        let entries = attempt([enter(1, How::Save)]);
        let attempting = site.client.attempt_local(&ledger, entries);
        let progress = in_time_for(site.silo.binding(), "the attempt", attempting).await;
        assert_eq!(progress, None);
        assert_eq!(reading.next(UNREADABLE).await, Event::Loaded);
        assert!(reading.is_quiet());
    }
}

/// A drain that finds an attempt behind a refused save hands the ordinary
/// message behind it to another silo, and the attempt to none: it goes
/// unanswered, and the drain loses nothing by it.
pub async fn attempts_at_a_drain_are_not_run_elsewhere<H: Harness>(binding: H::Binding) {
    let (mut reading, [left, right]) = Reading::open::<H, 2>(binding, [LEFT, RIGHT], Terms::PLAIN);
    reading.order([Order::Wait]);
    left.post(KEY, 1, How::Save).await;
    reading
        .expect([Event::Loaded, Event::Ran(1), Event::Waiting])
        .await;
    let draining = async {
        left.post(KEY, 2, How::Save).await;
        let refusing = async {
            reading.order([Order::Refuse]);
            reading
                .expect([
                    Event::Refused,
                    Event::Loaded,
                    Event::Ran(2),
                    Event::Saved(alloc::vec![2]),
                ])
                .await;
        };
        join(left.running.drain(DrainConfig::default()), refusing)
            .await
            .0
    };
    let entries = attempt([enter(3, How::Save)]);
    let asking = left.silo.binding().now();
    let (progress, drained) = join(left.attempt(entries), draining).await;
    let waited = left.silo.binding().now().saturating_sub(asking);
    assert_eq!(progress, None);
    assert_eq!(drained, Drained::default());
    assert!(
        waited < PATIENCE,
        "the attempt was still offered to the other silo after {waited:?}"
    );
    assert_eq!(right.numbers(KEY).await, Some(alloc::vec![2]));
    assert!(reading.is_quiet());
}

/// A drain hands on both what waited behind a refused save and what arrived
/// for the grain only once the drain had asked it to retire.
pub async fn messages_before_and_after_a_drain_outlast_a_refused_save<H: Harness>(
    binding: H::Binding,
) {
    let (mut reading, [left, right]) = Reading::open::<H, 2>(binding, [LEFT, RIGHT], Terms::PLAIN);
    left.post(OTHER, 1, How::Save).await;
    while !matches!(reading.next(OTHER).await, Event::Saved(_)) {}
    left.post(KEY, 1, How::Pause).await;
    let relief = reading.pausing().await;
    left.post(KEY, 2, How::Save).await;
    let refusing = async {
        // The other grain is loaded again once it retired, which the activator
        // asks of both in the same turn.
        loop {
            left.post(OTHER, 2, How::Save).await;
            if reading.next(OTHER).await == Event::Loaded {
                break;
            }
            while !matches!(reading.next(OTHER).await, Event::Saved(_)) {}
        }
        while !matches!(reading.next(OTHER).await, Event::Saved(_)) {}
        left.post(KEY, 3, How::Save).await;
        reading.order([Order::Refuse]);
        drop(relief);
    };
    let draining = left.running.drain(DrainConfig::default());
    let (drained, ()) = join(draining, refusing).await;
    assert_eq!(drained, Drained::default());
    let mut numbers = right.numbers(KEY).await.unwrap_or_default();
    numbers.sort_unstable();
    assert_eq!(numbers, [2, 3]);
}

/// A drain that comes while an entry runs ends the attempt before the next
/// one, and nothing of the attempt behind it runs, while an ordinary message
/// still does. Both answer what is settled, and the drain waits for no more.
pub async fn drains_end_attempts_between_entries<H: Harness>(binding: H::Binding) {
    for terms in Terms::DEFERRING.single() {
        let (mut reading, site) = Reading::alone::<H>(binding.clone(), terms);
        site.post(OTHER, 1, How::Defer).await;
        let behind = async {
            let relief = reading.pausing().await;
            let draining = async {
                site.post(KEY, 9, How::Save).await;
                let relieving = async {
                    while !matches!(reading.next(OTHER).await, Event::Saved(_)) {}
                    drop(relief);
                };
                join(site.running.drain(DrainConfig::default()), relieving)
                    .await
                    .0
            };
            join(site.attempt(attempt([enter(3, How::Save)])), draining).await
        };
        let entries = attempt([enter(1, How::Pause), enter(2, How::Save)]);
        let (progress, (queued, drained)) = join(site.attempt(entries), behind).await;
        assert_eq!(progress, Some(settled(1)));
        assert_eq!(queued, Some(settled(1)));
        assert_eq!(drained, Drained::default());
        reading
            .expect([
                Event::Saved(alloc::vec![1]),
                Event::Ran(9),
                Event::Saved(alloc::vec![1, 9]),
            ])
            .await;
        assert!(reading.is_quiet());
    }
}

/// An attempt that a draining silo is handed while its grain still runs there
/// waits for that to end, and then runs on the silo where the grain lives from
/// then on, but for an entry that expired as it waited.
pub async fn attempts_for_a_grain_that_a_drain_moves_run_there<H: Harness>(binding: H::Binding) {
    let (mut reading, [left, right]) =
        Reading::open::<H, 2>(binding.clone(), [LEFT, RIGHT], Terms::PLAIN);
    left.post(KEY, 1, How::Pause).await;
    let relief = reading.pausing().await;
    let late = async {
        let expiring = Entry {
            ttl: Some(IDLE),
            ..enter(3, How::Save)
        };
        let relieving = async {
            binding.sleep(IDLE).await;
            drop(relief);
        };
        let entries = attempt([enter(2, How::Save), expiring]);
        join(left.attempt(entries), relieving).await.0
    };
    let draining = left.running.drain(DrainConfig::default());
    let (drained, progress) = join(draining, late).await;
    assert_eq!(drained, Drained::default());
    assert_eq!(progress, Some(settled(2)));
    assert_eq!(right.numbers(KEY).await, Some(alloc::vec![1, 2]));
    reading
        .expect([
            Event::Loaded,
            Event::Ran(1),
            Event::Saved(alloc::vec![1]),
            Event::Loaded,
            Event::Ran(2),
            Event::Saved(alloc::vec![1, 2]),
        ])
        .await;
    assert!(reading.is_quiet());
}

/// Entries whose save is refused while their silo drains run again, so the
/// drain does not count them as deferred turns that were lost.
pub async fn unsaved_entries_are_not_lost_by_a_drain<H: Harness>(binding: H::Binding) {
    for terms in Terms::DEFERRING.single() {
        let (mut reading, site) = Reading::alone::<H>(binding.clone(), terms);
        let draining = async {
            let relief = reading.pausing().await;
            reading.order([Order::Refuse]);
            let relieving = async { drop(relief) };
            join(site.running.drain(DrainConfig::default()), relieving)
                .await
                .0
        };
        let entries = attempt([enter(1, How::Defer), enter(2, How::Pause)]);
        let (progress, drained) = join(site.attempt(entries), draining).await;
        assert_eq!(progress, Some(unsaved(None, 2)));
        assert_eq!(drained, Drained::default());
        reading
            .expect([Event::Loaded, Event::Ran(1), Event::Ran(2), Event::Refused])
            .await;
        assert!(reading.is_quiet());
    }
}

/// A grain that keeps no [`Settled`], and one that is never saved, run no
/// entry and say why.
pub async fn grains_that_settle_nothing_say_why<H: Harness>(binding: H::Binding) {
    for terms in Terms::PLAIN.single() {
        let (mut reading, site) = Reading::alone::<H>(binding.clone(), terms);
        let entries = || attempt([enter(4, How::Save), enter(5, How::Save)]);
        let client = site.client;
        let answers = [
            client
                .attempt_local(&GrainId::<SlateApi>::new(KEY), entries())
                .await,
            client
                .attempt_local(&GrainId::<DeskApi>::new(KEY), entries())
                .await,
            client
                .attempt_local(&GrainId::<BenchApi>::new(KEY), entries())
                .await,
            client
                .attempt_local(&GrainId::<ClerkApi>::new(KEY), attempt([glance(4)]))
                .await,
        ];
        let reasons = [
            Unrunnable::Unsettled,
            Unrunnable::Unsaved,
            Unrunnable::Unsaved,
            Unrunnable::Unsaved,
        ];
        assert_eq!(answers, reasons.map(|why| Some(held(None, 4, why))));
        assert!(reading.is_quiet());
    }
}

/// An attempt that waited for its grain beyond its limit and a response timeout
/// runs nothing: whoever keeps its entries hands them over again by then. It
/// says what was settled before and nothing of its entries, which a further
/// attempt runs once.
pub async fn attempts_that_waited_too_long_run_nothing<H: Harness>(binding: H::Binding) {
    let hasty = Terms {
        patience: Duration::from_secs(1),
        ..Terms::PLAIN
    };
    for terms in hasty.single() {
        let (mut reading, site) = Reading::alone::<H>(binding.clone(), terms);
        let first = attempt([enter(1, How::Save)]);
        assert_eq!(site.attempt(first).await, Some(settled(1)));
        site.post(KEY, 9, How::Pause).await;
        let relief = reading.pausing().await;
        let entries = [enter(2, How::Defer), enter(3, How::Defer)];
        let late = Attempt {
            limit: Duration::ZERO,
            ..attempt(entries.clone())
        };
        // The attempt is polled first, so its time runs before the pause does.
        let relieving = async {
            binding.sleep(terms.patience).await;
            drop(relief);
        };
        let (progress, ()) = join(site.attempt(late), relieving).await;
        assert_eq!(progress, Some(settled(1)));
        assert_eq!(site.attempt(attempt(entries)).await, Some(settled(3)));
        reading
            .expect([
                Event::Loaded,
                Event::Ran(1),
                Event::Saved(alloc::vec![1]),
                Event::Ran(9),
                Event::Saved(alloc::vec![1, 9]),
                Event::Ran(2),
                Event::Ran(3),
                Event::Saved(alloc::vec![1, 9, 2, 3]),
            ])
            .await;
        assert!(reading.is_quiet());
    }
}

/// An attempt another silo sends runs as one made here does, and its answer
/// goes back over the link: what is settled, which entry can never run, and
/// nothing of one whose time to live ran out, though it cannot be decoded.
pub async fn attempts_from_elsewhere_run_and_are_answered<H: Harness>(binding: H::Binding) {
    let (mut reading, site) = Reading::alone::<H>(binding, Terms::PLAIN);
    let too_late = Entry {
        ttl: Some(Duration::ZERO),
        ..unknown(3)
    };
    let cases = [
        (
            attempt([enter(1, How::Defer), enter(2, How::Save)]),
            settled(2),
        ),
        (
            attempt([enter(2, How::Save), unknown(3)]),
            held(Some(2), 3, Unrunnable::Undecodable),
        ),
        (
            attempt([unknown(3)]),
            held(None, 3, Unrunnable::Undecodable),
        ),
        (attempt([too_late]), Progress::default()),
        (attempt([]), Progress::default()),
    ];
    for (id, (attempt, progress)) in (7..).zip(cases) {
        site.asked(id, &attempt).await;
        assert_eq!(reading.answer(id).await, Some(progress));
    }
    reading
        .expect([
            Event::Loaded,
            Event::Ran(1),
            Event::Ran(2),
            Event::Saved(alloc::vec![1, 2]),
        ])
        .await;
    assert!(reading.is_quiet());
}

/// The entries of an attempt from another silo expire also while the task
/// that hands them to their grain waits for the executor to have room: the
/// one that expired by then does not run, and the one before it does.
pub async fn entries_expire_while_their_task_waits<H: Harness>(binding: H::Binding) {
    let (binding, mut open, mut turned_away) = Shutting::new(binding);
    let (mut reading, site) = Reading::alone::<Shuttable<H>>(binding.clone(), Terms::PLAIN);
    assert_eq!(site.numbers(KEY).await, Some(Vec::new()));
    let expiring = Entry {
        ttl: Some(RESPONSE_TIMEOUT),
        ..enter(2, How::Save)
    };
    let attempt = attempt([enter(1, How::Save), expiring]);
    binding.shut();
    let waiting = binding.reopen_late(&mut open, &mut turned_away);
    join(site.asked(7, &attempt), waiting).await;
    assert_eq!(reading.answer(7).await, Some(settled(1)));
    assert_eq!(site.numbers(KEY).await, Some(alloc::vec![1]));
}

/// A frame that names an attempt and holds none, or a key that is none, is
/// answered at once, and one for an interface the silo does not serve is
/// declined. The silo reports none of them as a lost message.
pub async fn unreadable_attempts_are_answered_and_not_reported<H: Harness>(binding: H::Binding) {
    let (mut reading, site) = Reading::alone::<H>(binding, Terms::PLAIN);
    let key = KEY.to_le_bytes();
    let Some(payload) = attempt([enter(1, How::Save)]).to_bytes() else {
        unreachable!("one entry is small");
    };
    let mut cut = payload.clone();
    cut.pop();
    for frame in [asking(7, &key, cut), asking(7, &key[1..], payload.clone())] {
        assert_eq!(site.receive(frame).await, Ok(()));
        let told = reading.told().await.header;
        assert_eq!(
            told.kind,
            Kind::NoReply(7, CallError::Refused(Refusal::Other))
        );
    }
    let mut unserved = asking(8, &key, payload);
    unserved.header.interface = Fingerprint::interface::<super::CounterApi>();
    assert_eq!(site.receive(unserved).await, Err(Declined::Busy));
    assert!(reading.is_quiet());
}

/// A silo that does not hold the grain sends no attempt on: whoever asked hears
/// where the grain lives, and that no answer comes. So it is for entries the
/// silo cannot decode, as the one where the grain lives may know them.
pub async fn attempts_are_not_sent_on<H: Harness>(binding: H::Binding) {
    let (mut reading, [left, right]) = Reading::open::<H, 2>(binding, [LEFT, RIGHT], Terms::PLAIN);
    right.post(KEY, 1, How::Save).await;
    reading
        .expect([Event::Loaded, Event::Ran(1), Event::Saved(alloc::vec![1])])
        .await;
    for entry in [enter(2, How::Save), unknown(2)] {
        left.asked(7, &attempt([entry])).await;
        let told = [reading.told().await, reading.told().await];
        let moved = told.iter().find(|frame| frame.header.kind == Kind::Moved);
        assert_eq!(
            moved.map(|frame| (frame.peer, frame.key.as_slice())),
            Some((Some(RIGHT), KEY.to_le_bytes().as_slice()))
        );
        let unanswered = Kind::NoReply(7, CallError::NoReply);
        assert!(told.iter().any(|frame| frame.header.kind == unanswered));
    }
    assert!(reading.is_quiet());
}

/// An attempt from another silo waits for room in the mailbox of its grain,
/// and the link hears before that that it arrived, so it holds up no frame
/// behind it.
pub async fn attempts_from_elsewhere_wait_for_room<H: Harness>(binding: H::Binding) {
    let terms = Terms {
        mailbox: Some(Capacity::ONE),
        ..Terms::PLAIN
    };
    let (mut reading, site) = Reading::alone::<H>(binding, terms);
    site.post(KEY, 1, How::Pause).await;
    let relief = reading.pausing().await;
    site.post(KEY, 2, How::Save).await;
    site.asked(7, &attempt([enter(3, How::Save)])).await;
    drop(relief);
    assert_eq!(reading.answer(7).await, Some(settled(3)));
    assert_eq!(site.numbers(KEY).await, Some(alloc::vec![1, 2, 3]));
}

/// A drain waits until an attempt from another silo is answered, and reports
/// that it was cut short when the link refused the answer.
pub async fn drains_answer_attempts_from_elsewhere<H: Harness>(binding: H::Binding) {
    for leaves in [true, false] {
        let terms = Terms {
            gated: true,
            ..Terms::PLAIN
        };
        let (mut reading, site) = Reading::alone::<H>(binding.clone(), terms);
        let entries = attempt([enter(1, How::Pause), enter(2, How::Save)]);
        site.asked(7, &entries).await;
        let relief = reading.pausing().await;
        let draining = pin!(site.running.drain(DrainConfig::default()));
        drop(relief);
        let (decide, draining) = match select(draining, pin!(reading.leaving())).await {
            Either::Left(_) => unreachable!("the drain ended before the attempt was answered"),
            Either::Right(decided) => decided,
        };
        let _link_gone = <H::Binding as Binding>::Channels::try_send(&decide, leaves);
        let drained = Drained {
            cut_short: !leaves,
            ..Drained::default()
        };
        assert_eq!(draining.await, drained);
        if leaves {
            let progress = reading.answer(7).await;
            assert!(matches!(progress, Some(Progress { held: None, .. })));
        }
    }
}

/// A fenced silo does not keep an attempt from another silo until its claims
/// lapse: it answers that nobody can tell.
pub async fn fenced_silos_answer_attempts_at_once<H: Harness>(binding: H::Binding) {
    let (mut reading, site) = Reading::alone::<H>(binding.clone(), Terms::PLAIN);
    site.post(OTHER, 1, How::Defer).await;
    reading.fence(&site, PATIENCE * 6).await;
    let asked = binding.now();
    site.asked(7, &attempt([enter(1, How::Save)])).await;
    let told = reading.told().await.header.kind;
    let waited = binding.now().saturating_sub(asked);
    assert_eq!(told, Kind::NoReply(7, CallError::NoReply));
    assert!(waited < PATIENCE, "the answer took {waited:?}");
    assert!(reading.is_quiet());
}

/// An attempt for a grain on another silo runs there, and whoever made it hears
/// how far it got, also where the silo it was made on cannot read an entry, or
/// any: only the one where the grain lives tells that an entry can never run.
pub async fn attempts_for_grains_elsewhere_settle<H: Harness>(binding: H::Binding) {
    let terms = Terms {
        older: true,
        ..Terms::PLAIN
    };
    let (mut reading, [left, right]) = Reading::open::<H, 2>(binding, [LEFT, RIGHT], terms);
    right.post(KEY, 1, How::Save).await;
    let cases = [
        (
            attempt([enter(2, How::Defer), enter(3, How::Save)]),
            settled(3),
        ),
        (attempt([glance(4), enter(5, How::Save)]), settled(5)),
        (attempt([glance(6)]), settled(6)),
        (
            attempt([unknown(7)]),
            held(None, 7, Unrunnable::Undecodable),
        ),
        (attempt([expired(8)]), settled(6)),
        (attempt([]), Progress::default()),
    ];
    for (attempt, progress) in cases {
        assert_eq!(left.attempt(attempt).await, Some(progress));
    }
    assert_eq!(right.numbers(KEY).await, Some(alloc::vec![1, 2, 3, 5]));
    assert_eq!(reading.ran(), [1, 2, 3, 4, 5, 6]);
}

/// Whoever made an attempt whose answer is lost on its way back hears nothing.
/// A second one runs none of its entries again, and names the same position.
pub async fn attempts_whose_answer_is_lost_settle_once<H: Harness>(binding: H::Binding) {
    let terms = Terms {
        patience: Duration::from_secs(1),
        gated: true,
        ..Terms::PLAIN
    };
    let (mut reading, [left, right]) = Reading::open::<H, 2>(binding, [LEFT, RIGHT], terms);
    right.post(KEY, 1, How::Save).await;
    let entries = attempt([enter(2, How::Defer), enter(3, How::Save)]);
    for (answered, progress) in [(false, None), (true, Some(settled(3)))] {
        let crossing = async {
            reading.gate(true).await;
            reading.gate(answered).await;
        };
        let (heard, ()) = join(left.attempt(entries.clone()), crossing).await;
        assert_eq!(heard, progress);
    }
    assert_eq!(reading.ran(), [1, 2, 3]);
}

/// An entry whose turn takes longer than a reply may is not run again: the
/// attempt that comes after it hears that it is settled.
pub async fn attempts_slower_than_a_reply_run_once<H: Harness>(binding: H::Binding) {
    let terms = Terms {
        patience: Duration::from_secs(1),
        ..Terms::PLAIN
    };
    let (mut reading, [left, right]) = Reading::open::<H, 2>(binding, [LEFT, RIGHT], terms);
    right.post(KEY, 1, How::Save).await;
    let entries = attempt([enter(2, How::Pause), enter(3, How::Save)]);
    assert_eq!(left.attempt(entries.clone()).await, None);
    drop(reading.pausing().await);
    reading
        .expect([
            Event::Loaded,
            Event::Ran(1),
            Event::Saved(alloc::vec![1]),
            Event::Ran(2),
            Event::Ran(3),
            Event::Saved(alloc::vec![1, 2, 3]),
        ])
        .await;
    assert_eq!(left.attempt(entries).await, Some(settled(3)));
    assert!(reading.is_quiet());
}

/// The first attempt after its grain moved from one silo to another goes
/// unanswered, as the silo that had the grain sends it on to none. The next one
/// reaches the grain.
pub async fn attempts_follow_a_grain_that_moved<H: Harness>(binding: H::Binding) {
    let (mut reading, [left, right, fifth]) =
        Reading::open::<H, 3>(binding.clone(), [LEFT, RIGHT, FIFTH], Terms::RETIRING);
    right.post(KEY, 1, How::Save).await;
    let first = attempt([enter(2, How::Save)]);
    assert_eq!(left.attempt(first).await, Some(settled(2)));
    let retiring = async {
        let holder = Holder {
            interface: Fingerprint::interface::<LedgerApi>(),
            key: KEY.to_le_bytes().to_vec(),
        };
        while left.directory(holder.clone()).await.is_some() {
            binding.sleep(IDLE).await;
        }
    };
    in_time_for(&binding, "the grain to retire", retiring).await;
    fifth.post(KEY, 9, How::Pause).await;
    let relief = reading.pausing().await;
    let entries = attempt([enter(3, How::Save)]);
    assert_eq!(left.attempt(entries.clone()).await, None);
    let relieving = async { drop(relief) };
    let (progress, ()) = join(left.attempt(entries), relieving).await;
    assert_eq!(progress, Some(settled(3)));
    assert_eq!(reading.ran(), [1, 2, 9, 3]);
}

/// An attempt from another silo that a drain finds in the mailbox runs nothing
/// there, and holds the drain up no longer than the turn before it. Its entry
/// runs once, on the silo that hosts the grain then.
pub async fn attempts_queued_at_a_drain_elsewhere_run_once<H: Harness>(binding: H::Binding) {
    let (mut reading, [left, right]) = Reading::open::<H, 2>(binding, [LEFT, RIGHT], Terms::PLAIN);
    right.post(KEY, 9, How::Pause).await;
    let relief = reading.pausing().await;
    let entries = attempt([enter(1, How::Save)]);
    right.asked(7, &entries).await;
    let relieving = async { drop(relief) };
    let draining = right.running.drain(DrainConfig::default());
    let (drained, ()) = join(draining, relieving).await;
    assert_eq!(drained, Drained::default());
    let told = reading.told().await.header.kind;
    assert!(
        matches!(told, Kind::Reply(7) | Kind::NoReply(7, _)),
        "{told:?}"
    );
    assert_eq!(reading.ran(), [9]);
    assert_eq!(left.attempt(entries).await, Some(settled(1)));
    assert_eq!(reading.ran(), [1]);
}

/// A silo that drained takes no attempt, and whoever made one hears so at once.
/// The next one looks for the grain again.
pub async fn attempts_for_a_silo_that_drained_find_the_next<H: Harness>(binding: H::Binding) {
    let (mut reading, [left, right]) =
        Reading::open::<H, 2>(binding.clone(), [LEFT, RIGHT], Terms::PLAIN);
    right.post(KEY, 1, How::Save).await;
    let first = attempt([enter(2, How::Save)]);
    assert_eq!(left.attempt(first).await, Some(settled(2)));
    let drained = right.running.drain(DrainConfig::default()).await;
    assert_eq!(drained, Drained::default());
    let entries = attempt([enter(3, How::Save)]);
    let asked = binding.now();
    assert_eq!(left.attempt(entries.clone()).await, None);
    let waited = binding.now().saturating_sub(asked);
    assert!(waited < PATIENCE, "the attempt ended after {waited:?}");
    assert_eq!(left.attempt(entries).await, Some(settled(3)));
    assert_eq!(reading.ran(), [1, 2, 3]);
}

/// An attempt from another silo that waited for its grain beyond its limit and
/// a response timeout runs nothing, and is answered with what was settled
/// before. A further one runs its entries once.
pub async fn attempts_from_elsewhere_that_waited_too_long_run_nothing<H: Harness>(
    binding: H::Binding,
) {
    let terms = Terms {
        patience: Duration::from_secs(1),
        ..Terms::PLAIN
    };
    let (mut reading, [left, right]) = Reading::open::<H, 2>(binding.clone(), [LEFT, RIGHT], terms);
    right.post(KEY, 9, How::Save).await;
    let first = attempt([enter(1, How::Save)]);
    assert_eq!(left.attempt(first).await, Some(settled(1)));
    right.post(KEY, 10, How::Pause).await;
    let relief = reading.pausing().await;
    let entries = [enter(2, How::Defer), enter(3, How::Defer)];
    let late = Attempt {
        limit: Duration::ZERO,
        ..attempt(entries.clone())
    };
    right.asked(7, &late).await;
    assert_eq!(left.attempt(late).await, None);
    binding.sleep(terms.patience).await;
    drop(relief);
    assert_eq!(reading.answer(7).await, Some(settled(1)));
    assert_eq!(left.attempt(attempt(entries)).await, Some(settled(3)));
    assert_eq!(reading.ran(), [9, 1, 10, 2, 3]);
}

/// An attempt for a silo that does not serve its interface ends at once, and
/// neither silo reports a lost message.
pub async fn attempts_nobody_serves_are_not_reported<H: Harness>(binding: H::Binding) {
    let (mut reading, [left, right]) =
        Reading::open::<H, 2>(binding.clone(), [LEFT, RIGHT], Terms::PLAIN);
    left.lend(KEY).await;
    let asked = binding.now();
    let declining = reading.taking(async |frame| {
        let mut frame = frame.clone();
        frame.header.interface = Fingerprint::interface::<super::CounterApi>();
        let taken = right.receive(frame).await;
        assert_eq!(taken, Err(Declined::Busy));
        taken
    });
    let entries = attempt([enter(1, How::Save)]);
    let (progress, frame) = join(left.attempt(entries), declining).await;
    let waited = binding.now().saturating_sub(asked);
    assert_eq!(progress, None);
    assert_eq!(frame.header.message, ATTEMPT);
    assert!(waited < PATIENCE, "the attempt ended after {waited:?}");
    assert!(reading.is_quiet());
}

/// A silo that remembers a grain on the one that sends it an attempt asks the
/// directory again, as the sender knows better, and runs the attempt if the
/// grain may live here. So it does for entries it cannot decode.
pub async fn attempts_from_a_former_holder_run<H: Harness>(binding: H::Binding) {
    let cases = [
        (enter(2, How::Save), settled(2)),
        (unknown(2), held(None, 2, Unrunnable::Undecodable)),
    ];
    for (entry, progress) in cases {
        let (mut reading, site) = Reading::alone::<H>(binding.clone(), Terms::PLAIN);
        site.lend(KEY).await;
        site.post(KEY, 1, How::Save).await;
        assert_eq!(reading.told().await.header.kind, Kind::Send);
        site.reclaim().await;
        site.asked(7, &attempt([entry])).await;
        assert_eq!(reading.answer(7).await, Some(progress));
    }
}

/// A silo that refuses an attempt or never answers it may not have the grain
/// any more, so the next attempt asks the directory where it lives.
pub async fn attempts_without_an_answer_look_for_their_grain<H: Harness>(binding: H::Binding) {
    let terms = Terms {
        patience: Duration::from_secs(1),
        ..Terms::PLAIN
    };
    for taken in [Err(Declined::Busy), Ok(())] {
        let (mut reading, site) = Reading::alone::<H>(binding.clone(), terms);
        site.lend(KEY).await;
        let entries = attempt([enter(1, How::Save)]);
        let taking = reading.taking(async |_| taken);
        let (progress, _) = join(site.attempt(entries.clone()), taking).await;
        assert_eq!(progress, None);
        site.reclaim().await;
        assert_eq!(site.attempt(entries).await, Some(settled(1)));
    }
}

/// An attempt that the link refuses ends at once and runs nowhere, and
/// is not sent again. After it, and after one that nobody waits for any more as
/// the link decides, a call to the same grain and a drain wait for nothing.
pub async fn attempts_a_link_refuses_leave_nothing<H: Harness>(binding: H::Binding) {
    for (dropped, leaves) in [(false, false), (true, false), (true, true)] {
        let terms = Terms {
            gated: true,
            ..Terms::PLAIN
        };
        let (mut reading, [left, right]) =
            Reading::open::<H, 2>(binding.clone(), [LEFT, RIGHT], terms);
        right.post(KEY, 1, How::Save).await;
        let asked = binding.now();
        {
            let attempting = pin!(left.attempt(attempt([enter(2, How::Save)])));
            let (decide, attempting) = match select(attempting, pin!(reading.leaving())).await {
                Either::Left(_) => unreachable!("the attempt ended before the link decided"),
                Either::Right(held) => held,
            };
            let _link_gone = <H::Binding as Binding>::Channels::try_send(&decide, leaves);
            if !dropped {
                assert_eq!(attempting.await, None);
            }
        }
        if leaves {
            reading.gate(true).await;
        }
        let crossing = async {
            reading.gate(true).await;
            reading.gate(true).await;
        };
        let (numbers, ()) = join(left.numbers(KEY), crossing).await;
        let expected = if leaves {
            alloc::vec![1, 2]
        } else {
            alloc::vec![1]
        };
        assert_eq!(numbers, Some(expected));
        assert_eq!(
            left.running.drain(DrainConfig::default()).await,
            Drained::default()
        );
        let waited = binding.now().saturating_sub(asked);
        assert!(waited < PATIENCE, "all of it took {waited:?}");
        let _none_lost = reading.ran();
    }
}

/// An attempt that is larger than a frame may be does not leave, while one of
/// that size runs: whoever makes attempts can tell from
/// [`Attempt::added`] how much fits. One with a single entry is held, unless
/// that expired, and nobody knows how one of several fared.
pub async fn attempts_too_large_for_a_link_do_not_leave<H: Harness>(binding: H::Binding) {
    let (mut reading, [left, right]) = Reading::open::<H, 2>(binding, [LEFT, RIGHT], Terms::PLAIN);
    right.post(KEY, 1, How::Save).await;
    let fits = DEFAULT_FRAME_LIMIT - Attempt::<Vec<u8>>::added(1);
    let of = |size| Entry {
        payload: alloc::vec![0; size],
        ..unknown(2)
    };
    let expired = Entry {
        ttl: Some(Duration::ZERO),
        ..of(fits + 1)
    };
    let undecodable = held(None, 2, Unrunnable::Undecodable);
    assert_eq!(left.attempt(attempt([of(fits)])).await, Some(undecodable));
    let oversized = held(None, 2, Unrunnable::Oversized);
    let single = attempt([of(fits + 1)]);
    assert_eq!(left.attempt(single).await, Some(oversized));
    let nothing = Some(Progress::default());
    assert_eq!(left.attempt(attempt([expired])).await, nothing);
    let several = attempt([of(fits), unknown(3)]);
    assert_eq!(left.attempt(several).await, None);
    assert_eq!(reading.ran(), [1]);
}
