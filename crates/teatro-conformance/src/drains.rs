//! Scenarios for what a drain waits for that pinned, pooled and stateless
//! grains took: on a silo of their own, whose turns begin by telling the
//! test and end when it says so.

use alloc::boxed::Box;
use alloc::vec::Vec;
use core::any::Any;
use core::fmt;
use core::future::Future;
use core::future::ready;
use core::num::NonZeroUsize;
use core::pin::pin;
use core::time::Duration;

use derive_where::derive_where;
use futures_util::future::Either;
use futures_util::future::join;
use futures_util::future::join_all;
use futures_util::future::select;
use teatro::Accepts;
use teatro::Anywhere;
use teatro::CallError;
use teatro::Grain;
use teatro::GrainId;
use teatro::GrainInterface;
use teatro::LocalCallInto;
use teatro::LocalHandle;
use teatro::LocalMessenger;
use teatro::LocalQuery;
use teatro::Message;
use teatro::NoReply;
use teatro::Outcome;
use teatro::Pinned;
use teatro::Refusal;
use teatro::Remote;
use teatro::Stateless;
use teatro::Virtual;
use teatro::Worker;
use teatro::runtime::Fingerprint;
use teatro::system::Advertise;
use teatro::system::Claim;
use teatro::system::ClaimNumber;
use teatro::system::Claimed;
use teatro::system::Continuation;
use teatro::system::Eligible;
use teatro::system::Hosting;
use teatro::system::Kind as FrameKind;
use teatro::system::Publish;
use teatro::system::Receive;
use teatro::system::Sharing;
use teatro::system::Spawn;
use teatro::system::SpawnApi;
use teatro::system::StoreApi;
use teatro::system::Wanted;
use teatro::system::topic::Subscribe;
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
use teatro_silo::Due;
use teatro_silo::Fired;
use teatro_silo::Host;
use teatro_silo::HostConfig;
use teatro_silo::LocalTask;
use teatro_silo::MemoryStore;
use teatro_silo::PoolConfig;
use teatro_silo::Running;
use teatro_silo::Silo;
use teatro_silo::SiloConfig;
use teatro_silo::SpawnLocal;
use teatro_silo::Standalone;
use teatro_silo::Undeliverable;
use teatro_silo::local;

use super::Add;
use super::Advertises;
use super::BUS;
use super::BusApi;
use super::Busy;
use super::Count;
use super::CounterApi;
use super::CounterReminders;
use super::Ear;
use super::FENCE_MARGIN;
use super::Gated;
use super::Get;
use super::HELD;
use super::Hang;
use super::Harness;
use super::Kit;
use super::KitFrame;
use super::KitInbox;
use super::KitPeer;
use super::KitReceipt;
use super::LEFT;
use super::LOOKED_UP;
use super::LOST_TO_DRAIN;
use super::LastReport;
use super::Listen;
use super::Note;
use super::Outage;
use super::POOL;
use super::PoolApi;
use super::REMINDER_PERIOD;
use super::RESPONSE_TIMEOUT;
use super::RETIRING;
use super::RIGHT;
use super::Reported;
use super::Role;
use super::SaveGate;
use super::Sense;
use super::Sought;
use super::SpawnGate;
use super::THIRD;
use super::TIGHT_SPAWNER;
use super::Tallied;
use super::TallyApi;
use super::TickCounters;
use super::Tight;
use super::Total;
use super::Tuning;
use super::WorkerApi;
use super::add_one;
use super::adding;
use super::advertised;
use super::ask;
use super::claim_as;
use super::claims_as;
use super::count;
use super::counter_key;
use super::directory;
use super::directory_as;
use super::disarm;
use super::drain_fully;
use super::draining_cluster;
use super::eventually;
use super::fenced_config;
use super::from_right;
use super::gated_lone_silo;
use super::held_turn;
use super::hold_the_spawner;
use super::hosted;
use super::leased_cluster;
use super::reply;
use super::spawn_gate;
use super::started;
use super::steered_cluster;
use super::tick;
use super::time;
use super::tuned_cluster;
use super::watched_draining;

pub(crate) mod cuts;
pub(crate) mod handover;
pub(crate) mod ingress;
pub(crate) mod last_host;
pub(crate) mod last_silo;
pub(crate) mod one_silo;
pub(crate) mod outcomes;
pub(crate) mod releasing;
pub(crate) mod retiring;
pub(crate) mod windows;

pub use last_silo::last_silos_give_up_outcomes_past_their_window;
pub use last_silo::last_silos_hand_outcomes_to_their_grains;
pub use last_silo::last_silos_that_drain_at_once_hand_over_outcomes;
pub use last_silo::silos_joining_as_the_last_one_drains_take_its_outcomes;
pub use outcomes::drains_after_one_cut_short_hand_over_its_outcomes;
pub use outcomes::drains_end_although_outcomes_go_on_calling;
pub use outcomes::drains_hand_outcomes_to_grains_gone_idle;
pub use outcomes::drains_hand_outcomes_to_grains_other_than_the_caller;
pub use outcomes::drains_hand_outcomes_to_grains_that_retired;
pub use outcomes::drains_hand_over_the_outcomes_of_calls_outcomes_make;
pub use outcomes::drains_past_their_window_give_up_later_outcomes;
pub use outcomes::drains_report_turns_on_outcomes_the_store_refused;

/// Suite message `kit.quay.moor`: tell the test that turn `ship` began,
/// wait until it lets it end, then send `onward` one way to the pinned
/// grain of its key.
#[derive(Debug, Message)]
#[message(name = "kit.quay.moor", reply = u32)]
pub struct Moor {
    ship: u32,
    gate: Berth,
    onward: Option<Box<(u32, Self)>>,
}

/// The channels a [`Moor`] carries, type-erased so that the message does not
/// name the binding: where its turn tells the test, and where the test lets
/// it end.
#[derive_where(Debug)]
#[derive_where(skip_inner)]
struct Berth(Box<dyn Any>);

type Sender<B, T> = <<B as Binding>::Channels as Channels>::Sender<T>;
type Receiver<B, T> = <<B as Binding>::Channels as Channels>::Receiver<T>;

/// Grains pinned per key.
#[teatro::interface(name = "kit.quay.dock", version = 1, key = u32, placement = Anywhere)]
pub trait DockApi {
    #[accepts]
    fn moor(_: Moor);
    /// Suite message `kit.quay.logged`: the outcome of a [`Moor`], which the
    /// grain keeps.
    fn logged(ship: Option<u32>);
    /// Suite message `kit.quay.log`: the last outcome kept.
    #[query]
    fn log() -> Option<u32>;
    #[accepts]
    fn landed(_: Landed);
}

impl Outcome<Moor> for Logged {
    type Context = ();
}

impl From<((), Result<u32, CallError>)> for Logged {
    fn from(((), moored): ((), Result<u32, CallError>)) -> Self {
        Self { ship: moored.ok() }
    }
}

/// Suite message `kit.quay.landed`: the outcome of a [`Moor`], which any grain
/// tells the test of.
#[derive(Debug, Message)]
#[message(name = "kit.quay.landed", reply = ())]
pub struct Landed {
    ship: Option<u32>,
}

impl Outcome<Moor> for Landed {
    type Context = ();
}

impl From<((), Result<u32, CallError>)> for Landed {
    fn from(((), moored): ((), Result<u32, CallError>)) -> Self {
        Self { ship: moored.ok() }
    }
}

/// Virtual grains.
#[teatro::interface(name = "kit.quay.buoy", version = 1, key = u32, placement = Anywhere)]
pub trait BuoyApi {
    #[accepts]
    fn landed(_: Landed);
}

/// Pools of one member.
#[teatro::interface(name = "kit.quay.crane", version = 1, key = u32, placement = Anywhere)]
pub trait CraneApi {
    #[accepts]
    fn moor(_: Moor);
}

/// Stateless grains.
#[teatro::interface(name = "kit.quay.temp", version = 1, key = u32, placement = Worker)]
pub trait TempApi {
    #[accepts]
    #[query]
    fn moor(_: Moor);
    #[accepts]
    #[query]
    fn landed(_: Landed);
}

/// A pinned grain.
#[derive(Debug, Default, teatro::LocalDispatch)]
pub struct Dock {
    logged: Option<u32>,
}

impl Grain for Dock {
    type Interface = DockApi;
    type Error = NoReply;
}

impl Pinned for Dock {}

impl<B: Binding + SpawnLocal> LocalHandle<Moor, Cx<Quay<B>, DockApi>> for Dock {
    async fn handle(&mut self, moor: Moor, cx: &mut Cx<Quay<B>, DockApi>) -> Result<u32, NoReply> {
        let Moor { ship, gate, onward } = moor;
        berth::<B>(ship, gate).await?;
        if let Some(onward) = onward {
            let (to, moor) = *onward;
            LocalMessenger::send(cx, &GrainId::<DockApi>::new(to), moor)
                .await
                .map_err(|_undelivered| NoReply)?;
        }
        Ok(ship)
    }
}

impl<C> LocalHandle<Logged, C> for Dock {
    fn handle(
        &mut self,
        Logged { ship }: Logged,
        _: &mut C,
    ) -> impl Future<Output = Result<(), NoReply>> {
        self.logged = ship;
        ready(Ok(()))
    }
}

impl<C> LocalQuery<Log, C> for Dock {
    fn query(&self, Log: Log, _: &mut C) -> impl Future<Output = Result<Option<u32>, NoReply>> {
        ready(Ok(self.logged))
    }
}

impl<B: Binding> LocalHandle<Landed, Cx<Quay<B>, DockApi>> for Dock {
    fn handle(
        &mut self,
        Landed { ship }: Landed,
        cx: &mut Cx<Quay<B>, DockApi>,
    ) -> impl Future<Output = Result<(), NoReply>> {
        cx.silo().ashore(ship);
        ready(Ok(()))
    }
}

/// The member of a pool.
#[derive(Debug, Default, teatro::LocalDispatch)]
pub struct Crane;

impl Grain for Crane {
    type Interface = CraneApi;
    type Error = NoReply;
}

impl Pinned for Crane {}

impl<B: Binding> LocalHandle<Moor, Cx<Quay<B>, CraneApi>> for Crane {
    async fn handle(
        &mut self,
        Moor { ship, gate, .. }: Moor,
        _: &mut Cx<Quay<B>, CraneApi>,
    ) -> Result<u32, NoReply> {
        berth::<B>(ship, gate).await
    }
}

/// A stateless grain.
#[derive(Debug, Default, teatro::LocalDispatch)]
pub struct Temp;

impl Grain for Temp {
    type Interface = TempApi;
    type Error = NoReply;
}

impl Stateless for Temp {}

impl<B: Binding> LocalQuery<Moor, Cx<Quay<B>, TempApi>> for Temp {
    async fn query(
        &self,
        Moor { ship, gate, .. }: Moor,
        _: &mut Cx<Quay<B>, TempApi>,
    ) -> Result<u32, NoReply> {
        berth::<B>(ship, gate).await
    }
}

impl<B: Binding> LocalQuery<Landed, Cx<Quay<B>, TempApi>> for Temp {
    fn query(
        &self,
        Landed { ship }: Landed,
        cx: &mut Cx<Quay<B>, TempApi>,
    ) -> impl Future<Output = Result<(), NoReply>> {
        cx.silo().ashore(ship);
        ready(Ok(()))
    }
}

/// A virtual grain.
#[derive(Debug, Default, Clone, teatro::LocalDispatch)]
pub struct Buoy;

impl Grain for Buoy {
    type Interface = BuoyApi;
    type Error = NoReply;
}

impl Virtual for Buoy {}

impl<B: Binding> LocalHandle<Landed, Cx<Quay<B>, BuoyApi>> for Buoy {
    fn handle(
        &mut self,
        Landed { ship }: Landed,
        cx: &mut Cx<Quay<B>, BuoyApi>,
    ) -> impl Future<Output = Result<(), NoReply>> {
        cx.silo().ashore(ship);
        ready(Ok(()))
    }
}

/// Tell the test that turn `ship` began, and wait until it lets it end.
async fn berth<B: Binding>(ship: u32, gate: Berth) -> Result<u32, NoReply> {
    let gate = gate.0.downcast::<(Sender<B, u32>, Receiver<B, ()>)>();
    let (begun, mut release) = *gate.map_err(|_other_binding| NoReply)?;
    let _test_gone = B::Channels::try_send(&begun, ship);
    let _released_or_gone: Option<()> = B::Channels::recv(&mut release).await;
    Ok(ship)
}

/// Where a [`Winch`] tells that it holds a task, and where it is let go.
type Hoist<B> = (Sender<B, ()>, Receiver<B, ()>);

/// The spawner of the silo, which holds the first task it is handed, and
/// takes no other meanwhile, when it has a `Hoist`.
#[derive(teatro::LocalDispatch)]
pub struct Winch<B: Binding>(Option<Hoist<B>>);

impl<B: Binding> fmt::Debug for Winch<B> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("Winch")
    }
}

impl<B: Binding> Grain for Winch<B> {
    type Interface = SpawnApi<LocalTask>;
    type Error = NoReply;
}

impl<B: Binding> Pinned for Winch<B> {}

impl<B: Binding + SpawnLocal> LocalHandle<Spawn<LocalTask>, Cx<Quay<B>, SpawnApi<LocalTask>>>
    for Winch<B>
{
    async fn handle(
        &mut self,
        Spawn(task): Spawn<LocalTask>,
        cx: &mut Cx<Quay<B>, SpawnApi<LocalTask>>,
    ) -> Result<(), NoReply> {
        if let Some((held, mut release)) = self.0.take() {
            let _test_gone = B::Channels::try_send(&held, ());
            let _released_or_gone: Option<()> = B::Channels::recv(&mut release).await;
        }
        let offered = cx.silo().binding().offer_local(task).await;
        offered.map_err(|_task| NoReply)
    }
}

/// A silo without a network that hosts them.
pub struct Quay<B: Binding> {
    binding: B,
    config: SiloConfig,
    spawner: Host<SpawnApi<LocalTask>, Self>,
    docks: Host<DockApi, Self>,
    cranes: Host<CraneApi, Self>,
    temps: Host<TempApi, Self>,
    buoys: Host<BuoyApi, Self>,
    store: Host<StoreApi<Buoy>, Self>,
    shore: Sender<B, Option<u32>>,
}

impl<B: Binding> Quay<B> {
    /// Tell the test which ship landed.
    fn ashore(&self, ship: Option<u32>) {
        let _test_gone = B::Channels::try_send(&self.shore, ship);
    }
}

impl<B: Binding> fmt::Debug for Quay<B> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("Quay")
    }
}

impl<B: Binding> Silo for Quay<B> {
    type Binding = B;
    type Cluster = Standalone;

    fn binding(&self) -> &B {
        &self.binding
    }

    fn config(&self) -> &SiloConfig {
        &self.config
    }
}

teatro_silo::routes!(impl<B: Binding> Quay<B> {
    SpawnApi<LocalTask> => spawner,
    DockApi => docks,
    CraneApi => cranes,
    TempApi => temps,
    BuoyApi => buoys,
    StoreApi<Buoy> => store,
});

/// The key the scenarios moor at, and that of another pinned grain.
const HERE: u32 = 1;
const THERE: u32 = 2;
/// A key no pinned grain has.
const NOWHERE: u32 = 3;

/// Which grain of a [`Quay`] a scenario sends to.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Kind {
    Pinned,
    Pooled,
    Stateless,
}

/// The test's side of a [`Quay`].
struct Port<B: Binding> {
    client: Client<Quay<B>>,
    running: Running<Quay<B>>,
    telling: Sender<B, u32>,
    begun: Receiver<B, u32>,
    /// The ships whose [`Landed`] a grain took.
    ashore: Receiver<B, Option<u32>>,
}

/// Lets a turn end.
type Release<B> = Sender<B, ()>;

impl<B: Binding + SpawnLocal> Port<B> {
    fn open(binding: B) -> Self {
        Self::hoisting(binding, HostConfig::default(), None)
    }

    /// [`open`](Self::open), with a spawner hosted as `config` says that holds
    /// a task at `hoist`, when given.
    fn hoisting(binding: B, spawner: HostConfig, hoist: Option<Hoist<B>>) -> Self {
        Self::hosting(binding, |boot| local::pin_all(boot, spawner, Winch(hoist)))
    }

    /// [`open`](Self::open), with the spawner that `spawner` hosts.
    fn hosting(
        binding: B,
        spawner: impl FnOnce(&mut Boot<Quay<B>>) -> Host<SpawnApi<LocalTask>, Quay<B>>,
    ) -> Self {
        let mut boot = Boot::new();
        let config = HostConfig::default;
        let pool = PoolConfig::builder().members(NonZeroUsize::MIN).build();
        let (shore, ashore) = B::Channels::channel(Capacity::Unbounded);
        let silo: &'static Quay<B> = Box::leak(Box::new(Quay {
            binding,
            config: SiloConfig::builder()
                .response_timeout(RESPONSE_TIMEOUT)
                .build(),
            spawner: spawner(&mut boot),
            docks: local::pin(
                &mut boot,
                config(),
                [(HERE, Dock::default()), (THERE, Dock::default())],
            ),
            cranes: local::pool::<Crane, _>(&mut boot, pool, [HERE]),
            temps: local::host_stateless::<Temp, _>(&mut boot, config()),
            buoys: local::host_virtual::<Buoy, _>(&mut boot, config()),
            store: local::pin_all(&mut boot, config(), MemoryStore::default()),
            shore,
        }));
        let running = started(boot.start(silo));
        let (telling, begun) = B::Channels::channel(Capacity::Unbounded);
        Self {
            client: Client::new(silo),
            running,
            telling,
            begun,
            ashore,
        }
    }

    /// The message of turn `ship`, and what lets that turn end.
    fn ship(&self, ship: u32, onward: Option<(u32, Moor)>) -> (Moor, Release<B>) {
        let (release, released) = B::Channels::channel::<()>(Capacity::ONE);
        let moor = Moor {
            ship,
            gate: Berth(Box::new((self.telling.clone(), released))),
            onward: onward.map(Box::new),
        };
        (moor, release)
    }

    /// Send `moor` one way to the grain of `kind`.
    async fn post(&self, kind: Kind, moor: Moor) {
        let client = self.client;
        let sent = match kind {
            Kind::Pinned => {
                client
                    .post_local(&GrainId::<DockApi>::new(HERE), moor)
                    .await
            }
            Kind::Pooled => {
                client
                    .post_local(&GrainId::<CraneApi>::new(HERE), moor)
                    .await
            }
            Kind::Stateless => {
                client
                    .post_local(&GrainId::<TempApi>::new(HERE), moor)
                    .await
            }
        };
        assert!(sent.is_ok(), "{kind:?} took no message");
    }

    /// Send turn `ship` one way to the grain of `kind`, and hand back what
    /// lets it end.
    async fn send(&self, kind: Kind, ship: u32) -> Release<B> {
        let (moor, release) = self.ship(ship, None);
        self.post(kind, moor).await;
        release
    }

    /// Run turn `ship` of the pinned grain [`HERE`], whose outcome goes to
    /// `to`.
    async fn call_into<I>(&mut self, ship: u32, to: &GrainId<I>)
    where
        I: GrainInterface<Placement: Remote> + Accepts<Landed>,
        Client<Quay<B>>: LocalCallInto<DockApi, Moor, I, Landed>,
    {
        let (moor, release) = self.ship(ship, None);
        let here = GrainId::new(HERE);
        let called = self.client.call_into(&here, moor, to, ()).await;
        assert!(called.is_ok(), "the grain took no call");
        assert_eq!(self.next().await, Some(ship));
        let_go::<B>(&release);
    }

    /// The number of the next turn to begin.
    async fn next(&mut self) -> Option<u32> {
        B::Channels::recv(&mut self.begun).await
    }
}

fn let_go<B: Binding>(release: &Release<B>) {
    let _turn_gone = B::Channels::try_send(release, ());
}

/// What a drain reports that was cut short and left `unfinished` messages.
pub(super) fn cut_short(unfinished: usize) -> Drained {
    Drained {
        cut_short: true,
        unfinished,
        ..Drained::default()
    }
}

/// A drain waits for the turn that a pinned grain, a pool or a stateless
/// grain runs for a one-way message, and reports the message if the turn goes
/// on. So does every drain after it, and one that runs beside another, until
/// the turn ended.
pub async fn drains_wait_for_turns_nobody_awaits<H: Harness>(binding: H::Binding) {
    for kind in [Kind::Pinned, Kind::Pooled, Kind::Stateless] {
        let mut port = Port::open(binding.clone());
        let release = port.send(kind, 1).await;
        assert_eq!(port.next().await, Some(1));
        let drain = || port.running.drain(DrainConfig::default());
        assert_eq!(drain().await, cut_short(1), "{kind:?}");
        let both = join(drain(), drain()).await;
        assert_eq!(both, (cut_short(1), cut_short(1)), "{kind:?}");
        let_go::<H::Binding>(&release);
        drain_fully(&port.running).await;
    }
}

/// A drain without a window goes on as long as any grain finishes something
/// it counted, although a turn of another outlasts the response timeout.
pub async fn drains_outlast_slow_turns_while_others_finish<H: Harness>(binding: H::Binding) {
    let mut port = Port::open(binding.clone());
    let slow = port.send(Kind::Pooled, 1).await;
    assert_eq!(port.next().await, Some(1));
    let mut releases = Vec::new();
    for ship in 2..=6 {
        releases.push(port.send(Kind::Pinned, ship).await);
    }
    let (drained, ()) = join(port.running.drain(DrainConfig::default()), async {
        for release in &releases {
            binding.sleep(RESPONSE_TIMEOUT / 3).await;
            let_go::<H::Binding>(release);
        }
        let_go::<H::Binding>(&slow);
    })
    .await;
    assert_eq!(drained, Drained::default());
}

/// A drain returns at its window, and reports the messages stateless grains
/// accepted, although their activator waits for room at the spawner. That
/// takes in what its mailbox holds as it hears the drain, which makes room
/// for one message more.
pub async fn drains_end_at_their_window_while_an_activator_waits<H: Harness>(binding: H::Binding) {
    let (held, mut holding) = <H::Binding as Binding>::Channels::channel(Capacity::ONE);
    let (release, released) = <H::Binding as Binding>::Channels::channel(Capacity::ONE);
    let one = HostConfig::builder().mailbox(Capacity::ONE).build();
    let port = Port::hoisting(binding.clone(), one, Some((held, released)));
    let _first = port.send(Kind::Stateless, 1).await;
    assert!(
        <H::Binding as Binding>::Channels::recv(&mut holding)
            .await
            .is_some(),
        "the spawner held no task"
    );
    let _second = port.send(Kind::Stateless, 2).await;
    let (ships, _releases): (Vec<_>, Vec<_>) = (3..=8).map(|ship| port.ship(ship, None)).unzip();
    let waiting = join_all(
        ships
            .into_iter()
            .map(|moor| port.post(Kind::Stateless, moor)),
    );
    let window = DrainConfig::builder().window(Some(RETIRING)).build();
    let started = binding.now();
    let (_, drained) = join(waiting, async {
        let drained = port.running.drain(window).await;
        let took = binding.now().saturating_sub(started);
        assert!(took < RESPONSE_TIMEOUT, "the drain took {took:?}");
        let_go::<H::Binding>(&release);
        drained
    })
    .await;
    assert!(drained.cut_short, "{drained:?}");
    assert!(drained.unfinished >= 2, "{drained:?}");
}

/// A drain waits for the messages queued behind a running turn: each runs
/// before it returns.
pub async fn drains_wait_for_what_pinned_grains_queue<H: Harness>(binding: H::Binding) {
    for kind in [Kind::Pinned, Kind::Pooled] {
        let mut port = Port::open(binding.clone());
        let mut releases = Vec::new();
        for ship in 1..=3 {
            releases.push(port.send(kind, ship).await);
        }
        assert_eq!(port.next().await, Some(1));
        let mut drain = pin!(port.running.drain(DrainConfig::default()));
        for (release, ship) in releases.iter().zip(2..=3) {
            let_go::<H::Binding>(release);
            let begun = pin!(<H::Binding as Binding>::Channels::recv(&mut port.begun));
            match select(drain.as_mut(), begun).await {
                Either::Left((drained, _)) => {
                    unreachable!("{kind:?}: {drained:?} before message {ship} ran")
                }
                Either::Right((begun, _)) => assert_eq!(begun, Some(ship)),
            }
        }
        let_go::<H::Binding>(&releases[2]);
        let drained = drain.await;
        assert_eq!(drained, Drained::default(), "{kind:?}");
    }
}

/// A drain whose window passes reports every one-way message a pinned grain,
/// a pool or stateless grains still run or queue, and takes none away: each
/// runs later, and a second drain waits for them.
pub async fn drains_past_their_window_report_what_pinned_grains_queue<H: Harness>(
    binding: H::Binding,
) {
    for kind in [Kind::Pinned, Kind::Pooled, Kind::Stateless] {
        let mut port = Port::open(binding.clone());
        let mut releases = Vec::new();
        for ship in 1..=3 {
            releases.push(port.send(kind, ship).await);
        }
        assert_eq!(port.next().await, Some(1));
        let window = DrainConfig::builder().window(Some(RETIRING)).build();
        let drained = port.running.drain(window).await;
        assert_eq!(drained, cut_short(3), "{kind:?}");
        for release in &releases {
            let_go::<H::Binding>(release);
        }
        drain_fully(&port.running).await;
        assert_eq!((port.next().await, port.next().await), (Some(2), Some(3)));
    }
}

/// How often a message is sent on, more often than turns run while a drain
/// goes on.
const LEGS: u32 = 500;

/// A pinned grain that keeps sending to itself, or two that send to each
/// other, hold no drain up, but it reports the message they had as it
/// returned.
pub async fn drains_report_what_pinned_grains_send_after_they_counted<H: Harness>(
    binding: H::Binding,
) {
    for there in [HERE, THERE] {
        let mut port = Port::open(binding.clone());
        let mut releases = Vec::new();
        let mut onward = None;
        for leg in (1..=LEGS).rev() {
            let (moor, release) = port.ship(leg, onward.take());
            releases.push(release);
            onward = Some((if leg % 2 == 0 { there } else { HERE }, moor));
        }
        let Some((_, first)) = onward else {
            unreachable!("there are legs");
        };
        port.post(Kind::Pinned, first).await;
        assert_eq!(port.next().await, Some(1));
        let sailing = async {
            while let Some(release) = releases.pop() {
                let_go::<H::Binding>(&release);
                let begun = <H::Binding as Binding>::Channels::recv(&mut port.begun).await;
                assert!(begun.is_some(), "no leg follows");
            }
        };
        let drain = pin!(port.running.drain(DrainConfig::default()));
        let Either::Left((drained, _)) = select(drain, pin!(sailing)).await else {
            unreachable!("the drain waited for every leg");
        };
        assert!(!drained.cut_short, "sent to {there}: {drained:?}");
        assert!(drained.unfinished > 0, "sent to {there}: {drained:?}");
        assert!(!drained.is_clean(), "sent to {there}: {drained:?}");
    }
}

/// How many reminders the idle silo keeps firing.
const REMINDERS: u32 = 20;

/// A silo that hosts everything the suite does, and was used but is asked
/// nothing as it drains, drains cleanly, although its lease is renewed and
/// its reminders fire all the while. The outcome of a firing asks again where
/// its grain lives several times within its response timeout, or it would be
/// given up as the grain moves.
pub async fn idle_silos_drain_cleanly<H: Harness>(binding: H::Binding) {
    let config = ClusterConfig::builder()
        .renew_every(Duration::from_millis(5))
        .fenced_retry(Duration::from_millis(5))
        .build();
    let (left, right, running) =
        draining_cluster::<H>(binding.clone(), Role::Host, Role::Host, None, config);
    let (left, right) = (Client::new(left), Client::new(right));
    advertised(&binding, left).await;
    let first = 700;
    for key in first..first + REMINDERS {
        let beat = Duration::from_millis(1);
        time(right, key, "beat", adding(beat, Some(beat), 1)).await;
    }
    let (stream, key) = (61, 720);
    assert_eq!(
        ask::<_, CounterApi, _>(right, key, Listen { stream }).await,
        Ok(true)
    );
    tick(right, stream, 3).await;
    let heard = || async { ask::<_, WorkerApi, _>(right, key, Total).await == Ok(3) };
    assert!(eventually(&binding, heard).await, "the item did not arrive");
    assert_eq!(ask::<_, PoolApi, _>(right, POOL, Count).await, Ok(1));
    assert_eq!(ask::<_, BusApi, _>(right, BUS, Sense).await, Ok(BUS * 10));
    let fired = || async { count(right, first).await.is_ok_and(|n| n > 0) };
    assert!(eventually(&binding, fired).await, "no reminder fired");
    drain_fully(&running).await;
}

/// The counter that lives on [`RIGHT`], whose frames the test reads.
const AWAY: u32 = 731;

/// What a scenario with a peer it plays itself runs on: the silo that
/// drains, and the frames it sends to [`RIGHT`].
type Outbound<B> = (Client<Kit<B>>, Running<Kit<B>>, KitInbox<B>, KitInbox<B>);

/// A silo that knows counter [`AWAY`] to live on [`RIGHT`], and lets
/// `in_flight` requests be on their way there at once.
async fn outbound<H: Harness>(binding: &H::Binding, in_flight: Capacity) -> Outbound<H::Binding> {
    outbound_with::<H>(binding, in_flight, Tuning::LOOSE).await
}

/// [`outbound`], the silo tuned as `tuning` says.
async fn outbound_with<H: Harness>(
    binding: &H::Binding,
    in_flight: Capacity,
    tuning: Tuning,
) -> Outbound<H::Binding> {
    let config = ClusterConfig::builder()
        .in_flight(in_flight)
        .fenced_retry(Duration::from_millis(5))
        .build();
    let gates = (None, None, None, None, None);
    let role = Role::Host;
    let ((left, right, third), running) =
        watched_draining::<H>(binding.clone(), role, config, tuning, gates);
    let client = Client::new(left);
    claim_as(client, RIGHT, AWAY).await;
    (client, running, right, third)
}

/// Send counter [`AWAY`] a one-way message, and hand back where the frame's
/// sender hears whether [`RIGHT`] took it.
async fn afloat<B: Binding + SpawnLocal>(
    client: Client<Kit<B>>,
    right: &mut KitInbox<B>,
) -> Option<KitReceipt<B>> {
    let sent = client
        .post_local(&GrainId::<CounterApi>::new(AWAY), Add(1))
        .await;
    assert!(sent.is_ok(), "no link took the message");
    next_send::<B>(right).await
}

/// Where the sender of the next one-way frame to [`RIGHT`] hears whether it
/// was taken.
async fn next_send<B: Binding>(right: &mut KitInbox<B>) -> Option<KitReceipt<B>> {
    next_of::<B>(right, FrameKind::Send).await
}

/// Where the sender of the next frame of `kind` to [`RIGHT`] hears whether it
/// was taken. Those of other kinds before it are.
async fn next_of<B: Binding>(right: &mut KitInbox<B>, kind: FrameKind) -> Option<KitReceipt<B>> {
    while let Some((Receive { frame, .. }, receipt)) = B::Channels::recv(right).await {
        if frame.header.kind == kind {
            return Some(receipt);
        }
        let _sender_gone = B::Channels::try_send(&receipt, Ok(None));
    }
    None
}

/// A drain waits for the one-way message a link took until the peer did,
/// whether or not the silo bounds how many are on their way.
pub async fn drains_wait_until_peers_took_what_links_carry<H: Harness>(binding: H::Binding) {
    for in_flight in [Capacity::ONE, Capacity::Unbounded] {
        let (client, running, mut right, _third) = outbound::<H>(&binding, in_flight).await;
        let receipt = afloat(client, &mut right).await;
        assert!(receipt.is_some(), "no frame left");
        let drained = running.drain(DrainConfig::default()).await;
        assert!(drained.cut_short, "{in_flight:?}: {drained:?}");
        if let Some(receipt) = receipt {
            let _sender_gone = <H::Binding as Binding>::Channels::try_send(&receipt, Ok(None));
        }
        drain_fully(&running).await;
    }
}

/// A one-way message whose peer declines it as fenced while a drain waits is
/// sent again before the drain returns, however often that happens.
pub async fn drains_send_again_what_peers_decline_meanwhile<H: Harness>(binding: H::Binding) {
    let (client, running, mut right, _third) =
        outbound::<H>(&binding, Capacity::from_const(8)).await;
    let first = afloat(client, &mut right).await;
    let mut drain = pin!(running.drain(DrainConfig::default()));
    let mut receipt = first;
    for time in 1..=2 {
        let Some(declined) = receipt.take() else {
            unreachable!("the frame left {time} times");
        };
        let lapse = Err(Declined::Fenced(Duration::from_millis(1)));
        let _sender_gone = <H::Binding as Binding>::Channels::try_send(&declined, lapse);
        match select(drain.as_mut(), pin!(next_send::<H::Binding>(&mut right))).await {
            Either::Left((drained, _)) => {
                unreachable!("{drained:?} before the message left again, time {time}")
            }
            Either::Right((again, _)) => receipt = again,
        }
    }
    if let Some(receipt) = receipt {
        let _sender_gone = <H::Binding as Binding>::Channels::try_send(&receipt, Ok(None));
    }
    let drained = drain.await;
    assert_eq!(drained, Drained::default());
}

/// A silo drains while it offers an item to a subscriber that never answers,
/// and a peer takes a one-way message only after the drain stopped waiting for
/// the item: the drain still waited for the message.
///
/// Breaks when an item that cannot be delivered ends the wait for what links
/// carry.
pub async fn drains_wait_for_what_links_carry_despite_a_stuck_item<H: Harness>(
    binding: H::Binding,
) {
    const STREAM: u32 = 62;
    // Later than the drain stops waiting for the item, and sooner than it stops
    // waiting for the message, which it begins to do only then.
    let late = RESPONSE_TIMEOUT * 3 / 2;
    let patient = Tuning {
        delivery_attempts: Capacity::Unbounded,
        ..Tuning::LOOSE
    };
    let (client, running, mut right, _third) =
        outbound_with::<H>(&binding, Capacity::Unbounded, patient).await;
    let subscribe = Subscribe {
        subscriber: AWAY,
        context: STREAM,
    };
    let kept = ask::<_, TickCounters, _>(client, STREAM, subscribe).await;
    assert_eq!(kept, Ok(()));
    tick(client, STREAM, 3).await;
    let offer = <H::Binding as Binding>::Channels::recv(&mut right).await;
    let Some((Receive { frame, .. }, taken)) = offer else {
        unreachable!("the item was not offered");
    };
    assert!(matches!(frame.header.kind, FrameKind::Call(_)));
    assert_eq!(
        <H::Binding as Binding>::Channels::try_send(&taken, Ok(None)),
        Ok(())
    );
    let Some(receipt) = afloat(client, &mut right).await else {
        unreachable!("no frame left");
    };

    let began = binding.now();
    let peer = async {
        // It takes every further offer at once, and answers none.
        let offers = next_send::<H::Binding>(&mut right);
        let message = async {
            binding.sleep(late).await;
            let _sender_gone = <H::Binding as Binding>::Channels::try_send(&receipt, Ok(None));
        };
        join(offers, message).await;
    };
    let drain = running.drain(DrainConfig::default());
    let drained = match select(pin!(drain), pin!(peer)).await {
        Either::Left((drained, _)) => drained,
        Either::Right(((), _)) => unreachable!("another message left"),
    };
    let took = binding.now().saturating_sub(began);
    assert_eq!(drained, cut_short(1));
    assert!(took >= late, "the drain gave the message up after {took:?}");
}

/// A frame that its link never settles holds a drain up until its window, or
/// for a response timeout without one, and the drain says that it was cut
/// short.
pub async fn drains_are_cut_short_by_frames_no_link_settles<H: Harness>(binding: H::Binding) {
    let (client, running, mut right, _third) =
        outbound::<H>(&binding, Capacity::from_const(8)).await;
    let never = afloat(client, &mut right).await;
    for window in [Some(RETIRING), None] {
        let started = binding.now();
        let drained = running
            .drain(DrainConfig::builder().window(window).build())
            .await;
        let took = binding.now().saturating_sub(started);
        let left = window.unwrap_or(RESPONSE_TIMEOUT);
        assert_eq!(drained, cut_short(0), "{window:?}");
        assert!(took >= left, "{window:?}: the drain gave up after {took:?}");
        assert!(took < left + RESPONSE_TIMEOUT, "{window:?}: {took:?}");
    }
    drop(never);
}

/// A drain without a window returns although an activation ended before it
/// while its activator's mailbox stayed full for longer than the response
/// timeout: the activator hears of that end all the same.
pub async fn drains_return_although_an_activator_was_busy_as_a_grain_retired<H: Harness>(
    binding: H::Binding,
) {
    let (holds, asked) = <H::Binding as Binding>::Channels::channel(Capacity::ONE);
    let (entered, mut held) = <H::Binding as Binding>::Channels::channel(Capacity::ONE);
    let (unhold, release) = <H::Binding as Binding>::Channels::channel(Capacity::ONE);
    let spawns = SpawnGate {
        holds: asked,
        entered,
        release,
    };
    let tuning = Tuning {
        tight: Tight {
            activator: Capacity::ONE,
            spawner: Capacity::ONE,
            ..Tight::LOOSE
        },
        ..Tuning::LOOSE
    };
    let (_left, right, running) = steered_cluster::<H>(
        binding.clone(),
        (Role::Host, Role::Host),
        Some(RETIRING / 5),
        ClusterConfig::default(),
        tuning,
        (None, (None, None), None, None, Some(spawns)),
    );
    let right = Client::new(right);
    assert_eq!(ask::<_, CounterApi, _>(right, 740, Add(1)).await, Ok(1));
    let _spawner_gone = <H::Binding as Binding>::Channels::try_send(&holds, ());
    let ids: Vec<_> = (741..750).map(GrainId::<CounterApi>::new).collect();
    let posts = join_all(ids.iter().map(|to| right.post_local(to, Add(1))));
    let (_posted, ()) = join(posts, async {
        let _held: Option<()> = <H::Binding as Binding>::Channels::recv(&mut held).await;
        binding.sleep(RESPONSE_TIMEOUT * 2).await;
        let _spawner_gone = <H::Binding as Binding>::Channels::try_send(&unhold, ());
    })
    .await;
    let drain = pin!(running.drain(DrainConfig::default()));
    let patience = pin!(binding.sleep(RESPONSE_TIMEOUT * 4));
    let returned = matches!(select(drain, patience).await, Either::Left(_));
    assert!(returned, "the drain waits for a grain that ended before it");
}

/// A drain without a window whose response timeout passes as the message it
/// waited for to be sent again left says that it was cut short: it does not
/// wait for that message to be taken.
pub async fn drains_are_cut_short_when_their_time_passes_as_a_message_leaves<H: Harness>(
    binding: H::Binding,
) {
    let (client, running, mut right, _third) =
        outbound::<H>(&binding, Capacity::from_const(8)).await;
    let Some(declined) = afloat(client, &mut right).await else {
        unreachable!("no frame left");
    };
    let lapse = Err(Declined::Fenced(RESPONSE_TIMEOUT / 4));
    let _sender_gone = <H::Binding as Binding>::Channels::try_send(&declined, lapse);
    let mut drain = pin!(running.drain(DrainConfig::default()));
    let soon = pin!(binding.sleep(RESPONSE_TIMEOUT / 8));
    let waiting = matches!(select(drain.as_mut(), soon).await, Either::Right(_));
    assert!(waiting, "the drain did not wait for the declined message");
    // Unpolled from here, the drain sees at once that the message left and
    // that the time for it passed.
    let never = next_send::<H::Binding>(&mut right).await;
    assert!(never.is_some(), "the frame did not leave again");
    binding.sleep(RESPONSE_TIMEOUT * 2).await;
    assert_eq!(drain.await, cut_short(0));
    drop(never);
}

/// The counter that answers on the silo that drains, for [`AWAY`].
const NEAR: u32 = 732;

/// Have counter [`NEAR`] answer a call whose outcome goes to counter
/// [`AWAY`].
async fn survey<B: Binding + SpawnLocal>(client: Client<Kit<B>>) {
    let mut client = client;
    let called = LocalCallInto::<CounterApi, Get, CounterApi, Reported>::call_into(
        &mut client,
        &GrainId::new(NEAR),
        Get,
        &GrainId::new(AWAY),
        NEAR,
    )
    .await;
    assert!(called.is_ok(), "the counter took no call");
}

/// An outcome that a link took holds a drain up until its peer took it. One
/// that the peer declines as fenced while a drain waits is sent again before
/// that drain returns, however often that happens.
pub async fn drains_send_again_the_outcomes_peers_decline<H: Harness>(binding: H::Binding) {
    let (client, running, mut right, _third) =
        outbound::<H>(&binding, Capacity::from_const(8)).await;
    survey(client).await;
    let mut receipt = next_of::<H::Binding>(&mut right, FrameKind::Outcome).await;
    assert!(receipt.is_some(), "no outcome left");
    let window = DrainConfig::builder().window(Some(RETIRING)).build();
    let drained = running.drain(window).await;
    assert_eq!(drained, cut_short(0), "a link still carries the outcome");
    let mut drain = pin!(running.drain(DrainConfig::default()));
    for time in 1..=2 {
        let Some(declined) = receipt.take() else {
            unreachable!("the outcome left {time} times");
        };
        let lapse = Err(Declined::Fenced(Duration::from_millis(1)));
        let _sender_gone = <H::Binding as Binding>::Channels::try_send(&declined, lapse);
        let again = pin!(next_of::<H::Binding>(&mut right, FrameKind::Outcome));
        match select(drain.as_mut(), again).await {
            Either::Left((drained, _)) => {
                unreachable!("{drained:?} before the outcome left again, time {time}")
            }
            Either::Right((again, _)) => receipt = again,
        }
    }
    if let Some(receipt) = receipt {
        let _sender_gone = <H::Binding as Binding>::Channels::try_send(&receipt, Ok(None));
    }
    assert_eq!(drain.await, Drained::default());
}

/// An outcome that found the mailbox of the silo's spawner full holds a drain
/// up as any other does, until its peer took it.
pub async fn drains_wait_for_outcomes_the_spawner_had_no_room_for<H: Harness>(binding: H::Binding) {
    let (holds, held_next) = <H::Binding as Binding>::Channels::channel(Capacity::Unbounded);
    let (entered, mut held) = <H::Binding as Binding>::Channels::channel(Capacity::Unbounded);
    let (unhold, release) = <H::Binding as Binding>::Channels::channel(Capacity::Unbounded);
    let spawns = SpawnGate {
        holds: held_next,
        entered,
        release,
    };
    let tuning = Tuning {
        tight: Tight {
            spawner: Capacity::ONE,
            ..Tight::LOOSE
        },
        ..Tuning::LOOSE
    };
    let config = ClusterConfig::default();
    let gates = (None, None, Some(spawns), None, None);
    let ((left, mut right, _third), running) =
        watched_draining::<H>(binding, Role::Host, config, tuning, gates);
    let client = Client::new(left);
    claim_as(client, RIGHT, AWAY).await;
    assert_eq!(ask::<_, CounterApi, _>(client, NEAR, Add(3)).await, Ok(3));
    // The silo learns where the counter lives while its spawner is free.
    let learnt = afloat(client, &mut right).await;
    let Some(learnt) = learnt else {
        unreachable!("no frame left");
    };
    let _sender_gone = <H::Binding as Binding>::Channels::try_send(&learnt, Ok(None));
    hold_the_spawner(left, &holds, &mut held).await;
    survey(client).await;
    let mut drain = pin!(running.drain(DrainConfig::default()));
    let leaves = pin!(async {
        let_go::<H::Binding>(&unhold);
        next_of::<H::Binding>(&mut right, FrameKind::Outcome).await
    });
    let receipt = match select(drain.as_mut(), leaves).await {
        Either::Left((drained, _)) => unreachable!("{drained:?} before the outcome left"),
        Either::Right((receipt, _)) => receipt,
    };
    let Some(receipt) = receipt else {
        unreachable!("no outcome left");
    };
    let _sender_gone = <H::Binding as Binding>::Channels::try_send(&receipt, Ok(None));
    assert_eq!(drain.await, Drained::default());
}

/// A silo without a network whose spawner has room for one task beside the
/// outcome numbered 0, which it holds until the sender is told.
async fn held_port<H: Harness>(binding: H::Binding) -> (Port<H::Binding>, Release<H::Binding>) {
    held_port_with::<H>(binding, local::pin_all).await
}

/// [`held_port`], with the spawner that `host` hosts.
async fn held_port_with<H: Harness>(
    binding: H::Binding,
    host: impl FnOnce(
        &mut Boot<Quay<H::Binding>>,
        HostConfig,
        Winch<H::Binding>,
    ) -> Host<SpawnApi<LocalTask>, Quay<H::Binding>>,
) -> (Port<H::Binding>, Release<H::Binding>) {
    let (held, mut holding) = <H::Binding as Binding>::Channels::channel(Capacity::ONE);
    let (unhold, released) = <H::Binding as Binding>::Channels::channel(Capacity::ONE);
    let one = HostConfig::builder().mailbox(Capacity::ONE).build();
    let winch = Winch(Some((held, released)));
    let mut port = Port::hosting(binding, |boot| host(boot, one, winch));
    port.call_into(0, &GrainId::<DockApi>::new(THERE)).await;
    let first = <H::Binding as Binding>::Channels::recv(&mut holding).await;
    assert!(first.is_some(), "the spawner held no task");
    (port, unhold)
}

/// The outcomes for a virtual, a pinned and a stateless grain all arrive on a
/// silo without a network whose spawner was held, more of them than its
/// mailbox holds.
pub async fn outcomes_beyond_the_mailbox_of_the_spawner_arrive<H: Harness>(binding: H::Binding) {
    let held = held_port::<H>(binding.clone()).await;
    all_arrive::<H>(binding, held).await;
}

/// They do as well when the spawner is a grain pinned under its key, not one
/// that serves all of them.
pub async fn outcomes_beyond_the_mailbox_of_a_spawner_pinned_by_key_arrive<H: Harness>(
    binding: H::Binding,
) {
    let held = held_port_with::<H>(binding.clone(), |boot, one, winch| {
        local::pin(boot, one, [((), winch)])
    });
    all_arrive::<H>(binding, held.await).await;
}

/// The outcomes of nine calls arrive once the spawner of `port` is let go.
async fn all_arrive<H: Harness>(
    binding: H::Binding,
    (mut port, unhold): (Port<H::Binding>, Release<H::Binding>),
) {
    for round in 0..3 {
        let (buoy, dock) = (
            GrainId::<BuoyApi>::new(HERE),
            GrainId::<DockApi>::new(THERE),
        );
        port.call_into(3 * round + 1, &buoy).await;
        port.call_into(3 * round + 2, &dock).await;
        port.call_into(3 * round + 3, &GrainId::<TempApi>::new(HERE))
            .await;
    }
    let_go::<H::Binding>(&unhold);
    let mut arrived = Vec::new();
    while let Some(Some(outcome)) = super::ended_within(
        &binding,
        RESPONSE_TIMEOUT,
        <H::Binding as Binding>::Channels::recv(&mut port.ashore),
    )
    .await
    {
        arrived.push(outcome);
        if arrived.len() > 9 {
            break;
        }
    }
    arrived.sort_unstable();
    let all: Vec<Option<u32>> = (0..=9).map(Some).collect();
    assert_eq!(arrived, all, "the outcomes that arrived");
}

/// The outcome for a pinned grain with room for it arrives while the spawner
/// is held and its mailbox full: it waits for no task.
pub async fn outcomes_reach_pinned_grains_past_a_full_spawner<H: Harness>(binding: H::Binding) {
    let (mut port, _unhold) = held_port::<H>(binding.clone()).await;
    port.call_into(1, &GrainId::<TempApi>::new(HERE)).await;
    port.call_into(2, &GrainId::<DockApi>::new(THERE)).await;
    let first = <H::Binding as Binding>::Channels::recv(&mut port.ashore);
    let first = super::ended_within(&binding, RESPONSE_TIMEOUT, first).await;
    assert_eq!(first, Some(Some(Some(2))), "the first outcome to arrive");
}

/// A drain counts the outcomes that the mailbox of the held spawner has no
/// room for, and the next one waits for them until they arrived. They are for
/// a stateless grain, which a draining silo without a network still runs.
pub async fn drains_wait_for_outcomes_beyond_the_mailbox_of_the_spawner<H: Harness>(
    binding: H::Binding,
) {
    let (mut port, unhold) = held_port::<H>(binding).await;
    for ship in 1..=6 {
        port.call_into(ship, &GrainId::<TempApi>::new(HERE)).await;
    }
    let window = DrainConfig::builder().window(Some(RETIRING)).build();
    let drained = port.running.drain(window).await;
    assert_eq!(drained, cut_short(7), "the spawner is still held");
    let_go::<H::Binding>(&unhold);
    drain_fully(&port.running).await;
    let ashore = &mut port.ashore;
    let mut arrived: Vec<Option<u32>> =
        core::iter::from_fn(|| <H::Binding as Binding>::Channels::try_recv(ashore)).collect();
    arrived.sort_unstable();
    let all: Vec<Option<u32>> = (0..=6).map(Some).collect();
    assert_eq!(arrived, all, "the outcomes that arrived");
}

/// The reply to a call from another silo that finds its silo's spawner full as
/// a drain runs leaves before that drain returns, which then ends cleanly.
pub async fn drains_wait_for_replies_the_spawner_had_no_room_for<H: Harness>(binding: H::Binding) {
    let (spawns, (holds, mut held, unhold)) = spawn_gate::<H::Binding>();
    let (save_entered, mut saving) = <H::Binding as Binding>::Channels::channel(Capacity::ONE);
    let (finish, finished) = <H::Binding as Binding>::Channels::channel(Capacity::ONE);
    let saves = SaveGate {
        entered: save_entered,
        release: finished,
    };
    let (config, tuning) = (ClusterConfig::default(), TIGHT_SPAWNER);
    let gates = (Some(saves), None, Some(spawns), None, None);
    let ((left, mut right, _third), running) =
        watched_draining::<H>(binding, Role::Host, config, tuning, gates);
    assert_eq!(count(Client::new(left), HELD).await, Ok(0));
    hold_the_spawner(left, &holds, &mut held).await;
    from_right(left, add_one(HELD, FrameKind::Call(9))).await;
    let turn = <H::Binding as Binding>::Channels::recv(&mut saving).await;
    assert_eq!(turn, Some(HELD), "the call never ran");
    let mut drain = pin!(running.drain(DrainConfig::default()));
    let replied = pin!(async {
        let_go::<H::Binding>(&finish);
        next_of::<H::Binding>(&mut right, FrameKind::Reply(9)).await
    });
    let receipt = match select(drain.as_mut(), replied).await {
        Either::Left((drained, _)) => unreachable!("{drained:?} before the reply left"),
        Either::Right((receipt, _)) => receipt,
    };
    let_go::<H::Binding>(&unhold);
    let Some(receipt) = receipt else {
        unreachable!("no reply left");
    };
    let _sender_gone = <H::Binding as Binding>::Channels::try_send(&receipt, Ok(None));
    assert_eq!(drain.await, Drained::default());
}

/// A drain is cut short when a task gave up the outcome it carried while the
/// drain waited for it, here as no grain has the key it was for. One given up
/// before a drain began is not that drain's to report.
pub async fn drains_are_cut_short_by_outcomes_given_up_on_their_way<H: Harness>(
    binding: H::Binding,
) {
    let mut port = Port::open(binding.clone());
    let (moor, release) = port.ship(7, None);
    let (here, nowhere) = (GrainId::new(HERE), GrainId::<DockApi>::new(NOWHERE));
    let mut client = port.client;
    let called = LocalCallInto::<DockApi, Moor, DockApi, Logged>::call_into(
        &mut client,
        &here,
        moor,
        &nowhere,
        (),
    );
    assert!(called.await.is_ok(), "the grain took no call");
    assert_eq!(port.next().await, Some(7));
    let drain = port.running.drain(DrainConfig::default());
    let_go::<H::Binding>(&release);
    assert_eq!(drain.await, cut_short(0), "the outcome went nowhere");
    // The clock moves on, so that the next drain begins later.
    binding.sleep(Duration::from_millis(5)).await;
    let drained = port.running.drain(DrainConfig::default()).await;
    assert_eq!(drained, Drained::default(), "an earlier loss is told again");
}

/// An outcome leaves although as many requests are on their way to its peer
/// as may be, and another waits for a place: before a drain gives up on the
/// request that holds the place.
pub async fn outcomes_wait_behind_no_request_in_flight<H: Harness>(binding: H::Binding) {
    let (client, running, mut right, _third) = outbound::<H>(&binding, Capacity::ONE).await;
    assert_eq!(ask::<_, CounterApi, _>(client, NEAR, Add(3)).await, Ok(3));
    let never = afloat(client, &mut right).await;
    assert!(never.is_some(), "no frame left");
    let away = GrainId::<CounterApi>::new(AWAY);
    let waiting = client.post_local(&away, Add(1));
    let answered = async {
        survey(client).await;
        let drain = pin!(running.drain(DrainConfig::default()));
        let outcome = pin!(next_of::<H::Binding>(&mut right, FrameKind::Outcome));
        match select(drain, outcome).await {
            Either::Left((drained, _)) => {
                unreachable!("{drained:?} while the outcome waited for a place")
            }
            Either::Right((outcome, _)) => outcome.is_some(),
        }
    };
    let (_given_up, left) = join(waiting, answered).await;
    assert!(left, "no outcome left");
    drop(never);
}

/// A drain waits for the outcome of a turn that a pinned grain ends only
/// while the drain waits for it: here the silo's spawner holds the task that
/// carries it, and the drain says so.
pub async fn drains_wait_for_outcomes_of_the_last_turns_of_pinned_grains<H: Harness>(
    binding: H::Binding,
) {
    let (held, mut holding) = <H::Binding as Binding>::Channels::channel(Capacity::ONE);
    let (unhold, released) = <H::Binding as Binding>::Channels::channel(Capacity::ONE);
    let hoist = Some((held, released));
    let mut port = Port::hoisting(binding.clone(), HostConfig::default(), hoist);
    let (moor, release) = port.ship(7, None);
    let (here, there) = (GrainId::new(HERE), GrainId::<DockApi>::new(THERE));
    let mut client = port.client;
    let called = LocalCallInto::<DockApi, Moor, DockApi, Logged>::call_into(
        &mut client,
        &here,
        moor,
        &there,
        (),
    );
    assert!(called.await.is_ok(), "the grain took no call");
    assert_eq!(port.next().await, Some(7));
    // Each drain asks the pinned grains in the order the two were polled, so
    // they all heard the first one once the second returned.
    let first = pin!(port.running.drain(DrainConfig::default()));
    let window = DrainConfig::builder().window(Some(RETIRING)).build();
    let second = pin!(port.running.drain(window));
    let Either::Right((drained, first)) = select(first, second).await else {
        unreachable!("the drain waited for no turn");
    };
    assert_eq!(drained, cut_short(1));
    let_go::<H::Binding>(&release);
    let carried = <H::Binding as Binding>::Channels::recv(&mut holding).await;
    assert!(carried.is_some(), "the spawner held no task");
    assert_eq!(first.await, cut_short(1), "the outcome is still held");
    let_go::<H::Binding>(&unhold);
    drain_fully(&port.running).await;
    let log = client.request_local(&there, Log).await;
    let Ok(log) = log else {
        unreachable!("the grain takes requests");
    };
    assert_eq!(log.reply().await, Ok(Some(7)));
}

/// The counter of [`RIGHT`] that runs no turn as its silo drains.
const RETIRED: u32 = 733;

/// How long the leases hold of silos whose claims lapse while a scenario
/// watches, and how often they renew them.
const SHORT_LEASE: (Duration, Duration) = (
    RESPONSE_TIMEOUT.saturating_mul(2).checked_div(5).unwrap(),
    RESPONSE_TIMEOUT.checked_div(10).unwrap(),
);

/// How long the leases hold that outlast a scenario, and how often the silos
/// renew them.
const LONG_LEASE: (Duration, Duration) = (Duration::from_secs(60), Duration::from_secs(20));

/// The window of the drains that a turn outlasts.
const OUTLASTED: DrainConfig = DrainConfig {
    window: Some(RESPONSE_TIMEOUT.checked_div(10).unwrap()),
};

/// A drain whose window passes while a write turn runs keeps the claim of its
/// grain, so that no other silo runs the grain beside that turn. The claims of
/// the grains that ended are free at once, and the drained silo itself
/// reaches those grains on their next silo.
pub async fn drains_past_their_window_keep_the_claims_of_running_turns<H: Harness>(
    binding: H::Binding,
) {
    let (lease, renew_every) = LONG_LEASE;
    let ((left, silo, running), _gate) = leased_cluster::<H>(&binding, lease, renew_every).await;
    let (left, right) = (Client::new(left), Client::new(silo));
    assert_eq!(count(right, RETIRED).await, Ok(0));
    let busy = Busy { duration: lease };
    let grain = GrainId::<CounterApi>::new(HELD);
    assert!(right.post_local(&grain, busy).await.is_ok());
    let drained = running.drain(OUTLASTED).await;
    assert!(drained.cut_short, "the drain ended {drained:?}");
    assert_eq!(
        claims_as(left, LEFT, HELD).await,
        Ok(Err(Claimed(RIGHT))),
        "another silo may claim a grain whose turn still runs"
    );
    super::let_go(&binding, left, RETIRED).await;
    assert_eq!(count(right, RETIRED).await, Ok(0));
}

/// A drain whose window passes while a turn runs withdraws what its silo
/// advertises, long before the lease that it leaves behind ends: the directory
/// tells of a drain no more once that is over.
pub async fn drains_past_their_window_withdraw_what_they_advertise<H: Harness>(
    binding: H::Binding,
) {
    let (lease, renew_every) = LONG_LEASE;
    let ((left, silo, running), (mut entering, _release)) =
        leased_cluster::<H>(&binding, lease, renew_every).await;
    let left = Client::new(left);
    let _held = held_turn(&binding, Client::new(silo), &mut entering).await;
    let counters = Fingerprint::interface::<CounterApi>();
    let before = directory(left, Advertises(RIGHT, counters)).await;
    assert_eq!(before, Ok(Some(Hosting::Open)));
    let drained = running.drain(OUTLASTED).await;
    assert!(drained.cut_short, "the drain ended {drained:?}");
    let withdrawn = eventually(&binding, || async {
        directory(left, Advertises(RIGHT, counters)).await == Ok(None)
    })
    .await;
    assert!(withdrawn, "the directory still tells of the drain");
}

/// Another silo gets the grain of a turn that outlasted a drain once the
/// drained silo's claims lapsed, and a caller there waits for that. The turn
/// gets no reply when it ends after that, as the grain's next activation does
/// not know of it. Draining the silo again then ends cleanly.
pub async fn grains_whose_turn_outlasts_a_drain_move_once_their_claim_lapsed<H: Harness>(
    binding: H::Binding,
) {
    let (lease, renew_every) = SHORT_LEASE;
    let ((left, silo, running), (mut entering, release)) =
        leased_cluster::<H>(&binding, lease, renew_every).await;
    let (left, right) = (Client::new(left), Client::new(silo));
    let held = held_turn(&binding, right, &mut entering).await;
    let drained = running.drain(OUTLASTED).await;
    assert!(drained.cut_short, "the drain ended {drained:?}");
    let ending = async {
        super::let_go(&binding, left, HELD).await;
        drop(release);
        reply(held).await
    };
    let (counted, ended) = join(count(left, HELD), ending).await;
    assert_eq!(ended, Err(CallError::NoReply));
    assert_eq!(counted, Ok(1));
    drain_fully(&running).await;
}

/// A directory that stops answering once a silo told it of its drain delays
/// neither the end of the drain past its window, nor the fence of the turns
/// that outlast it: one that ends after the claims lapsed gets no reply.
pub async fn drains_past_their_window_fence_without_their_directory<H: Harness>(
    binding: H::Binding,
) {
    let (lease, renew_every) = SHORT_LEASE;
    let ((left, silo, running), (mut entering, release)) =
        leased_cluster::<H>(&binding, lease, renew_every).await;
    let (left, right) = (Client::new(left), Client::new(silo));
    let held = held_turn(&binding, right, &mut entering).await;
    let started = binding.now();
    let hanging = async {
        let counters = Fingerprint::interface::<CounterApi>();
        let told = eventually(&binding, || async move {
            directory(left, Advertises(RIGHT, counters)).await == Ok(Some(Hosting::Draining))
        })
        .await;
        assert!(told, "the silo never told of its drain");
        assert_eq!(directory(left, Hang(RIGHT)).await, Ok(()));
    };
    let (drained, ()) = join(running.drain(OUTLASTED), hanging).await;
    let took = binding.now().saturating_sub(started);
    assert!(drained.cut_short, "the drain ended {drained:?}");
    assert!(
        took < RESPONSE_TIMEOUT,
        "the drain waited {took:?} for the directory"
    );
    super::let_go(&binding, left, HELD).await;
    drop(release);
    assert_eq!(reply(held).await, Err(CallError::NoReply));
}

/// A silo drained again while a turn runs that outlasted its last drain waits
/// for that turn, and still keeps the claim of its grain when the turn
/// outlasts this drain as well.
pub async fn drains_after_one_that_a_turn_outlasted_wait_for_it<H: Harness>(binding: H::Binding) {
    let (lease, renew_every) = LONG_LEASE;
    let ((left, silo, running), _gate) = leased_cluster::<H>(&binding, lease, renew_every).await;
    let (left, right) = (Client::new(left), Client::new(silo));
    let busy = Busy { duration: lease };
    let grain = GrainId::<CounterApi>::new(HELD);
    assert!(right.post_local(&grain, busy).await.is_ok());
    for time in 1..=2 {
        let drained = running.drain(OUTLASTED).await;
        assert!(drained.cut_short, "drain {time} ended {drained:?}");
        assert_eq!(
            claims_as(left, LEFT, HELD).await,
            Ok(Err(Claimed(RIGHT))),
            "another silo may claim the grain after drain {time}"
        );
    }
}

/// Drain the only silo that hosts counters while the store holds the last
/// save of counter [`HELD`], and let that save end once `send` has sent the
/// counter something. Returns how the drain ended, and what `send` did.
async fn sent_to_the_last_host<H: Harness, T>(
    binding: H::Binding,
    send: impl AsyncFnOnce(Client<Kit<H::Binding>>, GrainId<CounterApi>) -> T,
) -> (Drained, T) {
    let (entered, mut entering) = <H::Binding as Binding>::Channels::channel(Capacity::Unbounded);
    let (release, released) = <H::Binding as Binding>::Channels::channel::<()>(Capacity::Unbounded);
    let saves = SaveGate {
        entered,
        release: released,
    };
    let tuning = Tuning {
        defer_turns: Capacity::from_const(100),
        ..Tuning::LOOSE
    };
    let (_left, silo, running) = steered_cluster::<H>(
        binding,
        (Role::Remote, Role::Host),
        None,
        fenced_config(FENCE_MARGIN),
        tuning,
        (Some(saves), (None, None), None, None, None),
    );
    let client = Client::new(silo);
    let noted = ask::<_, CounterApi, _>(client, HELD, Note { n: 1 }).await;
    assert_eq!(noted, Ok(1));
    join(running.drain(DrainConfig::default()), async {
        let saving = <H::Binding as Binding>::Channels::recv(&mut entering).await;
        assert_eq!(saving, Some(HELD), "the retiring activation never saved");
        let told = send(client, GrainId::new(HELD)).await;
        drop(release);
        told
    })
    .await
}

/// A drain that gives up a one-way message taken in for a retiring
/// activation, as no other silo hosts its grain, says that it was cut short,
/// and the message is reported for the drain.
pub async fn drains_are_cut_short_by_messages_no_silo_takes<H: Harness>(binding: H::Binding) {
    let (drained, (posted, client)) =
        sent_to_the_last_host::<H, _>(binding.clone(), async |client, grain| {
            (client.post_local(&grain, Add(1)).await.is_ok(), client)
        })
        .await;
    assert!(posted, "the one-way message was refused at once");
    assert_eq!(drained, cut_short(0));
    let reported = eventually(&binding, || async {
        ask::<_, TallyApi, _>(client, LOST_TO_DRAIN, Tallied).await == Ok(1)
    });
    assert!(reported.await, "the message was not reported for the drain");
}

/// A drain that gives up a call taken in for a retiring activation, as no
/// other silo hosts its grain, says that it was cut short, and the caller
/// gets an error.
pub async fn drains_are_cut_short_by_calls_no_silo_takes<H: Harness>(binding: H::Binding) {
    let (drained, asked) = sent_to_the_last_host::<H, _>(binding, async |client, grain| {
        client.request_local(&grain, Add(1)).await.ok()
    })
    .await;
    assert!(asked.is_some(), "the call was refused at once");
    assert_eq!(reply(asked).await, Err(CallError::Refused(Refusal::Other)));
    assert_eq!(drained, cut_short(0));
}

/// Drain the only silo that hosts counters while counter [`HELD`] retires
/// for having been idle, the store holding its last save, and let that save
/// end half a response timeout later. A periodic reminder of the counter is
/// armed, which first fires after `due`, on what follows that activation.
/// Returns how the drain ended, and how long it took.
async fn drained_while_retiring<H: Harness>(
    binding: &H::Binding,
    due: Duration,
) -> (Drained, Duration) {
    let (entered, mut entering) = <H::Binding as Binding>::Channels::channel(Capacity::Unbounded);
    let (release, released) = <H::Binding as Binding>::Channels::channel::<()>(Capacity::Unbounded);
    let saves = SaveGate {
        entered,
        release: released,
    };
    let tuning = Tuning {
        defer_turns: Capacity::from_const(100),
        ..Tuning::LOOSE
    };
    let (_left, silo, running) = steered_cluster::<H>(
        binding.clone(),
        (Role::Remote, Role::Host),
        Some(REMINDER_PERIOD),
        fenced_config(FENCE_MARGIN),
        tuning,
        (Some(saves), (None, None), None, None, None),
    );
    let client = Client::new(silo);
    let noted = ask::<_, CounterApi, _>(client, HELD, Note { n: 1 }).await;
    assert_eq!(noted, Ok(1));
    let saving = <H::Binding as Binding>::Channels::recv(&mut entering).await;
    assert_eq!(saving, Some(HELD), "the idle activation never saved");
    let period = Some(RESPONSE_TIMEOUT * 100);
    time(client, HELD, "late", adding(due, period, 1)).await;
    binding.sleep(REMINDER_PERIOD * 2).await;
    let started = binding.now();
    let (drained, ()) = join(running.drain(DrainConfig::default()), async {
        binding.sleep(RESPONSE_TIMEOUT / 2).await;
        drop(release);
    })
    .await;
    (drained, binding.now().saturating_sub(started))
}

/// The acknowledgement of a firing that ran while the silo drains is no loss
/// once no silo hosts the reminder grain, and the drain does not wait for a
/// host: it takes no longer than one with no firing on its way.
pub async fn drains_give_up_acknowledgements_no_silo_takes_without_waiting<H: Harness>(
    binding: H::Binding,
) {
    let late = RESPONSE_TIMEOUT * 100;
    let (drained, usual) = drained_while_retiring::<H>(&binding, late).await;
    assert_eq!(drained, Drained::default(), "without a firing");
    let (drained, took) = drained_while_retiring::<H>(&binding, REMINDER_PERIOD).await;
    assert_eq!(drained, Drained::default(), "with a firing");
    let most = usual + RESPONSE_TIMEOUT / 4;
    assert!(took < most, "the drain took {took:?} instead of {usual:?}");
}

/// Drain the only silo that hosts counters while the reminder grain of counter
/// [`HELD`] retires for having been idle, the store holding its last save, and
/// let that save end once the drain withdrew the silo, and once the grain was
/// sent what the clock tells it as a reminder is due, when `told`. Its reminder
/// fired once and is due again long after the drain. Returns how the drain
/// ended, and how long it took.
async fn drained_while_reminders_retire<H: Harness>(
    binding: &H::Binding,
    told: bool,
) -> (Drained, Duration) {
    let (entered, mut entering) = <H::Binding as Binding>::Channels::channel(Capacity::Unbounded);
    let (release, released) = <H::Binding as Binding>::Channels::channel(Capacity::Unbounded);
    let tables = SaveGate {
        entered,
        release: released,
    };
    let gates = (None, None, None, None, Some(tables));
    let config = fenced_config(FENCE_MARGIN);
    let (silo, running, _late) =
        gated_lone_silo::<H>(binding.clone(), Tuning::LOOSE, config, gates, None);
    let let_go = <H::Binding as Binding>::Channels::try_send(&release, ());
    assert!(let_go.is_ok(), "the store is gone");
    let period = Some(RESPONSE_TIMEOUT * 100);
    time(silo, HELD, "again", adding(REMINDER_PERIOD, period, 1)).await;
    let started = <H::Binding as Binding>::Channels::recv(&mut entering).await;
    assert_eq!(
        started,
        Some(HELD),
        "the reminder was not saved as it started"
    );
    let retiring = <H::Binding as Binding>::Channels::recv(&mut entering).await;
    assert_eq!(retiring, Some(HELD), "the idle reminder grain never saved");
    let began = binding.now();
    let interface = Fingerprint::interface::<CounterReminders>();
    let telling = async {
        let withdrawn = eventually(binding, || async { !hosted(silo, interface, 0).await });
        assert!(withdrawn.await, "the draining silo still hosts reminders");
        let reminders = GrainId::<CounterReminders>::new(HELD);
        if told {
            let due = silo.request_local(&reminders, Due).await;
            assert!(due.is_ok(), "the retiring grain was not told");
            drop(release);
            assert_eq!(
                reply(due.ok()).await,
                Err(CallError::Refused(Refusal::Other))
            );
        } else {
            drop(release);
        }
    };
    let (drained, ()) = join(running.drain(DrainConfig::default()), telling).await;
    (drained, binding.now().saturating_sub(began))
}

/// What the clock tells a reminder grain that retires as the silo drains is
/// no loss once no silo hosts that grain, although the clock hears it was
/// refused, and the drain does not wait for a host: it takes no longer than
/// one with the same reminder whose clock had nothing to tell.
pub async fn drains_give_up_dues_no_silo_takes_without_waiting<H: Harness>(binding: H::Binding) {
    let (drained, usual) = drained_while_reminders_retire::<H>(&binding, false).await;
    assert_eq!(drained, Drained::default(), "without a due");
    let (drained, took) = drained_while_reminders_retire::<H>(&binding, true).await;
    assert_eq!(drained, Drained::default(), "with a due");
    let most = usual + RESPONSE_TIMEOUT / 4;
    assert!(took < most, "the drain took {took:?} instead of {usual:?}");
}

/// Drain the only silo that hosts counters while the store holds the last
/// save of counter [`HELD`], and let that save end once `send` has sent the
/// counter something from the other silo, given a client of that silo and one
/// of the silo that drains. Returns how the drain ended, and how long it took
/// from then on.
async fn sent_to_the_last_host_from_afar<H: Harness>(
    binding: &H::Binding,
    send: impl AsyncFnOnce(Client<Kit<H::Binding>>, Client<Kit<H::Binding>>),
) -> (Drained, Duration) {
    let (saves, gated) = holding_saves::<H::Binding>();
    let (left, right, running) = steered_cluster::<H>(
        binding.clone(),
        (Role::Remote, Role::Host),
        None,
        fenced_config(FENCE_MARGIN),
        SAVING_LATER,
        (Some(saves), (None, None), None, None, None),
    );
    let (left, right) = (Client::new(left), Client::new(right));
    advertised(binding, left).await;
    let send = async || send(left, right).await;
    drained_while_held_retires(binding, right, &running, gated, send).await
}

/// How silos are tuned whose counters save what they [noted](Note) as they
/// retire.
pub(super) const SAVING_LATER: Tuning = Tuning {
    defer_turns: Capacity::from_const(100),
    ..Tuning::LOOSE
};

/// A gate for the saves of a silo, and what [`drained_while_held_retires`]
/// takes of it.
pub(super) fn holding_saves<B: Binding>() -> (SaveGate<B>, Gated<B>) {
    let (entered, entering) = B::Channels::channel(Capacity::Unbounded);
    let (release, released) = B::Channels::channel(Capacity::Unbounded);
    let saves = SaveGate {
        entered,
        release: released,
    };
    (saves, (entering, release))
}

/// Drain `silo`, tuned to [save later](SAVING_LATER), and `send` while the
/// store holds the last save of its counter [`HELD`], which ends then. Returns
/// how the drain ended, and how long it took from then on.
pub(super) async fn drained_while_held_retires<B: Binding + SpawnLocal>(
    binding: &B,
    silo: Client<Kit<B>>,
    running: &Running<Kit<B>>,
    (mut entering, release): Gated<B>,
    send: impl AsyncFnOnce(),
) -> (Drained, Duration) {
    let noted = ask::<_, CounterApi, _>(silo, HELD, Note { n: 1 }).await;
    assert_eq!(noted, Ok(1));
    let (drained, started) = join(running.drain(DrainConfig::default()), async {
        let saving = B::Channels::recv(&mut entering).await;
        assert_eq!(saving, Some(HELD), "the retiring activation never saved");
        send().await;
        drop(release);
        binding.now()
    })
    .await;
    (drained, binding.now().saturating_sub(started))
}

/// A frame of a reminder of counter `key` that wants to hear that it fired.
pub(super) fn firing(key: u32) -> KitFrame {
    let mut firing = add_one(key, FrameKind::Send);
    firing.continuation = Some(Continuation {
        interface: Fingerprint::interface::<CounterReminders>(),
        version: 1,
        key: counter_key(key),
        message: Fingerprint::message::<Fired>(),
        wanted: Wanted::Acknowledgement,
        context: Vec::new(),
    });
    firing
}

/// A firing taken in for a retiring grain that no other silo hosts is no loss
/// of the drain, and does not make it wait for a host: the reminder fires again
/// on the grain's next silo. Nor does the acknowledgement that says so, whose
/// reminder grain has no silo either.
pub async fn drains_give_up_firings_no_silo_takes_without_waiting<H: Harness>(binding: H::Binding) {
    let fire = async |_, right: Client<Kit<H::Binding>>| {
        let received = right.receive_local(LEFT, firing(HELD)).await;
        assert!(received.is_ok(), "the ingress refused the firing");
    };
    let (drained, took) = sent_to_the_last_host_from_afar::<H>(&binding, fire).await;
    assert_eq!(drained, Drained::default());
    assert!(took < RESPONSE_TIMEOUT / 2, "the drain waited {took:?}");
}

/// Any other message in the place of that firing is lost, and the drain waits
/// for a silo to take it.
pub async fn drains_wait_for_messages_taken_in_as_a_firing_is<H: Harness>(binding: H::Binding) {
    let send = async |_, right: Client<Kit<H::Binding>>| {
        let received = right
            .receive_local(LEFT, add_one(HELD, FrameKind::Send))
            .await;
        assert!(received.is_ok(), "the ingress refused the message");
    };
    let (drained, took) = sent_to_the_last_host_from_afar::<H>(&binding, send).await;
    assert_eq!(drained, cut_short(0));
    assert!(took >= RESPONSE_TIMEOUT * 3 / 4, "it waited only {took:?}");
}

/// The counter of the silo that sends, which waits for the outcome of the
/// call of [`calls_into_for_a_retiring_grain_run_on_its_next_silo`].
const ASKER: u32 = 734;

/// A call of another silo, whose outcome goes to a grain, that reaches a
/// grain still retiring from a draining silo crosses on to the grain's next
/// silo, where it runs once: its outcome reaches the grain waiting for it,
/// and the drain ends cleanly.
pub async fn calls_into_for_a_retiring_grain_run_on_its_next_silo<H: Harness>(binding: H::Binding) {
    let (entered, mut entering) = <H::Binding as Binding>::Channels::channel(Capacity::Unbounded);
    let (release, released) = <H::Binding as Binding>::Channels::channel::<()>(Capacity::Unbounded);
    let saves = SaveGate {
        entered,
        release: released,
    };
    let tuning = Tuning {
        defer_turns: Capacity::from_const(100),
        ..Tuning::LOOSE
    };
    let (left, right, running) = tuned_cluster::<H>(
        binding.clone(),
        (Role::Host, Role::Host),
        None,
        ClusterConfig::default(),
        tuning,
        Some(saves),
        None,
    );
    let (left, right) = (Client::new(left), Client::new(right));
    advertised(&binding, left).await;
    assert_eq!(
        ask::<_, CounterApi, _>(right, HELD, Note { n: 1 }).await,
        Ok(1)
    );
    assert_eq!(count(left, HELD).await, Ok(1));
    assert_eq!(count(left, ASKER).await, Ok(0));
    let (drained, ()) = join(running.drain(DrainConfig::default()), async {
        let saving = <H::Binding as Binding>::Channels::recv(&mut entering).await;
        assert_eq!(saving, Some(HELD), "the retiring activation never saved");
        let mut from = left;
        let called = LocalCallInto::<CounterApi, Add, CounterApi, Reported>::call_into(
            &mut from,
            &GrainId::new(HELD),
            Add(1),
            &GrainId::new(ASKER),
            Publish(HELD),
        )
        .await;
        assert!(called.is_ok(), "the draining silo took no call");
        drop(release);
    })
    .await;
    assert_eq!(drained, Drained::default());
    let reported = eventually(&binding, || async {
        ask::<_, CounterApi, _>(left, ASKER, LastReport).await == Ok(Some(Ok(2)))
    });
    assert!(reported.await, "the outcome never said that the call ran");
    assert_eq!(count(left, HELD).await, Ok(2), "the call did not run once");
}

/// Have [`RIGHT`], the last host of `interface`, drain, and give up its claim
/// of the grain `key`, given a client of the directory.
pub(super) async fn lets_go<B: Binding>(
    client: Client<Kit<B>>,
    interface: Fingerprint,
    key: Vec<u8>,
) {
    let draining = Advertise {
        interface,
        version: 1,
        eligible: Eligible::AnyKey,
        hosting: Hosting::Draining,
        sharing: Sharing::One,
    };
    assert_eq!(directory_as(client, RIGHT, draining).await, Ok(()));
    let released = teatro::system::Release {
        interface,
        key,
        number: ClaimNumber(1),
    };
    assert_eq!(directory_as(client, RIGHT, released).await, Ok(()));
}

/// Have [`LEFT`], which does not drain, owe a grain of an interface it does
/// not route the outcome of a one-way message as `wanted`, which that grain
/// hears of as `message`, while the last silo that hosted it drains. Check that
/// the outcome is kept meanwhile, and reaches the grain on its next silo.
async fn outcome_waits_out_a_drain<H: Harness>(
    binding: H::Binding,
    message: Fingerprint,
    wanted: Wanted,
) {
    let config = ClusterConfig::builder()
        .fenced_retry(Duration::from_millis(5))
        .build();
    let gates = (None, None, None, None, None);
    let ((left, mut right, mut third), _running) =
        watched_draining::<H>(binding.clone(), Role::Host, config, Tuning::LOOSE, gates);
    let client = Client::new(left);
    let (interface, key) = (Fingerprint::interface::<DockApi>(), counter_key(740));
    let claim = Claim::new(interface, key.clone(), ClaimNumber(1));
    let claimed = directory_as(client, RIGHT, claim).await;
    assert_eq!(claimed, Ok(Ok(())));
    let mut asked = add_one(741, FrameKind::Send);
    asked.continuation = Some(Continuation {
        interface,
        version: 1,
        key: key.clone(),
        message,
        wanted,
        context: Vec::new(),
    });
    from_right(left, asked).await;
    let Some(declined) = next_of::<H::Binding>(&mut right, FrameKind::Outcome).await else {
        unreachable!("no outcome left");
    };
    lets_go(client, interface, key.clone()).await;
    let lapse = Err(Declined::Fenced(Duration::from_millis(1)));
    let _sender_gone = <H::Binding as Binding>::Channels::try_send(&declined, lapse);
    let kept = eventually(&binding, || async {
        matches!(directory(client, Sought(key.clone())).await, Ok(sought) if sought >= 3)
    })
    .await;
    assert!(kept, "the outcome was given up during the drain");
    let open = Advertise {
        interface,
        version: 1,
        eligible: Eligible::AnyKey,
        hosting: Hosting::Open,
        sharing: Sharing::One,
    };
    let hosts = directory_as(client, THIRD, open).await;
    assert_eq!(hosts, Ok(()));
    let arrived = pin!(next_of::<H::Binding>(&mut third, FrameKind::Outcome));
    let patience = pin!(binding.sleep(RESPONSE_TIMEOUT));
    let Either::Left((Some(taken), _)) = select(arrived, patience).await else {
        unreachable!("the outcome never reached the next host");
    };
    let _sender_gone = <H::Binding as Binding>::Channels::try_send(&taken, Ok(None));
}

/// The outcome a silo owes to a grain of an interface it does not route is
/// kept while the last silo that hosted the grain drains, and reaches the
/// grain on the silo that hosts it next: the silo has only the directory's
/// word for the drain.
pub async fn outcomes_wait_out_a_drain_on_silos_that_do_not_know_their_grain<H: Harness>(
    binding: H::Binding,
) {
    let logged = Fingerprint::message::<Logged>();
    outcome_waits_out_a_drain::<H>(binding, logged, Wanted::Reply).await;
}

/// So is the acknowledgement of a firing, which only a silo that drains itself
/// does without: given up, its firing would be repeated.
pub async fn acknowledgements_wait_out_the_drain_of_another_silo<H: Harness>(binding: H::Binding) {
    let fired = Fingerprint::message::<Fired>();
    outcome_waits_out_a_drain::<H>(binding, fired, Wanted::Acknowledgement).await;
}

/// Drain [`LEFT`], which sent [`RIGHT`] what `send` has it send of `kind` to
/// the grain of `interface` with the key of counter [`HELD`]. Once [`LEFT`]
/// hosts nothing any more, [`RIGHT`], the last silo that hosted the grain,
/// drains too and declines the frame as `why`. What `send`
/// returned is kept meanwhile, as a call nobody awaits is abandoned. A drain
/// does not wait for a call on its way, so the save of a counter keeps it
/// from ending until the silo asked where the grain of a declined call lives.
/// Returns
/// how the drain of [`LEFT`] ended, and how long it took from then on.
async fn declined_by_the_last_host<H: Harness, T>(
    binding: &H::Binding,
    (interface, kind): (Fingerprint, FrameKind),
    why: Declined,
    send: impl AsyncFnOnce(Client<Kit<H::Binding>>) -> T,
) -> (Drained, Duration) {
    let config = fenced_config(FENCE_MARGIN);
    let (entered, mut entering) = <H::Binding as Binding>::Channels::channel(Capacity::Unbounded);
    let (release, released) = <H::Binding as Binding>::Channels::channel::<()>(Capacity::Unbounded);
    let saves = SaveGate {
        entered,
        release: released,
    };
    let tuning = Tuning {
        defer_turns: Capacity::from_const(100),
        ..Tuning::LOOSE
    };
    let call = matches!(kind, FrameKind::Call(_));
    let gates = (call.then_some(saves), None, None, None, None);
    let ((left, mut right, _third), running) =
        watched_draining::<H>(binding.clone(), Role::Host, config, tuning, gates);
    let (left, key) = (Client::new(left), counter_key(HELD));
    if call {
        let noted = ask::<_, CounterApi, _>(left, HELD, Note { n: 1 }).await;
        assert_eq!(noted, Ok(1));
    }
    let claim = Claim::new(interface, key.clone(), ClaimNumber(1));
    assert_eq!(directory_as(left, RIGHT, claim).await, Ok(Ok(())));
    let _awaited = send(left).await;
    let declined = loop {
        let Some((Receive { frame, .. }, receipt)) =
            <H::Binding as Binding>::Channels::recv(&mut right).await
        else {
            unreachable!("the frame never left");
        };
        let same = core::mem::discriminant(&frame.header.kind) == core::mem::discriminant(&kind);
        if same && frame.header.interface == interface {
            break receipt;
        }
        let _sender_gone = <H::Binding as Binding>::Channels::try_send(&receipt, Ok(None));
    };
    if !call {
        disarm(binding, left, HELD, "once").await;
    }
    let (drained, started) = join(running.drain(DrainConfig::default()), async {
        let withdrawn = eventually(binding, || async { !hosted(left, interface, 0).await });
        assert!(withdrawn.await, "the draining silo still hosts the grain");
        if call {
            let saving = <H::Binding as Binding>::Channels::recv(&mut entering).await;
            assert_eq!(saving, Some(HELD), "the retiring activation never saved");
        }
        lets_go(left, interface, key.clone()).await;
        let sought = directory(left, Sought(key.clone())).await.ok();
        let started = binding.now();
        let _sender_gone = <H::Binding as Binding>::Channels::try_send(&declined, Err(why));
        if call {
            let again = eventually(binding, || async {
                directory(left, Sought(key.clone())).await.ok() > sought
            });
            assert!(again.await, "the declined call never came back");
        }
        drop(release);
        started
    })
    .await;
    (drained, binding.now().saturating_sub(started))
}

/// A firing on its way to a grain on another silo is no loss of a drain once
/// that silo, the last that hosted the grain, declined it as `why`, and the
/// drain does not wait for a host.
async fn firing_declined_by_the_last_host<H: Harness>(binding: H::Binding, why: Declined) {
    let frames = (Fingerprint::interface::<CounterApi>(), FrameKind::Send);
    let (drained, took) = declined_by_the_last_host::<H, _>(&binding, frames, why, async |left| {
        time(left, HELD, "once", adding(REMINDER_PERIOD, None, 1)).await;
    })
    .await;
    assert_eq!(drained, Drained::default());
    assert!(took < RESPONSE_TIMEOUT / 2, "the drain waited {took:?}");
}

/// A firing its last host declined as fenced, as it drains too, is no loss.
pub async fn drains_give_up_firings_their_last_host_fenced<H: Harness>(binding: H::Binding) {
    let lapse = Declined::Fenced(Duration::from_millis(1));
    firing_declined_by_the_last_host::<H>(binding, lapse).await;
}

/// Nor is one whose grain had no room there.
pub async fn drains_give_up_firings_their_last_host_had_no_room_for<H: Harness>(
    binding: H::Binding,
) {
    firing_declined_by_the_last_host::<H>(binding, Declined::Full).await;
}

/// Nor is what the clock tells a reminder grain on another silo, which
/// crosses as a call.
pub async fn drains_give_up_dues_their_last_host_declined<H: Harness>(binding: H::Binding) {
    let frames = (
        Fingerprint::interface::<CounterReminders>(),
        FrameKind::Call(0),
    );
    let lapse = Declined::Fenced(Duration::from_millis(1));
    let (drained, took) =
        declined_by_the_last_host::<H, _>(&binding, frames, lapse, async |left| {
            let reminders = GrainId::<CounterReminders>::new(HELD);
            let due = left.request_local(&reminders, Due).await;
            assert!(due.is_ok(), "the clock could not tell the grain");
            due
        })
        .await;
    assert_eq!(drained, Drained::default());
    assert!(took < RESPONSE_TIMEOUT / 2, "the drain waited {took:?}");
}

/// Where the reminder grain is that an acknowledgement goes to.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Reminders {
    Nowhere,
    /// On [`RIGHT`], which takes the acknowledgement.
    Hosted,
    /// On [`RIGHT`], which declines it, as its last host drains and lets go
    /// of the grain.
    Leaving,
}

/// Drain [`LEFT`] while the turn of a firing [`RIGHT`] sent it is held, let
/// that turn end, and return how the drain ended, how long it took from then
/// on, and what became of the acknowledgement. The reminder grain, of an
/// interface [`LEFT`] does not route, is where `reminders` says.
async fn acknowledged_while_draining<H: Harness>(
    binding: H::Binding,
    reminders: Reminders,
) -> (Drained, Duration, Vec<Undeliverable<KitPeer>>) {
    let (entered, mut entering) = <H::Binding as Binding>::Channels::channel(Capacity::Unbounded);
    let (release, released) = <H::Binding as Binding>::Channels::channel::<()>(Capacity::Unbounded);
    let saves = SaveGate {
        entered,
        release: released,
    };
    let (ear, mut hearing) = <H::Binding as Binding>::Channels::channel(Capacity::Unbounded);
    let gates = (Some(saves), None, None, Some(Ear::Told(ear)), None);
    let config = fenced_config(FENCE_MARGIN);
    let ((left, mut right, _third), running) =
        watched_draining::<H>(binding.clone(), Role::Host, config, Tuning::LOOSE, gates);
    let (interface, key) = (Fingerprint::interface::<DockApi>(), counter_key(740));
    if reminders != Reminders::Nowhere {
        let claim = Claim::new(interface, key.clone(), ClaimNumber(1));
        let claimed = directory_as(Client::new(left), RIGHT, claim).await;
        assert_eq!(claimed, Ok(Ok(())));
    }
    let mut firing = add_one(HELD, FrameKind::Send);
    firing.continuation = Some(Continuation {
        interface,
        version: 1,
        key: key.clone(),
        message: Fingerprint::message::<Fired>(),
        wanted: Wanted::Acknowledgement,
        context: Vec::new(),
    });
    from_right(left, firing).await;
    let saving = <H::Binding as Binding>::Channels::recv(&mut entering).await;
    assert_eq!(saving, Some(HELD), "the firing's turn never saved");
    let (drained, started) = join(running.drain(DrainConfig::default()), async {
        let started = binding.now();
        drop(release);
        if reminders != Reminders::Nowhere {
            let Some(taken) = next_of::<H::Binding>(&mut right, FrameKind::Outcome).await else {
                unreachable!("the acknowledgement never left");
            };
            let answer = if reminders == Reminders::Leaving {
                lets_go(Client::new(left), interface, key).await;
                Err(Declined::Fenced(Duration::from_millis(1)))
            } else {
                Ok(None)
            };
            let _sender_gone = <H::Binding as Binding>::Channels::try_send(&taken, answer);
        }
        started
    })
    .await;
    let took = binding.now().saturating_sub(started);
    let mut lost = Vec::new();
    while let Some(given_up) = <H::Binding as Binding>::Channels::try_recv(&mut hearing) {
        lost.push(given_up);
    }
    (drained, took, lost)
}

/// An acknowledgement on its way to a silo that takes none of its reminder
/// grain's messages is no loss once no silo hosts that grain: the drain does
/// not wait for a host, and nobody hears of a message given up.
pub async fn drains_give_up_acknowledgement_frames_no_silo_takes<H: Harness>(binding: H::Binding) {
    let (drained, took, lost) = acknowledged_while_draining::<H>(binding, Reminders::Nowhere).await;
    assert_eq!((drained, lost), (Drained::default(), Vec::new()));
    assert!(took < RESPONSE_TIMEOUT / 2, "the drain waited {took:?}");
}

/// Nor does the drain wait for a host once the last silo that hosted that
/// grain declined the acknowledgement, as it drains too.
pub async fn drains_give_up_acknowledgement_frames_their_last_host_declined<H: Harness>(
    binding: H::Binding,
) {
    let (drained, took, lost) = acknowledged_while_draining::<H>(binding, Reminders::Leaving).await;
    assert_eq!((drained, lost), (Drained::default(), Vec::new()));
    assert!(took < RESPONSE_TIMEOUT / 2, "the drain waited {took:?}");
}

/// The same acknowledgement still reaches its reminder grain while another
/// silo hosts it.
pub async fn drains_hand_acknowledgements_to_the_silo_of_their_grain<H: Harness>(
    binding: H::Binding,
) {
    let (drained, _, lost) = acknowledged_while_draining::<H>(binding, Reminders::Hosted).await;
    assert_eq!((drained, lost), (Drained::default(), Vec::new()));
}

/// What a call to counter [`LOOKED_UP`], which lives on [`LEFT`], answers on a
/// silo that drains, and is fenced for longer than the call waits, while the
/// lookup for it waits in the directory. `answers` runs from then on, given a
/// client of the directory, what tells that a lookup waits there, and what
/// lets one go.
async fn looked_up_under_a_fence<H: Harness>(
    binding: H::Binding,
    answers: impl AsyncFnOnce(
        Client<Kit<H::Binding>>,
        &mut Receiver<H::Binding, u32>,
        Sender<H::Binding, ()>,
    ),
) -> Result<u32, CallError> {
    let (lease, renew_every) = LONG_LEASE;
    let config = ClusterConfig::builder()
        .lease(lease)
        .renew_every(renew_every)
        .fenced_retry(Duration::from_millis(5))
        .build();
    let tuning = Tuning {
        defer_turns: Capacity::from_const(100),
        ..Tuning::LOOSE
    };
    let (entered, mut entering) = <H::Binding as Binding>::Channels::channel(Capacity::Unbounded);
    let (release, released) = <H::Binding as Binding>::Channels::channel(Capacity::Unbounded);
    let lookups = SaveGate {
        entered,
        release: released,
    };
    let (entered, mut saving) = <H::Binding as Binding>::Channels::channel(Capacity::Unbounded);
    let (retired, released) = <H::Binding as Binding>::Channels::channel::<()>(Capacity::Unbounded);
    let saves = SaveGate {
        entered,
        release: released,
    };
    let (left, right, running) = steered_cluster::<H>(
        binding.clone(),
        (Role::Host, Role::Host),
        None,
        config,
        tuning,
        (Some(saves), (None, None), None, Some(lookups), None),
    );
    let (left, right) = (Client::new(left), Client::new(right));
    let there = ask::<_, CounterApi, _>(left, LOOKED_UP, Add(4)).await;
    assert_eq!(there, Ok(4));
    let noted = ask::<_, CounterApi, _>(right, HELD, Note { n: 1 }).await;
    assert_eq!(noted, Ok(1));
    let asking = async {
        // The drain goes on at least until that counter saved.
        let retiring = <H::Binding as Binding>::Channels::recv(&mut saving).await;
        assert_eq!(retiring, Some(HELD), "the retiring activation never saved");
        let called = ask::<_, CounterApi, _>(right, LOOKED_UP, Add(1));
        let answered = async {
            looks_up(&binding, &mut entering).await;
            running.fencer().fence_within(lease);
            answers(left, &mut entering, release).await;
            drop(retired);
        };
        join(called, answered).await.0
    };
    let drain = join(running.drain(DrainConfig::default()), asking);
    let ended = super::ended_within(&binding, RESPONSE_TIMEOUT * 8, drain).await;
    let Some((_, added)) = ended else {
        unreachable!("a sender was never answered, or the drain never ended");
    };
    added
}

/// Wait until the directory holds a lookup of counter [`LOOKED_UP`].
async fn looks_up<B: Binding>(binding: &B, entering: &mut Receiver<B, u32>) {
    let entered = super::ended_within(binding, RESPONSE_TIMEOUT, B::Channels::recv(entering));
    let looked_up = entered.await.flatten();
    assert_eq!(looked_up, Some(LOOKED_UP), "nobody looked for the counter");
}

/// A sender on a silo that drains and is fenced waits for the lookup under way
/// as the fence came, and its message reaches the silo that holds the grain,
/// long before the claims of its own silo lapse.
pub async fn fenced_drains_wait_for_the_lookups_they_asked<H: Harness>(binding: H::Binding) {
    let added = looked_up_under_a_fence::<H>(binding, async |_, _, release| drop(release)).await;
    assert_eq!(added, Ok(5));
}

/// When the answer to that lookup is lost, the sender asks again rather than
/// wait for the claims of its silo to lapse, which holds nothing of the grain.
pub async fn fenced_drains_ask_again_for_a_lookup_without_an_answer<H: Harness>(
    binding: H::Binding,
) {
    let clock = binding.clone();
    let added = looked_up_under_a_fence::<H>(binding, async |left, entering, release| {
        assert_eq!(directory(left, Outage(true)).await, Ok(()));
        let_go::<H::Binding>(&release);
        looks_up(&clock, entering).await;
        assert_eq!(directory(left, Outage(false)).await, Ok(()));
        drop(release);
    })
    .await;
    assert_eq!(added, Ok(5));
}
