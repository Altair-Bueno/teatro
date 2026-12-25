//! What the drain of a silo without a network does with the outcomes of
//! calls made with `call_into`.

use alloc::boxed::Box;
use core::convert::Infallible;
use core::fmt;
use core::pin::pin;
use core::time::Duration;

use futures_util::future::Either;
use futures_util::future::select;
use teatro::Activation as _;
use teatro::Anywhere;
use teatro::CallError;
use teatro::Grain;
use teatro::GrainId;
use teatro::LocalCallInto;
use teatro::LocalHandle;
use teatro::Message;
use teatro::NoReply;
use teatro::Outcome;
use teatro::Persist as _;
use teatro::Persistence;
use teatro::Pinned;
use teatro::Virtual;
use teatro::system::Load;
use teatro::system::SpawnApi;
use teatro::system::StoreApi;
use teatro_silo::Binding;
use teatro_silo::Boot;
use teatro_silo::Capacity;
use teatro_silo::Channels as _;
use teatro_silo::Client;
use teatro_silo::Cx;
use teatro_silo::DrainConfig;
use teatro_silo::Drained;
use teatro_silo::Host;
use teatro_silo::HostConfig;
use teatro_silo::LocalTask;
use teatro_silo::Running;
use teatro_silo::Silo;
use teatro_silo::SiloConfig;
use teatro_silo::SpawnLocal;
use teatro_silo::Standalone;
use teatro_silo::Undeliverable;
use teatro_silo::local;

use super::Receiver;
use super::Sender;
use crate::Harness;
use crate::KitStore;
use crate::RESPONSE_TIMEOUT;
use crate::UNSAVABLE;
use crate::drain_fully;
use crate::kit::silo::kit_config;
use crate::started;

/// The key of the only [`Stone`], and those of two millers.
const STONE: u32 = 1;
const HERE: u32 = 1;
const THERE: u32 = 2;

/// How long a stone grinds one load.
const GRINDS: Duration = RESPONSE_TIMEOUT.checked_div(10).unwrap();

/// How long a miller stays active without a message when it does not stay
/// for good: less than a stone grinds.
const IDLE: Duration = GRINDS.checked_div(4).unwrap();

/// Suite message `kit.mill.grind`: grind a load, which takes [`GRINDS`].
#[derive(Debug, Message)]
#[message(name = "kit.mill.grind", reply = u32)]
pub(crate) struct Grind {
    load: u32,
}

/// Suite message `kit.mill.ground`: the outcome of a [`Grind`], after which
/// `more` such loads follow.
#[derive(Debug, Message)]
#[message(name = "kit.mill.ground", reply = ())]
pub(crate) struct Ground {
    more: u32,
    load: Option<u32>,
}

impl Outcome<Grind> for Ground {
    type Context = u32;
}

impl From<(u32, Result<u32, CallError>)> for Ground {
    fn from((more, ground): (u32, Result<u32, CallError>)) -> Self {
        Self {
            more,
            load: ground.ok(),
        }
    }
}

/// Pinned grains.
#[teatro::interface(name = "kit.mill.stone", version = 1, key = u32, placement = Anywhere)]
pub(crate) trait StoneApi {
    #[accepts]
    fn grind(_: Grind);
}

/// Virtual grains that keep what was ground for them.
#[teatro::interface(name = "kit.mill.miller", version = 1, key = u32, placement = Anywhere)]
pub(crate) trait MillerApi {
    /// Suite message `kit.mill.order`: have `load` ground for miller `to`,
    /// and then `more` such loads, one after another.
    fn order(load: u32, to: u32, more: u32);
    #[accepts]
    fn ground(_: Ground);
}

/// A pinned grain that grinds one load at a time.
#[derive(Debug, Default, teatro::LocalDispatch)]
pub(crate) struct Stone;

impl Grain for Stone {
    type Interface = StoneApi;
    type Error = NoReply;
}

impl Pinned for Stone {}

impl<B: Binding> LocalHandle<Grind, Cx<Mill<B>, StoneApi>> for Stone {
    async fn handle(
        &mut self,
        Grind { load }: Grind,
        cx: &mut Cx<Mill<B>, StoneApi>,
    ) -> Result<u32, NoReply> {
        cx.silo().binding().sleep(GRINDS).await;
        Ok(load)
    }
}

/// A virtual grain, which defers the save of every turn that changes it.
#[derive(Debug, Default, Clone, teatro::LocalDispatch)]
pub(crate) struct Miller {
    ground: u32,
}

impl Grain for Miller {
    type Interface = MillerApi;
    type Error = NoReply;
}

impl Virtual for Miller {}

/// Have the stone grind `load` for miller `to`.
async fn grind<B: Binding + SpawnLocal>(
    cx: &mut Cx<Mill<B>, MillerApi>,
    (load, to, more): (u32, u32, u32),
) -> Result<(), NoReply> {
    let (stone, to) = (GrainId::<StoneApi>::new(STONE), GrainId::new(to));
    LocalCallInto::<StoneApi, Grind, MillerApi, Ground>::call_into(
        cx,
        &stone,
        Grind { load },
        &to,
        more,
    )
    .await
    .map_err(|_| NoReply)
}

impl<B: Binding + SpawnLocal> LocalHandle<Order, Cx<Mill<B>, MillerApi>> for Miller {
    async fn handle(
        &mut self,
        Order { load, to, more }: Order,
        cx: &mut Cx<Mill<B>, MillerApi>,
    ) -> Result<(), NoReply> {
        cx.persist(Persistence::Skip);
        grind(cx, (load, to, more)).await
    }
}

impl<B: Binding + SpawnLocal> LocalHandle<Ground, Cx<Mill<B>, MillerApi>> for Miller {
    async fn handle(
        &mut self,
        Ground { more, load }: Ground,
        cx: &mut Cx<Mill<B>, MillerApi>,
    ) -> Result<(), NoReply> {
        let load = load.ok_or(NoReply)?;
        self.ground = self.ground.saturating_add(load);
        cx.persist(Persistence::Defer);
        let Some(more) = more.checked_sub(1) else {
            return Ok(());
        };
        let me = *cx.id().key();
        grind(cx, (load, me, more)).await
    }
}

/// A silo without a network that hosts them.
pub(crate) struct Mill<B: Binding> {
    binding: B,
    config: SiloConfig,
    spawner: Host<SpawnApi<LocalTask>, Self>,
    stones: Host<StoneApi, Self>,
    millers: Host<MillerApi, Self>,
    store: Host<StoreApi<Miller>, Self>,
    lost: Sender<B, ()>,
}

impl<B: Binding> fmt::Debug for Mill<B> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("Mill")
    }
}

impl<B: Binding> Silo for Mill<B> {
    type Binding = B;
    type Flavor = teatro_silo::binding::Local;
    type Cluster = Standalone;

    fn binding(&self) -> &B {
        &self.binding
    }

    fn config(&self) -> &SiloConfig {
        &self.config
    }

    fn undelivered(&'static self, _: &Undeliverable<Infallible>) {
        let _test_gone = B::Channels::try_send(&self.lost, ());
    }
}

teatro_silo::routes!(impl<B: Binding> Mill<B> {
    SpawnApi<LocalTask> => spawner,
    StoneApi => stones,
    MillerApi => millers,
    StoreApi<Miller> => store,
});

/// The test's side of a [`Mill`].
struct Yard<B: Binding> {
    client: Client<Mill<B>>,
    running: Running<Mill<B>>,
    /// Told of each message the silo lost.
    lost: Receiver<B, ()>,
}

impl<B: Binding + SpawnLocal> Yard<B> {
    /// A silo whose millers retire after `idle` without a message.
    fn open(binding: B, idle: Option<Duration>) -> Self {
        let mut boot = Boot::new();
        let config = HostConfig::default;
        let millers = HostConfig::builder()
            .idle(idle)
            .defer_turns(Capacity::from_const(100))
            .defer_for(None)
            .build();
        let (lost, losses) = B::Channels::channel(Capacity::Unbounded);
        let silo: &'static Mill<B> = Box::leak(Box::new(Mill {
            binding,
            config: kit_config(),
            spawner: local::spawner(&mut boot, config()),
            stones: local::pin(&mut boot, config(), [(STONE, Stone)]),
            millers: local::host_virtual::<Miller, _>(&mut boot, millers),
            store: local::pin_all(&mut boot, config(), KitStore::default()),
            lost,
        }));
        Self {
            client: Client::new(silo),
            running: started(boot.start(silo)),
            lost: losses,
        }
    }

    /// Have miller [`HERE`] order a `load` of 3 for miller `to`, and `more`
    /// like it.
    async fn order(&self, to: u32, more: u32) {
        let order = Order { load: 3, to, more };
        let here = GrainId::<MillerApi>::new(HERE);
        let Ok(ordered) = self.client.request_local(&here, order).await else {
            unreachable!("the miller took no order");
        };
        assert_eq!(ordered.reply().await, Ok(()));
    }

    /// What the store holds for miller `key`.
    async fn stored(&self, key: u32) -> Option<u32> {
        let store = GrainId::<StoreApi<Miller>>::new(GrainId::new(key));
        let Ok(loaded) = self.client.request_local(&store, Load::new()).await else {
            unreachable!("the store takes requests");
        };
        let loaded = loaded.reply().await.ok().flatten();
        loaded.map(|(miller, _)| miller.ground)
    }
}

/// A drain that began as a pinned grain still ran the call of a virtual
/// grain hands that grain the outcome, although it retired meanwhile, and
/// saves the turn, which the grain defers.
pub async fn drains_hand_outcomes_to_grains_that_retired<H: Harness>(binding: H::Binding) {
    let yard = Yard::open(binding, None);
    yard.order(HERE, 0).await;
    drain_fully(&yard.running).await;
    assert_eq!(yard.stored(HERE).await, Some(3));
}

/// The same holds for a grain that had gone idle before the drain began.
pub async fn drains_hand_outcomes_to_grains_gone_idle<H: Harness>(binding: H::Binding) {
    let yard = Yard::open(binding.clone(), Some(IDLE));
    yard.order(HERE, 0).await;
    binding.sleep(IDLE.saturating_mul(2)).await;
    drain_fully(&yard.running).await;
    assert_eq!(yard.stored(HERE).await, Some(3));
}

/// So does it for a grain other than the caller, one that was never active.
pub async fn drains_hand_outcomes_to_grains_other_than_the_caller<H: Harness>(binding: H::Binding) {
    let yard = Yard::open(binding, None);
    yard.order(THERE, 0).await;
    drain_fully(&yard.running).await;
    assert_eq!(yard.stored(HERE).await, None);
    assert_eq!(yard.stored(THERE).await, Some(3));
}

/// A drain waits for the calls that the outcomes it handed over make, and
/// hands over their outcomes too, each to a grain that starts from what the
/// one before it saved.
pub async fn drains_hand_over_the_outcomes_of_calls_outcomes_make<H: Harness>(binding: H::Binding) {
    let yard = Yard::open(binding, None);
    yard.order(HERE, 2).await;
    drain_fully(&yard.running).await;
    assert_eq!(yard.stored(HERE).await, Some(9));
}

/// A drain reports the turn on an outcome that its grain deferred and the
/// store then refused.
pub async fn drains_report_turns_on_outcomes_the_store_refused<H: Harness>(binding: H::Binding) {
    let yard = Yard::open(binding, None);
    yard.order(UNSAVABLE, 0).await;
    let drained = yard.running.drain(DrainConfig::default()).await;
    let unsaved = Drained {
        unsaved: 1,
        ..Drained::default()
    };
    assert_eq!(drained, unsaved);
}

/// A drain ends although every outcome starts the next call, once its
/// window passed, or without one a response timeout after the other grains
/// ended: it says that it was cut short, and the grain has saved what it heard.
pub async fn drains_end_although_outcomes_go_on_calling<H: Harness>(binding: H::Binding) {
    for window in [None, Some(GRINDS.saturating_mul(4))] {
        let yard = Yard::open(binding.clone(), None);
        yard.order(HERE, u32::MAX).await;
        let drain = pin!(
            yard.running
                .drain(DrainConfig::builder().window(window).build())
        );
        let ages = pin!(binding.sleep(RESPONSE_TIMEOUT.saturating_mul(3)));
        let Either::Left((drained, _)) = select(drain, ages).await else {
            unreachable!("the drain with {window:?} goes on");
        };
        assert!(drained.cut_short, "with {window:?}: {drained:?}");
        assert_eq!(drained.unsaved, 0, "with {window:?}");
        let Some(ground) = yard.stored(HERE).await else {
            unreachable!("the grain heard no outcome with {window:?}");
        };
        assert!(ground >= 6, "the grain heard {ground} with {window:?}");
    }
}

/// An outcome that comes once a drain gave up waiting for the activations
/// reaches no grain: the drain says that it was cut short, and the silo hears
/// of the outcome.
pub async fn drains_past_their_window_give_up_later_outcomes<H: Harness>(binding: H::Binding) {
    let mut yard = Yard::open(binding, None);
    yard.order(HERE, 0).await;
    let window = DrainConfig::builder().window(Some(Duration::ZERO)).build();
    assert!(yard.running.drain(window).await.cut_short);
    let lost = <H::Binding as Binding>::Channels::recv(&mut yard.lost).await;
    assert_eq!(lost, Some(()));
    assert_eq!(yard.stored(HERE).await, None);
}

/// An outcome that comes after a drain whose window passed while the pinned
/// grain still ran reaches its grain, and the next drain is clean.
pub async fn drains_after_one_cut_short_hand_over_its_outcomes<H: Harness>(binding: H::Binding) {
    let yard = Yard::open(binding, None);
    yard.order(HERE, 0).await;
    let window = DrainConfig::builder().window(Some(IDLE)).build();
    assert!(yard.running.drain(window).await.cut_short);
    drain_fully(&yard.running).await;
    assert_eq!(yard.stored(HERE).await, Some(3));
}
