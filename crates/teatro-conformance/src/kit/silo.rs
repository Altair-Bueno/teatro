//! The silo of the suite: how it hosts its grains.

use alloc::vec::Vec;
use core::fmt;
#[cfg(feature = "tracing")]
use core::num::NonZeroU128;
use core::time::Duration;

use teatro::Accepts;
use teatro::CallError;
use teatro::GrainId;
use teatro::GrainInterface;
use teatro::Message;
use teatro::system::DirectoryApi;
use teatro::system::SetReminderApi;
use teatro::system::SpawnApi;
use teatro::system::StoreApi;
use teatro::system::StreamApi;
use teatro::system::SubscribersApi;
use teatro::system::TopicApi;
#[cfg(feature = "tracing")]
use teatro::system::TraceContext;
use teatro_silo::Awaits;
use teatro_silo::Binding;
use teatro_silo::Boot;
use teatro_silo::Capacity;
use teatro_silo::Channels;
use teatro_silo::Client;
use teatro_silo::ClockApi;
use teatro_silo::Fanout;
use teatro_silo::FanoutApi;
use teatro_silo::FiringConfig;
use teatro_silo::Host;
use teatro_silo::HostConfig;
use teatro_silo::Local;
use teatro_silo::LocalTask;
use teatro_silo::Network;
use teatro_silo::NotStarted;
use teatro_silo::Publisher;
use teatro_silo::ReminderHosts;
use teatro_silo::Reminders;
use teatro_silo::RemindersConfig;
use teatro_silo::Route;
use teatro_silo::Running;
use teatro_silo::ScanConfig;
use teatro_silo::Sends;
use teatro_silo::Silo;
use teatro_silo::SiloConfig;
use teatro_silo::SiloHandle;
use teatro_silo::Sourced;
use teatro_silo::SpawnLocal;
use teatro_silo::StoredConfig;
use teatro_silo::Stream;
use teatro_silo::Subscribers;
use teatro_silo::Undeliverable;
use teatro_silo::local;

use crate::BUS;
use crate::Bus;
use crate::BusApi;
use crate::Counter;
use crate::CounterApi;
use crate::CounterMail;
use crate::Echo;
use crate::EchoApi;
use crate::Flaky;
use crate::FlakyPoolApi;
use crate::Gauge;
use crate::GaugeApi;
use crate::Get;
use crate::Heard;
use crate::HeldStore;
use crate::KeeperApi;
use crate::KitClaimsApi;
use crate::KitCluster;
use crate::KitPeer;
use crate::KitStore;
use crate::LEFT;
use crate::LastingStores;
use crate::LendingApi;
use crate::Member;
use crate::Meter;
use crate::MeterApi;
use crate::NobodyApi;
use crate::POOL;
use crate::PoolApi;
use crate::REMINDER_PERIOD;
use crate::RESPONSE_TIMEOUT;
use crate::RIGHT;
use crate::Reader;
use crate::SaveGate;
use crate::SourcePublisher;
use crate::TallyApi;
use crate::Ticks;
use crate::WorkerApi;
use crate::pool_config;

/// The silo the suite runs.
pub struct Kit<B: Binding> {
    pub(crate) binding: B,
    pub(crate) config: SiloConfig,
    /// How long a reader of its links waits for the reply to a call, to answer
    /// with it, if it does.
    pub(crate) answers: Option<Duration>,
    pub(crate) spawner: Host<SpawnApi<LocalTask>, Self>,
    pub(crate) counters: Host<CounterApi, Self, CounterMail>,
    pub(crate) counter_store: Host<StoreApi<Counter>, Self>,
    pub(crate) counter_reminders: ReminderHosts<CounterApi, Self>,
    pub(crate) clock: Host<ClockApi<Local>, Self>,
    pub(crate) workers: Host<WorkerApi, Self>,
    pub(crate) buses: Host<BusApi, Self>,
    pub(crate) tallies: Host<TallyApi, Self>,
    pub(crate) echoes: Host<EchoApi, Self>,
    pub(crate) pool: Host<PoolApi, Self>,
    pub(crate) flaky_pool: Host<FlakyPoolApi, Self>,
    pub(crate) meters: Host<MeterApi, Self>,
    pub(crate) lending: Host<LendingApi, Self>,
    pub(crate) keepers: Host<KeeperApi, Self>,
    pub(crate) meter_store: Host<StoreApi<Meter>, Self>,
    pub(crate) gauges: Host<GaugeApi, Self>,
    pub(crate) gauge_store: Host<StoreApi<Gauge>, Self>,
    pub(crate) nobody: Host<NobodyApi, Self>,
    pub(crate) claims: Host<KitClaimsApi, Self>,
    pub(crate) view: Host<DirectoryApi<Vec<u8>, KitPeer>, Self>,
    pub(crate) ticks: Host<TopicApi<Ticks>, Self>,
    pub(crate) tick_streams: Host<StreamApi<Ticks>, Self>,
    pub(crate) tick_store: Host<StoreApi<Stream<Ticks>>, Self>,
    pub(crate) tick_fanout: Host<FanoutApi<Ticks>, Self>,
    pub(crate) tick_counters: Host<TickCounters, Self>,
    pub(crate) tick_counter_store: Host<StoreApi<Subscribers<Ticks, CounterApi, Heard>>, Self>,
    /// The store of the subscribers of [`Ticks`] laid out as
    /// [`TickLayout::Sourced`].
    pub(crate) sourced_store: Host<SourcedStore, Self>,
    pub(crate) network: Option<Network<Self>>,
    /// Counts the messages the silo gave up, as the suite's cluster does.
    pub(crate) lost: Option<Hook<B>>,
    /// Who else hears of them, as the test asked for.
    pub(crate) ear: Option<Ear<B>>,
}

/// Hears of a message a suite silo gave up.
pub(crate) type Hook<B> = fn(&SiloHandle<Kit<B>>, &Undeliverable<KitPeer>);

/// Who hears of the messages a suite silo gave up, besides its counts.
pub(crate) enum Ear<B: Binding> {
    /// A hook of the scenario.
    Hook(Hook<B>),
    /// The test, over this channel.
    Told(<B::Channels as Channels>::Sender<Undeliverable<KitPeer>>),
}

impl<B: Binding> fmt::Debug for Kit<B> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("Kit")
    }
}

/// The reminders that deliver a counter's mail.
pub(crate) type CounterFront = SetReminderApi<CounterApi, CounterMail>;

/// The reminder grains that keep a counter's reminders.
pub(crate) type CounterReminders = teatro_silo::RemindersApi<CounterApi, CounterMail>;

/// Their state, as the store has it.
pub(crate) type CounterTables = Reminders<CounterApi, CounterMail>;

/// How long a reminder grain of the suite's cluster may idle before it
/// retires.
pub(crate) const REMINDER_IDLE: Duration = Duration::from_millis(100);

/// The reminders of the suite's cluster: their reminder grains retire after
/// [`REMINDER_IDLE`], and each one's mailbox holds `mailbox` messages; a
/// firing not delivered is delivered again five reminder periods later, up to
/// `attempts` times, and one nothing is heard of after `ack_wait`. The silo
/// looks for reminders no clock wakes every `scan`, when given.
pub(crate) fn kit_reminders(
    mailbox: Capacity,
    attempts: Capacity,
    ack_wait: Duration,
    scan: Option<Duration>,
) -> RemindersConfig {
    let reminders = HostConfig::builder()
        .idle(Some(REMINDER_IDLE))
        .mailbox(mailbox)
        .build();
    let firings = FiringConfig::builder()
        .retry_every(REMINDER_PERIOD * 5)
        .attempts(attempts)
        .ack_wait(ack_wait)
        .build();
    RemindersConfig::builder()
        .reminders(reminders)
        .firings(firings)
        .scan(ScanConfig::builder().every(scan).build())
        .build()
}

/// Counters listening to [`Ticks`].
pub(crate) type TickCounters = SubscribersApi<Ticks, CounterApi, Heard>;

/// The store of those listening to [`Ticks`] whose items an outside source
/// keeps.
pub(crate) type SourcedStore = StoreApi<Subscribers<Ticks, CounterApi, Heard, Sourced>>;

/// The hosts of the suite's topic grains.
pub(crate) struct TickHosts<B: Binding> {
    pub(crate) ticks: Host<TopicApi<Ticks>, Kit<B>>,
    pub(crate) tick_streams: Host<StreamApi<Ticks>, Kit<B>>,
    pub(crate) tick_fanout: Host<FanoutApi<Ticks>, Kit<B>>,
    pub(crate) tick_counters: Host<TickCounters, Kit<B>>,
    pub(crate) sourced_store: Host<SourcedStore, Kit<B>>,
}

/// Where the grains of [`Ticks`] live in the suite's cluster.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum TickLayout {
    /// Every silo hosts every tick grain, and its fanout knows
    /// [`TickCounters`].
    Everywhere,
    /// [`LEFT`] alone hosts streams, and [`RIGHT`] alone hosts
    /// [`TickCounters`], which the fanout of [`LEFT`] knows.
    SubscribersRight,
    /// [`SubscribersRight`](Self::SubscribersRight), but the fanout of
    /// [`LEFT`] does not know [`TickCounters`].
    SubscribersUnknownLeft,
    /// Every silo hosts every tick grain, but no fanout knows
    /// [`TickCounters`].
    SubscribersUnknown,
    /// [`RIGHT`] alone hosts streams and [`TickCounters`], which its fanout
    /// does not know.
    SubscribersUnknownRight,
    /// Every silo hosts the publisher of an outside source and
    /// [`TickCounters`], which keep their subscribers in one store: no stream
    /// and no fanout.
    Sourced,
}

impl TickLayout {
    /// Whether silo `me` hosts streams.
    fn streams(self, me: KitPeer) -> bool {
        match self {
            Self::Everywhere | Self::SubscribersUnknown => true,
            Self::Sourced => false,
            Self::SubscribersRight | Self::SubscribersUnknownLeft => me == LEFT,
            Self::SubscribersUnknownRight => me == RIGHT,
        }
    }

    /// Whether silo `me` hosts [`TickCounters`].
    fn counters(self, me: KitPeer) -> bool {
        matches!(self, Self::Everywhere | Self::SubscribersUnknown) || me == RIGHT
    }
}

impl<B: Binding + SpawnLocal> TickHosts<B> {
    fn new(boot: &mut Boot<Kit<B>>) -> Self {
        Self::laid_out(boot, LEFT, TickLayout::Everywhere, None, None)
    }

    /// The tick grains of silo `me` in a cluster laid out as `layout` says.
    /// Those of [`TickLayout::Sourced`] need the `source`, and keep their
    /// subscribers in the store of `shared` when given.
    pub(crate) fn laid_out(
        boot: &mut Boot<Kit<B>>,
        me: KitPeer,
        layout: TickLayout,
        source: Option<&<B::Channels as Channels>::Sender<(u32, u32)>>,
        shared: Option<&Kit<B>>,
    ) -> Self {
        let config = HostConfig::default;
        if layout == TickLayout::Sourced {
            let Some(source) = source else {
                unreachable!("a silo of sourced items has a source");
            };
            let publisher = SourcePublisher::<B>::new(source.clone());
            let publisher = local::pin_all(boot, config(), publisher);
            let (sourced, listening) = local::sourced(boot, publisher, LastingStores)
                .subscriber::<CounterApi, Heard>(StoredConfig::default())
                .finish();
            return Self {
                ticks: sourced.publisher,
                tick_streams: Host::nothing(),
                tick_fanout: Host::nothing(),
                tick_counters: listening.grains,
                sourced_store: shared
                    .and_then(|other| other.sourced_store.share())
                    .unwrap_or(listening.store),
            };
        }
        let fanout = Fanout::<Ticks, Kit<B>, Local>::default();
        let unknown = match layout {
            TickLayout::Everywhere | TickLayout::SubscribersRight | TickLayout::Sourced => false,
            TickLayout::SubscribersUnknownLeft => me == LEFT,
            TickLayout::SubscribersUnknown | TickLayout::SubscribersUnknownRight => true,
        };
        let fanout = if unknown {
            fanout
        } else {
            fanout.knowing::<CounterApi, Heard>()
        };
        Self {
            ticks: local::pin_all(boot, config(), Publisher::<Ticks>::default()),
            tick_streams: if layout.streams(me) {
                local::host_virtual::<Stream<Ticks>, _>(boot, config())
            } else {
                local::host_remote::<StreamApi<Ticks>, _>(boot, config())
            },
            tick_fanout: local::pin_all(boot, config(), fanout),
            tick_counters: if layout.counters(me) {
                local::host_virtual::<Subscribers<Ticks, CounterApi, Heard>, _>(boot, config())
            } else if layout == TickLayout::SubscribersRight {
                local::host_remote::<TickCounters, _>(boot, config())
            } else {
                Host::nothing()
            },
            sourced_store: Host::nothing(),
        }
    }
}

impl<B: Binding> Silo for Kit<B> {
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
        if let Some(count) = silo.lost {
            count(silo, lost);
        }
        match &silo.ear {
            Some(Ear::Hook(hook)) => hook(silo, lost),
            Some(Ear::Told(told)) => {
                let _test_gone = <B::Channels as Channels>::try_send(told, lost.clone());
            }
            None => {}
        }
    }

    /// Every silo of the kit shares the subscriber of its test, so a span's
    /// own identity tells it apart on all of them.
    #[cfg(feature = "tracing")]
    fn trace_context(&self, span: &tracing::Span) -> Option<TraceContext> {
        Some(TraceContext {
            trace: NonZeroU128::MIN,
            span: span.id()?.into_non_zero_u64(),
            flags: 0,
        })
    }

    #[cfg(feature = "tracing")]
    fn continue_trace(&self, span: &tracing::Span, sender: TraceContext) {
        span.follows_from(tracing::span::Id::from_non_zero_u64(sender.span));
    }
}

teatro_silo::routes!(impl<B: Binding> Kit<B> {
    SpawnApi<LocalTask> => spawner,
    CounterApi => counters as Counter,
    StoreApi<Counter> => counter_store,
    SetReminderApi<CounterApi, _> => counter_reminders,
    ClockApi<Local> => clock,
    WorkerApi => workers,
    BusApi => buses,
    TallyApi => tallies,
    EchoApi => echoes,
    PoolApi => pool,
    FlakyPoolApi => flaky_pool,
    MeterApi => meters,
    LendingApi => lending,
    KeeperApi => keepers,
    StoreApi<Meter> => meter_store,
    GaugeApi => gauges,
    StoreApi<Gauge> => gauge_store,
    NobodyApi => nobody,
    KitClaimsApi => claims,
    DirectoryApi<Vec<u8>, KitPeer> => view,
    TopicApi<Ticks> => ticks,
    StreamApi<Ticks> => tick_streams,
    StoreApi<Stream<Ticks>> => tick_store,
    FanoutApi<Ticks> => tick_fanout,
    TickCounters => tick_counters,
    StoreApi<Subscribers<Ticks, CounterApi, Heard>> => tick_counter_store,
    SourcedStore => sourced_store,
});

/// Capacities of the suite silo, to run scenarios against small mailboxes.
#[derive(Debug, Clone, Copy)]
pub struct Tight {
    /// Each counter activation's mailbox.
    pub mailbox: Capacity,
    /// The counters' activator mailbox.
    pub activator: Capacity,
    /// The counter store's mailbox.
    pub store: Capacity,
    /// The spawner's mailbox.
    pub spawner: Capacity,
}

impl Tight {
    /// Everything unbounded.
    pub const LOOSE: Self = Self {
        mailbox: Capacity::Unbounded,
        activator: Capacity::Unbounded,
        store: Capacity::Unbounded,
        spawner: Capacity::Unbounded,
    };
}

impl<B: Binding + SpawnLocal> Kit<B> {
    /// A silo hosting every suite grain on `binding`. Counters retire after
    /// `idle` without requests, when given.
    pub fn start(binding: B, idle: Option<Duration>) -> SiloHandle<Self> {
        Self::build(binding, idle, Tight::LOOSE)
    }

    /// A silo hosting every suite grain on `binding`, with the capacities
    /// of `tight` for counters.
    pub fn build(binding: B, idle: Option<Duration>, tight: Tight) -> SiloHandle<Self> {
        let counters = HostConfig::builder()
            .idle(idle)
            .mailbox(tight.mailbox)
            .activator(tight.activator)
            .build();
        let counter_store = HostConfig::builder().mailbox(tight.store).build();
        let spawner = HostConfig::builder().mailbox(tight.spawner).build();
        Self::assembled(
            binding,
            counters,
            counter_store,
            spawner,
            (None, kit_config(), None),
        )
        .0
    }

    /// A silo hosting every suite grain on `binding`, with `counters` for
    /// counters and `counter_store` for their store.
    pub fn with(binding: B, counters: HostConfig, counter_store: HostConfig) -> SiloHandle<Self> {
        Self::running(binding, counters, counter_store).0
    }

    /// [`with`](Self::with), keeping the handle that drains the silo.
    pub fn running(
        binding: B,
        counters: HostConfig,
        counter_store: HostConfig,
    ) -> (SiloHandle<Self>, Running<Self>) {
        let spawner = HostConfig::default();
        Self::assembled(
            binding,
            counters,
            counter_store,
            spawner,
            (None, kit_config(), None),
        )
    }

    /// [`running`](Self::running), with `spawner` for the spawner, the
    /// counters' store holding at `gate`, the silo set as `config` says, and
    /// `ear` hearing of the messages it gives up.
    pub(crate) fn assembled(
        binding: B,
        counters: HostConfig,
        counter_store: HostConfig,
        spawner: HostConfig,
        (gate, config, ear): (Option<SaveGate<B>>, SiloConfig, Option<Ear<B>>),
    ) -> (SiloHandle<Self>, Running<Self>) {
        let mut boot = Boot::new();
        let rest = (gate, config, ear);
        let silo = Self::lone(&mut boot, binding, counters, counter_store, spawner, rest);
        let running = started(boot.start(silo));
        (running.handle(), running)
    }

    /// The silo that [`assembled`](Self::assembled) starts, its grains hosted
    /// on `boot`.
    pub(crate) fn lone(
        boot: &mut Boot<Self>,
        binding: B,
        counters: HostConfig,
        counter_store: HostConfig,
        spawner: HostConfig,
        (gate, config, ear): (Option<SaveGate<B>>, SiloConfig, Option<Ear<B>>),
    ) -> Self {
        let tick_hosts = TickHosts::new(boot);
        let tick_store = local::pin_all(
            boot,
            HostConfig::default(),
            KitStore::<Stream<Ticks>>::default(),
        );
        let tick_counter_store = local::pin_all(
            boot,
            HostConfig::default(),
            KitStore::<Subscribers<Ticks, CounterApi, Heard>>::default(),
        );
        Self {
            binding,
            config,
            answers: None,
            spawner: local::spawner(boot, spawner),
            counters: local::host_virtual::<Counter, _>(boot, counters),
            counter_store: local::pin_all(boot, counter_store, HeldStore::<B>::new(gate)),
            counter_reminders: ReminderHosts::nothing(),
            clock: Host::nothing(),
            workers: local::host_stateless::<Reader, _>(boot, HostConfig::default()),
            buses: local::pin(boot, HostConfig::default(), [(BUS, Bus)]),
            tallies: Host::nothing(),
            echoes: local::pin_all(boot, HostConfig::default(), Echo),
            pool: local::pool::<Member, _>(boot, pool_config(), [POOL]),
            flaky_pool: local::pool::<Flaky, _>(boot, pool_config(), [POOL]),
            meters: local::host_virtual::<Meter, _>(boot, HostConfig::default()),
            lending: Host::nothing(),
            keepers: Host::nothing(),
            meter_store: local::pin_all(boot, HostConfig::default(), KitStore::<Meter>::default()),
            gauges: Host::nothing(),
            gauge_store: Host::nothing(),
            nobody: Host::nothing(),
            claims: Host::nothing(),
            view: Host::nothing(),
            ticks: tick_hosts.ticks,
            tick_streams: tick_hosts.tick_streams,
            tick_store,
            tick_fanout: tick_hosts.tick_fanout,
            tick_counters: tick_hosts.tick_counters,
            tick_counter_store,
            sourced_store: tick_hosts.sourced_store,
            network: None,
            lost: None,
            ear,
        }
    }
}

/// The handle of a silo that started.
pub(crate) fn started<S: Silo>(started: Result<Running<S>, NotStarted>) -> Running<S> {
    match started {
        Ok(running) => running,
        Err(error) => unreachable!("the silo did not start: {error:?}"),
    }
}

/// The settings of the suite's lone silos.
pub(crate) fn kit_config() -> SiloConfig {
    SiloConfig::builder()
        .response_timeout(RESPONSE_TIMEOUT)
        .delivery_retry_every(Duration::from_millis(10))
        .build()
}

pub(crate) async fn ask<B, I, M>(
    client: &Client<Kit<B>>,
    key: u32,
    msg: M,
) -> Result<M::Reply, CallError>
where
    B: Binding,
    Kit<B>: Route<I>,
    I: Accepts<M>
        + GrainInterface<Key = u32, Placement: Sends<Kit<B>, I, M> + Awaits<Kit<B>, I, M>>,
    M: Message<Reply: Send>,
{
    match client.request_local(&GrainId::<I>::new(key), msg).await {
        Ok(awaiting) => awaiting.reply().await,
        Err(undelivered) => Err(undelivered.error()),
    }
}

pub(crate) async fn count<B: Binding>(client: &Client<Kit<B>>, key: u32) -> Result<u32, CallError> {
    ask::<B, CounterApi, _>(client, key, Get).await
}
