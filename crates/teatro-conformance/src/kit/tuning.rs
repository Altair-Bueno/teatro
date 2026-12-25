//! What a test changes on the silos of a cluster.

use alloc::boxed::Box;
use alloc::vec::Vec;
use core::time::Duration;

use teatro::GrainInterface;
use teatro::runtime::Fingerprint;
use teatro::system::DEFAULT_FRAME_LIMIT;
use teatro::system::DirectoryApi;
use teatro::system::Kind;
use teatro::system::LinkApi;
use teatro::system::Receive;
use teatro_silo::Binding;
use teatro_silo::Boot;
use teatro_silo::Capacity;
use teatro_silo::Channels;
use teatro_silo::Client;
use teatro_silo::ClockApi;
use teatro_silo::ClockConfig;
use teatro_silo::ClusterConfig;
use teatro_silo::Declined;
use teatro_silo::Host;
use teatro_silo::HostConfig;
use teatro_silo::Joining;
use teatro_silo::Local;
use teatro_silo::LocalTask;
use teatro_silo::MemoryStore;
use teatro_silo::MemoryStores;
use teatro_silo::ReminderHosts;
use teatro_silo::Replying;
use teatro_silo::Silo as _;
use teatro_silo::SiloConfig;
use teatro_silo::SiloHandle;
use teatro_silo::SpawnLocal;
use teatro_silo::Stream;
use teatro_silo::Subscribers;
use teatro_silo::local;

use crate::BUS;
use crate::BoundedLink;
use crate::Bus;
use crate::Counter;
use crate::CounterApi;
use crate::Echo;
use crate::FailingLink;
use crate::Flaky;
use crate::Gauge;
use crate::Heard;
use crate::HeldDirectory;
use crate::HeldSend;
use crate::HeldSpawner;
use crate::HeldStore;
use crate::HeldTables;
use crate::KEPT;
use crate::Keeper;
use crate::KeeperApi;
use crate::Kit;
use crate::KitClaims;
use crate::KitCodec;
use crate::KitFrames;
use crate::KitHold;
use crate::KitInbox;
use crate::KitLink;
use crate::KitPeer;
use crate::KitReceipt;
use crate::KitStore;
use crate::LEFT;
use crate::LastingStores;
use crate::Lender;
use crate::LendingApi;
use crate::ListClock;
use crate::Member;
use crate::MemberGates;
use crate::Meter;
use crate::POOL;
use crate::REMINDER_PERIOD;
use crate::RESPONSE_TIMEOUT;
use crate::RIGHT;
use crate::Reader;
use crate::SaveGate;
use crate::Slots;
use crate::THIRD;
use crate::Tallies;
use crate::TickHosts;
use crate::TickLayout;
use crate::Ticks;
use crate::Tight;
use crate::Version;
use crate::WideLink;
use crate::drains::releasing::SlowDirectory;
use crate::kit_reminders;
use crate::lost;
use crate::pool_config;

/// How the links of a silo treat the frames that a test follows.
pub(crate) enum Holding<B: Binding> {
    /// One at a time, as [`KitLink::severing`] says.
    InTurn(KitHold<B>, bool),
    /// Any number at once, as [`WideLink`] does.
    Abreast(<B::Channels as Channels>::Sender<HeldSend<B>>),
    /// Passed on at once, as [`FailingLink`] does.
    Failing(<B::Channels as Channels>::Sender<()>),
    /// Through a link that bounds its unanswered frames, as [`BoundedLink`]
    /// does.
    Bounded(Slots),
}

/// Whether a silo of the suite's cluster runs counters or reaches them on
/// the other silo.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Role {
    /// It hosts counters and serves them to the other silo.
    Host,
    /// It hosts no counter.
    Remote,
}

/// The ends of the channels carrying frames to each silo.
pub(crate) struct Wires<B: Binding> {
    pub(crate) left: KitFrames<B>,
    pub(crate) right: KitFrames<B>,
    pub(crate) third: Option<KitFrames<B>>,
}

/// How the suite's silos join their cluster.
pub(crate) struct Joint<'a, B: Binding> {
    pub(crate) wires: &'a Wires<B>,
    pub(crate) seed: teatro_silo::Seed,
    pub(crate) config: ClusterConfig,
    pub(crate) tuning: Tuning,
    /// How the silo's links hold its frames, when they do.
    pub(crate) hold: Option<Holding<B>>,
    /// Where the publisher of a silo laid out as [`TickLayout::Sourced`] puts
    /// its items, by stream.
    pub(crate) source: Option<<B::Channels as Channels>::Sender<(u32, u32)>>,
}

/// Capacities and settings of the suite's cluster silos.
#[derive(Debug, Clone, Copy)]
pub(crate) struct Tuning {
    /// The silos' response timeout.
    pub(crate) response_timeout: Duration,
    /// The counters' capacities, and the spawner's.
    pub(crate) tight: Tight,
    /// How many deferred turns of a counter trigger a save.
    pub(crate) defer_turns: Capacity,
    /// How long the first deferred turn of a counter waits for its save.
    pub(crate) defer_for: Option<Duration>,
    /// Where the grains of [`Ticks`] live.
    pub(crate) ticks: TickLayout,
    /// How many times a topic item is offered.
    pub(crate) delivery_attempts: Capacity,
    /// The largest encoded key, message or reply.
    pub(crate) frame_limit: usize,
    /// How many subscribers a task delivers a topic item to, and how long
    /// the topic grains wait for the spawner to take one.
    pub(crate) deliveries: (Capacity, Duration),
    /// Whether each silo keeps the counters' saved state, and the tables of
    /// their reminder grains, in stores of its own, rather than all silos
    /// sharing them.
    pub(crate) per_silo_stores: bool,
    /// The mailbox of the silos' views of the directory.
    pub(crate) directory: Capacity,
    /// How late a directory that serves requests side by side is with claims
    /// and releases, when the silos have a [`SlowDirectory`].
    pub(crate) slow_directory: Option<Duration>,
    /// Each link's mailbox.
    pub(crate) links: Capacity,
    /// Each reminder grain's mailbox.
    pub(crate) reminders: Capacity,
    /// How many times a one-shot reminder's firing is delivered.
    pub(crate) firing_attempts: Capacity,
    /// How long a reminder grain waits to hear what became of a firing.
    pub(crate) ack_wait: Duration,
    /// How often each silo looks through the reminder grains' store.
    pub(crate) scan: Option<Duration>,
    /// The silo of an [older version](Version::Older), if any.
    pub(crate) older: Option<KitPeer>,
    /// How many grains each silo's clock wakes.
    pub(crate) clock: Capacity,
    /// Whether the silos have a [`ListClock`], which wakes any number of
    /// grains.
    pub(crate) own_clock: bool,
    /// Whether the counters' hosts claim them before asking the directory.
    pub(crate) prefer_own_silo: bool,
    /// How long a silo trusts where it was told a counter lives, when not
    /// as long as [`HostConfig`]'s default.
    pub(crate) short_location_ttl: Option<Duration>,
    /// How long the readers of the silos' links wait for the reply to a call,
    /// to answer with it, if they do.
    pub(crate) answers: Option<Duration>,
}

impl Tuning {
    /// Everything unbounded, no deferred turn, and every tick grain on every
    /// silo.
    pub(crate) const LOOSE: Self = Self {
        response_timeout: RESPONSE_TIMEOUT,
        tight: Tight::LOOSE,
        defer_turns: Capacity::Unbounded,
        defer_for: None,
        ticks: TickLayout::Everywhere,
        delivery_attempts: Capacity::from_const(10),
        frame_limit: DEFAULT_FRAME_LIMIT,
        deliveries: (Capacity::from_const(16), Duration::from_secs(30)),
        per_silo_stores: false,
        directory: Capacity::Unbounded,
        slow_directory: None,
        links: Capacity::Unbounded,
        clock: Capacity::Unbounded,
        own_clock: false,
        prefer_own_silo: true,
        reminders: Capacity::Unbounded,
        firing_attempts: Capacity::Unbounded,
        ack_wait: Duration::from_secs(90),
        scan: None,
        older: None,
        short_location_ttl: None,
        answers: None,
    };

    /// The settings of each silo's clock, which tells a grain again five
    /// reminder periods after a message telling it was given up.
    fn clock_config(&self) -> ClockConfig {
        ClockConfig::builder()
            .entries(self.clock)
            .retry(REMINDER_PERIOD * 5)
            .build()
    }

    /// The settings of the host of a silo's view of the directory.
    fn views(&self) -> HostConfig {
        HostConfig::builder().mailbox(self.directory).build()
    }

    /// The settings of the host of a silo's counters, which retire after
    /// `idle`.
    fn counters(&self, idle: Option<Duration>) -> HostConfig {
        let mut counters = HostConfig::builder()
            .idle(idle)
            .mailbox(self.tight.mailbox)
            .activator(self.tight.activator)
            .defer_turns(self.defer_turns)
            .defer_for(self.defer_for)
            .prefer_own_silo(self.prefer_own_silo)
            .build();
        if let Some(ttl) = self.short_location_ttl {
            counters.location_ttl = Some(ttl);
        }
        counters
    }

    /// What the silo `me` reads and writes frames with.
    fn codec(&self, me: KitPeer) -> KitCodec {
        KitCodec(if self.older == Some(me) {
            Version::Older
        } else {
            Version::Current
        })
    }

    /// The settings of a silo tuned so: its response timeout, and
    /// short waits between attempts to deliver a topic item.
    fn silo(&self) -> SiloConfig {
        SiloConfig::builder()
            .response_timeout(self.response_timeout)
            .delivery_attempts(self.delivery_attempts)
            .frame_limit(self.frame_limit)
            .deliveries_per_task(self.deliveries.0)
            .spawn_timeout(Some(self.deliveries.1))
            .delivery_retry_every(Duration::from_millis(10))
            .delivery_retry_max(Duration::from_millis(40))
            .delivery_retry_jitter(false)
            .build()
    }
}

/// What a silo's link reader does with a frame, as its test plans.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Mishap {
    /// The frame never reaches the silo, and its sender never hears of it.
    Lose,
    /// The silo declines the frame, as one whose grain had no room for it.
    Refuse,
    /// The silo's reader takes the frame, and the silo never sees it.
    Keep,
    /// The silo takes the frame, and its sender never hears of it.
    Mute,
}

/// Tell the sender of a frame, unless its test keeps that from it, how the
/// silo took it.
pub(crate) fn tell_sender<B: Binding>(receipt: Option<KitReceipt<B>>, taken: Result<(), Declined>) {
    if let Some(receipt) = receipt {
        let _sender_gone = B::Channels::try_send(&receipt, taken.map(|()| None));
    }
}

/// Answer the sender of a frame with `reply`, which goes in a frame of its own
/// when the sender does not get it, or that the silo took its frame. Kept from
/// the sender, the answer is lost after it was sent.
fn answer_sender<B: Binding>(receipt: Option<KitReceipt<B>>, reply: Option<Replying<Kit<B>>>) {
    let Some(receipt) = receipt else {
        reply.into_iter().for_each(Replying::sent);
        return;
    };
    let frame = reply.as_ref().map(|reply| Box::new(reply.frame().clone()));
    if B::Channels::try_send(&receipt, Ok(frame)).is_ok()
        && let Some(reply) = reply
    {
        reply.sent();
    }
}

/// How a test steers the calls and one-way requests of one interface that a
/// silo reads: each one is told to the test on `seen`, and meets the next
/// mishap planned on `plans`, if there is one.
pub(crate) struct Steer<B: Binding> {
    pub(crate) interface: Fingerprint,
    /// Whether it steers one-way requests whose outcome nobody hears, too.
    pub(crate) unfollowed: bool,
    pub(crate) plans: <B::Channels as Channels>::Receiver<Mishap>,
    pub(crate) seen: <B::Channels as Channels>::Sender<Kind>,
}

/// A host of `I` reaching the pinned grains `other` holds, or `own` when
/// there is none to share.
pub(crate) fn shared_or<I: GrainInterface, B: Binding>(
    other: Option<&Host<I, Kit<B>>>,
    own: impl FnOnce() -> Host<I, Kit<B>>,
) -> Host<I, Kit<B>> {
    other.and_then(Host::share).unwrap_or_else(own)
}

impl<B: Binding + SpawnLocal + Clone> Kit<B> {
    /// The clock of a silo tuned so.
    fn clock(boot: &mut Boot<Self>, tuning: Tuning) -> Host<ClockApi<Local>, Self> {
        let config = tuning.clock_config();
        if !tuning.own_clock {
            return local::clock(boot, config);
        }
        // Registering it again changes nothing.
        local::drain_clock(boot, config.retry);
        local::drain_clock(boot, config.retry);
        local::pin_all(boot, config.host, ListClock::<B>::new(config.retry))
    }

    /// A silo of the suite's cluster, not yet started, sharing the stores
    /// and directory backend of `shared` when given.
    pub(crate) fn member(
        binding: B,
        me: KitPeer,
        role: Role,
        idle: Option<Duration>,
        shared: Option<&Self>,
        joint: &Joint<'_, B>,
        (saves, claiming, spawns, ear, tables): MemberGates<B>,
    ) -> (Self, Boot<Self>) {
        let Joint {
            wires,
            seed,
            config: ref cluster,
            tuning,
            ref hold,
            ref source,
        } = *joint;
        let mut boot = Boot::new();
        let config = HostConfig::default;
        let own_counter_store =
            |boot: &mut Boot<Self>| local::pin_all(boot, config(), HeldStore::<B>::new(saves));
        let counter_store = if tuning.per_silo_stores {
            own_counter_store(&mut boot)
        } else {
            shared_or(shared.map(|other| &other.counter_store), || {
                own_counter_store(&mut boot)
            })
        };
        let meter_store = shared_or(shared.map(|other| &other.meter_store), || {
            local::pin_all(&mut boot, config(), KitStore::<Meter>::default())
        });
        let claims = shared_or(shared.map(|other| &other.claims), || {
            local::pin_all(&mut boot, config(), KitClaims::new(cluster.renew_every))
        });
        let tick_store = shared_or(shared.map(|other| &other.tick_store), || {
            local::pin_all(&mut boot, config(), KitStore::<Stream<Ticks>>::default())
        });
        let tick_counter_store = shared_or(shared.map(|other| &other.tick_counter_store), || {
            local::pin_all(
                &mut boot,
                config(),
                KitStore::<Subscribers<Ticks, CounterApi, Heard>>::default(),
            )
        });
        let tick_hosts = TickHosts::laid_out(&mut boot, me, tuning.ticks, source.as_ref(), shared);
        let mut peers = alloc::vec![(LEFT, wires.left.clone()), (RIGHT, wires.right.clone())];
        peers.extend(wires.third.clone().map(|third| (THIRD, third)));
        let link = KitLink::<B>::new(me, peers);
        let links = Self::links(&mut boot, link, hold.as_ref(), tuning.links);
        let directory = Self::directory(&mut boot, me, tuning, claiming);
        let view = shared_or(Some(&directory), Host::nothing);
        let counters = tuning.counters(idle);
        let counters = match role {
            Role::Host => local::host_virtual::<Counter, _>(&mut boot, counters),
            Role::Remote => local::host_remote::<CounterApi, _>(&mut boot, counters),
        };
        let (lending, keepers) = Self::lent(&mut boot, role);
        let joining = Joining {
            me,
            codec: tuning.codec(me),
            seed: seed.child(u64::from(me)),
            config: cluster.clone(),
            links,
            directory,
        };
        let network = local::network(&mut boot, joining);
        let silo = Self {
            binding,
            config: tuning.silo(),
            answers: tuning.answers,
            spawner: local::pin_all(
                &mut boot,
                HostConfig::builder().mailbox(tuning.tight.spawner).build(),
                HeldSpawner::<B>::new(spawns),
            ),
            counters,
            counter_store,
            counter_reminders: Self::reminders(&mut boot, tuning, shared, tables),
            clock: Self::clock(&mut boot, tuning),
            workers: local::host_stateless::<Reader, _>(&mut boot, config()),
            buses: local::pin(&mut boot, config(), [(BUS, Bus)]),
            tallies: local::pin_all(&mut boot, config(), Tallies::default()),
            echoes: local::pin_all(&mut boot, config(), Echo),
            pool: local::pool::<Member, _>(&mut boot, pool_config(), [POOL]),
            flaky_pool: local::pool::<Flaky, _>(&mut boot, pool_config(), [POOL]),
            meters: local::host_virtual::<Meter, _>(&mut boot, config()),
            lending,
            keepers,
            meter_store,
            gauges: local::host_virtual::<Gauge, _>(&mut boot, config()),
            gauge_store: local::pin_all(&mut boot, config(), KitStore::<Gauge>::default()),
            nobody: Host::nothing(),
            claims,
            view,
            ticks: tick_hosts.ticks,
            tick_streams: tick_hosts.tick_streams,
            tick_store,
            tick_fanout: tick_hosts.tick_fanout,
            tick_counters: tick_hosts.tick_counters,
            tick_counter_store,
            sourced_store: tick_hosts.sourced_store,
            network: Some(network),
            lost: Some(lost::<B>),
            ear,
        };
        (silo, boot)
    }

    /// The counters' reminders: their reminder grains keep their tables in the
    /// store of `shared` when given, or in one that holds their saves at
    /// `tables`, those of firings deferred until they retire, unless `tuning`
    /// keeps stores per silo.
    fn reminders(
        boot: &mut Boot<Self>,
        tuning: Tuning,
        shared: Option<&Self>,
        tables: Option<SaveGate<B>>,
    ) -> ReminderHosts<CounterApi, Self> {
        let mut config = kit_reminders(
            tuning.reminders,
            tuning.firing_attempts,
            tuning.ack_wait,
            tuning.scan,
        );
        if tuning.per_silo_stores {
            return local::host_reminders(boot, config, MemoryStores);
        }
        if tables.is_some() {
            config.reminders.defer_for = Some(RESPONSE_TIMEOUT * 100);
        }
        let mut reminders = local::host_reminders(boot, config, LastingStores);
        if let Some(gate) = tables {
            let held = HeldTables {
                store: MemoryStore::default(),
                gate: Some(gate),
            };
            reminders.reminders.store = local::pin_all(boot, HostConfig::default(), held);
        }
        if let Some(store) =
            shared.and_then(|other| other.counter_reminders.reminders.store.share())
        {
            reminders.reminders.store = store;
        }
        reminders
    }

    /// The pool and the pinned grain other silos reach: hosted here as
    /// `role` says, or reached on another silo.
    fn lent(boot: &mut Boot<Self>, role: Role) -> (Host<LendingApi, Self>, Host<KeeperApi, Self>) {
        let config = HostConfig::default;
        match role {
            Role::Host => (
                local::pool::<Lender, _>(boot, pool_config(), [POOL]),
                local::pin(boot, config(), [(KEPT, Keeper::default())]),
            ),
            Role::Remote => (
                local::host_remote::<LendingApi, _>(boot, config()),
                local::host_remote::<KeeperApi, _>(boot, config()),
            ),
        }
    }

    /// The view of the directory of silo `me`: a slow one when `tuning` says
    /// so, or one that holds claims at `claiming`, when given.
    fn directory(
        boot: &mut Boot<Self>,
        me: KitPeer,
        tuning: Tuning,
        claiming: Option<SaveGate<B>>,
    ) -> Host<DirectoryApi<Vec<u8>, KitPeer>, Self> {
        let views = tuning.views();
        match tuning.slow_directory {
            Some(late) => local::pin_all(boot, views, SlowDirectory::new(me, late)),
            None => local::pin_all(boot, views, HeldDirectory::<B>::new(me, claiming)),
        }
    }

    /// The silo's links, treating its frames as `hold` says, when given.
    fn links(
        boot: &mut Boot<Self>,
        link: KitLink<B>,
        hold: Option<&Holding<B>>,
        mailbox: Capacity,
    ) -> Host<LinkApi<Vec<u8>, KitPeer>, Self> {
        let config = HostConfig::builder().mailbox(mailbox).build();
        match hold {
            Some(Holding::InTurn(hold, every)) => {
                local::pin_all(boot, config, link.severing(hold.clone(), *every))
            }
            Some(Holding::Abreast(hold)) => {
                let hold = hold.clone();
                local::pin_all(boot, config, WideLink { link, hold })
            }
            Some(Holding::Failing(seen)) => {
                let seen = seen.clone();
                local::pin_all(boot, config, FailingLink { link, seen })
            }
            Some(&Holding::Bounded(slots)) => {
                local::pin_all(boot, config, BoundedLink::new(link, slots))
            }
            None => local::pin_all(boot, config, link),
        }
    }

    /// Deliver every frame arriving on `frames` to `silo`, each in a task
    /// of its own that tells the frame's sender whether the silo took it,
    /// unless `steer` plans a mishap for it.
    pub(crate) fn read(
        silo: &SiloHandle<Self>,
        mut frames: KitInbox<B>,
        mut steer: Option<Steer<B>>,
    ) {
        let reader = silo.clone();
        let reading: LocalTask = Box::pin(async move {
            while let Some((Receive { from, frame }, receipt)) =
                B::Channels::recv(&mut frames).await
            {
                let steered = steer.as_mut().filter(|steer| {
                    let followed = matches!(frame.header.kind, Kind::Call(_))
                        || (frame.header.kind == Kind::Send
                            && (steer.unfollowed || frame.continuation.is_some()));
                    steer.interface == frame.header.interface && followed
                });
                let mut receipt = Some(receipt);
                if let Some(steer) = steered {
                    let _test_gone = B::Channels::try_send(&steer.seen, frame.header.kind);
                    match B::Channels::try_recv(&mut steer.plans) {
                        Some(Mishap::Lose) => continue,
                        Some(Mishap::Refuse) => {
                            tell_sender::<B>(receipt, Err(Declined::Busy));
                            continue;
                        }
                        Some(Mishap::Keep) => {
                            tell_sender::<B>(receipt, Ok(()));
                            continue;
                        }
                        Some(Mishap::Mute) => receipt = None,
                        None => {}
                    }
                }
                let (client, answers) = (Client::new(&reader), reader.answers);
                let taking: LocalTask = Box::pin(async move {
                    let Some(within) = answers else {
                        let taken = client.receive_local(from, frame).await;
                        return tell_sender::<B>(receipt, taken);
                    };
                    match client.receive_answering_local(from, frame).await {
                        Ok(answering) => {
                            let reply = answering.reply(within).await;
                            answer_sender::<B>(receipt, reply);
                        }
                        Err(why) => tell_sender::<B>(receipt, Err(why)),
                    }
                });
                let _executor_gone = reader.binding().offer_local(taking).await;
            }
        });
        assert!(
            silo.binding().spawn_local(reading).is_ok(),
            "the binding refused a link reader"
        );
    }
}
