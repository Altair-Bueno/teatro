//! What a silo does as it starts, gathered as its grains are hosted.

use alloc::boxed::Box;
use alloc::vec::Vec;
use core::any::TypeId;
use core::fmt;
use core::future::Future;
use core::hash::Hash;
use core::mem::ManuallyDrop;
use core::pin::Pin;
use core::time::Duration;

use futures_util::future::join_all;
use teatro::runtime::Fingerprint;

use crate::binding::Capacity;
use crate::binding::Channels as _;
use crate::binding::Silo;
use crate::channel::Routed;
use crate::channel::Routing;
use crate::cluster::BufferOf;
use crate::cluster::Escort;
use crate::cluster::PeerOf;
use crate::cluster::Served;
use crate::flavor::Flavor;
use crate::handle::SiloHandle;
use crate::host::Asker;
use crate::host::Asks;
use crate::host::ChannelsOf;
use crate::host::Drained;
use crate::host::Running;
use crate::host::Standing;
use crate::host::Stopper;
use crate::host::Waits;
use crate::spawner::Refused;

/// Work deferred until the silo is shared: starting the loops of its pinned
/// grains, activators included, and learning how to drain them.
pub struct Boot<S: Silo> {
    starts: Vec<Start<S>>,
    drains: Vec<DrainHook<S>>,
    retiring: Vec<Retire<S>>,
    waits: Waits<S>,
    hooks: Hooks<S>,
    join: Option<(Spawns<S>, Join<S>)>,
    routing: Vec<Routing<S>>,
    channels: Vec<Channel<S>>,
    store_ends: Option<&'static str>,
    /// The first interface whose grains have reminders here.
    reminds: Option<&'static str>,
    /// The flavours whose clock the drains ask.
    clocks: Vec<TypeId>,
    companions: Vec<Escort<S>>,
}

/// Tells the activator of one interface that the peer given first found
/// that the grain whose encoded key is given lives on the peers given last,
/// from a task, which decodes the key; `false` when the silo's spawner had no
/// room for the task, or there is no activator.
pub(crate) type Relocate<S> = fn(&SiloHandle<S>, PeerOf<S>, BufferOf<S>, Vec<PeerOf<S>>) -> bool;

/// What the silo's ingress has for each interface whose grains the silo reaches
/// through an activator, whether it hosts them or not.
pub(crate) struct Reached<S: Silo> {
    pub(crate) relocate: Relocate<S>,
    /// Whether messages find grains of the interface by name.
    pub(crate) by_name: fn(&SiloHandle<S>) -> bool,
}

/// Tells the activator of one interface how the silo's lease stands: the
/// silo may no longer hold its claims, so its activations stop serving
/// before they lapse and it claims nothing, or it renewed its lease since.
pub(crate) type Fence<S> = fn(&SiloHandle<S>, Standing);

/// What a silo's hosts registered for its network, whatever order the silo
/// built them in.
pub(crate) struct Hooks<S: Silo> {
    pub(crate) reached: Vec<(Fingerprint, Reached<S>)>,
    pub(crate) fences: Vec<Fence<S>>,
    pub(crate) served: Vec<Served<S>>,
}

/// Whether the silo hosts a spawner of its network's flavour.
pub(super) type Spawns<S> = fn(&SiloHandle<S>) -> bool;

/// Starts the silo's network once every host registered its hooks.
pub(super) type Join<S> = Box<dyn FnOnce(&SiloHandle<S>, Hooks<S>) -> Result<(), Refused>>;

/// Starts a persistent channel for the interfaces routed through it.
pub(super) type Channel<S> = Box<dyn FnOnce(&SiloHandle<S>, Vec<Routed<S>>) -> Result<(), Refused>>;

/// Starts one deferred grain.
pub(super) type Start<S> = Box<dyn FnOnce(&SiloHandle<S>) -> Result<(), Refused>>;

/// Drains the activations of one interface.
pub(super) type DrainHook<S> = Box<dyn Fn(&SiloHandle<S>) -> Pin<Box<dyn Future<Output = ()>>>>;

/// Waits for something, for a drain that may take until the instant given, and
/// tells how that went.
pub(super) type RetireHook<S> =
    Box<dyn Fn(&SiloHandle<S>, Option<Duration>) -> Pin<Box<dyn Future<Output = Drained>>>>;

/// Retires the activations of one interface, as often as a drain asks, as a
/// [`RetireHook`] waits, and says whether that is the last time before the
/// lease ends.
pub(super) type Retire<S> =
    fn(&SiloHandle<S>, Option<Duration>, bool) -> Pin<Box<dyn Future<Output = Drained>>>;

/// What a silo's ingress takes from peers no more, for the pinned, pooled
/// and stateless grains of the silo, once a drain says so, or from anybody
/// once the silo stops.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Shut {
    /// One-way requests.
    Requests,
    /// Outcomes, with an answer or none.
    Outcomes,
    /// Anything, from the silo itself too, as it stops.
    All,
}

/// Run every one of `hooks`, and tell how all of them went.
pub(super) fn call<S: Silo>(
    hooks: &[RetireHook<S>],
    silo: &SiloHandle<S>,
    until: Option<Duration>,
) -> impl Future<Output = Drained> + use<S> {
    let calls: Vec<_> = hooks.iter().map(|hook| hook(silo, until)).collect();
    async move {
        let reports = join_all(calls).await;
        reports.into_iter().fold(Drained::default(), Drained::and)
    }
}

impl<S: Silo> fmt::Debug for Boot<S> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Boot")
            .field("pending", &self.starts.len())
            .field("drains", &self.drains.len())
            .field("retiring", &self.retiring.len())
            .field("drained", &self.waits.left.len())
            .field("reached", &self.hooks.reached.len())
            .field("fences", &self.hooks.fences.len())
            .field("served", &self.hooks.served.len())
            .field("networked", &self.join.is_some())
            .field("routing", &self.routing.len())
            .field("channels", &self.channels.len())
            .field("store_ends", &self.store_ends)
            .field("reminds", &self.reminds)
            .field("clocks", &self.clocks.len())
            .field("companions", &self.companions.len())
            .finish()
    }
}

impl<S: Silo> Default for Boot<S> {
    fn default() -> Self {
        Self::new()
    }
}

impl<S: Silo> Boot<S> {
    /// Nothing to start yet.
    #[must_use]
    pub const fn new() -> Self {
        Self {
            starts: Vec::new(),
            drains: Vec::new(),
            retiring: Vec::new(),
            waits: Waits {
                moved: Vec::new(),
                replied: Vec::new(),
                activators: Vec::new(),
                pinned: Vec::new(),
                last: Vec::new(),
                settled: Vec::new(),
                landed: Vec::new(),
                shutters: Vec::new(),
                left: Vec::new(),
                drained: Vec::new(),
            },
            hooks: Hooks {
                reached: Vec::new(),
                fences: Vec::new(),
                served: Vec::new(),
            },
            join: None,
            routing: Vec::new(),
            channels: Vec::new(),
            store_ends: None,
            reminds: None,
            clocks: Vec::new(),
            companions: Vec::new(),
        }
    }

    /// Reach grains of `interface` as `reached` says.
    pub(crate) fn reach(&mut self, interface: Fingerprint, reached: Reached<S>) {
        self.hooks.reached.push((interface, reached));
    }

    /// Tell `fence` how the silo's lease stands when it is fenced, and when
    /// it renewed its lease since.
    pub(crate) fn on_fence(&mut self, fence: Fence<S>) {
        self.hooks.fences.push(fence);
    }

    /// Serve an interface to other silos once the silo joins a cluster,
    /// unless a host of it was registered already.
    pub(crate) fn serve(&mut self, served: Served<S>) {
        let served_already = self
            .hooks
            .served
            .iter()
            .any(|other| other.interface == served.interface);
        if !served_already {
            self.hooks.served.push(served);
        }
    }

    /// Start the silo's network with `join`, after every grain started. The
    /// silo does not start unless `spawns` finds a spawner on it.
    pub(crate) fn join(
        &mut self,
        spawns: Spawns<S>,
        join: impl FnOnce(&SiloHandle<S>, Hooks<S>) -> Result<(), Refused> + 'static,
    ) {
        self.join = Some((spawns, Box::new(join)));
    }

    /// Ask `routing`, as the silo starts, how the attempts of one interface
    /// reach their grains.
    pub(crate) fn route(&mut self, routing: Routing<S>) {
        self.routing.push(routing);
    }

    /// Start the persistent channel with `start`, once the silo joined its
    /// cluster.
    pub(crate) fn channel(
        &mut self,
        start: impl FnOnce(&SiloHandle<S>, Vec<Routed<S>>) -> Result<(), Refused> + 'static,
    ) {
        self.channels.push(Box::new(start));
    }

    /// Refuse to start, as the store of the subscribers of `interface` ends
    /// with the silo and their topic needs one that does not. The first refusal
    /// counts.
    pub(crate) const fn store_ends(&mut self, interface: &'static str) {
        if self.store_ends.is_none() {
            self.store_ends = Some(interface);
        }
    }

    /// Refuse to start unless the drains ask the clock of the silo's flavour,
    /// as the reminders of `interface` wait on it. The first interface is the
    /// one a refusal names.
    pub(crate) const fn reminds(&mut self, interface: &'static str) {
        if self.reminds.is_none() {
            self.reminds = Some(interface);
        }
    }

    /// Note that the drains ask the clock of flavour `F`: `false` when they
    /// did already.
    pub(crate) fn asks_clock<F: Flavor>(&mut self) -> bool {
        let clock = TypeId::of::<F>();
        let first = !self.clocks.contains(&clock);
        if first {
            self.clocks.push(clock);
        }
        first
    }

    /// Run a task beside the silo, once everything else started.
    pub(crate) fn accompany(&mut self, companion: Escort<S>) {
        self.companions.push(companion);
    }

    /// The interfaces the silo sends to through its persistent channel, each
    /// once, unless it cannot have one as it is.
    fn routed(&self, silo: &SiloHandle<S>) -> Result<Vec<Routed<S>>, NotStarted> {
        let mut routed: Vec<Routed<S>> = Vec::new();
        for routing in &self.routing {
            if let Some(route) = routing(silo)?
                && routed.iter().all(|it| it.interface != route.interface)
            {
                routed.push(route);
            }
        }
        match self.channels.len() {
            1 if silo.codec().is_none() => Err(NotStarted::NoCodec),
            0 | 1 => Ok(routed),
            _ => Err(NotStarted::SecondChannel),
        }
    }

    /// Start something once everything is registered. A task that `start` hands
    /// to the binding keeps only a [`Waiting`](crate::handle::Waiting) until its
    /// first poll: one the executor never polls, as when it refuses a later one
    /// and the silo does not start, then does not keep the silo.
    pub(crate) fn defer(
        &mut self,
        start: impl FnOnce(&SiloHandle<S>) -> Result<(), Refused> + 'static,
    ) {
        self.starts.push(Box::new(start));
    }

    /// Run `drain` whenever the silo drains, alongside its activations
    /// retiring: [`Running::drain`] resolves once every such future did.
    /// The future cannot borrow the handle that `drain` is given, but may own a
    /// clone of it.
    pub fn on_drain<F>(&mut self, drain: impl Fn(&SiloHandle<S>) -> F + 'static)
    where
        F: Future<Output = ()> + 'static,
    {
        self.drains
            .push(Box::new(move |silo| Box::pin(drain(silo))));
    }

    /// Run `retire` whenever the silo drains, to retire the activations of
    /// one interface by the instant it is given, if any, and report how
    /// that went.
    pub(crate) fn on_retire(&mut self, retire: Retire<S>) {
        self.retiring.push(retire);
    }

    /// Call `replied` as a drain begins, that may take until the instant
    /// given, if any, and run its future once the drain retired every
    /// activation, to wait for the requests the silo's ingress had by then.
    pub(crate) fn on_replied<F>(
        &mut self,
        replied: impl Fn(&SiloHandle<S>, Option<Duration>) -> F + 'static,
    ) where
        F: Future<Output = Drained> + 'static,
    {
        self.waits
            .replied
            .push(Box::new(move |silo, until| Box::pin(replied(silo, until))));
    }

    /// [`on_replied`](Self::on_replied), before the drain waits for anything
    /// else, to wait for the grains with reminders to move to other silos.
    pub(crate) fn on_moved<F>(
        &mut self,
        moved: impl Fn(&SiloHandle<S>, Option<Duration>) -> F + 'static,
    ) where
        F: Future<Output = Drained> + 'static,
    {
        self.waits
            .moved
            .push(Box::new(move |silo, until| Box::pin(moved(silo, until))));
    }

    /// [`on_replied`](Self::on_replied), once pinned grains finished what
    /// they had, to wait for the one-way requests, outcomes and calls sent
    /// on that are on their way to other silos.
    pub(crate) fn on_landed<F>(
        &mut self,
        landed: impl Fn(&SiloHandle<S>, Option<Duration>) -> F + 'static,
    ) where
        F: Future<Output = Drained> + 'static,
    {
        self.waits
            .landed
            .push(Box::new(move |silo, until| Box::pin(landed(silo, until))));
    }

    /// [`on_landed`](Self::on_landed), before that and once the mailboxes of
    /// pinned grains are empty, to wait for what such a grain goes on with.
    pub(crate) fn on_settled<F>(
        &mut self,
        settled: impl Fn(&SiloHandle<S>, Option<Duration>) -> F + 'static,
    ) where
        F: Future<Output = Drained> + 'static,
    {
        self.waits
            .settled
            .push(Box::new(move |silo, until| Box::pin(settled(silo, until))));
    }

    /// [`on_landed`](Self::on_landed), at the very end of the drain, to tell
    /// what is left.
    pub(crate) fn on_drained<F>(
        &mut self,
        drained: impl Fn(&SiloHandle<S>, Option<Duration>) -> F + 'static,
    ) where
        F: Future<Output = Drained> + 'static,
    {
        self.waits
            .drained
            .push(Box::new(move |silo, until| Box::pin(drained(silo, until))));
    }

    /// Where the silo's ingress hears that it takes no more of what `what`
    /// says from peers.
    pub(crate) fn on_shut(&mut self, what: Shut, shutter: Stopper<S>) {
        self.waits.shutters.push((what, shutter));
    }

    /// Where a pinned grain or a pool hears the drains, which wait for what
    /// it has queued once the turns of stateless grains ended.
    pub(crate) fn asks(&mut self) -> Asks<S> {
        let (asker, asks) = ChannelsOf::<S>::channel(Capacity::Unbounded);
        self.waits.pinned.push(asker);
        asks
    }

    /// Where a grain that drains wait for in ways of its own hears that the
    /// silo stops, once the [others](Self::asks) take no more.
    pub(crate) fn last_asks(&mut self) -> Asks<S> {
        let (asker, asks) = ChannelsOf::<S>::channel(Capacity::Unbounded);
        self.waits.last.push(asker);
        asks
    }

    /// [`asks`](Self::asks), for an activator, which drains wait for before
    /// any other pinned grain, and where its activations tell what they lost.
    pub(crate) fn activator_asks(&mut self) -> (Asker<S>, Asks<S>) {
        let (asker, asks) = ChannelsOf::<S>::channel(Capacity::Unbounded);
        self.waits.activators.push(asker.clone());
        (asker, asks)
    }

    /// [`on_replied`](Self::on_replied), once the drain waits for nothing
    /// more, as the silo then holds nothing the cluster must know about.
    pub(crate) fn on_left<F>(
        &mut self,
        left: impl Fn(&SiloHandle<S>, Option<Duration>) -> F + 'static,
    ) where
        F: Future<Output = Drained> + 'static,
    {
        self.waits
            .left
            .push(Box::new(move |silo, until| Box::pin(left(silo, until))));
    }

    /// Start every grain registered while building `silo`, and hand back
    /// the handle that drains it.
    ///
    /// The silo stays in memory until the process ends, also once it was
    /// [stopped](Running::stop) or if it was [refused](NotStarted::Refused).
    ///
    /// A panic in any grain then [ends the
    /// process](crate::lifecycle#when-a-grain-panics).
    ///
    /// # Errors
    ///
    /// [`NotStarted::Refused`] when the binding could not take one of their
    /// tasks; the grains, and the
    /// [tasks beside the silo](crate::lifecycle#tasks-beside-the-silo), started
    /// before it keep running, and nothing can drain them. Any other
    /// [`NotStarted`] says what the silo lacks to join its cluster, such as a
    /// [spawner](NotStarted::NoSpawner), to run its
    /// [persistent channel](crate::local::channel), to host the
    /// [subscribers](NotStarted::StoreEnds) of a topic, or to host
    /// [reminders](NotStarted::UndrainedClock), and then nothing was started.
    pub fn start(self, silo: S) -> Result<Running<S>, NotStarted> {
        let silo = &SiloHandle::share(silo);
        // Keeps every silo in memory for good, as when it was leaked. The next
        // step of docs/design/silo-memory.md removes it.
        let _for_good = ManuallyDrop::new(silo.clone());
        if let Some(interface) = self.store_ends {
            return Err(NotStarted::StoreEnds { interface });
        }
        if let Some(interface) = self.reminds
            && !self.clocks.contains(&TypeId::of::<S::Flavor>())
        {
            return Err(NotStarted::UndrainedClock { interface });
        }
        if self.join.as_ref().is_some_and(|(spawns, _)| !spawns(silo)) {
            return Err(NotStarted::NoSpawner);
        }
        let routed = self.routed(silo)?;
        for start in self.starts {
            start(silo)?;
        }
        let fences = self.hooks.fences.clone();
        if let Some((_, join)) = self.join {
            join(silo, self.hooks)?;
        }
        if let Some(channel) = self.channels.into_iter().next() {
            channel(silo, routed)?;
        }
        let mut running = Running {
            drains: self.drains,
            retiring: self.retiring,
            waits: self.waits,
            fences,
            companions: Vec::new(),
            silo: silo.clone(),
        };
        for companion in self.companions {
            let stopper = companion(silo, running.fences.clone())?;
            running.companions.push(stopper);
        }
        #[cfg(feature = "tracing")]
        tracing::info!(
            target: crate::trace::CLUSTER,
            me = silo.network().map(|network| tracing::field::debug(network.me())),
            "silo started"
        );
        Ok(running)
    }
}

/// Why a silo did not [start](Boot::start).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[non_exhaustive]
pub enum NotStarted {
    /// The binding could not take a task.
    Refused,
    /// The silo sends the one-way messages for `interface` through a persistent
    /// channel, and hosts a grain of it that does not keep which of them it
    /// settled: it is no virtual grain, or its
    /// [`Virtual::settled`](teatro::Virtual::settled) hands out nothing.
    Unsettled {
        /// The name of the interface.
        interface: &'static str,
    },
    /// The silo hosts a persistent channel but has no codec to encode what the
    /// channel keeps. A silo without a network names one in its
    /// [`Standalone`](crate::Standalone) cluster and returns it from
    /// [`Silo::codec`].
    NoCodec,
    /// The silo hosts a second persistent channel, though it has one log.
    SecondChannel,
    /// The silo joins a cluster or sends to grains through a persistent
    /// channel, but hosts no [spawner](teatro::system::SpawnApi). It runs the
    /// tasks that bring its grains what other silos told of, and those that
    /// hand them the messages the channel keeps.
    /// Host one with [`local::spawner`](crate::local::spawner) or
    /// [`shared::spawner`](crate::shared::spawner), of the flavour of its
    /// [`network`](crate::local::network), and of the grains it reaches through
    /// the channel. A silo with neither needs none to start.
    NoSpawner,
    /// The silo hosts the subscribers of `interface` to a topic whose items an
    /// outside source keeps, with a store that
    /// [ends with the silo](crate::Stores::outlives_silo). With it the list of
    /// subscribers would be lost, and the source would forget items that
    /// nobody heard: see [`shared::sourced`](crate::shared::sourced).
    StoreEnds {
        /// The name of the interface of the subscribers.
        interface: &'static str,
    },
    /// The silo hosts the reminders of `interface`, but its drains would not
    /// ask its clock to hand over the grains it wakes, and those would be lost
    /// without a word. Host the clock with
    /// [`local::clock`](crate::local::clock) or
    /// [`shared::clock`](crate::shared::clock), of the
    /// [flavour](Silo::Flavor) of the silo. For [a clock of your
    /// own](crate::clock#a-clock-of-your-own), call
    /// [`local::drain_clock`](crate::local::drain_clock) or
    /// [`shared::drain_clock`](crate::shared::drain_clock).
    UndrainedClock {
        /// The name of the interface of the grains with reminders.
        interface: &'static str,
    },
}

impl From<Refused> for NotStarted {
    fn from(_: Refused) -> Self {
        Self::Refused
    }
}

impl fmt::Display for NotStarted {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Refused => f.write_str("the executor refused a task of the silo"),
            Self::Unsettled { interface } => write!(
                f,
                "a grain of {interface} does not keep what it settled of its persistent channel"
            ),
            Self::NoCodec => f.write_str(
                "a persistent channel needs a codec: without a network, name one in Standalone \
                 and return it from Silo::codec",
            ),
            Self::SecondChannel => f.write_str("a silo has one persistent channel at most"),
            Self::NoSpawner => f.write_str(
                "a silo in a cluster or with a persistent channel needs a spawner: host one with \
                 local::spawner or shared::spawner",
            ),
            Self::StoreEnds { interface } => write!(
                f,
                "the subscribers of {interface} need a store that outlives the silo, as an outside \
                 source hands them their items"
            ),
            Self::UndrainedClock { interface } => write!(
                f,
                "the reminders of {interface} wait on a clock that no drain asks: host it with \
                 local::clock or shared::clock, or call local::drain_clock or shared::drain_clock \
                 for a clock of your own"
            ),
        }
    }
}

impl core::error::Error for NotStarted {}

#[cfg(test)]
mod tests {

    use alloc::string::ToString as _;
    use core::time::Duration;

    use teatro::system::SpawnApi;

    use super::Boot;
    use super::NotStarted;
    use crate::binding::Capacity;
    use crate::binding::Channels as _;
    use crate::binding::Local;
    use crate::binding::LocalTask;
    use crate::binding::Shared;
    use crate::clock::ClockApi;
    use crate::cluster::Standalone;
    use crate::config::SiloConfig;
    use crate::host::Host;
    use crate::silo::Silo;
    use crate::still::Still;
    use crate::still::Wires;

    struct Node {
        binding: Still,
        config: SiloConfig,
        spawner: Host<SpawnApi<LocalTask>, Self>,
        clock: Host<ClockApi<Local>, Self>,
    }

    impl Silo for Node {
        type Binding = Still;
        type Flavor = Local;
        type Cluster = Standalone;

        fn binding(&self) -> &Still {
            &self.binding
        }

        fn config(&self) -> &SiloConfig {
            &self.config
        }
    }

    crate::routes!(Node {
        SpawnApi<LocalTask> => spawner,
        ClockApi<Local> => clock,
    });

    /// What a host does to the boot of its silo.
    type Hosts = fn(&mut Boot<Node>);

    const REMINDERS: Hosts = |boot| boot.reminds("lamp");
    const OTHER_REMINDERS: Hosts = |boot| boot.reminds("door");
    const CLOCK: Hosts = |boot| crate::local::drain_clock(boot, Duration::ZERO);
    const OTHER_FLAVOUR: Hosts = |boot| assert!(boot.asks_clock::<Shared>());

    /// Boot a silo with `hosts`, in their order: how many flushes and counts of
    /// a clock a drain runs, whether a grain was started, and why the silo did
    /// not start, if it did not.
    fn booted(hosts: &[Hosts]) -> ((usize, usize), bool, Option<NotStarted>) {
        let (starts, mut started) = Wires::channel(Capacity::ONE);
        let mut boot = Boot::new();
        boot.defer(move |_| {
            let _heard = Wires::try_send(&starts, ()).is_ok();
            Ok(())
        });
        for host in hosts {
            host(&mut boot);
        }
        let asked = (boot.drains.len(), boot.waits.moved.len());
        let silo = Node {
            binding: Still(Duration::ZERO),
            config: SiloConfig::default(),
            spawner: Host::nothing(),
            clock: Host::nothing(),
        };
        let refused = boot.start(silo).err();
        (asked, Wires::try_recv(&mut started).is_some(), refused)
    }

    #[test]
    fn drains_ask_a_clock_once_however_often_it_is_registered() {
        assert_eq!(booted(&[]), ((0, 0), true, None));
        let orders: [&[Hosts]; 7] = [
            &[CLOCK],
            &[CLOCK, CLOCK],
            &[CLOCK, REMINDERS],
            &[REMINDERS, CLOCK],
            &[CLOCK, CLOCK, REMINDERS],
            &[CLOCK, REMINDERS, CLOCK],
            &[REMINDERS, CLOCK, CLOCK],
        ];
        for (order, hosts) in orders.into_iter().enumerate() {
            assert_eq!(booted(hosts), ((1, 1), true, None), "order {order}");
        }
    }

    #[test]
    fn reminders_whose_clock_no_drain_asks_start_nothing() {
        let interface = "lamp";
        let refused = NotStarted::UndrainedClock { interface };
        let orders: [&[Hosts]; 3] = [
            &[REMINDERS],
            &[REMINDERS, OTHER_REMINDERS],
            &[OTHER_FLAVOUR, REMINDERS],
        ];
        for (order, hosts) in orders.into_iter().enumerate() {
            assert_eq!(
                booted(hosts),
                ((0, 0), false, Some(refused)),
                "order {order}"
            );
        }
        assert!(refused.to_string().contains("drain_clock"), "{refused}");
    }

    #[test]
    fn drains_ask_the_clock_of_each_flavour() {
        assert_eq!(
            booted(&[OTHER_FLAVOUR, CLOCK, REMINDERS]),
            ((1, 1), true, None)
        );
    }
}
