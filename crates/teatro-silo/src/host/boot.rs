//! What a silo does as it starts, gathered as its grains are hosted.

use alloc::boxed::Box;
use alloc::vec::Vec;
use core::fmt;
use core::future::Future;
use core::hash::Hash;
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
use crate::cluster::PeerOf;
use crate::cluster::Served;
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
    retiring: Vec<RetireHook<S>>,
    waits: Waits<S>,
    hooks: Hooks<S>,
    join: Option<(Spawns<S>, Join<S>)>,
    routing: Vec<Routing<S>>,
    channels: Vec<Channel<S>>,
    store_ends: Option<&'static str>,
}

/// Tells the activator of one interface that the peer given first found
/// that the grain whose encoded key is given lives on the peer given last,
/// from a task, which decodes the key; `false` when the silo's spawner had no
/// room for the task, or there is no activator. The silo's ingress has one for
/// each interface whose grains the silo reaches through an activator, whether
/// it hosts them or not.
pub(crate) type Relocate<S> = fn(&'static S, PeerOf<S>, BufferOf<S>, PeerOf<S>) -> bool;

/// Tells the activator of one interface how the silo's lease stands: the
/// silo may no longer hold its claims, so its activations stop serving
/// before they lapse and it claims nothing, or it renewed its lease since.
pub(crate) type Fence<S> = fn(&'static S, Standing);

/// What a silo's hosts registered for its network, whatever order the silo
/// built them in.
pub(crate) struct Hooks<S: Silo> {
    pub(crate) reached: Vec<(Fingerprint, Relocate<S>)>,
    pub(crate) fences: Vec<Fence<S>>,
    pub(crate) served: Vec<Served<S>>,
}

/// Whether the silo hosts a spawner of its network's flavour.
pub(super) type Spawns<S> = fn(&'static S) -> bool;

/// Starts the silo's network once every host registered its hooks.
pub(super) type Join<S> = Box<dyn FnOnce(&'static S, Hooks<S>) -> Result<(), Refused>>;

/// Starts a persistent channel for the interfaces routed through it.
pub(super) type Channel<S> = Box<dyn FnOnce(&'static S, Vec<Routed<S>>) -> Result<(), Refused>>;

/// Starts one deferred grain.
pub(super) type Start<S> = Box<dyn FnOnce(&'static S) -> Result<(), Refused>>;

/// Drains the activations of one interface.
pub(super) type DrainHook<S> = Box<dyn Fn(&'static S) -> Pin<Box<dyn Future<Output = ()>>>>;

/// Retires the activations of one interface, for a drain that may take
/// until the instant given, and tells how that went.
pub(super) type RetireHook<S> =
    Box<dyn Fn(&'static S, Option<Duration>) -> Pin<Box<dyn Future<Output = Drained>>>>;

/// What a silo's ingress takes from peers no more, for the pinned, pooled
/// and stateless grains of the silo, once a drain says so.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Shut {
    /// One-way requests.
    Requests,
    /// Outcomes, with an answer or none.
    Outcomes,
}

/// Run every one of `hooks`, and tell how all of them went.
pub(super) fn call<S: Silo>(
    hooks: &[RetireHook<S>],
    silo: &'static S,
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
        }
    }

    /// Reach grains of `interface` as `reached` says.
    pub(crate) fn reach(&mut self, interface: Fingerprint, relocate: Relocate<S>) {
        self.hooks.reached.push((interface, relocate));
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
        join: impl FnOnce(&'static S, Hooks<S>) -> Result<(), Refused> + 'static,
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
        start: impl FnOnce(&'static S, Vec<Routed<S>>) -> Result<(), Refused> + 'static,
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

    /// The interfaces the silo sends to through its persistent channel, each
    /// once, unless it cannot have one as it is.
    fn routed(&self, silo: &'static S) -> Result<Vec<Routed<S>>, NotStarted> {
        let mut routed: Vec<Routed<S>> = Vec::new();
        for routing in &self.routing {
            if let Some(route) = routing(silo)?
                && routed.iter().all(|it| it.interface != route.interface)
            {
                routed.push(route);
            }
        }
        match self.channels.len() {
            1 if silo.network().is_none() => Err(NotStarted::NoNetwork),
            0 | 1 => Ok(routed),
            _ => Err(NotStarted::SecondChannel),
        }
    }

    pub(crate) fn defer(
        &mut self,
        start: impl FnOnce(&'static S) -> Result<(), Refused> + 'static,
    ) {
        self.starts.push(Box::new(start));
    }

    /// Run `drain` whenever the silo drains, alongside its activations
    /// retiring: [`Running::drain`] resolves once every such future did.
    pub fn on_drain<F>(&mut self, drain: impl Fn(&'static S) -> F + 'static)
    where
        F: Future<Output = ()> + 'static,
    {
        self.drains
            .push(Box::new(move |silo| Box::pin(drain(silo))));
    }

    /// Run `retire` whenever the silo drains, to retire the activations of
    /// one interface by the instant it is given, if any, and report how
    /// that went.
    pub(crate) fn on_retire<F>(
        &mut self,
        retire: impl Fn(&'static S, Option<Duration>) -> F + 'static,
    ) where
        F: Future<Output = Drained> + 'static,
    {
        self.retiring
            .push(Box::new(move |silo, until| Box::pin(retire(silo, until))));
    }

    /// Call `replied` as a drain begins, that may take until the instant
    /// given, if any, and run its future once the drain retired every
    /// activation, to wait for the requests the silo's ingress had by then.
    pub(crate) fn on_replied<F>(
        &mut self,
        replied: impl Fn(&'static S, Option<Duration>) -> F + 'static,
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
        moved: impl Fn(&'static S, Option<Duration>) -> F + 'static,
    ) where
        F: Future<Output = Drained> + 'static,
    {
        self.waits
            .moved
            .push(Box::new(move |silo, until| Box::pin(moved(silo, until))));
    }

    /// [`on_replied`](Self::on_replied), once pinned grains finished what
    /// they had, to wait for the one-way requests and outcomes on their way to
    /// other silos.
    pub(crate) fn on_landed<F>(
        &mut self,
        landed: impl Fn(&'static S, Option<Duration>) -> F + 'static,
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
        settled: impl Fn(&'static S, Option<Duration>) -> F + 'static,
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
        drained: impl Fn(&'static S, Option<Duration>) -> F + 'static,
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

    /// [`asks`](Self::asks), for an activator, which drains wait for before
    /// any other pinned grain, and where its activations tell what they lost.
    pub(crate) fn activator_asks(&mut self) -> (Asker<S>, Asks<S>) {
        let (asker, asks) = ChannelsOf::<S>::channel(Capacity::Unbounded);
        self.waits.activators.push(asker.clone());
        (asker, asks)
    }

    /// [`on_replied`](Self::on_replied), once the drain waits for nothing
    /// more, as the silo then holds nothing the cluster must know about.
    pub(crate) fn on_left<F>(&mut self, left: impl Fn(&'static S, Option<Duration>) -> F + 'static)
    where
        F: Future<Output = Drained> + 'static,
    {
        self.waits
            .left
            .push(Box::new(move |silo, until| Box::pin(left(silo, until))));
    }

    /// Start every grain registered while building `silo`, and hand back
    /// the handle that drains it.
    ///
    /// # When a grain panics
    ///
    /// **A panic in any grain ends the process**, on every binding, whether it
    /// comes in a turn or outside of one, such as from the grain's `Default`
    /// or from a wake-up the silo's clock hands on while the silo drains.
    /// Other silos in the process, and everything else in it, end with it. The
    /// panic hook runs first, then the process aborts: what the panicking turn
    /// itself held is dropped on the way, and nothing outside of it. Where
    /// panics do not unwind, as on a microcontroller, the panic handler
    /// decides instead.
    ///
    /// Nothing of the turn that panicked is saved or answered, and turns that
    /// were answered but [deferred](teatro::Persistence::Defer) their save are
    /// lost. Other silos see a crash: they may claim this silo's grains once
    /// the directory let its claims go, a [`lease`](crate::ClusterConfig::lease) and a
    /// [`renew_every`](crate::ClusterConfig::renew_every) after the last
    /// renewal. So whoever runs a silo needs:
    ///
    /// - Something that starts the process again, such as systemd, Kubernetes
    ///   or a watchdog.
    /// - A [`name`](crate::ClusterConfig::name), with which the grains are free
    ///   as soon as the silo is back.
    /// - An eye on what is delivered again, as a message that always panics
    ///   ends each silo that runs it. No setting stops one that a periodic
    ///   reminder delivers; stopping or replacing that does.
    ///   [`attempts`](crate::FiringConfig::attempts) limits one-shot reminders
    ///   only, and counts such a firing if the store of their reminder grains
    ///   outlives the silo.
    ///
    /// A panic that the grain catches itself, or a future dropped halfway
    /// through a turn, is no such panic. Neither is one in a task beside the
    /// grains, such as those that decode what a peer sent, or one the
    /// application spawned: on tokio it ends only that task. A panic in
    /// [`Silo::undelivered`] is the exception, as is a
    /// loop that runs under [`fatal`](crate::fatal), such as the listener,
    /// the upkeep and the presence publisher of teatro-nats, and the lease
    /// watch and the presence publisher of teatro-etcd. The last message of
    /// the process names what panicked.
    ///
    /// # Errors
    ///
    /// [`NotStarted::Refused`] when the binding could not take one of their
    /// tasks; the grains started before it keep running. Any other
    /// [`NotStarted`] says what the silo lacks to join its cluster, such as a
    /// [spawner](NotStarted::NoSpawner), to have its
    /// [persistent channel](crate::local::channel), or to host the
    /// [subscribers](NotStarted::StoreEnds) of a topic, and then nothing was
    /// started.
    pub fn start(self, silo: &'static S) -> Result<Running<S>, NotStarted> {
        if let Some(interface) = self.store_ends {
            return Err(NotStarted::StoreEnds { interface });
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
        #[cfg(feature = "tracing")]
        tracing::info!(
            target: crate::trace::CLUSTER,
            me = silo.network().map(|network| tracing::field::debug(network.me())),
            "silo started"
        );
        Ok(Running {
            silo,
            drains: self.drains,
            retiring: self.retiring,
            waits: self.waits,
            fences,
        })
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
    /// The silo hosts a persistent channel but has no network, whose codec
    /// encodes what the channel keeps.
    NoNetwork,
    /// The silo hosts a second persistent channel, though it has one log.
    SecondChannel,
    /// The silo joins a cluster but hosts no [spawner](teatro::system::SpawnApi),
    /// which runs the tasks that bring its grains what other silos told of.
    /// Host one with [`local::spawner`](crate::local::spawner) or
    /// [`shared::spawner`](crate::shared::spawner), of the flavour of its
    /// [`network`](crate::local::network). A silo without a network needs
    /// none to start.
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
            Self::NoNetwork => f.write_str("a persistent channel needs a network"),
            Self::SecondChannel => f.write_str("a silo has one persistent channel at most"),
            Self::NoSpawner => f.write_str(
                "a silo in a cluster needs a spawner: host one with local::spawner or \
                 shared::spawner",
            ),
            Self::StoreEnds { interface } => write!(
                f,
                "the subscribers of {interface} need a store that outlives the silo, as an outside \
                 source hands them their items"
            ),
        }
    }
}

impl core::error::Error for NotStarted {}
