//! Parts for what a silo has once, and for reminders, which wait on one of
//! them.

use alloc::boxed::Box;
use alloc::vec::Vec;
use core::fmt;
use core::future::Future;
use core::marker::PhantomData;
use core::num::NonZeroUsize;

use derive_where::derive_where;
use teatro::Grain;
use teatro::GrainInterface;
use teatro::runtime::LocalDispatch;
use teatro::system::BlockingApi;
use teatro::system::LogApi;
use teatro::system::ScanApi;
use teatro::system::SetReminderApi;
use teatro::system::SpawnApi;
use teatro::system::Undeliverable;

use super::Keeps;
use super::Of;
use super::Part;
use crate::activation::PinnedJob;
use crate::activation::pin_all_by;
use crate::binding::Blocker;
use crate::binding::Channels;
use crate::binding::Flavor;
use crate::binding::Local;
use crate::binding::LocalTask;
use crate::binding::Route;
use crate::binding::SendTask;
use crate::binding::Shared;
use crate::binding::Silo;
use crate::binding::Spawn;
use crate::binding::SpawnLocal;
use crate::channel::ChannelApi;
use crate::clock;
use crate::clock::ClockApi;
use crate::clock::ClockConfig;
use crate::cluster::Cluster;
use crate::config::PoolConfig;
use crate::config::RemindersConfig;
use crate::config::ReplayConfig;
use crate::context::Cx;
use crate::context::Responder;
use crate::flavor::Job;
use crate::flavor::MakesOn;
use crate::flavor::SharedRoute;
use crate::flavor::Spawns;
use crate::host::Boot;
use crate::host::ChannelsOf;
use crate::host::Envelope;
use crate::host::Host;
use crate::host::HostsVirtual;
use crate::host::Inbox;
use crate::host::Mail;
use crate::host::Mailbox;
use crate::host::PinsAll;
use crate::host::Pools;
use crate::host::ReplySender;
use crate::lookout::Begins;
use crate::reminder;
use crate::reminder::Lookout;
use crate::reminder::LookoutApi;
use crate::reminder::ReminderFront;
use crate::reminder::ReminderHosts;
use crate::reminder::RemindersApi;
use crate::reminders::reminders_by;
use crate::stored::Scans;

/// The clock of the silo, for a `clock` field: opened as
/// [`clock`](crate::shared::clock) does.
#[derive(Debug, Clone, Default)]
pub struct Clock {
    config: ClockConfig,
}

impl Clock {
    /// The same with the settings of `config`.
    #[must_use]
    pub const fn with(mut self, config: ClockConfig) -> Self {
        self.config = config;
        self
    }
}

impl<S> Part<S, Shared> for Clock
where
    S: SharedRoute<ClockApi<Shared>> + Route<SpawnApi<SendTask>>,
    clock::Clock<Shared, ChannelsOf<S>>: crate::shared::PinAll<S, Interface = ClockApi<Shared>>,
    ReplySender<S>: Sync,
    <ChannelsOf<S> as Channels>::Sender<Vec<SendTask>>: Send,
{
    type Grain = ();
    type Hosted = Host<ClockApi<Shared>, S>;

    fn open(self, boot: &mut Boot<S>) -> Self::Hosted {
        crate::shared::clock(boot, self.config)
    }
}

impl<S> Part<S, Local> for Clock
where
    S: Route<ClockApi<Local>> + Route<SpawnApi<LocalTask>>,
    clock::Clock<Local, ChannelsOf<S>>: crate::local::PinAll<S, Interface = ClockApi<Local>>,
{
    type Grain = ();
    type Hosted = Host<ClockApi<Local>, S>;

    fn open(self, boot: &mut Boot<S>) -> Self::Hosted {
        crate::local::clock(boot, self.config)
    }
}

/// The reminders of the grains of interface `I`, for a `reminders` field:
/// opened as [`host_reminders`](crate::shared::host_reminders) does. They wait
/// on the [`Clock`] of the silo.
#[derive_where(Debug, Clone; P)]
pub struct Reminders<I, P> {
    stores: P,
    config: RemindersConfig,
    interface: PhantomData<fn() -> I>,
}

impl<I, P> Reminders<I, P> {
    /// The reminders, stored where `stores` says.
    pub fn new(stores: P) -> Self {
        Self {
            stores,
            config: RemindersConfig::default(),
            interface: PhantomData,
        }
    }

    /// The same with the settings of `config`.
    #[must_use]
    pub fn with(self, config: RemindersConfig) -> Self {
        Self { config, ..self }
    }
}

type Table<I, S> = reminder::Reminders<I, Mail<I, S>>;
type TableApi<I, S> = RemindersApi<I, Mail<I, S>>;

impl<S, F, I, P> Part<S, F> for Reminders<I, P>
where
    F: Begins<S, I, Mail<I, S>> + Spawns<S::Binding> + MakesOn<S, ScannerJob<Table<I, S>, P, S>>,
    I: GrainInterface,
    S: Route<I, Mail: Clone>,
    ReminderFront<I, Mail<I, S>>: PinsAll<S, F, Interface = SetReminderApi<I, Mail<I, S>>>,
    Table<I, S>: HostsVirtual<
            S,
            F,
            Interface = TableApi<I, S>,
            Mail = <TableApi<I, S> as GrainInterface>::Request,
        >,
    Lookout<I, Mail<I, S>>: PinsAll<S, F, Interface = LookoutApi<I, Mail<I, S>>>,
    P: Keeps<S, F, Table<I, S>>
        + Scans<Table<I, S>, Scanner: teatro::Pinned + Grain<Interface = ScanApi<Table<I, S>>>>,
{
    type Grain = ();
    type Hosted = ReminderHosts<I, S>;

    fn open(self, boot: &mut Boot<S>) -> Self::Hosted {
        reminders_by::<F, I, S, Mail<I, S>, P>(
            boot,
            &self.config,
            self.stores,
            <P as Keeps<S, F, Table<I, S>>>::keep,
            |boot, config, scanner| {
                let name = ScanApi::<Table<I, S>>::NAME;
                pin_all_by::<F, P::Scanner, S>(boot, config, name, scanner, |job| {
                    <F as MakesOn<S, _>>::task(ScannerJob::<Table<I, S>, P, S>(job))
                })
            },
        )
    }
}

/// The work of the pinned grain that finds, on silo `S`, the virtual grains `G`
/// which the stores `P` keep: a [`StoreJob`](super::StoreJob) for their
/// [`Scanner`](Scans::Scanner).
///
/// The silo gets it through [`MakesTask`](super::MakesTask).
#[derive_where(Debug)]
pub struct ScannerJob<G: teatro::Virtual, P: Scans<G, Scanner: Grain>, S: Silo>(
    #[derive_where(skip)] PinnedJob<P::Scanner, S>,
);

impl<G: teatro::Virtual, P: Scans<G, Scanner: Grain>, S: Silo> ScannerJob<G, P, S> {
    /// Runs the scanner as long as its silo does. The future is `Send` if the
    /// scanner is `Send` and `Sync`, and what its handlers hold is `Send`.
    pub fn run(self) -> impl Future<Output = ()> + 'static
    where
        P::Scanner:
            teatro::Pinned + LocalDispatch<Cx<S, Of<P::Scanner>>, Responder<S, Of<P::Scanner>>>,
    {
        self.0.run()
    }
}

impl<G, P, S> Job<Local> for ScannerJob<G, P, S>
where
    G: teatro::Virtual,
    P: Scans<G, Scanner: Grain> + 'static,
    P::Scanner: teatro::Pinned + LocalDispatch<Cx<S, Of<P::Scanner>>, Responder<S, Of<P::Scanner>>>,
    S: Silo,
{
    type Output = ();

    fn run(self) -> impl Future<Output = ()> + 'static {
        self.0.run()
    }
}

/// The persistent channel of the silo, for a `channel` field: opened as
/// [`channel`](crate::shared::channel) does. The fields that end in `through`
/// and its name send their one-way messages through it.
///
/// `C` is the codec of what the channel keeps, on a silo that stands alone: it
/// becomes [`Silo::codec`]. It is `()` on a silo of a cluster, whose codec the
/// channel uses: fill that field with `Channel::default()`.
#[derive(Debug, Clone, Default)]
pub struct Channel<C = ()> {
    codec: C,
    config: ReplayConfig,
}

impl<C> Channel<C> {
    /// The channel, which encodes what it keeps with `codec`.
    pub fn new(codec: C) -> Self {
        Self {
            codec,
            config: ReplayConfig::default(),
        }
    }

    /// The same with the settings of `config`.
    #[must_use]
    pub fn with(self, config: ReplayConfig) -> Self {
        Self { config, ..self }
    }
}

// `Route<LogApi>` comes first, for the compiler to name the log when the silo
// has none. The codec is hosted in every case, `()` too: a separate `Part` for
// `Channel<()>` would overlap, as `()` could become a codec.
impl<S, C> Part<S, Shared> for Channel<C>
where
    S: Route<LogApi> + SharedRoute<LogApi>,
    S::Binding: Spawn,
    Envelope<ChannelApi<S>, S>: Send,
    Mailbox<ChannelApi<S>, S>: Send + Sync,
    Inbox<ChannelApi<S>, S>: Send,
    ReplySender<S>: Sync,
    Host<ChannelApi<S>, S>: Sync,
{
    type Grain = ();
    type Hosted = (Host<ChannelApi<S>, S>, C);

    fn open(self, boot: &mut Boot<S>) -> Self::Hosted {
        (crate::shared::channel(boot, self.config), self.codec)
    }
}

impl<S, C> Part<S, Local> for Channel<C>
where
    S: Route<LogApi>,
    S::Binding: SpawnLocal,
{
    type Grain = ();
    type Hosted = (Host<ChannelApi<S>, S>, C);

    fn open(self, boot: &mut Boot<S>) -> Self::Hosted {
        (crate::local::channel(boot, self.config), self.codec)
    }
}

/// The silo's pool for work that holds its thread, for a `blocking` field:
/// opened as [`blocking`](crate::shared::blocking) does. Grains hand it work
/// with `cx.blocking(closure)`.
#[derive(Debug, Clone, Copy)]
pub struct Blocking {
    config: PoolConfig,
}

impl Blocking {
    /// Up to `members` pieces of work at once.
    #[must_use]
    pub fn new(members: NonZeroUsize) -> Self {
        Self {
            config: PoolConfig::builder().members(members).build(),
        }
    }

    /// The same with the settings of `config`, its number of members included.
    #[must_use]
    pub const fn with(mut self, config: PoolConfig) -> Self {
        self.config = config;
        self
    }
}

impl<S, F> Part<S, F> for Blocking
where
    S: Silo,
    F: Flavor,
    Blocker: Pools<S, F, Interface = BlockingApi>,
{
    type Grain = ();
    type Hosted = Host<BlockingApi, S>;

    fn open(self, boot: &mut Boot<S>) -> Self::Hosted {
        Blocker::pool(boot, self.config, [()])
    }
}

/// Who hears of the one-way messages that a silo of cluster `C` and flavour `F`
/// gives up, for an `undelivered` field: it becomes [`Silo::undelivered`].
pub struct Undelivered<C: Cluster, F: Flavor> {
    hear: Box<F::Hears<C::Peer>>,
}

impl<C: Cluster, F: Flavor> Undelivered<C, F> {
    /// Call `hear` with each message, as [`Silo::undelivered`] says.
    ///
    /// On a [`Shared`] silo any of its threads may call it, so there it must be
    /// `Send` and `Sync`. On a [`Local`] one it may hold what stays on its
    /// thread, such as an `Rc` or a sender of the binding's channels.
    pub fn new<H>(hear: H) -> Self
    where
        H: Fn(&Undeliverable<C::Peer>) + 'static,
        F: Heeds<H, C::Peer>,
    {
        Self {
            hear: F::boxed(hear),
        }
    }

    /// Tell of `lost`: what the silo that [`silo!`](crate::silo!) writes does.
    #[doc(hidden)]
    pub fn hear(&self, lost: &Undeliverable<C::Peer>) {
        (self.hear)(lost);
    }
}

/// A flavour whose silos can call `H` with the messages they give up: a
/// generic body cannot say that `H` is `Send` where the flavour needs it.
#[doc(hidden)]
pub trait Heeds<H, P: 'static>: Flavor {
    /// Box `hear` as the flavour holds it.
    fn boxed(hear: H) -> Box<Self::Hears<P>>;
}

impl<H, P: 'static> Heeds<H, P> for Local
where
    H: Fn(&Undeliverable<P>) + 'static,
{
    fn boxed(hear: H) -> Box<Self::Hears<P>> {
        Box::new(hear)
    }
}

impl<H, P: 'static> Heeds<H, P> for Shared
where
    H: Fn(&Undeliverable<P>) + Send + Sync + 'static,
{
    fn boxed(hear: H) -> Box<Self::Hears<P>> {
        Box::new(hear)
    }
}

impl<C: Cluster, F: Flavor> fmt::Debug for Undelivered<C, F> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Undelivered").finish_non_exhaustive()
    }
}

// The peers alone must match: every `Standalone` has the same, whatever the
// codec of its channel.
impl<S, F, C> Part<S, F> for Undelivered<C, F>
where
    S: Silo<Cluster: Cluster<Peer = C::Peer>>,
    F: Flavor,
    C: Cluster,
{
    type Grain = ();
    type Hosted = Self;

    fn open(self, _: &mut Boot<S>) -> Self {
        self
    }
}
