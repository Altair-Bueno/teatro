//! What the fields of a silo written with [`silo!`](crate::silo!) hold before
//! it starts.
//!
//! [`silo!`](crate::silo!) turns a list of grains into a struct with a field
//! for each, and the silo it becomes. You fill the struct with *parts*. A part
//! knows how a grain is hosted and with which settings, and opens it when the
//! silo starts:
//!
//! | Field        | Part          | Built with                                            |
//! | ------------ | ------------- | ----------------------------------------------------- |
//! | `stored`     | [`Stored`]    | [`Stored::new(stores)`](Stored::new)                  |
//! | `virtual`    | [`Virtual`]   | [`Virtual::default()`](Virtual::default)              |
//! | `stateless`  | [`Stateless`] | [`Stateless::default()`](Stateless::default)          |
//! | `pinned`     | [`Pinned`]    | [`Pinned::new(grain)`](Pinned::new)                   |
//! | `pool`       | [`Pool`]      | [`Pool::new(members, keys)`](Pool::new)               |
//! | `remote`     | [`Remote`]    | [`Remote::default()`](Remote::default)                |
//! | `topic`      | [`Topic`]     | [`Topic::new(stores)`](Topic::new)                    |
//! | `sourced`    | [`Sourced`]   | [`Sourced::new(publisher, stores)`](Sourced::new)     |
//! | `reminders`  | [`Reminders`] | [`Reminders::new(stores)`](Reminders::new)            |
//! | `clock`      | [`Clock`]     | [`Clock::default()`](Clock::default)                  |
//! | `channel`    | [`Channel`]   | [`Channel::new(codec)`](Channel::new), or `Channel::default()` in a cluster |
//! | `blocking`   | [`Blocking`]  | [`Blocking::new(members)`](Blocking::new)             |
//! | `undelivered` | [`Undelivered`] | [`Undelivered::new(hear)`](Undelivered::new)        |
//!
//! A `traces` field takes no part: it is filled with a value of the type after
//! `in`, which implements `Traces`, with the `tracing` feature.
//!
//! A field can name another part, after `by`. [`Keyed`] is one for a `pinned`
//! field, built with [`Keyed::new(grains)`](Keyed::new).
//!
//! Each part of this module but [`Undelivered`], which hosts nothing, has a
//! method `with` for the settings its hosting function takes; the subscribers
//! of a topic have theirs in [`Topic::subscribers`] and
//! [`Sourced::subscribers`]. The settings of the silo itself are in
//! [`StartConfig`].
//!
//! # Writing a part
//!
//! A field can end in `by MyPart`, a type of your own that implements
//! [`Part`]. This one hosts a grain as `pinned` does, and says so when the silo
//! begins to drain:
//!
//! ```
//! # use teatro::grain::{Grain, GrainInterface};
//! # use teatro::messaging::NoReply;
//! # use teatro::placement::Anywhere;
//! use teatro_silo::binding::Flavor;
//! use teatro_silo::host::Host;
//! use teatro_silo::lifecycle::{Boot, DrainConfig};
//! use teatro_silo::part::{Part, Pinned};
//! use teatro_silo::silo::Silo;
//! use teatro_tokio::TokioLocal;
//! #
//! # #[teatro::interface(name = "doc.lamp", version = 1, key = u8, placement = Anywhere)]
//! # pub trait LampApi {}
//! # #[derive(teatro::Dispatch)]
//! # pub struct Lamp;
//! # impl Grain for Lamp { type Interface = LampApi; type Error = NoReply; }
//! # impl teatro::grain::Pinned for Lamp {}
//!
//! struct Announced<G>(G);
//!
//! impl<S: Silo, F: Flavor, G: Grain> Part<S, F> for Announced<G>
//! where
//!     Pinned<G>: Part<S, F, Hosted = Host<G::Interface, S>>,
//! {
//!     type Grain = G;
//!     type Hosted = Host<G::Interface, S>;
//!
//!     fn open(self, boot: &mut Boot<S>) -> Self::Hosted {
//!         boot.on_drain(|_silo| async { println!("draining {}", G::Interface::NAME) });
//!         Part::<S, F>::open(Pinned::new(self.0), boot)
//!     }
//! }
//!
//! teatro_silo::silo! {
//!     struct Node on TokioLocal {
//!         lamps: pinned LampApi => Lamp by Announced<Lamp>,
//!     }
//! }
//!
//! # fn main() -> Result<(), Box<dyn core::error::Error>> {
//! # let runtime = tokio::runtime::Builder::new_current_thread().enable_time().build()?;
//! # runtime.block_on(async {
//! let binding = TokioLocal::current()?;
//! let running = Node { lamps: Announced(Lamp) }.start(binding.clone())?;
//! let drained = binding.run_until(running.drain(DrainConfig::default())).await;
//! assert!(drained.is_clean());
//! # Ok(())
//! # })
//! # }
//! ```
//!
//! The field names the [grain](Part::Grain) of its part, or the silo does not
//! compile. A part that hosts none, as [`Remote`], has `()` there, and its
//! field is `hosted` and names none: `lamps: hosted LampApi by MyPart`.
//!
//! What the part [gives back](Part::Hosted) must be what the field holds: a
//! [`Host`] of the interface, with the mailbox of all interfaces of the grain
//! for a field `virtual LampApi as Lamp by MyPart`. A `stored` field takes
//! `by MyPart` in place of `in` and the stores, and holds a [`host::Stored`].
//!
//! [`silo!`](crate::silo!) makes the task of the grain that the field names, as
//! the kind of the field says: see [`MakesTask`]. On a silo of several threads
//! the parts here and the functions of [`shared`](crate::shared) take that task.
//! So the compiler refuses a part that hosts the grain in another way than the
//! kind says, unless it makes the task itself. On one thread any
//! task will do, and only the grain is checked: it must be one of that kind.
//!
//! For some grains of a part the silo makes no task:
//!
//! - The macro cannot name the store of a `stored` field that ends in `by`.
//! - The word `hosted` says no kind.
//! - A `clock` field that ends in `by` names no grain. Its part also calls
//!   [`drain_clock`](crate::shared::drain_clock), as [a clock of your
//!   own](crate::clock#a-clock-of-your-own) says.
//!
//! On several threads such a part makes the task itself, with
//! [`shared::pin_all_by`](crate::shared::pin_all_by), or the grain is named in
//! [`tasks!`](crate::tasks) beside the macro. It need not for a grain of this
//! crate, such as [`MemoryStore`](crate::MemoryStore), whose task needs nothing
//! of the silo. So a field that names such a grain is `hosted`:
//!
//! ```ignore
//! kept: hosted StoreApi<Lamp> => MemoryStore<Lamp> by Pinned<MemoryStore<Lamp>>,
//! ```
//!
//! As `pinned` or `pool` it would have its task made twice, and on several
//! threads the compiler reports conflicting implementations (E0119).
//!
//! # On a silo written by hand
//!
//! [`silo!`](crate::silo!) writes a silo whole. Write one by hand for what it
//! does not: a silo in memory of your own choosing, as a `static` cell in
//! place of the `Box` that `start` leaks, a route it does not write, such as
//! one over a grain link that another silo of the same type leaves out, or data
//! of your own in the silo. Such a silo can host with these parts too. Its
//! grains are written the same, for several threads as well, and the silo says
//! how to make their tasks:
//!
//! ```
//! use teatro::grain::{Grain, Handle};
//! use teatro::messaging::NoReply;
//! use teatro::placement::Anywhere;
//! use teatro::system::SpawnApi;
//! use teatro_silo::binding::{SendTask, Shared};
//! use teatro_silo::host::{Host, HostConfig};
//! use teatro_silo::lifecycle::Boot;
//! use teatro_silo::part::{Part, Pinned};
//! use teatro_silo::silo::{Silo, SiloConfig};
//! use teatro_silo::{Standalone, shared};
//! use teatro_tokio::Tokio;
//!
//! #[teatro::interface(name = "doc.sum", version = 1, key = u8, placement = Anywhere)]
//! pub trait SumApi {
//!     fn add(number: u32) -> u32;
//! }
//!
//! #[derive(teatro::Dispatch)]
//! pub struct Sum(u32);
//! # impl Grain for Sum { type Interface = SumApi; type Error = NoReply; }
//! # impl teatro::grain::Pinned for Sum {}
//!
//! impl<C> Handle<Add, C> for Sum {
//!     async fn handle(&mut self, Add { number }: Add, _: &mut C) -> Result<u32, NoReply> {
//!         self.0 += number;
//!         Ok(self.0)
//!     }
//! }
//!
//! struct Node {
//!     binding: Tokio,
//!     config: SiloConfig,
//!     spawner: Host<SpawnApi<SendTask>, Self>,
//!     sum: Host<SumApi, Self>,
//! }
//!
//! teatro_silo::tasks!(Node { pinned Sum });
//!
//! fn node(binding: Tokio, boot: &mut Boot<Node>) -> Node {
//!     Node {
//!         binding,
//!         config: SiloConfig::default(),
//!         spawner: shared::spawner(boot, HostConfig::default()),
//!         sum: Part::<Node, Shared>::open(Pinned::new(Sum(0)), boot),
//!     }
//! }
//! #
//! # impl Silo for Node {
//! #     type Binding = Tokio;
//! #     type Flavor = Shared;
//! #     type Cluster = Standalone;
//! #     fn binding(&self) -> &Tokio { &self.binding }
//! #     fn config(&self) -> &SiloConfig { &self.config }
//! # }
//! # teatro_silo::routes!(Node { SpawnApi<SendTask> => spawner, SumApi => sum });
//! # fn main() -> Result<(), Box<dyn core::error::Error>> {
//! # let runtime = tokio::runtime::Builder::new_current_thread().enable_time().build()?;
//! # runtime.block_on(async {
//! # let mut boot = Boot::new();
//! # let node = node(Tokio::current()?, &mut boot);
//! # let running = boot.start(Box::leak(Box::new(node)))?;
//! # let sum = teatro::grain::GrainId::<SumApi>::new(1);
//! # let added = running.client().request(&sum, Add { number: 2 }).await;
//! # assert_eq!(added.map_err(|undelivered| undelivered.error())?.reply().await?, 2);
//! # assert!(running.drain(Default::default()).await.is_clean());
//! # Ok(())
//! # })
//! # }
//! ```

mod services;
mod topics;

use alloc::boxed::Box;
use alloc::vec::Vec;
use core::hash::Hash;
use core::marker::PhantomData;
use core::num::NonZeroUsize;

use derive_where::derive_where;
use teatro::Grain;
use teatro::GrainInterface;
use teatro::system::SpawnApi;
use teatro::system::StoreApi;
#[cfg(feature = "tracing")]
use teatro::system::TraceContext;
#[cfg(feature = "tracing")]
use tracing::Span;

pub use self::services::Blocking;
pub use self::services::Channel;
pub use self::services::Clock;
#[doc(hidden)]
pub use self::services::Heeds;
pub use self::services::Reminders;
pub use self::services::ScannerJob;
pub use self::services::Undelivered;
pub use self::topics::Sourced;
pub use self::topics::Subscriber;
#[doc(hidden)]
pub use self::topics::Subscribes;
#[doc(hidden)]
pub use self::topics::SubscribesSourced;
pub use self::topics::Topic;
use crate::activation::Activates;
pub use crate::activation::PinnedJob;
pub use crate::activation::PoolJob;
pub use crate::activation::StatelessJob;
pub use crate::activation::StoreJob;
pub use crate::activation::VirtualJob;
use crate::activation::pin_all_by;
use crate::activation::pin_by;
use crate::activation::pool_by;
use crate::activation::stateless_by;
use crate::activation::stored_by;
use crate::activation::virtual_by;
use crate::binding::Binding;
use crate::binding::Flavor;
use crate::binding::Route;
use crate::binding::Silo;
use crate::binding::Spawner;
pub use crate::cluster::DirectoryJob;
pub use crate::cluster::LinksJob;
use crate::cluster::Seeks;
use crate::cluster::Serves;
use crate::config::HostConfig;
use crate::config::PoolConfig;
use crate::config::SiloConfig;
use crate::flavor::Carries;
use crate::flavor::Crosses;
use crate::flavor::MakesOn;
use crate::flavor::Reaches;
use crate::flavor::Spawns;
use crate::host;
use crate::host::Ask;
use crate::host::Boot;
use crate::host::ChannelsOf;
use crate::host::Host;
use crate::host::HostRemote;
use crate::host::Mail;
use crate::host::NotStarted;
use crate::host::PinsAll;
use crate::host::Running;
use crate::placement::Placed;
use crate::stored::StoredConfig;
use crate::stored::Stores;

type Of<G> = <G as Grain>::Interface;
type Key<G> = <Of<G> as GrainInterface>::Key;

/// What a field of [`silo!`](crate::silo!) is filled with: it hosts something
/// on silo `S`, whose tasks are of flavour `F`, when the silo starts.
///
/// The page of [`part`](crate::part#writing-a-part) shows one written by hand.
pub trait Part<S: Silo, F: Flavor> {
    /// The grain it hosts, which its field names, or `()` when it hosts none
    /// that a field names.
    type Grain;
    /// What the silo then holds: a [`Host`], or a [`Stored`](host::Stored)
    /// for a `stored` field.
    type Hosted;

    /// Host it on the silo that `boot` starts.
    fn open(self, boot: &mut Boot<S>) -> Self::Hosted;
}

/// Keeps the distributed traces of a silo written with
/// [`silo!`](crate::silo!), in place of [`Silo::trace_context`] and
/// [`Silo::continue_trace`]: write the field `traces: traces in MyTraces` and
/// fill it with a value of `MyTraces`.
#[cfg(feature = "tracing")]
pub trait Traces: 'static {
    /// The distributed trace `span` is part of, as
    /// [`Silo::trace_context`] says.
    fn context(&self, span: &Span) -> Option<TraceContext>;

    /// Make `span` part of the distributed trace of `context`, as
    /// [`Silo::continue_trace`] says.
    fn adopt(&self, span: &Span, context: TraceContext);
}

/// Open the part of a field that names the grain `G`, or `()` when it names
/// none that this silo hosts.
#[doc(hidden)]
pub fn open<S: Silo, F: Flavor, G, P: Part<S, F, Grain = G>>(
    part: P,
    boot: &mut Boot<S>,
) -> P::Hosted {
    part.open(boot)
}

/// A silo that makes the task of the job `J` for its executor, of flavour `F`.
///
/// What hosts a grain on a silo asks for this. On an executor of several
/// threads the task must be `Send`, and only code that knows both the grain and
/// the silo can say so of the handlers of a
/// [`Handle`](teatro::grain::Handle). So the silo has one
/// implementation for each grain it hosts, and each is one line:
///
/// ```text
/// impl MakesTask<PinnedJob<Sum, Self>, Shared> for Node {
///     fn task(job: PinnedJob<Sum, Self>) -> SendTask { Box::pin(job.run()) }
/// }
/// ```
///
/// It compiles if the grain and its key are `Send` and `Sync`, its messages and
/// what its handlers hold while they wait are `Send`, and so is the future of
/// the binding's [`Channels::reserve`](crate::binding::Channels::reserve).
/// Otherwise the compiler names the value that is not. A silo of one thread
/// needs no implementation: [`Local`](crate::binding::Local) makes the
/// [`LocalTask`](crate::binding::LocalTask) of any job.
///
/// [`silo!`](crate::silo!) writes them, and [`tasks!`](crate::tasks) does for a
/// silo of several threads written by hand. Without either, choose the job by
/// how the grain is hosted:
///
/// | Part                    | Job                                                            |
/// | ----------------------- | -------------------------------------------------------------- |
/// | [`Virtual`]             | [`VirtualJob<G, Self>`](VirtualJob)                            |
/// | [`Stored`]              | the same, and [`StoreJob<G, P, Self>`](StoreJob) for its store |
/// | [`Stateless`]           | [`StatelessJob<G, Self>`](StatelessJob)                        |
/// | [`Pinned`] and [`Keyed`] | [`PinnedJob<G, Self>`](PinnedJob)                             |
/// | [`Pool`]                | [`PoolJob<G, Self>`](PoolJob)                                  |
/// | [`Topic`]               | a [`StoreJob`] for the [`Stream`](crate::topic::Stream)s, and one for the [`Subscribers`](crate::topic::Subscribers) of each type |
/// | [`Sourced`]             | [`PinnedJob<G, Self>`](PinnedJob) for its publisher, and a [`StoreJob`] for the [`Subscribers`](crate::topic::Subscribers) of each type |
/// | [`Reminders`]           | a [`StoreJob`] and a [`ScannerJob`] for the [`Reminders`](crate::reminder::Reminders) |
///
/// The other parts host grains of teatro-silo, and need no job. What joins the
/// silo to a cluster needs a [`LinksJob`] and a [`DirectoryJob`].
///
/// The functions of [`shared`](crate::shared) ask for the same jobs, except for
/// a store: they ask for the [`PinnedJob`] of its grain, or for nothing if that
/// is a [`MemoryStore`](crate::MemoryStore).
///
/// The page of [`part`](crate::part#on-a-silo-written-by-hand) has a whole
/// silo.
#[diagnostic::on_unimplemented(
    message = "the silo `{Self}` does not make the task of `{J}`",
    label = "needs a silo that makes the task of this grain",
    note = "`silo!` writes it for the grains that its fields name, as the kind of the field says: `hosted` says none, and a `stored` field with `by` names no store",
    note = "a silo of several threads written by hand names its grains in `teatro_silo::tasks!`",
    note = "by hand, write `impl MakesTask<{J}, {F}> for {Self}`, whose `task(job)` is `Box::pin(job.run())`"
)]
pub trait MakesTask<J, F: Flavor>: Silo {
    /// The task that runs `job`: `Box::pin(job.run())`.
    fn task(job: J) -> F::Boxed<()>;
}

/// A binding whose silos all run grains of one flavour, so that
/// [`silo!`](crate::silo!) need not be told which.
///
/// Implement it for a binding of your own that runs [`Local`](crate::Local)
/// tasks alone, or [`Shared`](crate::Shared) ones alone.
#[diagnostic::on_unimplemented(
    message = "the binding `{Self}` does not say whether its grains may move between threads",
    label = "no `Threading` for this binding",
    note = "write `on local {Self}` for grains that stay on their thread, or `on shared {Self}` for grains that may move",
    note = "or implement `teatro_silo::binding::Threading` for `{Self}`"
)]
pub trait Threading: Binding {
    /// The flavour of the grains.
    type Flavor: Flavor;
}

/// A struct of parts, and the silo it becomes.
///
/// [`silo!`](crate::silo!) writes the struct, the silo and this between them.
pub trait Description: Sized {
    /// The flavour of the silo's grains.
    type Flavor: Flavor;
    /// The silo.
    type Silo: Silo;

    /// Open every part. The silo keeps `base`.
    fn open(self, base: Base<Self::Silo, Self::Flavor>, boot: &mut Boot<Self::Silo>) -> Self::Silo;
}

/// The silo that the description `D` becomes, as in `Client<SiloOf<Node>>`.
pub type SiloOf<D> = <D as Description>::Silo;

/// What every silo written with [`silo!`](crate::silo!) holds beside its
/// fields.
#[derive_where(Debug; S::Binding)]
#[non_exhaustive]
pub struct Base<S: Silo, F: Flavor> {
    /// What the silo runs on.
    pub binding: S::Binding,
    /// Its settings.
    pub config: SiloConfig,
    /// Its spawner.
    pub spawner: Host<SpawnApi<F::Boxed<()>>, S>,
}

/// Settings of a silo written with [`silo!`](crate::silo!).
#[derive(Debug, Clone, Copy, PartialEq, Eq, bon::Builder)]
pub struct StartConfig {
    /// Settings of the silo.
    #[builder(default)]
    pub silo: SiloConfig,
    /// Settings of the host of its spawner.
    #[builder(default)]
    pub spawner: HostConfig,
}

impl Default for StartConfig {
    fn default() -> Self {
        Self::builder().build()
    }
}

/// Start the silo that `description` becomes: what the methods `start` and
/// `start_with` of a struct written with [`silo!`](crate::silo!) call.
///
/// # Errors
///
/// What [`Boot::start`] refuses.
pub fn start<D: Description>(
    description: D,
    binding: <D::Silo as Silo>::Binding,
    config: StartConfig,
) -> Result<Running<D::Silo>, NotStarted>
where
    Spawner<<D::Flavor as Flavor>::Boxed<()>>: Default
        + PinsAll<D::Silo, D::Flavor, Interface = SpawnApi<<D::Flavor as Flavor>::Boxed<()>>>,
{
    let mut boot = Boot::new();
    let base = Base {
        binding,
        config: config.silo,
        spawner: Spawner::default().pin_all(&mut boot, config.spawner, "the spawner"),
    };
    let silo = description.open(base, &mut boot);
    boot.start(Box::leak(Box::new(silo)))
}

/// The part it is implemented for, whatever `T`: how the struct of a generic
/// silo names type parameters that none of its parts does.
#[doc(hidden)]
pub trait Within<T> {
    /// The part.
    type Part;
}

impl<P, T> Within<T> for P {
    type Part = P;
}

/// Stores whose grain for the virtual grains `G` flavour `F` pins on silo `S`,
/// in a task that names the stores and `G`: [`StoreJob`].
pub(crate) trait Keeps<S: Silo, F: Flavor, G: teatro::Virtual>: Stores<G> {
    /// Pin `store`, which these stores handed out.
    fn keep(boot: &mut Boot<S>, config: HostConfig, store: Self::Grain) -> Host<StoreApi<G>, S>;
}

impl<S, F, G, P> Keeps<S, F, G> for P
where
    S: Silo,
    F: MakesOn<S, StoreJob<G, P, S>> + Spawns<S::Binding>,
    G: teatro::Virtual,
    P: Stores<G, Grain: teatro::Pinned + Grain<Interface = StoreApi<G>>>,
{
    fn keep(boot: &mut Boot<S>, config: HostConfig, store: P::Grain) -> Host<StoreApi<G>, S> {
        pin_all_by::<F, P::Grain, S>(boot, config, StoreApi::<G>::NAME, store, |job| {
            <F as MakesOn<S, _>>::task(StoreJob::<G, P, S>::new(job))
        })
    }
}

/// A virtual grain and its store, for a `stored` field: opened as
/// [`host_stored`](crate::shared::host_stored) does.
#[derive_where(Debug, Clone; P)]
pub struct Stored<G, P> {
    stores: P,
    config: StoredConfig,
    grain: PhantomData<fn() -> G>,
}

impl<G, P> Stored<G, P> {
    /// The grain, stored where `stores` says.
    pub fn new(stores: P) -> Self {
        Self {
            stores,
            config: StoredConfig::default(),
            grain: PhantomData,
        }
    }

    /// The same with the settings of `config`.
    #[must_use]
    pub fn with(self, config: StoredConfig) -> Self {
        Self { config, ..self }
    }
}

impl<S, F, G, P> Part<S, F> for Stored<G, P>
where
    F: Flavor,
    G: teatro::Virtual,
    Virtual<G>: Part<S, F, Hosted = Host<Of<G>, S, Mail<Of<G>, S>>>,
    P: Keeps<S, F, G>,
    S: Route<Of<G>>,
{
    type Grain = G;
    type Hosted = host::Stored<G, S>;

    fn open(self, boot: &mut Boot<S>) -> Self::Hosted {
        stored_by(
            boot,
            self.config,
            self.stores,
            |boot, config| Part::<S, F>::open(Virtual::<G>::default().with(config), boot),
            <P as Keeps<S, F, G>>::keep,
        )
    }
}

/// A virtual grain whose store another field of the silo hosts, for a
/// `virtual` field: opened as [`host_virtual`](crate::shared::host_virtual)
/// does.
#[derive_where(Debug, Clone, Default)]
pub struct Virtual<G> {
    config: HostConfig,
    grain: PhantomData<fn() -> G>,
}

impl<G> Virtual<G> {
    /// The same with the settings of `config`.
    #[must_use]
    pub fn with(self, config: HostConfig) -> Self {
        Self { config, ..self }
    }
}

impl<S, F, G> Part<S, F> for Virtual<G>
where
    S: Route<Of<G>> + Route<StoreApi<G>> + Route<SpawnApi<F::Boxed<()>>>,
    F: MakesOn<S, VirtualJob<G, S>>
        + Activates<Of<G>, S>
        + Reaches<Of<G>, S, Mail<Of<G>, S>>
        + Crosses<S>
        + Carries<Ask<S>, ChannelsOf<S>>,
    G: teatro::Virtual,
    <Of<G> as GrainInterface>::Placement: Placed<S, Of<G>> + Serves<S, Of<G>, F>,
    Key<G>: Hash,
{
    type Grain = G;
    type Hosted = Host<Of<G>, S, Mail<Of<G>, S>>;

    fn open(self, boot: &mut Boot<S>) -> Self::Hosted {
        virtual_by::<F, G, S>(boot, self.config, |silo, key, inbox, lineage| {
            <F as MakesOn<S, _>>::task(VirtualJob::<G, S>::new(silo, key, inbox, lineage))
        })
    }
}

/// A stateless grain, for a `stateless` field: opened as
/// [`host_stateless`](crate::shared::host_stateless) does.
#[derive_where(Debug, Clone, Default)]
pub struct Stateless<G> {
    config: HostConfig,
    grain: PhantomData<fn() -> G>,
}

impl<G> Stateless<G> {
    /// The same with the settings of `config`.
    #[must_use]
    pub fn with(self, config: HostConfig) -> Self {
        Self { config, ..self }
    }
}

impl<S, F, G> Part<S, F> for Stateless<G>
where
    S: Route<Of<G>> + Route<SpawnApi<F::Boxed<()>>>,
    F: MakesOn<S, StatelessJob<G, S>> + Activates<Of<G>, S>,
    G: teatro::Stateless,
    <Of<G> as GrainInterface>::Placement: Placed<S, Of<G>> + Serves<S, Of<G>, F>,
    Key<G>: Hash,
{
    type Grain = G;
    type Hosted = Host<Of<G>, S, Mail<Of<G>, S>>;

    fn open(self, boot: &mut Boot<S>) -> Self::Hosted {
        stateless_by::<F, G, S>(boot, self.config, |silo, _key, inbox, lineage| {
            <F as MakesOn<S, _>>::task(StatelessJob::<G, S>::new(silo, inbox, lineage))
        })
    }
}

/// One pinned grain for every key, for a `pinned` field: opened as
/// [`pin_all`](crate::shared::pin_all) does.
#[derive(Debug, Clone, Default)]
pub struct Pinned<G> {
    grain: G,
    config: HostConfig,
}

impl<G> Pinned<G> {
    /// The grain that serves every key.
    pub fn new(grain: G) -> Self {
        Self {
            grain,
            config: HostConfig::default(),
        }
    }

    /// The same with the settings of `config`.
    #[must_use]
    pub fn with(self, config: HostConfig) -> Self {
        Self { config, ..self }
    }
}

impl<S, F, G> Part<S, F> for Pinned<G>
where
    S: Silo,
    F: MakesOn<S, PinnedJob<G, S>> + Spawns<S::Binding>,
    G: teatro::Pinned,
    <Of<G> as GrainInterface>::Placement: Serves<S, Of<G>, F>,
{
    type Grain = G;
    type Hosted = Host<Of<G>, S>;

    fn open(self, boot: &mut Boot<S>) -> Self::Hosted {
        let task = <F as MakesOn<S, PinnedJob<G, S>>>::task;
        pin_all_by::<F, G, S>(boot, self.config, Of::<G>::NAME, self.grain, task)
    }
}

/// A pinned grain for each of some keys, for a `pinned` field that ends in
/// `by Keyed<G>`: opened as [`pin`](fn@crate::shared::pin) does.
#[derive(Debug, Clone)]
#[derive_where(Default)]
pub struct Keyed<G: Grain> {
    grains: Vec<(Key<G>, G)>,
    config: HostConfig,
}

impl<G: Grain> Keyed<G> {
    /// Each grain beside the key it serves.
    pub fn new(grains: impl IntoIterator<Item = (Key<G>, G)>) -> Self {
        Self {
            grains: grains.into_iter().collect(),
            config: HostConfig::default(),
        }
    }

    /// The same with the settings of `config`.
    #[must_use]
    pub fn with(self, config: HostConfig) -> Self {
        Self { config, ..self }
    }
}

impl<S, F, G> Part<S, F> for Keyed<G>
where
    S: Silo,
    F: MakesOn<S, PinnedJob<G, S>> + Spawns<S::Binding>,
    G: teatro::Pinned,
    <Of<G> as GrainInterface>::Placement: Seeks<S, Of<G>, F>,
    Key<G>: Hash,
{
    type Grain = G;
    type Hosted = Host<Of<G>, S>;

    fn open(self, boot: &mut Boot<S>) -> Self::Hosted {
        let task = <F as MakesOn<S, PinnedJob<G, S>>>::task;
        pin_by::<F, G, S>(boot, self.config, self.grains, task)
    }
}

/// Several equal pinned grains for each of some keys, for a `pool` field:
/// opened as [`pool`](crate::shared::pool) does.
#[derive_where(Debug, Clone)]
pub struct Pool<G: Grain> {
    keys: Vec<Key<G>>,
    config: PoolConfig,
}

impl<G: Grain> Pool<G> {
    /// Up to `members` grains for each of `keys`.
    pub fn new(members: NonZeroUsize, keys: impl IntoIterator<Item = Key<G>>) -> Self {
        Self {
            keys: keys.into_iter().collect(),
            config: PoolConfig::builder().members(members).build(),
        }
    }

    /// The same with the settings of `config`, its number of members included.
    #[must_use]
    pub fn with(self, config: PoolConfig) -> Self {
        Self { config, ..self }
    }
}

impl<S, F, G> Part<S, F> for Pool<G>
where
    S: Silo,
    F: MakesOn<S, PoolJob<G, S>> + Spawns<S::Binding>,
    G: teatro::Pinned + Default,
    <Of<G> as GrainInterface>::Placement: Seeks<S, Of<G>, F>,
    Key<G>: Hash,
{
    type Grain = G;
    type Hosted = Host<Of<G>, S>;

    fn open(self, boot: &mut Boot<S>) -> Self::Hosted {
        let task = <F as MakesOn<S, PoolJob<G, S>>>::task;
        pool_by::<F, G, S>(boot, self.config, self.keys, task)
    }
}

/// An interface whose grains other silos host, for a `remote` field: opened as
/// [`host_remote`](crate::shared::host_remote) does.
#[derive_where(Debug, Clone, Default)]
pub struct Remote<I> {
    config: HostConfig,
    interface: PhantomData<fn() -> I>,
}

impl<I> Remote<I> {
    /// The same with the settings of `config`.
    #[must_use]
    pub fn with(self, config: HostConfig) -> Self {
        Self { config, ..self }
    }
}

impl<S, F, I> Part<S, F> for Remote<I>
where
    S: Route<I>,
    F: Flavor,
    I: HostRemote<S, F>,
{
    type Grain = ();
    type Hosted = Host<I, S, Mail<I, S>>;

    fn open(self, boot: &mut Boot<S>) -> Self::Hosted {
        I::host_remote(boot, self.config)
    }
}
