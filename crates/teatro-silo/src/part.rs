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
//!
//! A `hosted` field names its part itself, after `by`. [`Keyed`] is one, built
//! with [`Keyed::new(grains)`](Keyed::new), and any other part will do.
//!
//! Each part of this module has a method `with` for the settings its hosting
//! function takes. The settings of the silo itself are in [`StartConfig`].
//!
//! # Writing a part
//!
//! A `hosted` field can end in `by MyPart`, a type of your own that implements
//! [`Part`]. This one hosts a grain as `pinned` does, and says so when the silo
//! begins to drain:
//!
//! ```
//! # use teatro::grain::{Grain, GrainInterface};
//! # use teatro::messaging::NoReply;
//! # use teatro::placement::Anywhere;
//! use teatro_silo::binding::Flavor;
//! use teatro_silo::host::{Host, PinsAll};
//! use teatro_silo::lifecycle::{Boot, DrainConfig};
//! use teatro_silo::part::{Part, Pinned};
//! use teatro_silo::silo::Silo;
//! use teatro_tokio::TokioLocal;
//! #
//! # #[teatro::interface(name = "doc.lamp", version = 1, key = u8, placement = Anywhere)]
//! # pub trait LampApi {}
//! # #[derive(teatro::LocalDispatch)]
//! # pub struct Lamp;
//! # impl Grain for Lamp { type Interface = LampApi; type Error = NoReply; }
//! # impl teatro::grain::Pinned for Lamp {}
//!
//! struct Announced<G>(G);
//!
//! impl<S: Silo, F: Flavor, G: PinsAll<S, F>> Part<S, F> for Announced<G> {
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
//!         lamps: hosted LampApi => Lamp by Announced<Lamp>,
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
//! field names none: `lamps: hosted LampApi by MyPart`.
//!
//! What the part [gives back](Part::Hosted) must be what the field holds: a
//! [`Host`] of the interface, with the mailbox of all interfaces of the grain
//! for a field `hosted LampApi as Lamp by MyPart`. A `stored` field takes
//! `by MyPart` in place of `in` and the stores, and holds a [`host::Stored`].

use alloc::boxed::Box;
use alloc::vec::Vec;
use core::marker::PhantomData;
use core::num::NonZeroUsize;

use derive_where::derive_where;
use teatro::Grain;
use teatro::GrainInterface;
use teatro::system::SpawnApi;
use teatro::system::StoreApi;

use crate::binding::Binding;
use crate::binding::Flavor;
use crate::binding::Route;
use crate::binding::Silo;
use crate::binding::Spawner;
use crate::config::HostConfig;
use crate::config::PoolConfig;
use crate::config::SiloConfig;
use crate::host;
use crate::host::Boot;
use crate::host::Host;
use crate::host::HostRemote;
use crate::host::HostsStateless;
use crate::host::HostsVirtual;
use crate::host::Mail;
use crate::host::NotStarted;
use crate::host::Pins;
use crate::host::PinsAll;
use crate::host::Pools;
use crate::host::Running;
use crate::stored::StoredConfig;
use crate::stored::Stores;

type Of<G> = <G as Grain>::Interface;
type Key<G> = <Of<G> as GrainInterface>::Key;

/// What a field of [`silo!`](crate::silo!) is filled with: it hosts something
/// on silo `S`, whose tasks are of flavour `F`, when the silo starts.
///
/// The page of [`part`](crate::part#writing-a-part) shows one written by hand.
pub trait Part<S: Silo, F: Flavor> {
    /// The grain it hosts, which its field names, or `()` when it hosts none.
    type Grain;
    /// What the silo then holds: a [`Host`], or a [`Stored`](host::Stored)
    /// for a `stored` field.
    type Hosted;

    /// Host it on the silo that `boot` starts.
    fn open(self, boot: &mut Boot<S>) -> Self::Hosted;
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
    S: Silo,
    F: Flavor,
    G: teatro::Virtual + HostsVirtual<S, F, Interface = Of<G>>,
    P: Stores<G, Grain: PinsAll<S, F, Interface = StoreApi<G>>>,
{
    type Grain = G;
    type Hosted = host::Stored<G, S, G::Mail>;

    fn open(self, boot: &mut Boot<S>) -> Self::Hosted {
        crate::activation::stored::<F, G, S, P>(boot, self.config, self.stores)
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
    S: Silo,
    F: Flavor,
    G: HostsVirtual<S, F>,
{
    type Grain = G;
    type Hosted = Host<G::Interface, S, G::Mail>;

    fn open(self, boot: &mut Boot<S>) -> Self::Hosted {
        G::host_virtual(boot, self.config)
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
    S: Route<Of<G>>,
    F: Flavor,
    G: HostsStateless<S, F>,
{
    type Grain = G;
    type Hosted = Host<Of<G>, S, Mail<Of<G>, S>>;

    fn open(self, boot: &mut Boot<S>) -> Self::Hosted {
        G::host_stateless(boot, self.config)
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
    F: Flavor,
    G: PinsAll<S, F>,
{
    type Grain = G;
    type Hosted = Host<Of<G>, S>;

    fn open(self, boot: &mut Boot<S>) -> Self::Hosted {
        self.grain.pin_all(boot, self.config, Of::<G>::NAME)
    }
}

/// A pinned grain for each of some keys, for a `hosted` field that
/// ends in `by Keyed<G>`: opened as [`pin`](fn@crate::shared::pin) does.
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
    F: Flavor,
    G: Pins<S, F>,
{
    type Grain = G;
    type Hosted = Host<Of<G>, S>;

    fn open(self, boot: &mut Boot<S>) -> Self::Hosted {
        G::pin(boot, self.config, self.grains)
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
    F: Flavor,
    G: Pools<S, F>,
{
    type Grain = G;
    type Hosted = Host<Of<G>, S>;

    fn open(self, boot: &mut Boot<S>) -> Self::Hosted {
        G::pool(boot, self.config, self.keys)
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
