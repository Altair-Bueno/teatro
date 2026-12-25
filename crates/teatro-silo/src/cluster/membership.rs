//! Joining a cluster with one value, which holds every part of a backend.

use alloc::vec::Vec;
use core::fmt;
use core::future::Future;
use core::hash::Hash;
use core::marker::PhantomData;

use derive_where::derive_where;
use teatro::Grain;
use teatro::GrainInterface as _;
use teatro::Pinned;
use teatro::runtime::Codec;
use teatro::runtime::LocalDispatch;
use teatro::system::DirectoryApi;
use teatro::system::LinkApi;

use crate::activation::PinnedJob;
use crate::activation::pin_all_by;
use crate::binding::Silo;
use crate::cluster::Accompanies;
use crate::cluster::Cluster;
use crate::cluster::ClusterConfig;
#[cfg(doc)]
use crate::cluster::Companion;
use crate::cluster::Connects;
use crate::cluster::Directory;
use crate::cluster::Joining;
use crate::cluster::Links;
use crate::cluster::Network;
use crate::config::HostConfig;
use crate::context::Cx;
use crate::context::Responder;
use crate::flavor::Flavor;
use crate::flavor::Job;
use crate::flavor::Local;
use crate::flavor::MakesOn;
use crate::flavor::Shared;
use crate::flavor::Spawns;
use crate::host::Boot;
use crate::seed::Seed;

type Of<G> = <G as Grain>::Interface;

/// The [`Cluster`] of silos whose frames codec `C` encodes in buffers `B`,
/// between peers whose addresses are `P`: for whoever would write a type only
/// to name the three.
#[derive_where(Debug)]
pub struct Framed<C, B, P>(PhantomData<(C, B, P)>);

impl<C, B, P> Cluster for Framed<C, B, P>
where
    C: Codec + Send + Sync + 'static,
    B: AsRef<[u8]> + From<Vec<u8>> + Clone + fmt::Debug + Send + Sync + 'static,
    P: Clone + Eq + Hash + fmt::Debug + Send + Sync + 'static,
{
    type Codec = C;
    type Buffer = B;
    type Peer = P;
}

/// A value that joins a silo to a cluster, whatever silo it is.
///
/// A silo declares the [`Cluster`](Self::Cluster) of the value it joins with as
/// its own, as [`silo!`](crate::silo!) writes for what follows `in`, and
/// [`Enters`] says which silos it can join. Implement both for a
/// backend that no [`Membership`] fits, such as one whose links and directory
/// are one grain.
///
/// # Tasks
///
/// The backend hosts its grains, but the silo makes their tasks: only the
/// silo's code knows both the grains and the silo, and so whether a task is
/// `Send`. Through [`MakesTask`](crate::part::MakesTask) it makes one of a
/// [`LinksJob`] and one of a [`DirectoryJob`], as [`silo!`](crate::silo!)
/// writes for the backend after `in`. A silo written by hand writes the two
/// itself.
///
/// A backend whose links and directory are one grain names that grain twice,
/// and hosts it with either of the two jobs. The other is never made.
#[diagnostic::on_unimplemented(
    message = "`{Self}` does not join a silo to a cluster",
    label = "no `Backend`",
    note = "name what a crate with links and a directory opens, such as `NatsCluster<Postcard>`, or a `teatro_silo::cluster::Membership` of your own"
)]
pub trait Backend {
    /// What the silo's frames carry.
    type Cluster: Cluster;

    /// The grain that sends frames to the peers.
    type Links: Pinned;

    /// The grain that keeps the directory of the cluster.
    type Directory: Pinned;
}

/// The work of the grain that sends to the peers for backend `B` on silo `S`:
/// its [`Links`](Backend::Links).
///
/// The silo gets it through [`MakesTask`](crate::part::MakesTask).
/// [`Membership`] hosts with it, and so does a backend of your own.
#[derive_where(Debug)]
pub struct LinksJob<B: Backend, S: Silo>(PinnedJob<B::Links, S>);

impl<B: Backend, S: Silo> LinksJob<B, S> {
    /// The work `job`, done for backend `B`.
    pub fn new(job: PinnedJob<B::Links, S>) -> Self {
        Self(job)
    }

    /// Runs the grain as long as its silo does. The future is `Send` if the
    /// grain is `Send` and `Sync`, and what its handlers hold is `Send`.
    pub fn run(self) -> impl Future<Output = ()> + 'static
    where
        B::Links: LocalDispatch<Cx<S, Of<B::Links>>, Responder<S, Of<B::Links>>>,
    {
        self.0.run()
    }
}

impl<B, S> Job<Local> for LinksJob<B, S>
where
    B: Backend<Links: LocalDispatch<Cx<S, Of<B::Links>>, Responder<S, Of<B::Links>>>> + 'static,
    S: Silo,
{
    type Output = ();

    fn run(self) -> impl Future<Output = ()> + 'static {
        self.0.run()
    }
}

/// The work of the grain that keeps the directory for backend `B` on silo `S`:
/// its [`Directory`](Backend::Directory).
///
/// The silo gets it through [`MakesTask`](crate::part::MakesTask).
/// [`Membership`] hosts with it, and so does a backend of your own.
#[derive_where(Debug)]
pub struct DirectoryJob<B: Backend, S: Silo>(PinnedJob<B::Directory, S>);

impl<B: Backend, S: Silo> DirectoryJob<B, S> {
    /// The work `job`, done for backend `B`.
    pub fn new(job: PinnedJob<B::Directory, S>) -> Self {
        Self(job)
    }

    /// Runs the grain as long as its silo does. The future is `Send` if the
    /// grain is `Send` and `Sync`, and what its handlers hold is `Send`.
    pub fn run(self) -> impl Future<Output = ()> + 'static
    where
        B::Directory: LocalDispatch<Cx<S, Of<B::Directory>>, Responder<S, Of<B::Directory>>>,
    {
        self.0.run()
    }
}

impl<B, S> Job<Local> for DirectoryJob<B, S>
where
    B: Backend<Directory: LocalDispatch<Cx<S, Of<B::Directory>>, Responder<S, Of<B::Directory>>>>
        + 'static,
    S: Silo,
{
    type Output = ();

    fn run(self) -> impl Future<Output = ()> + 'static {
        self.0.run()
    }
}

/// A [`Backend`] that joins silo `S`, whose tasks are of flavour `F`, when
/// [`shared::join`](crate::shared::join) or [`local::join`](crate::local::join)
/// is called.
///
/// # Examples
///
/// Code generic over the backend names it alone:
///
/// ```
/// use teatro_silo::binding::Shared;
/// use teatro_silo::cluster::{Enters, Joined};
/// use teatro_silo::lifecycle::Boot;
/// use teatro_silo::shared;
/// use teatro_silo::silo::Silo;
///
/// fn enter<S: Silo>(boot: &mut Boot<S>, backend: Option<impl Enters<S, Shared>>) -> Option<Joined<S>> {
///     backend.map(|backend| shared::join(boot, backend))
/// }
/// ```
pub trait Enters<S: Silo, F: Flavor>: Backend + Sized {
    /// Host what the silo needs of the backend, connect it, and register on
    /// `boot` the [tasks](crate::shared::accompany) that run beside the silo.
    fn enter(self, boot: &mut Boot<S>) -> Joined<S>;
}

/// What a silo keeps once it [joined](crate::shared::join) a cluster.
///
/// Only the network must be returned from [`Silo::network`]. The silo may also
/// route [`LinkApi`] and [`DirectoryApi`] to the two hosts, for grains of its
/// own that ask them something.
#[derive_where(Debug)]
pub struct Joined<S: Silo> {
    /// The silo's network.
    pub network: Network<S>,
    /// The links to its peers.
    pub links: Links<S>,
    /// Its view of the cluster's directory.
    pub directory: Directory<S>,
}

/// All a silo needs to join a cluster, before there is a silo: what crates such
/// as `teatro-nats` hand out, opened by one call.
///
/// It is plain data, so parts of different crates mix, and yours with them:
/// replace a field, or write the whole. The links are any pinned grain of
/// [`LinkApi`] and the directory any of [`DirectoryApi`], as long as both agree
/// on buffer and address. Join with [`shared::join`](crate::shared::join) or
/// [`local::join`](crate::local::join).
#[derive(Debug)]
pub struct Membership<P, C, L, D, T = (), U = ()> {
    /// The address of the silo among its peers.
    pub me: P,
    /// The codec of its frames.
    pub codec: C,
    /// The secret drawn for this start of the silo alone, as [`Seed`] tells.
    pub seed: Seed,
    /// Settings of the silo's part in the cluster.
    pub config: ClusterConfig,
    /// Settings of hosting the links and the directory.
    pub host: HostConfig,
    /// The grain that sends frames to the silo's peers.
    pub links: L,
    /// The grain that is the silo's view of the cluster's directory.
    pub directory: D,
    /// The [`Companion`] that hands the silo the frames of its peers. `()` when
    /// they reach it in another way.
    pub listener: T,
    /// The [`Companion`] that the directory needs beside the silo, such as one
    /// that watches the silo's lease. `()` when it needs none.
    pub upkeep: U,
}

/// The half of a [`Membership`] that a crate with links and no directory hands
/// out, for the one with the directory to complete.
#[derive(Debug)]
pub struct Linked<P, L, T = ()> {
    /// The address of the silo among its peers.
    pub me: P,
    /// The grain that sends frames to the silo's peers.
    pub links: L,
    /// The [`Companion`] that hands the silo the frames of its peers.
    pub listener: T,
}

impl<P, C, B, L, D, T, U> Backend for Membership<P, C, L, D, T, U>
where
    C: Codec + Send + Sync + 'static,
    B: AsRef<[u8]> + From<Vec<u8>> + Clone + fmt::Debug + Send + Sync + 'static,
    P: Clone + Eq + Hash + fmt::Debug + Send + Sync + 'static,
    L: Pinned<Interface = LinkApi<B, P>>,
    D: Pinned<Interface = DirectoryApi<B, P>>,
{
    type Cluster = Framed<C, B, P>;
    type Links = L;
    type Directory = D;
}

impl<S, F, P, C, B, L, D, T, U> Enters<S, F> for Membership<P, C, L, D, T, U>
where
    F: Spawns<S::Binding> + MakesOn<S, LinksJob<Self, S>> + MakesOn<S, DirectoryJob<Self, S>>,
    S: Silo<Cluster: Cluster<Codec = C, Buffer = B, Peer = P>>,
    C: Codec + Send + Sync + 'static,
    B: AsRef<[u8]> + From<Vec<u8>> + Clone + fmt::Debug + Send + Sync + 'static,
    P: Clone + Eq + Hash + fmt::Debug + Send + Sync + 'static,
    L: Pinned<Interface = LinkApi<B, P>>,
    D: Pinned<Interface = DirectoryApi<B, P>>,
    T: Accompanies<S, F>,
    U: Accompanies<S, F>,
    Joining<S>: Connects<S, F>,
{
    fn enter(self, boot: &mut Boot<S>) -> Joined<S> {
        let Self {
            me,
            codec,
            seed,
            config,
            host,
            links,
            directory,
            listener,
            upkeep,
        } = self;
        let links = pin_all_by::<F, L, S>(boot, host, LinkApi::<B, P>::NAME, links, |job| {
            <F as MakesOn<S, _>>::task(LinksJob::<Self, S>::new(job))
        });
        let name = DirectoryApi::<B, P>::NAME;
        let directory = pin_all_by::<F, D, S>(boot, host, name, directory, |job| {
            <F as MakesOn<S, _>>::task(DirectoryJob::<Self, S>::new(job))
        });
        let joining = Joining {
            me,
            codec,
            seed,
            config,
            // Hosts of pinned grains always have a share to give.
            links: links.share().unwrap_or_default(),
            directory: directory.share().unwrap_or_default(),
        };
        let network = joining.connect(boot);
        listener.accompany(boot);
        upkeep.accompany(boot);
        Joined {
            network,
            links,
            directory,
        }
    }
}

/// Joining a cluster with one value, for this flavor.
pub(crate) mod local {
    use super::Boot;
    use super::Enters;
    use super::Joined;
    use super::Local;
    use super::Silo;

    /// [`shared::join`](crate::shared::join), for a silo of local grains.
    pub fn join<S: Silo>(boot: &mut Boot<S>, backend: impl Enters<S, Local>) -> Joined<S> {
        backend.enter(boot)
    }
}

/// Joining a cluster with one value, for this flavor.
pub(crate) mod shared {
    use super::Boot;
    use super::Enters;
    use super::Joined;
    use super::Shared;
    use super::Silo;

    /// Join the cluster of `backend`, such as a
    /// [`Membership`](crate::cluster::Membership): host its links and its
    /// directory, connect them as [`network`](crate::shared::network) does, and
    /// run its tasks [beside the silo](crate::lifecycle#tasks-beside-the-silo).
    ///
    /// The silo must host a spawner, as [`network`](crate::shared::network)
    /// tells.
    pub fn join<S: Silo>(boot: &mut Boot<S>, backend: impl Enters<S, Shared>) -> Joined<S> {
        backend.enter(boot)
    }
}
