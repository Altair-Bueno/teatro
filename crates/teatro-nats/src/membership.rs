use alloc::borrow::Cow;
use alloc::string::String;
use core::fmt;

use async_nats::Client as Nats;
use async_nats::jetstream;
use bytes::Bytes;
use duplicate::duplicate_item;
use teatro::runtime::Encode;
use teatro_silo::Binding;
use teatro_silo::Cluster;
use teatro_silo::ClusterConfig;
use teatro_silo::HostConfig;
use teatro_silo::Local;
use teatro_silo::Shared;
use teatro_silo::SharedSilo;
use teatro_silo::Silo;
use teatro_silo::binding::Flavor;
use teatro_silo::cluster::Accompanied;
use teatro_silo::cluster::Companion;
use teatro_silo::cluster::CompanionResult;
use teatro_silo::cluster::Membership;
use teatro_silo::seed::Seed;

use crate::directory::DirectoryConfig;
use crate::directory::DirectoryError;
use crate::directory::NatsDirectory;
use crate::directory::Upkeep;
use crate::link::LinkConfig;
use crate::link::ListenError;
use crate::link::NatsLink;
use crate::link::NatsListener;
use crate::link::Peer;

/// All a silo needs to be in a cluster on NATS, from [`join`]: the links, the
/// directory, and the two tasks they need beside the silo.
///
/// `C` is the codec of the silo's frames.
pub type NatsCluster<C> =
    Membership<Peer, C, NatsLink, NatsDirectory<Peer, C>, NatsListener, Upkeep>;

/// Settings of a silo that [`join`]s a cluster on NATS.
#[derive(Debug, Clone, Default, bon::Builder)]
pub struct NatsConfig {
    /// The name of the silo, used in place of [`LinkConfig::name`] and of
    /// [`ClusterConfig::name`]: one subject token, kept across restarts and
    /// held by one silo at a time. None by default, and then those two say how
    /// it is known.
    #[builder(into)]
    pub name: Option<String>,
    /// Settings of the links to other silos.
    #[builder(default)]
    pub link: LinkConfig,
    /// Settings of the directory.
    #[builder(default)]
    pub directory: DirectoryConfig,
    /// Settings of the silo's part in the cluster.
    #[builder(default)]
    pub cluster: ClusterConfig,
    /// Settings of hosting the links and the directory.
    #[builder(default)]
    pub host: HostConfig,
}

/// Why a silo could not [`join`] a cluster on NATS.
#[derive(Debug)]
#[non_exhaustive]
pub enum JoinError {
    /// It could not listen for its peers.
    Listen(ListenError),
    /// Its directory could not be opened.
    Directory(DirectoryError),
}

impl fmt::Display for JoinError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::Listen(_) => "listening for other silos failed",
            Self::Directory(_) => "opening the directory failed",
        })
    }
}

impl core::error::Error for JoinError {
    fn source(&self) -> Option<&(dyn core::error::Error + 'static)> {
        match self {
            Self::Listen(error) => Some(error),
            Self::Directory(error) => Some(error),
        }
    }
}

impl From<ListenError> for JoinError {
    fn from(error: ListenError) -> Self {
        Self::Listen(error)
    }
}

impl From<DirectoryError> for JoinError {
    fn from(error: DirectoryError) -> Self {
        Self::Directory(error)
    }
}

/// Open all that a silo on `binding` needs to be in a cluster on `nats`: its
/// listener, its links and its directory. Give the result to the field
/// `cluster` of a silo written with [`silo!`](teatro_silo::silo!), as the
/// [crate page](crate#a-silo) shows, or join a silo written by hand with
/// [`shared::join`](teatro_silo::shared::join) or
/// [`local::join`](teatro_silo::local::join).
///
/// `seed` is drawn for this start of the silo alone, as [`Seed`] tells. The
/// `JetStream` context is made with [`DirectoryConfig::api_prefix`]. The
/// session of the silo starts here, so start the silo soon after, see
/// [opening and running](crate::directory#opening-and-running).
///
/// The fields of the result can be replaced before the silo joins, and
/// [the parts](crate#the-parts) opened one by one.
///
/// # Errors
///
/// When the silo cannot listen, or its directory cannot be opened, see
/// [`NatsListener::bind`] and [`NatsDirectory::open`]. To try again, draw
/// another seed, as [a directory that does not
/// open](crate::directory#a-directory-that-does-not-open) tells.
pub async fn join<C, B>(
    nats: Nats,
    binding: &B,
    codec: C,
    seed: Seed,
    config: NatsConfig,
) -> Result<NatsCluster<C>, JoinError>
where
    C: Encode<Peer> + Clone + 'static,
    B: Binding + Clone + Send + Sync,
    B::Sleep: Send + 'static,
{
    let NatsConfig {
        name,
        mut link,
        directory: settings,
        cluster: mut config,
        host,
    } = config;
    if let Some(name) = name {
        link.name = Cow::Owned(name.clone());
        config.name = Some(name);
    }
    let listener = NatsListener::bind(nats.clone(), &link, seed).await?;
    let me = listener.me().clone();
    let context = jetstream::with_prefix(nats.clone(), &settings.api_prefix);
    let directory = NatsDirectory::open(
        context,
        &me,
        binding,
        codec.clone(),
        seed,
        &config,
        &settings,
    )
    .await?;
    Ok(Membership {
        links: NatsLink::new(nats, me.clone(), &link),
        upkeep: directory.upkeep(),
        me,
        codec,
        seed,
        config,
        host,
        directory,
        listener,
    })
}

/// Serves the peers of the silo until it drained. It fails when the NATS client
/// closes before.
#[duplicate_item(
    flavor      serve_on      silo_bounds;
    [Shared]    [serve]       [SharedSilo + Silo<Cluster: Cluster<Buffer = Bytes, Peer = Peer>>];
    [Local]     [serve_local] [Silo<Cluster: Cluster<Buffer = Bytes, Peer = Peer>>];
)]
impl<S> Companion<S, flavor> for NatsListener
where
    S: silo_bounds,
{
    fn run(self, silo: Accompanied<S>) -> <flavor as Flavor>::Boxed<CompanionResult> {
        Box::pin(async move {
            let node = silo.silo().clone();
            let mut asked = false;
            let drained = async {
                silo.drained().await;
                asked = true;
            };
            self.serve_on(node, drained).await;
            if asked {
                Ok(())
            } else {
                Err("the NATS client closed, and no peer reaches the silo".into())
            }
        })
    }
}

/// Removes what ended sessions left until the silo drained.
#[duplicate_item(
    flavor      silo_trait;
    [Shared]    [SharedSilo];
    [Local]     [Silo];
)]
impl<S: silo_trait> Companion<S, flavor> for Upkeep {
    fn run(self, silo: Accompanied<S>) -> <flavor as Flavor>::Boxed<CompanionResult> {
        Box::pin(async move {
            let node = silo.silo().clone();
            let _dropped_where_it_stands = silo.until_drained(Self::run(self, node)).await;
            Ok(())
        })
    }
}
