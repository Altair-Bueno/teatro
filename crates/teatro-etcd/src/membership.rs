use alloc::boxed::Box;
use core::fmt;

use duplicate::duplicate_item;
use teatro::Grain;
use teatro::runtime::Encode;
use teatro::system::LinkApi;
use teatro_silo::Binding;
use teatro_silo::ClusterConfig;
use teatro_silo::HostConfig;
use teatro_silo::Local;
use teatro_silo::Seed;
use teatro_silo::Shared;
use teatro_silo::SharedSilo;
use teatro_silo::Silo;
use teatro_silo::binding::Flavor;
use teatro_silo::cluster::Accompanied;
use teatro_silo::cluster::Companion;
use teatro_silo::cluster::CompanionResult;
use teatro_silo::cluster::Linked;
use teatro_silo::cluster::Membership;

use crate::Error;
use crate::EtcdConfig;
use crate::EtcdDirectory;
use crate::LeaseWatch;

/// All a silo needs to be in a cluster whose directory is in etcd, from
/// [`join`].
///
/// `C` is the codec of the silo's frames, `B` their buffer and `P` the address
/// of a silo. `L` is the grain that sends them, and `T` the task that takes
/// them in.
pub type EtcdCluster<C, B, P, L, T> = Membership<P, C, L, EtcdDirectory<B, P, C>, T, LeaseWatch>;

/// Connect a silo on `binding` to its directory in etcd, and complete `links`
/// with it, such as those of `teatro_tonic::listen`. Give the result to the
/// field `cluster` of a silo written with [`silo!`](teatro_silo::silo!), as the
/// [crate page](crate#a-silo) shows, or join a silo written by hand with
/// [`shared::join`](teatro_silo::shared::join) or
/// [`local::join`](teatro_silo::local::join).
///
/// `seed` is drawn for this start of the silo alone, as [`Seed`] tells, and may
/// be the one of the links. The silo is known by the
/// [`name`](ClusterConfig::name) in `config`. Its lease is taken here, so start
/// the silo soon after.
///
/// The silo watches its lease until it drained, and fences once etcd ended it.
/// The fields of the result can be replaced before the silo joins, and
/// [the pieces](crate#the-pieces) opened one by one.
///
/// # Errors
///
/// As [`EtcdDirectory::connect`].
pub async fn join<C, B, P, L, T, R>(
    links: Linked<P, L, T>,
    binding: &R,
    codec: C,
    seed: Seed,
    config: ClusterConfig,
    etcd: &EtcdConfig,
) -> Result<EtcdCluster<C, B, P, L, T>, Error>
where
    C: Encode<P> + Clone,
    B: 'static,
    P: Clone + Eq + fmt::Debug + 'static,
    L: Grain<Interface = LinkApi<B, P>>,
    R: Binding + Clone + Send + Sync,
    R::Sleep: Send + 'static,
{
    let Linked {
        me,
        links,
        listener,
    } = links;
    let mut directory =
        EtcdDirectory::connect(&me, binding, codec.clone(), seed, &config, etcd).await?;
    Ok(Membership {
        upkeep: directory.lease_watch(),
        me,
        codec,
        seed,
        config,
        host: HostConfig::default(),
        links,
        directory,
        listener,
    })
}

/// Fences the silo once etcd ended its lease, until the silo drained.
#[duplicate_item(
    flavor      silo_trait;
    [Shared]    [SharedSilo];
    [Local]     [Silo];
)]
impl<S: silo_trait> Companion<S, flavor> for LeaseWatch {
    fn run(self, silo: Accompanied<S>) -> <flavor as Flavor>::Boxed<CompanionResult> {
        Box::pin(async move {
            let fencer = silo.fencer();
            let watching = Self::run(self, move || fencer.fence());
            // Ends by itself too, once the silo gave its lease up.
            let _either_way = silo.until_drained(watching).await;
            Ok(())
        })
    }
}
