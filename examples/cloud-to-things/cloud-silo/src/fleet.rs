//! The cloud grain that knows which silos are up: the subscriber of the
//! cluster's own presence topic.

use alloc::vec::Vec;
use core::future::Future;
use core::future::ready;
use std::collections::HashMap;

use cloud_to_things_cloud::climate::NotSubscribed;
use cloud_to_things_runtime::fleet::FleetApi;
use cloud_to_things_runtime::fleet::GetSilos;
use cloud_to_things_runtime::fleet::SiloSeen;
use cloud_to_things_runtime::fleet::Watch;
use serde::Deserialize;
use serde::Serialize;
use teatro::Activation;
use teatro::Grain;
use teatro::LocalDispatch;
use teatro::LocalHandle;
use teatro::LocalQuery;
use teatro::Virtual;
use teatro::system::LocalSubscriptions;
use teatro::system::Presence;
use teatro::system::Silos;
use teatro_tonic::Peer;

/// The latest change of one silo.
#[derive(Debug, Clone, Copy, Serialize, Deserialize)]
struct Standing {
    revision: u64,
    up: bool,
}

/// Every silo seen. Those that left are kept too, so that a late
/// [`Presence::Joined`] does not bring them back. This is the persisted
/// state.
#[derive(Debug, Default, Clone, Serialize, Deserialize, LocalDispatch)]
pub struct Fleet {
    silos: HashMap<Peer, Standing>,
}

impl Fleet {
    fn see(&mut self, presence: Presence<Peer>) {
        let revision = presence.revision();
        let (silo, up) = match presence {
            Presence::Joined { silo, .. } => (silo, true),
            Presence::Left { silo, .. } => (silo, false),
        };
        let standing = self.silos.entry(silo).or_insert(Standing { revision, up });
        if standing.revision < revision {
            *standing = Standing { revision, up };
        }
    }

    fn up(&self) -> Vec<Peer> {
        self.silos
            .iter()
            .filter(|(_, standing)| standing.up)
            .map(|(silo, _)| silo.clone())
            .collect()
    }
}

impl Grain for Fleet {
    type Interface = FleetApi;
    type Error = NotSubscribed;
}

impl Virtual for Fleet {}

impl<C> LocalHandle<Watch, C> for Fleet
where
    C: Activation<Interface = FleetApi> + LocalSubscriptions<Silos<Peer>, FleetApi, SiloSeen>,
{
    async fn handle(&mut self, Watch: Watch, cx: &mut C) -> Result<(), NotSubscribed> {
        let me = cx.id().clone();
        cx.subscribe(&(), &me, ())
            .await
            .map_err(|_undelivered| NotSubscribed)
    }
}

impl<C> LocalHandle<SiloSeen, C> for Fleet {
    fn handle(
        &mut self,
        SiloSeen { presence }: SiloSeen,
        _: &mut C,
    ) -> impl Future<Output = Result<(), NotSubscribed>> {
        self.see(presence);
        ready(Ok(()))
    }
}

impl<C> LocalQuery<GetSilos, C> for Fleet {
    fn query(
        &self,
        GetSilos: GetSilos,
        _: &mut C,
    ) -> impl Future<Output = Result<Vec<Peer>, NotSubscribed>> {
        ready(Ok(self.up()))
    }
}
