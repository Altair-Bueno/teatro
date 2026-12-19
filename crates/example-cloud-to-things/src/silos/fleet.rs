//! The cloud grain that knows which silos are up: the subscriber of the
//! cluster's own presence topic.

use alloc::vec::Vec;
use core::future::Future;
use core::future::ready;
use std::collections::HashMap;

use serde::Deserialize;
use serde::Serialize;
use teatro::Activation;
use teatro::Anywhere;
use teatro::Dispatch;
use teatro::Grain;
use teatro::Handle;
use teatro::Query;
use teatro::Virtual;
use teatro::system::Delivery;
use teatro::system::Presence;
use teatro::system::Silos;
use teatro::system::Subscriptions;
use teatro_tonic::Peer;

use crate::climate::NotSubscribed;

/// The silos of the cluster.
#[teatro::interface(
    name = "hvac.fleet",
    version = 1,
    key = (),
    placement = Anywhere,
    derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize),
    mailbox(derive(Debug, Clone)),
)]
pub trait FleetApi {
    /// Follow the silos joining and leaving from now on.
    fn watch();
    /// The silos that joined since the fleet watches and did not leave.
    #[query]
    fn get_silos() -> Vec<Peer>;
    /// A silo joined or left.
    #[callback]
    fn silo_seen(presence: Presence<Peer>);
}

impl From<((), Presence<Peer>)> for SiloSeen {
    fn from(((), presence): ((), Presence<Peer>)) -> Self {
        Self { presence }
    }
}

impl Delivery<Silos<Peer>> for SiloSeen {
    type Context = ();
}

/// The latest change of one silo.
#[derive(Debug, Clone, Copy, Serialize, Deserialize)]
struct Standing {
    revision: u64,
    up: bool,
}

/// Every silo seen. Those that left are kept too, so that a late
/// [`Presence::Joined`] does not bring them back. This is the persisted
/// state.
#[derive(Debug, Default, Clone, Serialize, Deserialize, Dispatch)]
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

impl<C> Handle<Watch, C> for Fleet
where
    C: Activation<Interface = FleetApi> + Subscriptions<Silos<Peer>, FleetApi, SiloSeen> + Send,
{
    async fn handle(&mut self, Watch: Watch, cx: &mut C) -> Result<(), NotSubscribed> {
        let me = cx.id().clone();
        cx.subscribe(&(), &me, ())
            .await
            .map_err(|_undelivered| NotSubscribed)
    }
}

impl<C: Send> Handle<SiloSeen, C> for Fleet {
    fn handle(
        &mut self,
        SiloSeen { presence }: SiloSeen,
        _: &mut C,
    ) -> impl Future<Output = Result<(), NotSubscribed>> + Send {
        self.see(presence);
        ready(Ok(()))
    }
}

impl<C: Send> Query<GetSilos, C> for Fleet {
    fn query(
        &self,
        GetSilos: GetSilos,
        _: &mut C,
    ) -> impl Future<Output = Result<Vec<Peer>, NotSubscribed>> + Send {
        ready(Ok(self.up()))
    }
}
