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
use teatro::Grain;
use teatro::GrainInterface;
use teatro::Mailbox;
use teatro::Message;
use teatro::Virtual;
use teatro::runtime::Access;
use teatro::runtime::Dispatch;
use teatro::runtime::Respond;
use teatro::system::Delivery;
use teatro::system::Presence;
use teatro::system::Silos;
use teatro::system::Subscriptions;
use teatro_tonic::Peer;

use crate::climate::NotSubscribed;

/// The silos of the cluster.
#[derive(Debug, GrainInterface)]
#[interface(
    name = "hvac.fleet",
    version = 1,
    key = (),
    request = FleetRequest,
    placement = Anywhere,
)]
pub enum FleetApi {}

/// Mailbox of [`FleetApi`].
#[derive(Debug, Clone, Mailbox)]
#[mailbox(interface = FleetApi)]
pub enum FleetRequest {
    /// See [`Watch`].
    Watch(Watch),
    /// See [`GetSilos`].
    GetSilos(GetSilos),
    /// See [`SiloSeen`].
    SiloSeen(SiloSeen),
}

/// Follow the silos joining and leaving from now on.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Message)]
#[message(name = "hvac.fleet.watch", reply = ())]
pub struct Watch;

/// The silos that joined since the fleet watches and did not leave.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Message)]
#[message(name = "hvac.fleet.get_silos", reply = Vec<Peer>)]
pub struct GetSilos;

/// A silo joined or left.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Message)]
#[message(name = "hvac.fleet.silo_seen", reply = ())]
pub struct SiloSeen(pub Presence<Peer>);

impl From<((), Presence<Peer>)> for SiloSeen {
    fn from(((), presence): ((), Presence<Peer>)) -> Self {
        Self(presence)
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
#[derive(Debug, Default, Clone, Serialize, Deserialize)]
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

impl<C, R> Dispatch<C, R> for Fleet
where
    C: Activation<Interface = FleetApi> + Subscriptions<Silos<Peer>, FleetApi, SiloSeen> + Send,
    R: Respond<Watch> + Respond<GetSilos> + Respond<SiloSeen> + Send,
{
    fn access(request: &FleetRequest) -> Access {
        match request {
            FleetRequest::GetSilos(_) => Access::Read,
            FleetRequest::Watch(_) | FleetRequest::SiloSeen(_) => Access::Write,
        }
    }

    async fn dispatch(
        &mut self,
        request: FleetRequest,
        cx: &mut C,
        responder: &mut R,
    ) -> Result<(), NotSubscribed> {
        match request {
            FleetRequest::Watch(_) => {
                let me = cx.id().clone();
                cx.subscribe(&(), &me, ())
                    .await
                    .map_err(|_undelivered| NotSubscribed)?;
                Respond::<Watch>::respond(responder, ());
            }
            FleetRequest::SiloSeen(SiloSeen(presence)) => {
                self.see(presence);
                Respond::<SiloSeen>::respond(responder, ());
            }
            FleetRequest::GetSilos(_) => Respond::<GetSilos>::respond(responder, self.up()),
        }
        Ok(())
    }

    fn query(
        &self,
        request: FleetRequest,
        _: &mut C,
        responder: &mut R,
    ) -> impl Future<Output = Result<Result<(), NotSubscribed>, FleetRequest>> + Send {
        ready(match request {
            FleetRequest::GetSilos(_) => {
                Respond::<GetSilos>::respond(responder, self.up());
                Ok(Ok(()))
            }
            write @ (FleetRequest::Watch(_) | FleetRequest::SiloSeen(_)) => Err(write),
        })
    }
}
