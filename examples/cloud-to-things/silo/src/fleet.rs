//! The interface of the cloud grain that knows which silos are up: the
//! subscriber of the cluster's own presence topic.

use alloc::vec::Vec;

use serde::Deserialize;
use serde::Serialize;
use teatro::Anywhere;
use teatro::system::Delivery;
use teatro::system::Presence;
use teatro::system::Silos;
use teatro_tonic::Peer;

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
