//! A virtual grain's host bundled with the host of its store.

use core::fmt;

use teatro::Grain;
use teatro::GrainInterface;
use teatro::Virtual;
use teatro::system::StoreApi;

use crate::binding::Silo;
use crate::config::HostConfig;
use crate::host::Host;

/// Settings of a virtual grain hosted together with its store.
#[derive(Debug, Clone, Copy, PartialEq, Eq, bon::Builder)]
pub struct StoredConfig {
    /// Settings of the virtual grain's host.
    #[builder(default = HostConfig::builder().build())]
    pub grains: HostConfig,
    /// Settings of the host of its store.
    #[builder(default = HostConfig::builder().build())]
    pub store: HostConfig,
}

/// The hosts of a virtual grain and of its store, as returned by
/// [`shared::host_stored`](crate::shared::host_stored) and
/// [`local::host_stored`](crate::local::host_stored).
///
/// A silo holds one as a field and routes each host through a path:
///
/// ```ignore
/// teatro_silo::routes!(Node {
///     stored LampApi = Lamp => lamps,
/// });
/// ```
///
/// `R` is what the silo's route of the grain's interface carries: leave it
/// for a grain routed `stored LampApi = Lamp`, and spell the grain's
/// mailbox, `<Lamp as Interfaces>::Mailbox`, for one deriving
/// [`Interfaces`](teatro::Interfaces), routed `stored LampApi as Lamp`.
pub struct Stored<
    G: Virtual,
    S: Silo,
    R: 'static = <<G as Grain>::Interface as GrainInterface>::Request,
> {
    /// The host of the grain's interface.
    pub grains: Host<<G as Grain>::Interface, S, R>,
    /// The host of the grain's [`StoreApi`].
    pub store: Host<StoreApi<G>, S>,
}

impl<G: Virtual, S: Silo, R: 'static> fmt::Debug for Stored<G, S, R> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Stored")
            .field("grains", &self.grains)
            .field("store", &self.store)
            .finish()
    }
}

impl Default for StoredConfig {
    fn default() -> Self {
        Self::builder().build()
    }
}

/// Hands out the store grain of virtual grains of type `G`: the storage a
/// bundle hosts the store of its grains with, as
/// [`shared::host_stored`](crate::shared::host_stored) and
/// [`shared::topic`](crate::shared::topic) do.
///
/// A source implementing it for every `G`, such as
/// [`MemoryStores`](crate::MemoryStores), stores every grain of a silo; one
/// implementing it for each type in its own way picks a store per type.
pub trait Stores<G: Virtual> {
    /// The pinned grain serving [`StoreApi<G>`].
    type Grain;

    /// The store grain for grains of type `G`.
    fn grain(&self) -> Self::Grain;
}

impl<G: Virtual, P: Stores<G> + ?Sized> Stores<G> for &P {
    type Grain = P::Grain;

    fn grain(&self) -> P::Grain {
        P::grain(self)
    }
}
