//! A virtual grain's host bundled with the host of its store.

use derive_where::derive_where;
use teatro::Grain;
use teatro::Virtual;
use teatro::system::StoreApi;

use crate::binding::Silo;
use crate::config::HostConfig;
use crate::host::Host;
use crate::host::Mail;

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
/// `R` is what the silo's route of the grain's interface carries, and by
/// default is exactly that, [`Mail`]: `Stored<Lamp, Self>` is right whether
/// the grain is routed `stored LampApi = Lamp` or, deriving
/// [`Interfaces`](teatro::Interfaces), `stored LampApi as Lamp`. Only code
/// generic over a silo without that route has to name it.
#[derive_where(Debug)]
pub struct Stored<G: Virtual, S: Silo, R: 'static = Mail<<G as Grain>::Interface, S>> {
    /// The host of the grain's interface.
    pub grains: Host<<G as Grain>::Interface, S, R>,
    /// The host of the grain's [`StoreApi`].
    pub store: Host<StoreApi<G>, S>,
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

    /// Whether what the store grain saved is still there once its silo
    /// ended, on disk, on a server or in another silo: `true` unless the
    /// source says otherwise.
    ///
    /// A source that answers `false`, such as
    /// [`MemoryStores`](crate::MemoryStores), lets its grains answer before
    /// they are saved, as its store is lost with the silo just as a grain
    /// not saved yet is: see [`Host::store_outlives_silo`]. It accepts for
    /// them that a later save its store refuses or does not answer loses what
    /// they had answered but not saved.
    ///
    /// A source may answer `false` only if its store handles requests in the
    /// order they arrive, as [`MemoryStore`](crate::MemoryStore) does by
    /// taking each in a write turn, and no other silo shares it, not even
    /// through [`Host::share`]. An activation gives a save up after the
    /// response timeout, but the save may still be under way. In any other
    /// store a deferred one could land after the grain's next activation
    /// loaded what was stored before it, and bring back what that
    /// activation knows nothing of: a reminder whose stop was answered `Ok`
    /// would fire.
    fn outlives_silo(&self) -> bool {
        true
    }
}

/// A source of stores that can be asked which grains of type `G` they hold.
///
/// It is a trait of its own because few stores are asked. A source that only
/// keeps grains whose keys are known implements [`Stores`] alone.
pub trait Scans<G: Virtual>: Stores<G> {
    /// The pinned grain serving [`ScanApi<G>`](teatro::system::ScanApi).
    type Scanner;

    /// The grain finding those of type `G` that
    /// [`Stores::grain`] stored. A silo pins it under the key `()`, next to
    /// the store grain.
    ///
    /// If the store [ends with its silo](Stores::outlives_silo), there is
    /// nothing to find once a silo starts, and the scanner may answer that
    /// the store holds no grain, also while it does. Such a source says so.
    fn scanner(&self) -> Self::Scanner;
}

impl<G: Virtual, P: Scans<G> + ?Sized> Scans<G> for &P {
    type Scanner = P::Scanner;

    fn scanner(&self) -> P::Scanner {
        P::scanner(self)
    }
}

impl<G: Virtual, P: Stores<G> + ?Sized> Stores<G> for &P {
    type Grain = P::Grain;

    fn grain(&self) -> P::Grain {
        P::grain(self)
    }

    fn outlives_silo(&self) -> bool {
        P::outlives_silo(self)
    }
}
