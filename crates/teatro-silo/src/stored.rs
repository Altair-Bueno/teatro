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
/// A silo holds one as a field, and routes both hosts with the line
/// `stored LampApi = Lamp => lamps` of [`routes!`](crate::routes).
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

/// Where the grains of type `G` are stored: a source that hands out the store
/// grain, as [`shared::host_stored`](crate::shared::host_stored) and
/// [`shared::topic`](crate::shared::topic) take it.
///
/// One that implements it for every `G`, such as
/// [`MemoryStores`](crate::MemoryStores), stores every grain of a silo. One that
/// implements it for each type picks a store per type. The [`store`](crate::store)
/// page has an example.
pub trait Stores<G: Virtual> {
    /// The pinned grain serving [`StoreApi<G>`].
    type Grain;

    /// The store grain for grains of type `G`.
    fn grain(&self) -> Self::Grain;

    /// Whether what the store grain saved is still there once its silo
    /// ended, on disk, on a server or in another silo: `true` unless the
    /// source says otherwise.
    ///
    /// With `false` a reminder grain may answer a start before it is saved.
    /// Only a store that takes requests in order, and that no other silo
    /// shares, may answer that: see [stores that end with their
    /// silo](crate::store#stores-that-end-with-their-silo).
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
